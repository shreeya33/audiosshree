"""AudioNetNode — the network stack orchestrator.

Layer map (bottom-up)::

    AcousticTransport      opaque frames over air (ggwave / udp / mock)
    MAC (this file)        single TX queue, inter-frame gap, random backoff
    Protocol               codec + typed packets
    Network services       discovery, heartbeat, reliability, dedup, registry
    Application API        send_message / ping / alert / discover_now

Every inbound frame flows: transport -> codec -> dedup -> registry.touch ->
type handler -> event bus.  Every outbound packet flows: builder ->
MAC queue -> codec -> transport, with reliability wrapping ack-required sends.
"""

from __future__ import annotations

import asyncio
import random
import time
from contextlib import suppress

from ..config import Settings
from ..logging_setup import get_logger
from ..protocol import BROADCAST, CodecError, Packet, PacketType, decode, encode
from ..transport.base import AcousticTransport
from .dedup import DedupCache
from .events import EventBus
from .packetlog import PacketLog
from .registry import Peer, PeerRegistry, PeerState
from .reliability import DeliveryResult, ReliabilityManager
from .stats import NetworkStats

log = get_logger("network.node")


class AudioNetNode:
    def __init__(self, settings: Settings, transport: AcousticTransport):
        self.settings = settings
        self.node_id = settings.node_id
        self.name = settings.node_name
        self.transport = transport

        self.events = EventBus()
        self.stats = NetworkStats()
        self.packet_log = PacketLog(capacity=settings.packet_log_size)
        self.dedup = DedupCache(window_s=settings.dedup_window_s,
                                capacity=settings.dedup_capacity)
        self.registry = PeerRegistry(
            stale_after_s=settings.peer_stale_after_s,
            offline_after_s=settings.peer_offline_after_s,
            on_state_change=self._on_peer_state_change,
        )
        self.reliability = ReliabilityManager(
            send_fn=self._enqueue,
            ack_timeout_s=settings.ack_timeout_s,
            max_retries=settings.max_retries,
            backoff=settings.retry_backoff,
            on_retry=self._on_retry,
            on_failure=self._on_delivery_failure,
        )

        self._seq = 0
        self._tx_queue: asyncio.Queue[tuple[Packet, bytes]] = asyncio.Queue(maxsize=128)
        self._tasks: list[asyncio.Task] = []
        self._running = False
        self._last_hello_reply: dict[str, float] = {}

    # ------------------------------------------------------------------ #
    # lifecycle
    # ------------------------------------------------------------------ #

    async def start(self) -> None:
        self.transport.on_frame(self._on_frame)
        await self.transport.start()
        self._running = True
        self._tasks = [
            asyncio.create_task(self._tx_loop(), name="mac-tx"),
            asyncio.create_task(self._heartbeat_loop(), name="heartbeat"),
            asyncio.create_task(self._hello_loop(), name="discovery"),
            asyncio.create_task(self._sweep_loop(), name="registry-sweep"),
        ]
        self.events.publish("node_started", node_id=self.node_id, name=self.name,
                            transport=self.transport.info().name)
        log.info("node %s (%s) started on %s transport",
                 self.node_id, self.name, self.transport.info().name)
        await self.discover_now()

    async def stop(self) -> None:
        self._running = False
        await self.reliability.shutdown()
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with suppress(asyncio.CancelledError):
                await task
        await self.transport.stop()
        self.events.publish("node_stopped", node_id=self.node_id)
        log.info("node %s stopped", self.node_id)

    # ------------------------------------------------------------------ #
    # public application API
    # ------------------------------------------------------------------ #

    def next_seq(self) -> int:
        self._seq += 1
        return self._seq

    async def discover_now(self) -> Packet:
        pkt = Packet.hello(self.node_id, self.name, seq=self.next_seq())
        await self._enqueue(pkt)
        return pkt

    async def send_message(self, dst: str, text: str,
                           ack_required: bool = True) -> DeliveryResult:
        pkt = Packet.message(self.node_id, dst, text, seq=self.next_seq(),
                             ack_required=ack_required)
        if not ack_required or dst == BROADCAST:
            pkt.ack_required = False
            await self._enqueue(pkt)
            return DeliveryResult(packet_id=pkt.id, delivered=True, attempts=1)
        return await self.reliability.send_reliable(pkt)

    async def ping(self, dst: str) -> DeliveryResult:
        pkt = Packet.ping(self.node_id, dst, seq=self.next_seq())
        result = await self.reliability.send_reliable(pkt)
        if result.delivered and result.rtt_ms is not None:
            self.registry.record_rtt(dst, result.rtt_ms)
            self.events.publish("rtt", peer=dst, rtt_ms=result.rtt_ms)
        return result

    async def send_alert(self, text: str, severity: str = "info") -> Packet:
        pkt = Packet.alert(self.node_id, text, severity=severity, seq=self.next_seq())
        await self._enqueue(pkt)
        return pkt

    def snapshot(self) -> dict:
        return {
            "node_id": self.node_id,
            "name": self.name,
            "transport": self.transport.info().__dict__,
            "running": self._running,
            "peers": [p.to_dict() for p in self.registry.all()],
            "stats": self.stats.to_dict(),
            "in_flight": self.reliability.in_flight,
        }

    # ------------------------------------------------------------------ #
    # MAC: serialised, jittered transmission on the shared channel
    # ------------------------------------------------------------------ #

    async def _enqueue(self, packet: Packet) -> None:
        frame = encode(packet, max_bytes=self.settings.max_frame_bytes)
        await self._tx_queue.put((packet, frame))

    async def _tx_loop(self) -> None:
        while self._running:
            packet, frame = await self._tx_queue.get()
            # Random backoff: cheap collision avoidance on a carrier-less
            # medium.  The AI scheduler hook can replace this policy later.
            jitter = random.uniform(0, self.settings.tx_jitter_ms / 1000.0)
            await asyncio.sleep(jitter)
            try:
                await self.transport.send(frame)
            except Exception as e:
                log.error("transport send failed: %s", e)
                self.events.publish("tx_error", error=str(e), packet_id=packet.id)
                continue
            self.stats.on_tx(packet.type.value, len(frame))
            record = self.packet_log.add("tx", packet, len(frame))
            self.events.publish("packet_tx", **record.to_dict())
            await asyncio.sleep(self.settings.tx_gap_ms / 1000.0)

    # ------------------------------------------------------------------ #
    # RX pipeline
    # ------------------------------------------------------------------ #

    async def _on_frame(self, frame: bytes) -> None:
        try:
            packet = decode(frame)
        except CodecError as e:
            self.stats.decode_errors += 1
            self.events.publish("decode_error", error=str(e), size=len(frame))
            log.debug("undecodable frame (%d bytes): %s", len(frame), e)
            return

        if packet.src == self.node_id:
            return  # our own echo
        if not packet.addressed_to(self.node_id):
            # Overheard traffic still proves the sender is alive.
            self.registry.touch(packet.src)
            return

        duplicate = self.dedup.seen_before(packet.id)
        peer = self.registry.touch(
            packet.src,
            name=(packet.payload or {}).get("name") if packet.type == PacketType.HELLO else None,
            seq=packet.seq,
        )

        if duplicate:
            self.stats.duplicates_dropped += 1
            self.packet_log.add("drop", packet, len(frame), note="duplicate")
            self.events.publish("duplicate_dropped", id=packet.id, src=packet.src)
            # Re-ACK duplicates: our previous ACK was probably lost.
            if packet.ack_required and packet.dst == self.node_id:
                await self._enqueue(Packet.ack(self.node_id, packet.src, ref=packet.id))
            return

        packet.received_at = time.time()
        self.stats.on_rx(packet.type.value, len(frame))
        record = self.packet_log.add("rx", packet, len(frame))
        self.events.publish("packet_rx", **record.to_dict())

        await self._dispatch(packet, peer)

    async def _dispatch(self, packet: Packet, peer: Peer) -> None:
        handler = {
            PacketType.HELLO: self._handle_hello,
            PacketType.HEARTBEAT: self._handle_heartbeat,
            PacketType.MESSAGE: self._handle_message,
            PacketType.ACK: self._handle_ack,
            PacketType.PING: self._handle_ping,
            PacketType.PONG: self._handle_pong,
            PacketType.ALERT: self._handle_alert,
        }[packet.type]
        await handler(packet, peer)

    # ---- per-type handlers -------------------------------------------- #

    async def _handle_hello(self, packet: Packet, peer: Peer) -> None:
        self.events.publish("peer_hello", peer=peer.to_dict())
        # Reply with a directed HELLO so the newcomer learns us — but rate
        # limit so two chatty nodes don't ping-pong introductions forever.
        if packet.is_broadcast():
            last = self._last_hello_reply.get(packet.src, 0.0)
            if time.monotonic() - last > self.settings.hello_interval_s / 2:
                self._last_hello_reply[packet.src] = time.monotonic()
                reply = Packet.hello(self.node_id, self.name, dst=packet.src,
                                     seq=self.next_seq())
                await self._enqueue(reply)

    async def _handle_heartbeat(self, packet: Packet, peer: Peer) -> None:
        self.events.publish("heartbeat", peer=packet.src,
                            peers_reported=(packet.payload or {}).get("n"))

    async def _handle_message(self, packet: Packet, peer: Peer) -> None:
        text = (packet.payload or {}).get("text", "")
        self.events.publish("message", src=packet.src, text=text, id=packet.id,
                            broadcast=packet.is_broadcast())
        log.info("MESSAGE from %s: %s", packet.src, text)
        if packet.ack_required and packet.dst == self.node_id:
            await self._enqueue(Packet.ack(self.node_id, packet.src, ref=packet.id))

    async def _handle_ack(self, packet: Packet, peer: Peer) -> None:
        if packet.ref and self.reliability.handle_ack(packet.ref, packet.src):
            self.stats.acks_confirmed += 1
            self.events.publish("delivery_confirmed", ref=packet.ref, by=packet.src)

    async def _handle_ping(self, packet: Packet, peer: Peer) -> None:
        await self._enqueue(Packet.pong(self.node_id, packet.src, ref=packet.id,
                                        echo=packet.payload))

    async def _handle_pong(self, packet: Packet, peer: Peer) -> None:
        if packet.ref and self.reliability.handle_ack(packet.ref, packet.src):
            self.stats.acks_confirmed += 1

    async def _handle_alert(self, packet: Packet, peer: Peer) -> None:
        payload = packet.payload or {}
        self.events.publish("alert", src=packet.src, text=payload.get("text", ""),
                            severity=payload.get("sev", "info"))
        log.warning("ALERT from %s [%s]: %s", packet.src,
                    payload.get("sev", "info"), payload.get("text", ""))

    # ------------------------------------------------------------------ #
    # periodic services
    # ------------------------------------------------------------------ #

    async def _heartbeat_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self.settings.heartbeat_interval_s)
            pkt = Packet.heartbeat(self.node_id, seq=self.next_seq(),
                                   peers_online=len(self.registry.online()))
            await self._enqueue(pkt)

    async def _hello_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self.settings.hello_interval_s)
            await self.discover_now()

    async def _sweep_loop(self) -> None:
        interval = max(1.0, self.settings.heartbeat_interval_s / 4)
        while self._running:
            await asyncio.sleep(interval)
            self.registry.sweep()

    # ------------------------------------------------------------------ #
    # callbacks
    # ------------------------------------------------------------------ #

    def _on_peer_state_change(self, peer: Peer, previous: PeerState) -> None:
        self.events.publish("peer_state", peer=peer.to_dict(),
                            previous=previous.value)
        log.info("peer %s: %s -> %s", peer.node_id, previous.value, peer.state.value)

    def _on_retry(self, packet: Packet, attempt: int) -> None:
        self.stats.retries += 1
        self.events.publish("retry", id=packet.id, dst=packet.dst, attempt=attempt)

    def _on_delivery_failure(self, packet: Packet) -> None:
        self.stats.delivery_failures += 1
        self.events.publish("delivery_failed", id=packet.id, dst=packet.dst)
