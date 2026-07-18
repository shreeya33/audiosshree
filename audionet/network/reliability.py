"""Reliable delivery on an unreliable acoustic channel.

Any packet flagged ``ack_required`` is tracked here.  If no ACK referencing
its id arrives within ``ack_timeout_s`` the packet is retransmitted with the
*same id* (so receivers dedup it) up to ``max_retries`` times with exponential
backoff.  Callers await a :class:`DeliveryResult`.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Awaitable, Callable

from ..logging_setup import get_logger
from ..protocol import Packet

log = get_logger("network.reliability")

SendFn = Callable[[Packet], Awaitable[None]]


@dataclass
class DeliveryResult:
    packet_id: str
    delivered: bool
    attempts: int
    rtt_ms: float | None = None
    acked_by: str | None = None


@dataclass
class _Pending:
    packet: Packet
    future: asyncio.Future
    attempts: int = 1
    first_sent_mono: float = field(default_factory=time.monotonic)
    last_sent_mono: float = field(default_factory=time.monotonic)
    task: asyncio.Task | None = None


class ReliabilityManager:
    def __init__(self, send_fn: SendFn, ack_timeout_s: float = 6.0,
                 max_retries: int = 3, backoff: float = 1.6,
                 on_retry: Callable[[Packet, int], None] | None = None,
                 on_failure: Callable[[Packet], None] | None = None):
        self._send = send_fn
        self._timeout = ack_timeout_s
        self._max_retries = max_retries
        self._backoff = backoff
        self._pending: dict[str, _Pending] = {}
        self._on_retry = on_retry
        self._on_failure = on_failure

    @property
    def in_flight(self) -> int:
        return len(self._pending)

    async def send_reliable(self, packet: Packet) -> DeliveryResult:
        """Send `packet` and wait until it is ACKed or all retries fail."""
        loop = asyncio.get_running_loop()
        entry = _Pending(packet=packet, future=loop.create_future())
        self._pending[packet.id] = entry
        await self._send(packet)
        entry.task = asyncio.create_task(self._retry_loop(entry), name=f"retry-{packet.id}")
        try:
            return await entry.future
        finally:
            self._pending.pop(packet.id, None)

    async def _retry_loop(self, entry: _Pending) -> None:
        delay = self._timeout
        try:
            while not entry.future.done():
                await asyncio.sleep(delay)
                if entry.future.done():
                    return
                if entry.attempts > self._max_retries:
                    log.warning("delivery failed for %s to %s after %d attempts",
                                entry.packet.id, entry.packet.dst, entry.attempts)
                    if self._on_failure:
                        self._on_failure(entry.packet)
                    entry.future.set_result(DeliveryResult(
                        packet_id=entry.packet.id, delivered=False, attempts=entry.attempts))
                    return
                entry.attempts += 1
                entry.last_sent_mono = time.monotonic()
                log.info("retry %d/%d for packet %s -> %s",
                         entry.attempts - 1, self._max_retries,
                         entry.packet.id, entry.packet.dst)
                if self._on_retry:
                    self._on_retry(entry.packet, entry.attempts)
                await self._send(entry.packet)
                delay *= self._backoff
        except asyncio.CancelledError:
            pass

    def handle_ack(self, ref_id: str, from_node: str) -> bool:
        """Called by the node when an ACK/PONG referencing `ref_id` arrives."""
        entry = self._pending.get(ref_id)
        if entry is None or entry.future.done():
            return False
        rtt_ms = (time.monotonic() - entry.last_sent_mono) * 1000.0
        if entry.task:
            entry.task.cancel()
        entry.future.set_result(DeliveryResult(
            packet_id=ref_id, delivered=True, attempts=entry.attempts,
            rtt_ms=round(rtt_ms, 1), acked_by=from_node))
        return True

    async def shutdown(self) -> None:
        for entry in list(self._pending.values()):
            if entry.task:
                entry.task.cancel()
            if not entry.future.done():
                entry.future.cancel()
        self._pending.clear()
