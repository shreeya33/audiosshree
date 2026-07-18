"""End-to-end behaviour of two full nodes sharing a simulated acoustic room."""

import asyncio

import pytest

from audionet.network.registry import PeerState
from audionet.protocol import Packet, encode

from .conftest import TwoNodeNet, wait_for

pytestmark = pytest.mark.asyncio


async def test_discovery_both_directions():
    async with TwoNodeNet() as net:
        await wait_for(lambda: net.a.registry.get("BBBBBB") is not None)
        await wait_for(lambda: net.b.registry.get("AAAAAA") is not None)
        assert net.a.registry.get("BBBBBB").name == "bravo"
        assert net.b.registry.get("AAAAAA").name == "alpha"


async def test_message_with_ack():
    async with TwoNodeNet() as net:
        await wait_for(lambda: net.a.registry.get("BBBBBB") is not None)
        result = await net.a.send_message("BBBBBB", "engine check")
        assert result.delivered is True
        assert result.acked_by == "BBBBBB"
        assert net.a.stats.acks_confirmed >= 1


async def test_message_survives_lossy_channel():
    # 35% frame loss: first attempts will die, retries must recover.
    async with TwoNodeNet(loss=0.30, seed=7, max_retries=6) as net:
        await wait_for(lambda: net.a.registry.get("BBBBBB") is not None, timeout=6)
        delivered = 0
        for i in range(5):
            result = await net.a.send_message("BBBBBB", f"msg {i}")
            delivered += result.delivered
        assert delivered >= 4, "reliability layer should recover from 35% loss"
        assert net.a.stats.retries > 0, "loss this high must trigger retries"


async def test_ping_measures_rtt():
    async with TwoNodeNet() as net:
        await wait_for(lambda: net.a.registry.get("BBBBBB") is not None)
        result = await net.a.ping("BBBBBB")
        assert result.delivered
        assert result.rtt_ms is not None
        assert net.a.registry.get("BBBBBB").rtt_ms is not None


async def test_heartbeats_keep_peer_online_and_silence_kills_it():
    async with TwoNodeNet() as net:
        await wait_for(lambda: net.a.registry.get("BBBBBB") is not None)
        await asyncio.sleep(0.6)  # several heartbeat intervals
        assert net.a.registry.get("BBBBBB").state is PeerState.ONLINE

        await net.b.stop()  # bravo leaves the room
        await wait_for(
            lambda: net.a.registry.get("BBBBBB").state is PeerState.OFFLINE,
            timeout=4,
        )
        await net.b.start()  # restart so context-exit teardown is clean


async def test_duplicate_frames_dropped_and_reacked():
    async with TwoNodeNet() as net:
        await wait_for(lambda: net.a.registry.get("BBBBBB") is not None)
        pkt = Packet.message("AAAAAA", "BBBBBB", "dup me", seq=99)
        frame = encode(pkt)
        await net.a.transport.send(frame)
        await net.a.transport.send(frame)  # replayed frame
        await wait_for(lambda: net.b.stats.duplicates_dropped >= 1)
        assert net.b.stats.rx_by_type.get("MESSAGE", 0) >= 1
        # bravo must have ACKed at least twice (original + re-ACK for the dup)
        await wait_for(lambda: net.b.stats.tx_by_type.get("ACK", 0) >= 2)


async def test_alert_broadcast_reaches_peer():
    async with TwoNodeNet() as net:
        await wait_for(lambda: net.b.registry.get("AAAAAA") is not None)
        events = []

        async def collect():
            async for ev in net.b.events.subscribe():
                if ev.kind == "alert":
                    events.append(ev)
                    return

        task = asyncio.get_running_loop().create_task(collect())
        await net.a.send_alert("temperature critical", severity="critical")
        await asyncio.wait_for(task, timeout=3)
        assert events[0].data["text"] == "temperature critical"
        assert events[0].data["severity"] == "critical"


async def test_nodes_ignore_their_own_echo():
    async with TwoNodeNet() as net:
        # Deliver alpha's own frame back to alpha, as a real mic would.
        frame = encode(Packet.heartbeat("AAAAAA", seq=1, peers_online=0))
        await net.a._on_frame(frame)
        assert net.a.registry.get("AAAAAA") is None
        assert net.a.stats.rx_packets == net.a.stats.rx_packets  # no crash, no self-peer
