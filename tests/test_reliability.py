import asyncio

import pytest

from audionet.network.reliability import ReliabilityManager
from audionet.protocol import Packet

pytestmark = pytest.mark.asyncio


def make_manager(sent, **kw):
    async def send(pkt):
        sent.append(pkt)
    defaults = dict(ack_timeout_s=0.05, max_retries=2, backoff=1.0)
    defaults.update(kw)
    return ReliabilityManager(send, **defaults)


async def test_ack_resolves_delivery():
    sent = []
    mgr = make_manager(sent)
    pkt = Packet.message("AAAAAA", "BBBBBB", "hi", seq=1)

    async def ack_soon():
        await asyncio.sleep(0.01)
        assert mgr.handle_ack(pkt.id, "BBBBBB") is True

    asyncio.get_running_loop().create_task(ack_soon())
    result = await mgr.send_reliable(pkt)
    assert result.delivered is True
    assert result.attempts == 1
    assert result.acked_by == "BBBBBB"
    assert result.rtt_ms is not None and result.rtt_ms < 1000
    assert len(sent) == 1
    assert mgr.in_flight == 0


async def test_retries_then_failure():
    sent = []
    failures = []
    mgr = make_manager(sent, on_failure=lambda p: failures.append(p.id))
    pkt = Packet.message("AAAAAA", "BBBBBB", "hi", seq=1)
    result = await mgr.send_reliable(pkt)
    assert result.delivered is False
    assert result.attempts == 3          # 1 original + 2 retries
    assert len(sent) == 3
    assert all(p.id == pkt.id for p in sent), "retries must reuse the packet id"
    assert failures == [pkt.id]


async def test_ack_after_retry_counts_attempts():
    sent = []
    mgr = make_manager(sent, ack_timeout_s=0.03, max_retries=3)
    pkt = Packet.ping("AAAAAA", "BBBBBB", seq=1)

    async def ack_after_second_send():
        while len(sent) < 2:
            await asyncio.sleep(0.005)
        mgr.handle_ack(pkt.id, "BBBBBB")

    asyncio.get_running_loop().create_task(ack_after_second_send())
    result = await mgr.send_reliable(pkt)
    assert result.delivered is True
    assert result.attempts == 2


async def test_unknown_ack_ignored():
    mgr = make_manager([])
    assert mgr.handle_ack("nope", "BBBBBB") is False
