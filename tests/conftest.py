import asyncio

import pytest

from audionet.config import Settings
from audionet.network.node import AudioNetNode
from audionet.transport.mock_transport import MockBus, MockTransport


def fast_settings(node_id: str, name: str = "", **overrides) -> Settings:
    """Settings tuned so tests run in milliseconds, not heartbeat-minutes."""
    base = dict(
        node_id=node_id,
        node_name=name or node_id.lower(),
        transport="mock",
        tx_gap_ms=1,
        tx_jitter_ms=2,
        hello_interval_s=60.0,
        heartbeat_interval_s=0.15,
        peer_stale_after_s=0.4,
        peer_offline_after_s=0.8,
        ack_timeout_s=0.25,
        max_retries=3,
        retry_backoff=1.3,
    )
    base.update(overrides)
    return Settings(**base)


class TwoNodeNet:
    """Two AudioNet nodes sharing one mock acoustic room."""

    def __init__(self, loss: float = 0.0, seed: int | None = 42, **overrides):
        self.bus = MockBus(loss=loss, seed=seed)
        self.a = AudioNetNode(fast_settings("AAAAAA", "alpha", **overrides),
                              MockTransport(self.bus))
        self.b = AudioNetNode(fast_settings("BBBBBB", "bravo", **overrides),
                              MockTransport(self.bus))

    async def __aenter__(self):
        await asyncio.gather(self.a.start(), self.b.start())
        return self

    async def __aexit__(self, *exc):
        await asyncio.gather(self.a.stop(), self.b.stop())


async def wait_for(predicate, timeout=3.0, interval=0.02):
    async def _poll():
        while not predicate():
            await asyncio.sleep(interval)
    await asyncio.wait_for(_poll(), timeout=timeout)


@pytest.fixture
def anyio_backend():
    return "asyncio"
