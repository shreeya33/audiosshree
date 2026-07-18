"""API layer tests: FastAPI routes driven against a live two-node mock network."""

import asyncio
import json

import pytest
from httpx import ASGITransport, AsyncClient

from audionet.api import create_app
from audionet.network.node import AudioNetNode
from audionet.transport.mock_transport import MockBus, MockTransport

from .conftest import fast_settings, wait_for

pytestmark = pytest.mark.asyncio


async def make_pair():
    bus = MockBus()
    a = AudioNetNode(fast_settings("AAAAAA", "alpha"), MockTransport(bus))
    b = AudioNetNode(fast_settings("BBBBBB", "bravo"), MockTransport(bus))
    await asyncio.gather(a.start(), b.start())
    return a, b


async def test_rest_control_plane():
    a, b = await make_pair()
    try:
        app = create_app(a.settings, node=a)
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://t") as client:
            async with app.router.lifespan_context(app):
                await wait_for(lambda: a.registry.get("BBBBBB") is not None)

                r = await client.get("/api/status")
                assert r.status_code == 200
                body = r.json()
                assert body["node_id"] == "AAAAAA"
                assert any(p["node_id"] == "BBBBBB" for p in body["peers"])

                r = await client.post("/api/message",
                                      json={"dst": "BBBBBB", "text": "hello over air"})
                assert r.status_code == 200
                assert r.json()["delivered"] is True

                r = await client.post("/api/ping", json={"dst": "BBBBBB"})
                assert r.json()["delivered"] is True
                assert r.json()["rtt_ms"] is not None

                r = await client.post("/api/alert",
                                      json={"text": "drill", "severity": "warning"})
                assert r.status_code == 200

                r = await client.get("/api/packets?limit=50")
                types = {e["type"] for e in r.json()}
                assert {"HELLO", "MESSAGE", "ACK"} <= types

                r = await client.get("/api/stats")
                assert r.json()["tx_packets"] > 0

                r = await client.post("/api/message",
                                      json={"dst": "BBBBBB", "text": "x" * 300})
                assert r.status_code == 422  # frame budget enforced end-to-end
    finally:
        await asyncio.gather(a.stop(), b.stop())


async def test_event_bus_snapshot_shape():
    a, b = await make_pair()
    try:
        snap = a.snapshot()
        assert set(snap) >= {"node_id", "name", "peers", "stats", "transport", "in_flight"}
        json.dumps(snap)  # must be JSON-serialisable for the WebSocket
    finally:
        await asyncio.gather(a.stop(), b.stop())
