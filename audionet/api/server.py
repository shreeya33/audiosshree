"""HTTP control plane and WebSocket telemetry stream.

The API never talks to the transport directly — it drives the node's public
methods, which is the same interface any future embedding (CLI, MQTT bridge,
agent) would use.
"""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from .. import __version__
from ..config import Settings
from ..logging_setup import get_logger
from ..network.node import AudioNetNode
from ..transport import build_transport
from .schemas import (AlertRequest, DeliveryResponse, NodeStatus, PingRequest,
                      SendMessageRequest, SentResponse)

log = get_logger("api")


def create_app(settings: Settings, node: AudioNetNode | None = None) -> FastAPI:
    """Build the app.  Pass a prebuilt `node` for tests (mock transport)."""

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        owned = node is None
        the_node = node or AudioNetNode(settings, build_transport(settings))
        app.state.node = the_node
        if owned:
            await the_node.start()
        try:
            yield
        finally:
            if owned:
                await the_node.stop()

    app = FastAPI(title="AudioNet", version=__version__,
                  description="Ultrasonic networking layer control plane",
                  lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"],
                       allow_headers=["*"])

    def _node() -> AudioNetNode:
        return app.state.node

    # ---- status & telemetry ------------------------------------------- #

    @app.get("/api/status", response_model=NodeStatus)
    async def status() -> NodeStatus:
        return NodeStatus(**_node().snapshot())

    @app.get("/api/peers")
    async def peers() -> list[dict]:
        return [p.to_dict() for p in _node().registry.all()]

    @app.get("/api/stats")
    async def stats() -> dict:
        return _node().stats.to_dict()

    @app.get("/api/packets")
    async def packets(limit: int = 100, after: int | None = None) -> list[dict]:
        return [r.to_dict() for r in _node().packet_log.tail(limit=limit, after_id=after)]

    # ---- actions -------------------------------------------------------- #

    @app.post("/api/message", response_model=DeliveryResponse)
    async def send_message(req: SendMessageRequest) -> DeliveryResponse:
        try:
            result = await _node().send_message(req.dst.upper(), req.text,
                                                ack_required=req.ack_required)
        except Exception as e:
            raise HTTPException(status_code=422, detail=str(e)) from e
        return DeliveryResponse(**result.__dict__)

    @app.post("/api/ping", response_model=DeliveryResponse)
    async def ping(req: PingRequest) -> DeliveryResponse:
        result = await _node().ping(req.dst.upper())
        return DeliveryResponse(**result.__dict__)

    @app.post("/api/alert", response_model=SentResponse)
    async def alert(req: AlertRequest) -> SentResponse:
        pkt = await _node().send_alert(req.text, severity=req.severity)
        return SentResponse(packet_id=pkt.id)

    @app.post("/api/discover", response_model=SentResponse)
    async def discover() -> SentResponse:
        pkt = await _node().discover_now()
        return SentResponse(packet_id=pkt.id)

    # ---- live event stream ---------------------------------------------- #

    @app.websocket("/ws")
    async def ws_events(ws: WebSocket) -> None:
        await ws.accept()
        await ws.send_text(json.dumps({"kind": "snapshot", "ts": None,
                                       "data": _node().snapshot()}))

        async def _pump() -> None:
            async for event in _node().events.subscribe():
                await ws.send_text(json.dumps(event.to_dict(), default=str))

        pump = asyncio.create_task(_pump())
        try:
            while True:  # drain client messages / detect disconnect
                await ws.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            pump.cancel()
            with suppress(asyncio.CancelledError):
                await pump

    return app
