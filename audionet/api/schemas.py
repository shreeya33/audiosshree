"""API request/response schemas (separate from wire-protocol models)."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class SendMessageRequest(BaseModel):
    dst: str = Field(min_length=1, max_length=16, description="Peer node id or '*'")
    text: str = Field(min_length=1, max_length=48,
                      description="48 chars keeps an ASCII MESSAGE inside one 140-byte frame")
    ack_required: bool = True


class PingRequest(BaseModel):
    dst: str = Field(min_length=1, max_length=16)


class AlertRequest(BaseModel):
    text: str = Field(min_length=1, max_length=80)
    severity: str = Field(default="info", pattern="^(info|warning|critical)$")


class DeliveryResponse(BaseModel):
    packet_id: str
    delivered: bool
    attempts: int
    rtt_ms: float | None = None
    acked_by: str | None = None


class SentResponse(BaseModel):
    packet_id: str
    queued: bool = True


class NodeStatus(BaseModel):
    node_id: str
    name: str
    running: bool
    transport: dict[str, Any]
    peers: list[dict[str, Any]]
    stats: dict[str, Any]
    in_flight: int
