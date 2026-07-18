"""AudioNet packet protocol — the layer-3 vocabulary of the network.

Packets are plain Pydantic models; the wire representation (compact JSON that
fits an ultrasonic frame) is produced by :mod:`audionet.protocol.codec` and is
deliberately kept out of the models so the wire format can evolve
independently.
"""

from __future__ import annotations

import secrets
import string
import time
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field

BROADCAST = "*"
_ID_ALPHABET = string.ascii_lowercase + string.digits


def new_packet_id(length: int = 8) -> str:
    return "".join(secrets.choice(_ID_ALPHABET) for _ in range(length))


class PacketType(str, Enum):
    HELLO = "HELLO"          # discovery announce / directed introduction
    HEARTBEAT = "HEARTBEAT"  # liveness beacon
    MESSAGE = "MESSAGE"      # application payload (ack-required by default)
    ACK = "ACK"              # acknowledgement, `ref` = acked packet id
    PING = "PING"            # RTT probe
    PONG = "PONG"            # RTT reply, `ref` = ping id
    ALERT = "ALERT"          # high-priority broadcast notification


class Packet(BaseModel):
    """A single AudioNet protocol data unit."""

    version: int = 1
    type: PacketType
    id: str = Field(default_factory=new_packet_id)
    src: str
    dst: str = BROADCAST
    seq: int = 0
    ack_required: bool = False
    ref: str | None = None                 # id this packet acknowledges/answers
    payload: dict[str, Any] | None = None
    # Local-only metadata (never serialised to the wire):
    received_at: float | None = Field(default=None, exclude=True)

    def is_broadcast(self) -> bool:
        return self.dst == BROADCAST

    def addressed_to(self, node_id: str) -> bool:
        return self.dst == BROADCAST or self.dst == node_id

    @staticmethod
    def hello(src: str, name: str, dst: str = BROADCAST, seq: int = 0) -> "Packet":
        return Packet(type=PacketType.HELLO, src=src, dst=dst, seq=seq,
                      payload={"name": name})

    @staticmethod
    def heartbeat(src: str, seq: int, peers_online: int) -> "Packet":
        return Packet(type=PacketType.HEARTBEAT, src=src, seq=seq,
                      payload={"n": peers_online})

    @staticmethod
    def message(src: str, dst: str, text: str, seq: int,
                ack_required: bool = True) -> "Packet":
        return Packet(type=PacketType.MESSAGE, src=src, dst=dst, seq=seq,
                      ack_required=ack_required, payload={"text": text})

    @staticmethod
    def ack(src: str, dst: str, ref: str) -> "Packet":
        return Packet(type=PacketType.ACK, src=src, dst=dst, ref=ref)

    @staticmethod
    def ping(src: str, dst: str, seq: int) -> "Packet":
        return Packet(type=PacketType.PING, src=src, dst=dst, seq=seq,
                      payload={"t": round(time.time(), 3)})

    @staticmethod
    def pong(src: str, dst: str, ref: str, echo: dict[str, Any] | None) -> "Packet":
        return Packet(type=PacketType.PONG, src=src, dst=dst, ref=ref, payload=echo)

    @staticmethod
    def alert(src: str, text: str, severity: str = "info", seq: int = 0) -> "Packet":
        return Packet(type=PacketType.ALERT, src=src, seq=seq,
                      payload={"text": text, "sev": severity})
