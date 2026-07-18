"""Wire codec: Packet <-> compact JSON bytes.

Ultrasonic frames are tiny (ggwave caps a frame at 140 bytes) so the wire
format uses single-character keys and short type codes.  The codec is the only
place that knows about this representation.

Wire schema (v1)::

    v  int   protocol version
    t  str   3-letter type code
    i  str   packet id
    s  str   source node id
    d  str   destination node id or "*"
    q  int   sequence number            (omitted when 0)
    k  1     ack-required flag          (omitted when false)
    r  str   referenced packet id       (omitted when null)
    p  obj   payload                    (omitted when null)
"""

from __future__ import annotations

import json
from typing import Any

from .packets import Packet, PacketType

_TYPE_TO_CODE: dict[PacketType, str] = {
    PacketType.HELLO: "HLO",
    PacketType.HEARTBEAT: "HBT",
    PacketType.MESSAGE: "MSG",
    PacketType.ACK: "ACK",
    PacketType.PING: "PIN",
    PacketType.PONG: "PON",
    PacketType.ALERT: "ALR",
}
_CODE_TO_TYPE = {v: k for k, v in _TYPE_TO_CODE.items()}


class CodecError(ValueError):
    """Raised when a frame cannot be encoded or decoded."""


class FrameTooLarge(CodecError):
    def __init__(self, size: int, limit: int):
        super().__init__(f"encoded frame is {size} bytes, transport limit is {limit}")
        self.size, self.limit = size, limit


def encode(packet: Packet, max_bytes: int | None = None) -> bytes:
    doc: dict[str, Any] = {
        "v": packet.version,
        "t": _TYPE_TO_CODE[packet.type],
        "i": packet.id,
        "s": packet.src,
        "d": packet.dst,
    }
    if packet.seq:
        doc["q"] = packet.seq
    if packet.ack_required:
        doc["k"] = 1
    if packet.ref:
        doc["r"] = packet.ref
    if packet.payload is not None:
        doc["p"] = packet.payload
    raw = json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if max_bytes is not None and len(raw) > max_bytes:
        raise FrameTooLarge(len(raw), max_bytes)
    return raw


def decode(raw: bytes | str) -> Packet:
    try:
        doc = json.loads(raw)
    except (ValueError, UnicodeDecodeError) as e:
        raise CodecError(f"frame is not valid JSON: {e}") from e
    if not isinstance(doc, dict):
        raise CodecError("frame is not a JSON object")
    try:
        ptype = _CODE_TO_TYPE[doc["t"]]
        return Packet(
            version=int(doc.get("v", 1)),
            type=ptype,
            id=str(doc["i"]),
            src=str(doc["s"]),
            dst=str(doc.get("d", "*")),
            seq=int(doc.get("q", 0)),
            ack_required=bool(doc.get("k", 0)),
            ref=doc.get("r"),
            payload=doc.get("p"),
        )
    except KeyError as e:
        raise CodecError(f"frame missing required field {e}") from e


def max_text_length(packet_overhead_probe: Packet, limit: int) -> int:
    """How many payload text bytes fit given a packet's fixed overhead."""
    probe = packet_overhead_probe.model_copy(update={"payload": {"text": ""}})
    return max(0, limit - len(encode(probe)))
