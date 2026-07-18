"""Bounded packet log for the dashboard and offline diagnostics."""

from __future__ import annotations

import itertools
import time
from collections import deque
from dataclasses import dataclass, field

from ..protocol import Packet

_counter = itertools.count(1)


@dataclass
class PacketRecord:
    direction: str                   # "tx" | "rx" | "drop"
    packet: Packet
    size: int
    note: str = ""
    ts: float = field(default_factory=time.time)
    entry_id: int = field(default_factory=lambda: next(_counter))

    def to_dict(self) -> dict:
        p = self.packet
        return {
            "entry_id": self.entry_id,
            "ts": self.ts,
            "direction": self.direction,
            "type": p.type.value,
            "id": p.id,
            "src": p.src,
            "dst": p.dst,
            "seq": p.seq,
            "ref": p.ref,
            "ack_required": p.ack_required,
            "payload": p.payload,
            "size": self.size,
            "note": self.note,
        }


class PacketLog:
    def __init__(self, capacity: int = 500):
        self._entries: deque[PacketRecord] = deque(maxlen=capacity)

    def add(self, direction: str, packet: Packet, size: int, note: str = "") -> PacketRecord:
        record = PacketRecord(direction=direction, packet=packet, size=size, note=note)
        self._entries.append(record)
        return record

    def tail(self, limit: int = 100, after_id: int | None = None) -> list[PacketRecord]:
        entries = list(self._entries)
        if after_id is not None:
            entries = [e for e in entries if e.entry_id > after_id]
        return entries[-limit:]
