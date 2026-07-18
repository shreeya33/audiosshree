"""Tiny async pub/sub bus.

The node publishes structured events (packet_rx, packet_tx, peer_online, ...);
the WebSocket layer and packet log subscribe.  Slow subscribers never block
the network: queues are bounded and drop-oldest.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any, AsyncIterator


@dataclass
class Event:
    kind: str
    data: dict[str, Any]
    ts: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return {"kind": self.kind, "ts": self.ts, "data": self.data}


class EventBus:
    def __init__(self, queue_size: int = 256):
        self._subscribers: set[asyncio.Queue[Event]] = set()
        self._queue_size = queue_size

    def publish(self, kind: str, **data: Any) -> Event:
        event = Event(kind=kind, data=data)
        for q in list(self._subscribers):
            if q.full():
                try:
                    q.get_nowait()  # drop oldest, never block the network
                except asyncio.QueueEmpty:
                    pass
            q.put_nowait(event)
        return event

    async def subscribe(self) -> AsyncIterator[Event]:
        q: asyncio.Queue[Event] = asyncio.Queue(maxsize=self._queue_size)
        self._subscribers.add(q)
        try:
            while True:
                yield await q.get()
        finally:
            self._subscribers.discard(q)
