"""In-process mock transport.

A :class:`MockBus` is a shared 'room': every frame sent by one transport is
heard by every *other* transport, mimicking an acoustic broadcast medium.
It supports configurable frame loss and latency so reliability logic
(ACK/retry/dedup) can be tested deterministically without sound cards.
"""

from __future__ import annotations

import asyncio
import random

from .base import AcousticTransport, TransportInfo


class MockBus:
    def __init__(self, loss: float = 0.0, latency_s: float = 0.0, seed: int | None = None):
        self.loss = loss
        self.latency_s = latency_s
        self._rng = random.Random(seed)
        self._members: list[MockTransport] = []
        self.frames_sent = 0
        self.frames_dropped = 0

    def attach(self, transport: "MockTransport") -> None:
        self._members.append(transport)

    async def broadcast(self, sender: "MockTransport", frame: bytes) -> None:
        self.frames_sent += 1
        for member in self._members:
            if member is sender or not member.running:
                continue
            if self._rng.random() < self.loss:
                self.frames_dropped += 1
                continue
            if self.latency_s:
                asyncio.get_running_loop().call_later(
                    self.latency_s, lambda m=member, f=frame: asyncio.ensure_future(m._deliver(f))
                )
            else:
                await member._deliver(frame)


class MockTransport(AcousticTransport):
    def __init__(self, bus: MockBus, max_frame_bytes: int = 140, tx_time_s: float = 0.0):
        super().__init__()
        self._bus = bus
        self._max = max_frame_bytes
        self._tx_time_s = tx_time_s  # simulate airtime of an ultrasonic frame
        self.running = False
        bus.attach(self)

    async def start(self) -> None:
        self.running = True

    async def stop(self) -> None:
        self.running = False

    async def send(self, frame: bytes) -> None:
        if not self.running:
            raise RuntimeError("mock transport not started")
        if self._tx_time_s:
            await asyncio.sleep(self._tx_time_s)
        await self._bus.broadcast(self, frame)

    def info(self) -> TransportInfo:
        return TransportInfo(name="mock", max_frame_bytes=self._max)
