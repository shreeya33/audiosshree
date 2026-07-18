"""UDP loopback-broadcast transport (development mode).

Simulates the acoustic broadcast channel with UDP on localhost so two backend
processes on one machine can exercise the full stack — discovery, heartbeats,
ACKs — before moving to real speakers and microphones.  Optional simulated
frame loss lets you rehearse a noisy room.
"""

from __future__ import annotations

import asyncio
import random
import socket

from ..logging_setup import get_logger
from .base import AcousticTransport, TransportError, TransportInfo

log = get_logger("transport.udp")


class _Protocol(asyncio.DatagramProtocol):
    def __init__(self, owner: "UdpTransport"):
        self._owner = owner

    def datagram_received(self, data: bytes, addr) -> None:
        self._owner._on_datagram(data)


class UdpTransport(AcousticTransport):
    def __init__(self, port: int = 52_000, loss: float = 0.0,
                 max_frame_bytes: int = 140, tx_time_s: float = 0.15):
        super().__init__()
        self._port = port
        self._loss = loss
        self._max = max_frame_bytes
        self._tx_time_s = tx_time_s
        self._transport: asyncio.DatagramTransport | None = None
        self._rng = random.Random()
        self._loop: asyncio.AbstractEventLoop | None = None

    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        except (AttributeError, OSError):
            pass
        sock.bind(("", self._port))
        self._transport, _ = await self._loop.create_datagram_endpoint(
            lambda: _Protocol(self), sock=sock
        )
        log.info("udp transport up on broadcast port %d (loss=%.0f%%)",
                 self._port, self._loss * 100)

    async def stop(self) -> None:
        if self._transport:
            self._transport.close()
            self._transport = None

    def _on_datagram(self, data: bytes) -> None:
        if self._rng.random() < self._loss:
            return
        if self._loop:
            self._loop.create_task(self._deliver(data))

    async def send(self, frame: bytes) -> None:
        if self._transport is None:
            raise TransportError("transport not started")
        if len(frame) > self._max:
            raise TransportError(f"frame of {len(frame)} bytes exceeds limit {self._max}")
        # Simulate the airtime of an ultrasonic frame so MAC timing is realistic.
        await asyncio.sleep(self._tx_time_s)
        self._transport.sendto(frame, ("255.255.255.255", self._port))
        self._transport.sendto(frame, ("127.0.0.1", self._port))

    def info(self) -> TransportInfo:
        return TransportInfo(name="udp-sim", max_frame_bytes=self._max,
                             details={"port": self._port, "loss": self._loss})
