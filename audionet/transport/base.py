"""Physical-layer abstraction.

An :class:`AcousticTransport` moves opaque byte frames between machines and
knows *nothing* about AudioNet packets.  ggwave is one implementation; a UDP
simulator and an in-process mock are others.  Swapping the acoustic codec in
the future means writing one new subclass — the networking stack above never
changes.
"""

from __future__ import annotations

import abc
import asyncio
from dataclasses import dataclass, field
from typing import Awaitable, Callable

FrameHandler = Callable[[bytes], Awaitable[None]]


@dataclass
class TransportInfo:
    name: str
    max_frame_bytes: int
    duplex: str = "half"          # acoustic links are half-duplex
    details: dict = field(default_factory=dict)


class TransportError(RuntimeError):
    pass


class AcousticTransport(abc.ABC):
    """Contract every physical transport must fulfil."""

    def __init__(self) -> None:
        self._handler: FrameHandler | None = None

    def on_frame(self, handler: FrameHandler) -> None:
        """Register the single upstream consumer of received frames."""
        self._handler = handler

    async def _deliver(self, frame: bytes) -> None:
        if self._handler is not None:
            await self._handler(frame)

    @abc.abstractmethod
    async def start(self) -> None: ...

    @abc.abstractmethod
    async def stop(self) -> None: ...

    @abc.abstractmethod
    async def send(self, frame: bytes) -> None:
        """Transmit one frame.  Must return only after the medium is free
        again (i.e. audio playback finished) so the MAC layer can serialise
        transmissions on the shared channel."""

    @abc.abstractmethod
    def info(self) -> TransportInfo: ...


class TxBusyGuard:
    """Half-duplex helper: suppress RX while we are transmitting so a node
    does not decode (and act on) its own audio."""

    def __init__(self) -> None:
        self._transmitting = asyncio.Event()

    def tx_started(self) -> None:
        self._transmitting.set()

    def tx_finished(self) -> None:
        self._transmitting.clear()

    @property
    def transmitting(self) -> bool:
        return self._transmitting.is_set()
