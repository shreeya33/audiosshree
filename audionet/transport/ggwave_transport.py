"""ggwave transport adapter.

This is the *only* module in AudioNet that imports ``ggwave`` and
``sounddevice``.  Its whole job: bytes -> ultrasonic audio out of the speaker,
microphone audio -> bytes.  All protocol intelligence lives upstream.

Imports are lazy so the rest of the stack (tests, UDP dev mode, CI) works on
machines without audio hardware.
"""

from __future__ import annotations

import asyncio
from typing import Any

from ..logging_setup import get_logger
from .base import AcousticTransport, TransportError, TransportInfo, TxBusyGuard

log = get_logger("transport.ggwave")

_CHUNK_FRAMES = 1024  # mic frames per decode step (~21 ms @ 48 kHz)


class GgwaveTransport(AcousticTransport):
    def __init__(
        self,
        protocol_id: int = 5,
        volume: int = 35,
        sample_rate: int = 48_000,
        input_device: int | None = None,
        output_device: int | None = None,
        max_frame_bytes: int = 140,
    ) -> None:
        super().__init__()
        self._protocol_id = protocol_id
        self._volume = volume
        self._rate = sample_rate
        self._input_device = input_device
        self._output_device = output_device
        self._max_frame_bytes = max_frame_bytes
        self._guard = TxBusyGuard()
        self._instance: Any = None
        self._ggwave: Any = None
        self._sd: Any = None
        self._np: Any = None
        self._stream: Any = None
        self._rx_task: asyncio.Task | None = None
        self._rx_queue: asyncio.Queue[bytes] = asyncio.Queue(maxsize=256)
        self._running = False

    # ---- lifecycle -------------------------------------------------------

    async def start(self) -> None:
        try:
            import ggwave  # type: ignore
            import numpy as np  # type: ignore
            import sounddevice as sd  # type: ignore
        except Exception as e:  # pragma: no cover - hardware dependent
            raise TransportError(
                "ggwave transport needs the 'ggwave', 'sounddevice' and 'numpy' "
                f"packages plus PortAudio (brew install portaudio). Import failed: {e}"
            ) from e

        self._ggwave, self._sd, self._np = ggwave, sd, np
        params = ggwave.getDefaultParameters()
        self._instance = ggwave.init(params)
        self._running = True

        loop = asyncio.get_running_loop()

        def _mic_callback(indata, frames, time_info, status) -> None:  # pragma: no cover
            if status:
                log.debug("mic status: %s", status)
            if self._guard.transmitting:      # half-duplex: ignore our own audio
                return
            data = bytes(indata)              # float32 mono PCM
            try:
                loop.call_soon_threadsafe(self._rx_queue.put_nowait, data)
            except asyncio.QueueFull:
                pass

        self._stream = sd.RawInputStream(
            samplerate=self._rate,
            blocksize=_CHUNK_FRAMES,
            device=self._input_device,
            channels=1,
            dtype="float32",
            callback=_mic_callback,
        )
        self._stream.start()
        self._rx_task = asyncio.create_task(self._rx_loop(), name="ggwave-rx")
        log.info("ggwave transport up (protocol=%s, rate=%s Hz)", self._protocol_id, self._rate)

    async def stop(self) -> None:
        self._running = False
        if self._rx_task:
            self._rx_task.cancel()
            try:
                await self._rx_task
            except asyncio.CancelledError:
                pass
        if self._stream is not None:  # pragma: no cover
            self._stream.stop()
            self._stream.close()
        if self._instance is not None and self._ggwave is not None:
            self._ggwave.free(self._instance)
            self._instance = None
        log.info("ggwave transport stopped")

    # ---- RX --------------------------------------------------------------

    async def _rx_loop(self) -> None:
        while self._running:
            chunk = await self._rx_queue.get()
            try:
                decoded = self._ggwave.decode(self._instance, chunk)
            except Exception as e:  # decoder is stateful; never let it kill the loop
                log.debug("decode step failed: %s", e)
                continue
            if decoded:
                log.debug("frame decoded (%d bytes)", len(decoded))
                await self._deliver(decoded)

    # ---- TX --------------------------------------------------------------

    async def send(self, frame: bytes) -> None:
        if not self._running:
            raise TransportError("transport not started")
        if len(frame) > self._max_frame_bytes:
            raise TransportError(f"frame of {len(frame)} bytes exceeds ggwave limit")
        waveform = self._ggwave.encode(
            frame.decode("utf-8"), protocolId=self._protocol_id, volume=self._volume
        )
        audio = self._np.frombuffer(waveform, dtype=self._np.float32)
        self._guard.tx_started()
        try:
            # sd.play + wait in a worker thread keeps the event loop responsive.
            await asyncio.to_thread(self._blocking_play, audio)
        finally:
            self._guard.tx_finished()

    def _blocking_play(self, audio) -> None:  # pragma: no cover - hardware
        self._sd.play(audio, samplerate=self._rate, device=self._output_device, blocking=True)

    def info(self) -> TransportInfo:
        return TransportInfo(
            name="ggwave",
            max_frame_bytes=self._max_frame_bytes,
            details={"protocol_id": self._protocol_id, "sample_rate": self._rate},
        )
