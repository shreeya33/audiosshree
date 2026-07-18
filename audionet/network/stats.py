"""Live network telemetry.

Counters plus a rolling one-minute window for throughput.  These numbers feed
the dashboard today and are the observation space for future AI features
(adaptive channel selection, congestion-aware scheduling) tomorrow.
"""

from __future__ import annotations

import time
from collections import Counter, deque
from dataclasses import dataclass, field


@dataclass
class NetworkStats:
    started_at: float = field(default_factory=time.time)
    tx_packets: int = 0
    rx_packets: int = 0
    tx_bytes: int = 0
    rx_bytes: int = 0
    tx_by_type: Counter = field(default_factory=Counter)
    rx_by_type: Counter = field(default_factory=Counter)
    retries: int = 0
    delivery_failures: int = 0
    acks_confirmed: int = 0
    duplicates_dropped: int = 0
    decode_errors: int = 0
    _rx_window: deque = field(default_factory=lambda: deque(maxlen=2048))
    _tx_window: deque = field(default_factory=lambda: deque(maxlen=2048))

    def on_tx(self, ptype: str, size: int) -> None:
        self.tx_packets += 1
        self.tx_bytes += size
        self.tx_by_type[ptype] += 1
        self._tx_window.append(time.monotonic())

    def on_rx(self, ptype: str, size: int) -> None:
        self.rx_packets += 1
        self.rx_bytes += size
        self.rx_by_type[ptype] += 1
        self._rx_window.append(time.monotonic())

    def _rate(self, window: deque, span_s: float = 60.0) -> float:
        cutoff = time.monotonic() - span_s
        return sum(1 for t in window if t >= cutoff) / span_s

    def delivery_ratio(self) -> float | None:
        attempted = self.acks_confirmed + self.delivery_failures
        return None if attempted == 0 else self.acks_confirmed / attempted

    def to_dict(self) -> dict:
        return {
            "uptime_s": round(time.time() - self.started_at, 1),
            "tx_packets": self.tx_packets,
            "rx_packets": self.rx_packets,
            "tx_bytes": self.tx_bytes,
            "rx_bytes": self.rx_bytes,
            "tx_by_type": dict(self.tx_by_type),
            "rx_by_type": dict(self.rx_by_type),
            "retries": self.retries,
            "acks_confirmed": self.acks_confirmed,
            "delivery_failures": self.delivery_failures,
            "delivery_ratio": self.delivery_ratio(),
            "duplicates_dropped": self.duplicates_dropped,
            "decode_errors": self.decode_errors,
            "tx_rate_pps": round(self._rate(self._tx_window), 3),
            "rx_rate_pps": round(self._rate(self._rx_window), 3),
        }
