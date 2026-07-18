"""Duplicate suppression.

Acoustic links retransmit (our own ACK/retry logic guarantees it), and echoes
can re-deliver a frame.  Every received packet id enters a TTL- and
capacity-bounded cache; repeats are dropped before they reach the protocol
handlers, while ACKs for repeats are still re-sent by the node so the sender
can settle.
"""

from __future__ import annotations

import time
from collections import OrderedDict


class DedupCache:
    def __init__(self, window_s: float = 120.0, capacity: int = 512):
        self._window_s = window_s
        self._capacity = capacity
        self._seen: OrderedDict[str, float] = OrderedDict()
        self.duplicates_dropped = 0

    def seen_before(self, packet_id: str, now: float | None = None) -> bool:
        """Record `packet_id`; return True when it is a duplicate."""
        now = now if now is not None else time.monotonic()
        self._evict(now)
        if packet_id in self._seen:
            self._seen.move_to_end(packet_id)
            self._seen[packet_id] = now
            self.duplicates_dropped += 1
            return True
        self._seen[packet_id] = now
        if len(self._seen) > self._capacity:
            self._seen.popitem(last=False)
        return False

    def _evict(self, now: float) -> None:
        cutoff = now - self._window_s
        while self._seen:
            pid, ts = next(iter(self._seen.items()))
            if ts >= cutoff:
                break
            self._seen.popitem(last=False)

    def __len__(self) -> int:
        return len(self._seen)
