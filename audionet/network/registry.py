"""Peer registry — who is in the room, and are they alive.

State machine per peer, driven by any received packet (all packets count as
proof of life) and by a periodic sweep::

    ONLINE  --no packet for stale_after-->  STALE
    STALE   --no packet for offline_after-> OFFLINE
    any     --packet received------------->  ONLINE
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable


class PeerState(str, Enum):
    ONLINE = "ONLINE"
    STALE = "STALE"
    OFFLINE = "OFFLINE"


@dataclass
class Peer:
    node_id: str
    name: str = ""
    state: PeerState = PeerState.ONLINE
    first_seen: float = field(default_factory=time.time)
    last_seen: float = field(default_factory=time.time)
    last_seen_mono: float = field(default_factory=time.monotonic)
    rtt_ms: float | None = None
    packets_rx: int = 0
    last_seq: int = -1

    def to_dict(self) -> dict:
        return {
            "node_id": self.node_id,
            "name": self.name,
            "state": self.state.value,
            "first_seen": self.first_seen,
            "last_seen": self.last_seen,
            "rtt_ms": self.rtt_ms,
            "packets_rx": self.packets_rx,
        }


class PeerRegistry:
    def __init__(self, stale_after_s: float, offline_after_s: float,
                 on_state_change: Callable[[Peer, PeerState], None] | None = None):
        self._stale_after = stale_after_s
        self._offline_after = offline_after_s
        self._peers: dict[str, Peer] = {}
        self._on_state_change = on_state_change

    # ---- updates ---------------------------------------------------------

    def touch(self, node_id: str, name: str | None = None, seq: int | None = None) -> Peer:
        """Record proof of life; returns the (possibly new) peer."""
        peer = self._peers.get(node_id)
        is_new = peer is None
        if peer is None:
            peer = Peer(node_id=node_id)
            self._peers[node_id] = peer
        if name:
            peer.name = name
        if seq is not None:
            peer.last_seq = seq
        peer.last_seen = time.time()
        peer.last_seen_mono = time.monotonic()
        peer.packets_rx += 1
        previous = peer.state
        peer.state = PeerState.ONLINE
        if (is_new or previous != PeerState.ONLINE) and self._on_state_change:
            self._on_state_change(peer, previous if not is_new else PeerState.OFFLINE)
        return peer

    def record_rtt(self, node_id: str, rtt_ms: float) -> None:
        peer = self._peers.get(node_id)
        if peer:
            # EWMA keeps the sonar display steady on a jittery channel.
            peer.rtt_ms = rtt_ms if peer.rtt_ms is None else 0.6 * peer.rtt_ms + 0.4 * rtt_ms

    def sweep(self, now_mono: float | None = None) -> list[Peer]:
        """Apply timeouts; returns peers whose state changed."""
        now_mono = now_mono if now_mono is not None else time.monotonic()
        changed: list[Peer] = []
        for peer in self._peers.values():
            silent_for = now_mono - peer.last_seen_mono
            new_state = peer.state
            if silent_for >= self._offline_after:
                new_state = PeerState.OFFLINE
            elif silent_for >= self._stale_after:
                new_state = PeerState.STALE
            if new_state != peer.state:
                previous, peer.state = peer.state, new_state
                changed.append(peer)
                if self._on_state_change:
                    self._on_state_change(peer, previous)
        return changed

    # ---- queries ---------------------------------------------------------

    def get(self, node_id: str) -> Peer | None:
        return self._peers.get(node_id)

    def all(self) -> list[Peer]:
        return sorted(self._peers.values(), key=lambda p: p.first_seen)

    def online(self) -> list[Peer]:
        return [p for p in self._peers.values() if p.state == PeerState.ONLINE]

    def __len__(self) -> int:
        return len(self._peers)
