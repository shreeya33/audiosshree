"""Extension points for AudioNet's AI roadmap.

Nothing here runs machine learning today; these are the stable seams where
future intelligence plugs in without touching the networking core:

* ``ChannelSelector``     — adaptive ggwave protocol/frequency selection based
  on observed decode-error and delivery-ratio telemetry.
* ``TransmissionScheduler`` — replaces the MAC's uniform random backoff with a
  learned policy (collision avoidance, priority-aware airtime allocation).
* ``LinkQualityEstimator`` — fuses RTT, retry and noise data into per-peer
  link scores that a future mesh router can use as edge weights.

The node consumes these through :class:`AiPolicyBundle`; the default bundle
returns the same static behaviour the core implements today.
"""

from __future__ import annotations

import abc
import random
from dataclasses import dataclass


class TransmissionScheduler(abc.ABC):
    @abc.abstractmethod
    def backoff_s(self, packet_type: str, queue_depth: int) -> float:
        """Seconds to wait before the next transmission."""


class ChannelSelector(abc.ABC):
    @abc.abstractmethod
    def protocol_id(self, stats: dict) -> int:
        """Pick the acoustic protocol/channel for upcoming frames."""


class LinkQualityEstimator(abc.ABC):
    @abc.abstractmethod
    def score(self, peer: dict) -> float:
        """0.0 (unusable) .. 1.0 (perfect) quality for a peer link."""


class UniformRandomScheduler(TransmissionScheduler):
    def __init__(self, jitter_ms: int = 400):
        self._jitter_ms = jitter_ms

    def backoff_s(self, packet_type: str, queue_depth: int) -> float:
        return random.uniform(0, self._jitter_ms / 1000.0)


class StaticChannelSelector(ChannelSelector):
    def __init__(self, protocol_id: int = 5):
        self._protocol_id = protocol_id

    def protocol_id(self, stats: dict) -> int:
        return self._protocol_id


class RttLinkQualityEstimator(LinkQualityEstimator):
    def score(self, peer: dict) -> float:
        rtt = peer.get("rtt_ms")
        if rtt is None:
            return 0.5
        return max(0.0, min(1.0, 1.0 - (rtt - 500.0) / 9500.0))


@dataclass
class AiPolicyBundle:
    scheduler: TransmissionScheduler
    channel: ChannelSelector
    link_quality: LinkQualityEstimator

    @staticmethod
    def default(jitter_ms: int = 400, protocol_id: int = 5) -> "AiPolicyBundle":
        return AiPolicyBundle(
            scheduler=UniformRandomScheduler(jitter_ms),
            channel=StaticChannelSelector(protocol_id),
            link_quality=RttLinkQualityEstimator(),
        )
