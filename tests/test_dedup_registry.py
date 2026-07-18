from audionet.network.dedup import DedupCache
from audionet.network.registry import PeerRegistry, PeerState


def test_dedup_detects_repeats():
    cache = DedupCache(window_s=60, capacity=10)
    assert cache.seen_before("p1") is False
    assert cache.seen_before("p1") is True
    assert cache.seen_before("p2") is False
    assert cache.duplicates_dropped == 1


def test_dedup_ttl_eviction():
    cache = DedupCache(window_s=10, capacity=100)
    assert cache.seen_before("p1", now=0.0) is False
    # 11 s later the entry has expired: same id is treated as fresh.
    assert cache.seen_before("p1", now=11.0) is False


def test_dedup_capacity_bound():
    cache = DedupCache(window_s=1000, capacity=3)
    for i in range(5):
        cache.seen_before(f"p{i}", now=float(i))
    assert len(cache) == 3
    assert cache.seen_before("p0", now=6.0) is False  # evicted, so fresh again


def test_registry_state_machine():
    changes = []
    reg = PeerRegistry(stale_after_s=1.0, offline_after_s=2.0,
                       on_state_change=lambda p, prev: changes.append((p.node_id, prev, p.state)))
    peer = reg.touch("BBBBBB", name="bravo")
    assert peer.state is PeerState.ONLINE
    assert changes[-1][2] is PeerState.ONLINE

    base = peer.last_seen_mono
    assert reg.sweep(now_mono=base + 0.5) == []
    changed = reg.sweep(now_mono=base + 1.2)
    assert [p.state for p in changed] == [PeerState.STALE]
    changed = reg.sweep(now_mono=base + 2.5)
    assert [p.state for p in changed] == [PeerState.OFFLINE]

    # Any packet resurrects the peer.
    reg.touch("BBBBBB")
    assert reg.get("BBBBBB").state is PeerState.ONLINE


def test_registry_rtt_ewma():
    reg = PeerRegistry(1, 2)
    reg.touch("BBBBBB")
    reg.record_rtt("BBBBBB", 100.0)
    reg.record_rtt("BBBBBB", 200.0)
    assert 100.0 < reg.get("BBBBBB").rtt_ms < 200.0
