"""Unit tests for the consistent-hash ring and the heap delay scheduler."""

from __future__ import annotations

import itertools
import random
import statistics
from collections import Counter

import pytest

from minitemporal.hashing import INT64_MAX, INT64_MIN, HashRing, hash64, in_ranges
from minitemporal.scheduler import DelayScheduler

KEYS = [f"run-{i}" for i in range(20_000)]


def assignment(ring: HashRing) -> dict[str, str]:
    return {k: ring.get(k) for k in KEYS}


# ------------------------------------------------------------ hash ring


@pytest.mark.parametrize("n", [2, 4, 8])
def test_adding_a_group_moves_about_one_over_n_plus_one_keys(n):
    groups = [f"g{i}" for i in range(n)]
    before = assignment(HashRing(groups))
    after = assignment(HashRing([*groups, "new"]))
    moved = [k for k in KEYS if before[k] != after[k]]
    expected = 1 / (n + 1)
    fraction = len(moved) / len(KEYS)
    print(f"\n{n} -> {n + 1} groups: {fraction:.3f} of keys moved (ideal {expected:.3f})")
    assert fraction == pytest.approx(expected, rel=0.25)
    # Keys only ever move *to* the new group, never between old groups.
    assert all(after[k] == "new" for k in moved)


def test_modulo_hashing_would_move_almost_everything():
    """The contrast that motivates consistent hashing."""
    before = {k: hash64(k) % 4 for k in KEYS}
    after = {k: hash64(k) % 5 for k in KEYS}
    fraction = sum(before[k] != after[k] for k in KEYS) / len(KEYS)
    assert fraction == pytest.approx(0.8, abs=0.02)


def test_removing_a_group_moves_only_its_keys():
    ring = HashRing(["a", "b", "c", "d"])
    before = assignment(ring)
    ring.remove("c")
    after = assignment(ring)
    for k in KEYS:
        if before[k] != "c":
            assert after[k] == before[k]
        else:
            assert after[k] != "c"


@pytest.mark.parametrize("vnodes,max_spread", [(1, None), (128, 0.25)])
def test_virtual_nodes_balance_load(vnodes, max_spread):
    ring = HashRing([f"g{i}" for i in range(5)], vnodes=vnodes)
    counts = list(Counter(assignment(ring).values()).values())
    mean = len(KEYS) / 5
    spread = (max(counts) - min(counts)) / mean
    print(f"\nvnodes={vnodes}: per-group load {sorted(counts)}, "
          f"stdev {statistics.pstdev(counts) / mean:.1%} of mean")
    if max_spread is not None:
        assert spread < max_spread


def test_owned_ranges_partition_the_whole_ring_and_agree_with_get():
    ring = HashRing(["a", "b", "c"], vnodes=32)
    all_ranges = sorted((lo, hi, n) for n in "abc" for lo, hi in ring.owned_ranges(n))
    # Contiguous, non-overlapping, covering [INT64_MIN, INT64_MAX] exactly.
    assert all_ranges[0][0] == INT64_MIN and all_ranges[-1][1] == INT64_MAX
    for (_, hi, _), (lo, _, _) in itertools.pairwise(all_ranges):
        assert lo == hi + 1
    rng = random.Random(7)
    samples = [rng.randint(INT64_MIN, INT64_MAX) for _ in range(5000)]
    samples += [INT64_MIN, INT64_MAX, 0] + [lo for lo, _, _ in all_ranges] + [hi for _, hi, _ in all_ranges]
    for h in samples:
        owner = ring.get(h)
        assert in_ranges(h, ring.owned_ranges(owner))
        assert sum(in_ranges(h, ring.owned_ranges(n)) for n in "abc") == 1


def test_ring_is_deterministic_and_handles_edge_cases():
    assert HashRing(["x", "y"]).get("k") == HashRing(["y", "x"]).get("k")
    assert hash64("same") == hash64("same")  # stable across processes, unlike hash()
    assert HashRing(["solo"]).owned_ranges("solo") == [(INT64_MIN, INT64_MAX)]
    assert HashRing(["a"]).owned_ranges("not-a-member") == []
    with pytest.raises(LookupError):
        HashRing().get("k")
    assert not in_ranges(5, [])


# ------------------------------------------------------- delay scheduler


def test_scheduler_pops_in_due_order_with_fifo_ties():
    s = DelayScheduler()
    for key, due in [("c", 3), ("a", 1), ("b", 2), ("a2", 1)]:
        s.schedule(key, due, item=key.upper())
    assert s.next_due() == 1
    assert s.pop_due(0.5) == []
    assert s.pop_due(1) == [("a", "A"), ("a2", "A2")]
    assert s.pop_due(10) == [("b", "B"), ("c", "C")]
    assert s.next_due() is None and len(s) == 0


def test_scheduler_cancel_and_reschedule():
    s = DelayScheduler()
    s.schedule("x", 5)
    s.schedule("y", 1)
    assert s.cancel("y") and not s.cancel("y")
    assert s.next_due() == 5  # dead top discarded lazily
    s.schedule("x", 2)  # reschedule replaces the old timer
    assert len(s) == 1 and "x" in s
    assert s.pop_due(3) == [("x", None)]
    assert s.pop_due(100) == []  # the stale x@5 entry never fires


def test_scheduler_matches_sorted_reference():
    rng = random.Random(42)
    s, live = DelayScheduler(), {}
    for i in range(5000):
        op = rng.random()
        key = rng.randrange(500)
        if op < 0.6:
            due = rng.uniform(0, 1000)
            s.schedule(key, due)
            live[key] = due
        elif op < 0.8:
            assert s.cancel(key) == (live.pop(key, None) is not None)
        else:
            now = rng.uniform(0, 1000) if i % 2 else 0
            popped = [k for k, _ in s.pop_due(now)]
            expected = sorted((d, k) for k, d in live.items() if d <= now)
            assert len(popped) == len(expected)
            assert set(popped) == {k for _, k in expected}
            for k in popped:
                del live[k]
        assert len(s) == len(live)
        assert s.next_due() == (min(live.values()) if live else None)
