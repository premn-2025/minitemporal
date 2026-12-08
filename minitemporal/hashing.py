"""Consistent hashing for queue partitioning / worker affinity.

Each worker group is placed on a 64-bit ring at `vnodes` pseudo-random points.
A key belongs to the first group point clockwise from the key's hash. Adding or
removing one of N groups therefore moves only ~1/N of the keys (those on the
arcs the group gains or loses), versus ~(N-1)/N for `hash(key) % N`.

Virtual nodes smooth out the load: with V points per group, the arc a group
owns is a sum of V random arcs, so its share concentrates around 1/N.

Hash values are *signed* 64-bit ints so they fit a Postgres `bigint`, letting
workers claim "tasks whose route_hash is in my arcs" with a plain SQL range scan.
"""

from __future__ import annotations

import bisect
import hashlib
from collections.abc import Iterable

INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1


def hash64(key: str) -> int:
    """Stable across processes and machines (unlike Python's randomized hash())."""
    return int.from_bytes(hashlib.blake2b(key.encode(), digest_size=8).digest(), "big", signed=True)


class HashRing:
    def __init__(self, nodes: Iterable[str] = (), *, vnodes: int = 128) -> None:
        if vnodes < 1:
            raise ValueError("vnodes must be >= 1")
        self.vnodes = vnodes
        self._nodes: set[str] = set()
        self._points: list[int] = []
        self._owners: list[str] = []
        for n in nodes:
            self._nodes.add(n)
        self._rebuild()

    @property
    def nodes(self) -> frozenset[str]:
        return frozenset(self._nodes)

    def add(self, node: str) -> None:
        self._nodes.add(node)
        self._rebuild()

    def remove(self, node: str) -> None:
        self._nodes.discard(node)
        self._rebuild()

    def _rebuild(self) -> None:
        ring: dict[int, str] = {}
        for node in sorted(self._nodes):  # sorted: deterministic winner on (rare) collisions
            for i in range(self.vnodes):
                ring.setdefault(hash64(f"{node}#{i}"), node)
        self._points = sorted(ring)
        self._owners = [ring[p] for p in self._points]

    def get(self, key: str | int) -> str:
        """Owner of a key (or of a precomputed hash64 value)."""
        if not self._points:
            raise LookupError("hash ring is empty")
        h = key if isinstance(key, int) else hash64(key)
        i = bisect.bisect_left(self._points, h)  # first point >= h, clockwise
        return self._owners[i % len(self._points)]

    def owned_ranges(self, node: str) -> list[tuple[int, int]]:
        """Inclusive [lo, hi] hash ranges owned by `node`, merged and sorted.

        Point p_i owns (p_{i-1}, p_i]; the first point also owns the wrap-around
        arc (p_last, INT64_MAX] plus [INT64_MIN, p_0]."""
        if node not in self._nodes:
            return []
        ranges: list[tuple[int, int]] = []
        last = self._points[-1]
        for i, (p, owner) in enumerate(zip(self._points, self._owners, strict=True)):
            if owner != node:
                continue
            if i == 0:
                ranges.append((INT64_MIN, p))
                if last < INT64_MAX:
                    ranges.append((last + 1, INT64_MAX))
            else:
                ranges.append((self._points[i - 1] + 1, p))
        ranges.sort()
        merged: list[tuple[int, int]] = []
        for lo, hi in ranges:
            if merged and lo == merged[-1][1] + 1:
                merged[-1] = (merged[-1][0], hi)
            else:
                merged.append((lo, hi))
        return merged


def in_ranges(h: int, ranges: list[tuple[int, int]]) -> bool:
    """O(log n) membership test against sorted, non-overlapping ranges."""
    i = bisect.bisect_right(ranges, (h, INT64_MAX)) - 1
    return i >= 0 and ranges[i][0] <= h <= ranges[i][1]
