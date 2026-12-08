"""A heap-based delay scheduler (timer queue).

Operations
----------
schedule(key, due)  O(log n)   push onto a binary min-heap ordered by due time
cancel(key)         O(1)       lazy deletion: mark the entry dead, skip it later
next_due()          O(1)*      peek the earliest live timer (*amortized: discards dead tops)
pop_due(now)        O(k log n) remove the k timers that are due

Re-scheduling an existing key cancels the old entry, so each key has at most one
live timer. A monotonically increasing sequence number breaks ties between equal
due times, giving FIFO order and never comparing the (possibly unorderable) items.

The worker uses it to sleep exactly until the next known delayed retry becomes
runnable instead of polling the database on a fixed interval.
"""

from __future__ import annotations

import heapq
import itertools
from collections.abc import Hashable
from typing import Any, Generic, TypeVar

T = TypeVar("T")

_DUE, _SEQ, _KEY, _ITEM, _ALIVE = range(5)


class DelayScheduler(Generic[T]):
    def __init__(self) -> None:
        self._heap: list[list[Any]] = []
        self._live: dict[Hashable, list[Any]] = {}
        self._seq = itertools.count()

    def __len__(self) -> int:
        return len(self._live)

    def __contains__(self, key: Hashable) -> bool:
        return key in self._live

    def schedule(self, key: Hashable, due: float, item: T | None = None) -> None:
        self.cancel(key)
        entry = [due, next(self._seq), key, item, True]
        self._live[key] = entry
        heapq.heappush(self._heap, entry)

    def cancel(self, key: Hashable) -> bool:
        entry = self._live.pop(key, None)
        if entry is None:
            return False
        entry[_ALIVE] = False
        return True

    def _discard_dead(self) -> None:
        while self._heap and not self._heap[0][_ALIVE]:
            heapq.heappop(self._heap)

    def next_due(self) -> float | None:
        self._discard_dead()
        return self._heap[0][_DUE] if self._heap else None

    def pop_due(self, now: float) -> list[tuple[Hashable, T | None]]:
        out = []
        while True:
            self._discard_dead()
            if not self._heap or self._heap[0][_DUE] > now:
                return out
            entry = heapq.heappop(self._heap)
            del self._live[entry[_KEY]]
            out.append((entry[_KEY], entry[_ITEM]))
