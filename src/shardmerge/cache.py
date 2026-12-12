"""Bounded store for assembled result id lists.

The store is keyed by the full canonical condition tuple
``(shard, min_state, until, limit)`` -- a key that omits any condition
dimension would make two different questions share one answer.

Residents are kept in least-recently-used order with :class:`OrderedDict`, so
eviction is fully deterministic and independent of hash randomisation or
arrival shuffles.  A capacity of ``0`` disables storage entirely: every call
recomputes, which keeps correctness identical at every capacity tier
(0, 1, 3, 8, ...).

Values are immutable tuples of record ids; callers receive freshly assembled
hit dicts, never the stored value itself, so mutating a returned list cannot
poison a later query.
"""

from __future__ import annotations

from collections import OrderedDict


class Cache:
    """A small bounded LRU key/value store."""

    def __init__(self, capacity=8):
        self.capacity = int(capacity)
        if self.capacity < 0:
            self.capacity = 0
        self._data = OrderedDict()
        self.hits = 0
        self.misses = 0

    def get(self, key):
        if key in self._data:
            self.hits += 1
            self._data.move_to_end(key)
            return self._data[key]
        self.misses += 1
        return None

    def put(self, key, value):
        if self.capacity <= 0:
            return
        if key in self._data:
            self._data[key] = value
            self._data.move_to_end(key)
            return
        self._data[key] = value
        while len(self._data) > self.capacity:
            self._data.popitem(last=False)

    def stats(self):
        return {
            "hits": self.hits,
            "misses": self.misses,
            "size": len(self._data),
        }

    def keys(self):
        return sorted(repr(key) for key in self._data)

    def __len__(self):
        return len(self._data)
