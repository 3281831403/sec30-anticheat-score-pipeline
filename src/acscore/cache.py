"""Store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat``; writing nothing (``capacity`` 0) turns the store off and
    ``capacity`` 1 keeps only the newest entry.
``peek(kind, value) -> dict | None``
    Reads without touching counters or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries.
``dump() -> bytes``
    Encoding of :meth:`entries`.

Entries are keyed by ``(kind, value)``: the same value under two families is
two independent entries and never shadows the other.  A fixed capacity evicts
the least recently used entry.
"""

from __future__ import annotations

import zlib

from .ingest import bump

DEFAULT_CAPACITY = 30
HEADER = b"ACC2"


class Cache:
    """Front store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = {}
        self._order = []

    def _touch(self, key):
        try:
            self._order.remove(key)
        except ValueError:
            pass
        self._order.append(key)

    def lookup(self, kind, value, meter=None):
        flat = (kind, value)
        if flat in self._items:
            bump(meter, "cache_hits")
            self._touch(flat)
            return dict(self._items[flat])
        bump(meter, "cache_misses")
        return None

    def store(self, kind, value, stat, meter=None):
        if self._capacity <= 0:
            return
        flat = (kind, value)
        self._items[flat] = {"n": int(stat["n"]), "top": list(stat["top"])}
        self._touch(flat)
        while len(self._order) > self._capacity:
            oldest = self._order.pop(0)
            self._items.pop(oldest, None)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        return None if slot is None else dict(slot)

    def drop(self, kind, value):
        """Forget one entry, without touching counters."""
        flat = (kind, value)
        if self._items.pop(flat, None) is not None:
            try:
                self._order.remove(flat)
            except ValueError:
                pass

    def clear(self):
        self._items.clear()
        self._order.clear()

    def __len__(self):
        return len(self._items)

    def entries(self):
        return [(kind, value, slot["n"], list(slot["top"]))
                for (kind, value), slot in self._items.items()]

    def encode_body(self):
        """Order-free encoding of the live entries.

        Counters are already in the index; the store only needs to record
        which keys it holds, together with their counters so a reader never
        has to join the two structures.
        """
        items = sorted((kind, value, slot["n"], list(slot["top"]))
                       for (kind, value), slot in self._items.items())
        pool = sorted({rid for _, _, _, top in items for rid in top})
        index = {rid: position for position, rid in enumerate(pool)}
        width = 2 if len(pool) > 255 else 1
        body = bytearray()
        body += bytes([len(items)])
        for kind, value, n, top in items:
            kind_bytes = kind.encode("utf-8")
            value_bytes = value.encode("utf-8")
            body += bytes([len(kind_bytes), len(value_bytes)])
            body += kind_bytes + value_bytes
            body += int(n).to_bytes(4, "little")
            body += bytes([len(top)])
            for rid in top:
                body += index[rid].to_bytes(width, "little")
        body += len(pool).to_bytes(2, "little")
        previous = ""
        for rid in pool:
            prefix = 0
            limit = min(len(previous), len(rid))
            while prefix < limit and previous[prefix] == rid[prefix]:
                prefix += 1
            tail = rid[prefix:].encode("utf-8")
            body += bytes([prefix, len(tail)])
            body += tail
            previous = rid
        return bytes(body)

    def dump(self, meter=None):
        return HEADER + zlib.compress(self.encode_body(), 9)

