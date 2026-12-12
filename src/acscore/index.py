"""Counters per family and value.

Contract
--------
``KINDS``
    The base families a canonical record is folded into.
``FACETS``
    Every family a probe may name, including the three derived bands.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps.
``Index.add(record, meter=None) -> None``
    Folds one canonical record into the counters.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Encoding of the whole stored state, independent of arrival order.

Only the counters are kept: one cell per ``(family, value)`` with its hit
count and the six smallest identifiers.  The full record list is not retained,
so memory stays flat in the batch size.
"""

from __future__ import annotations

import zlib

from .ingest import FACETS, ID_FIELD, bump

KINDS = ('signal', 'tier')
TOP = 6
HEADER = b"ACI2"

BANDS = {
    'scoreb': ('score', (2, 5, 7), ('s0', 's1', 's2', 's3')),
    'roundb': ('rounds', (3, 6, 8), ('r0', 'r1', 'r2', 'r3')),
    'spreadb': ('|score-rounds|', (1, 3, 6), ('p0', 'p1', 'p2', 'p3')),
}


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is None:
        return record[kind]
    source, edges, codes = rule
    if source.startswith('|'):
        left, right = source.strip('|').split('-')
        value = abs(record[left] - record[right])
    else:
        value = record[source]
    return _band(value, edges, codes)


def _offer(top, rid):
    """Keep the six smallest identifiers of a key, in order."""
    if len(top) < TOP:
        top.append(rid)
        top.sort()
    elif rid < top[-1]:
        top[-1] = rid
        top.sort()


def _varint(value):
    out = bytearray()
    while True:
        chunk = value & 0x7F
        value >>= 7
        if value:
            out.append(chunk | 0x80)
        else:
            out.append(chunk)
            return bytes(out)


def _read_varint(data, position):
    shift = 0
    value = 0
    while True:
        byte = data[position]
        position += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, position
        shift += 7


def _front_code(pool):
    """Pool of identifiers as ``(shared prefix, tail)`` pairs."""
    out = bytearray()
    previous = ""
    for rid in pool:
        prefix = 0
        limit = min(len(previous), len(rid))
        while prefix < limit and previous[prefix] == rid[prefix]:
            prefix += 1
        tail = rid[prefix:].encode("utf-8")
        out += bytes([prefix, len(tail)])
        out += tail
        previous = rid
    return bytes(out)


def _front_decode(body, position, count):
    pool = []
    previous = ""
    for _ in range(count):
        prefix, length = body[position], body[position + 1]
        position += 2
        rid = previous[:prefix] + body[position:position + length].decode("utf-8")
        position += length
        pool.append(rid)
        previous = rid
    return pool, position


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}

    def add(self, record, meter=None):
        for kind in FACETS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer(cell[1], record[ID_FIELD])

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def encode_body(self):
        """Uncompressed, order-free encoding of the whole counter table."""
        items = sorted(self._stats.items())
        pool = sorted({rid for _, (n, top) in items for rid in top})
        index = {rid: position for position, rid in enumerate(pool)}
        wide = len(pool) > 255
        width = 2 if wide else 1
        body = bytearray()
        body += _varint(len(items))
        body += _varint(len(pool))
        body += _front_code(pool)
        for (kind, value), (n, top) in items:
            key = value.encode("utf-8")
            body += bytes([FACETS.index(kind), len(key)])
            body += key
            body += _varint(n)
            body += bytes([len(top)])
            for rid in top:
                body += index[rid].to_bytes(width, "little")
        return bytes(body)

    @classmethod
    def decode_body(cls, body):
        position = 0
        count, position = _read_varint(body, position)
        pool_size, position = _read_varint(body, position)
        pool, position = _front_decode(body, position, pool_size)
        width = 2 if pool_size > 255 else 1
        instance = cls()
        for _ in range(count):
            kind = FACETS[body[position]]
            length = body[position + 1]
            position += 2
            key = body[position:position + length].decode("utf-8")
            position += length
            n, position = _read_varint(body, position)
            how_many = body[position]
            position += 1
            refs = [int.from_bytes(body[position + i * width:position + (i + 1) * width], "little")
                    for i in range(how_many)]
            position += how_many * width
            instance._stats[(kind, key)] = [n, [pool[i] for i in refs]]
        return instance

    def dump(self, meter=None):
        return HEADER + zlib.compress(self.encode_body(), 9)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        return cls.decode_body(zlib.decompress(data[len(HEADER):]))
