"""Intake for the 反作弊评分 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (case, signal, tier, score, rounds, weight).
``FACETS``
    The queryable families: (signal, tier, scoreb, roundb, spreadb).
``normalize_record(raw, meter=None) -> dict``
    Copied record with the keys in :data:`SCHEMA`, canonicalised.
``normalize_request(raw, meter=None) -> dict``
    Copied probe with ``rid``, ``facet``, ``key`` and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the items that carry every field and the ones that do
    not, keeping the position of every refusal.

Cost model
----------
A field costs one ``ingest_ops`` unit; a record that survives every field pays
one more unit for the canonical copy.
"""

from __future__ import annotations

SCHEMA = ('case', 'signal', 'tier', 'score', 'rounds', 'weight')
FACETS = ('signal', 'tier', 'scoreb', 'roundb', 'spreadb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'case'
WORDS = ('signal', 'tier')
NUMBERS = ('score', 'rounds', 'weight')

# Values a scene may carry.  Anything outside these sets is a mis-spelling,
# punctuation damage or an out-of-range number, and is refused.
SIGNALS = ('aim', 'speed', 'macro', 'pattern')
TIERS = ('clear', 'watch', 'warn', 'ban', 'freeze')
RANGES = {
    'score': (0, 9),
    'rounds': (0, 9),
    'weight': (1, 64),
}
BAND_CODES = {
    'scoreb': ('s0', 's1', 's2', 's3'),
    'roundb': ('r0', 'r1', 'r2', 'r3'),
    'spreadb': ('p0', 'p1', 'p2', 'p3'),
}

_ID_EXTRA = set('-_')


class Rejected(ValueError):
    """Raised when a raw 反作弊评分 record cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _token(value, limit):
    """A short bare identifier: no blanks, no punctuation beyond ``-_``."""
    if not isinstance(value, str):
        return None
    value = value.strip()
    if not value or len(value) > limit:
        return None
    for char in value:
        if not (char.isalnum() or char in _ID_EXTRA):
            return None
    return value


def _number(raw, name):
    """A plain integer inside the published range, or ``None``."""
    if isinstance(raw, bool) or not isinstance(raw, int):
        return None
    low, high = RANGES[name]
    if raw < low or raw > high:
        return None
    return raw


def normalize_record(raw, meter=None):
    """Copy one raw record, canonicalising and validating every field."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("shape")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing")
        value = raw[name]
        if name == ID_FIELD:
            value = _token(value, MAX_ID)
            if value is None:
                raise Rejected("case")
        elif name == "signal":
            if not isinstance(value, str):
                raise Rejected("signal")
            value = value.strip().lower()
            if value not in SIGNALS:
                raise Rejected("signal")
        elif name == "tier":
            if not isinstance(value, str):
                raise Rejected("tier")
            value = value.strip().lower()
            if value not in TIERS:
                raise Rejected("tier")
        else:
            value = _number(value, name)
            if value is None:
                raise Rejected(name)
        out[name] = value
    bump(meter, "ingest_ops")
    return out


def _facet_key(facet, raw):
    """Canonical key for one probe, or ``None`` when it is not a valid key."""
    if not isinstance(raw, str):
        return None
    key = raw.strip().lower()
    if facet == 'signal':
        return key if key in SIGNALS else None
    if facet == 'tier':
        return key if key in TIERS else None
    codes = BAND_CODES.get(facet)
    if codes is None:
        return None
    return key if key in codes else None


def normalize_request(raw, meter=None):
    """Copy one raw probe, validating and canonicalising its fields."""
    if not isinstance(raw, dict):
        raise Rejected("shape")
    if "rid" not in raw:
        raise Rejected("missing")
    rid = _token(raw["rid"], MAX_ID)
    if rid is None:
        raise Rejected("rid")
    facet = raw.get("facet")
    if not isinstance(facet, str):
        raise Rejected("facet")
    facet = facet.strip().lower()
    if facet not in FACETS:
        raise Rejected("facet")
    if "key" not in raw:
        raise Rejected("missing")
    key = _facet_key(facet, raw["key"])
    if key is None:
        raise Rejected("key")
    want = raw.get("want")
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("want")
    if want < 1 or want > MAX_HEAD:
        raise Rejected("want")
    return {"rid": rid, "facet": facet, "key": key, "want": want}


def ingest_batch(rows, meter=None):
    """Read a batch of records, keeping the ones that carry every field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, refusing repeated identifiers as well."""
    accepted = []
    rejected = []
    seen = set()
    for position, raw in enumerate(requests):
        try:
            request = normalize_request(raw, meter)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
            continue
        if request["rid"] in seen:
            rejected.append({"index": position, "reason": "duplicate"})
            continue
        seen.add(request["rid"])
        accepted.append(request)
    return {"accepted": accepted, "rejected": rejected}
