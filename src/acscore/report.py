"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The names a summary normally carries.
``build(answers, truth=None, metrics=None) -> dict``
    Build the full summary for ``answers``.
"""

from __future__ import annotations

import hashlib
import json

FIELDS = ('cases', 'scored', 'dropped', 'dropped_by_reason', 'queries', 'resolved', 'skipped', 'agreed', 'agree_share', 'intake_cost', 'build_cost', 'lookup_cost', 'reads', 'hit', 'miss', 'cells', 'digest', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def digest_of(answers):
    """Order-free fingerprint of the answer set."""
    rows = sorted((str(answer.get("rid")), int(answer.get("total", 0)),
                   tuple(answer.get("head", ()))) for answer in answers)
    blob = json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


def build(answers, truth=None, metrics=None, **extra):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    refused = extra.get("refused", 0)
    agreed = 0
    seen = 0
    if truth:
        for answer in answers:
            wanted = truth.get(answer.get("rid"))
            if wanted is None:
                continue
            seen += 1
            if (int(answer["total"]) == int(wanted[0])
                    and list(answer["head"]) == list(wanted[1])):
                agreed += 1
    reasons = dict(extra.get("rejected_by_reason") or {})
    summary = {
        SEEN: int(extra.get("cases", 0)),
        KEPT: int(extra.get("scored", 0)),
        DISCARDED: int(extra.get("dropped", 0)),
        REASONS: reasons,
        PROBES: int(extra.get("queries", 0)),
        ANSWERED: int(extra.get("resolved", len(answers))),
        REFUSED: int(extra.get("skipped", refused)),
        MATCHED: agreed,
        SHARE: (float(agreed) / seen) if seen else 0.0,
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(extra.get("cells", 0)),
        DIGEST: extra.get("digest", digest_of(answers)),
        BYTES: int(extra.get("bytes", 0)),
    }
    return summary
