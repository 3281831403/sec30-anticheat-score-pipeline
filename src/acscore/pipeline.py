"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per valid probe, in input order.
``Pipeline.snapshot() -> bytes``
    One byte string for the whole model state.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    Summary over the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

import zlib

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module
from .ingest import ID_FIELD

HEADER = b"ACP2"


class Pipeline:
    """Model state for one batch."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []
        self._seen = set()
        self._stats = {
            "cases": 0, "scored": 0, "dropped": 0,
            "queries": 0, "resolved": 0, "refused": 0,
        }
        self._reasons = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        accepted = 0
        rejected = 0
        added = 0
        for raw in rows:
            try:
                record = ingest.normalize_record(raw, self._meter)
            except ingest.Rejected as exc:
                rejected += 1
                reason = str(exc)
                self._reasons[reason] = self._reasons.get(reason, 0) + 1
                continue
            if record[ID_FIELD] in self._seen:
                rejected += 1
                reason = "duplicate"
                self._reasons[reason] = self._reasons.get(reason, 0) + 1
                continue
            self._seen.add(record[ID_FIELD])
            self._index.add(record, self._meter)
            accepted += 1
            added += 1
        if added:
            self._cache.clear()
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", accepted)
        ingest.bump(self._meter, "refused_rows", rejected)
        self._stats["cases"] += len(rows)
        self._stats["scored"] += accepted
        self._stats["dropped"] += rejected
        return {"accepted": accepted, "rejected": rejected}

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests, self._meter)
        self._answers = query_module.answer_all(
            self._index, self._cache, batch["accepted"], self._meter)
        refused = len(batch["rejected"])
        accepted = len(batch["accepted"])
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "answered", accepted)
        ingest.bump(self._meter, "refused_probes", refused)
        self._stats["queries"] += len(requests)
        self._stats["resolved"] += accepted
        self._stats["refused"] += refused
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        body = self._index.encode_body()
        cache_body = self._cache.encode_body()
        return HEADER + zlib.compress(
            len(body).to_bytes(4, "little") + body + cache_body, 9)

    def report(self, truth=None):
        return report_module.build(
            self._answers, truth, self.metrics(),
            cases=self._stats["cases"], scored=self._stats["scored"],
            dropped=self._stats["dropped"], queries=self._stats["queries"],
            resolved=self._stats["resolved"], refused=self._stats["refused"],
            rejected_by_reason=dict(self._reasons),
            cells=self._index.entries(), bytes=len(self.snapshot()))


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {"answers": answers, "report": summary, "snapshot": snapshot, "bytes": len(snapshot)}
