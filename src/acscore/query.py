"""Probe answering: turn probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order; refuses carry ``"refused"``.

Cost model
----------
One probe costs one ``query_ops`` unit on the first look at a key and nothing
afterwards; a store hit costs nothing at all.
"""

from __future__ import annotations

from .ingest import _facet_key, bump


def _cell(index, cache, facet, key, meter=None):
    """Counters for one key, served from the store when possible."""
    stat = cache.lookup(facet, key, meter) if cache is not None else None
    if stat is None:
        stat = index.examine(facet, key, meter)
        bump(meter, "query_ops")
        if cache is not None:
            cache.store(facet, key, stat, meter)
    return stat


def answer(index, cache, request, meter=None):
    """Answer one canonical probe from the counters."""
    facet = request["facet"]
    key = _facet_key(facet, request["key"]) or request["key"]
    stat = _cell(index, cache, facet, key, meter)
    want = min(max(int(request["want"]), 0), 8)
    head = list(stat["top"])[:want]
    return {"rid": request.get("rid"), "total": int(stat["n"]), "head": head}


def answer_all(index, cache, requests, meter=None):
    """Answer every canonical probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
