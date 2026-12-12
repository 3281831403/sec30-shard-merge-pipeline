"""Run summary.

The summary is the only thing most operators look at, so it stays small and
flat: intake totals with per-reason rejection counts, catalog shape
(shard count and newest version), the query ledger (valid requests, rows
delivered, cache hits/misses) and the pipeline version.

The field set is the fixed eleven-name contract pinned by the public tests;
the rendered text is canonical JSON with sorted keys and deliberately carries
no wall-clock reading, so replaying the same batch renders byte-identical
summaries and refusing an out-of-range condition cannot move the text.
"""

from __future__ import annotations

import json

from . import ENTITY_KEY, MID_KEY, VERSION


def build(state):
    """Collect the eleven contracted counters for a run."""
    stats = state.get("stats", {})
    records = state.get("records", [])
    cache = state.get("cache")

    reject_reasons = dict(stats.get("reject_reasons", {}))
    accepted = int(stats.get("accepted", len(records)))
    rejected = int(stats.get("rejected", sum(reject_reasons.values())))

    shards = {record[ENTITY_KEY] for record in records}
    max_version = 0
    for record in records:
        version = record.get(MID_KEY, 0)
        if version > max_version:
            max_version = version

    if cache is not None:
        cache_hits = int(getattr(cache, "hits", 0))
        cache_misses = int(getattr(cache, "misses", 0))
    else:
        cache_hits = int(stats.get("cache_hits", 0))
        cache_misses = int(stats.get("cache_misses", 0))

    return {
        "accepted": accepted,
        "rejected": rejected,
        "reject_reasons": reject_reasons,
        "records": len(records),
        "shards": len(shards),
        "max_version": max_version,
        "requests": int(stats.get("requests", 0)),
        "hits": int(stats.get("hits", 0)),
        "cache_hits": cache_hits,
        "cache_misses": cache_misses,
        "version": VERSION,
    }


def render(report):
    """Render a summary as deterministic text."""
    return json.dumps(report, indent=1, sort_keys=True)
