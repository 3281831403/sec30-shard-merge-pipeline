"""End to end wiring.

``build`` turns a batch of raw lines into the state every later call works
against; ``search`` answers one condition; ``summarize`` and ``text`` expose
the run summary.

The intake/build meter and the query meter are deliberately separate ledgers:
admission work (line validation and index filing) is charged to the meter
passed into :func:`build`, while query assembly is charged to the fresh meter
stored on the state.  The two budgets are never mixed.

The intake is fed one line at a time so a very large batch never has to be
materialised twice, which keeps peak memory flat when the collector replays a
busy hour.
"""

from __future__ import annotations

from . import Meter
from . import cache as cache_mod
from . import index as index_mod
from . import ingest as ingest_mod
from . import query as query_mod
from . import report as report_mod

DEFAULT_CAPACITY = 8


def build(lines, capacity=DEFAULT_CAPACITY, meter=None):
    """Build the state for a batch of raw lines."""
    meter = meter if meter is not None else Meter()
    records, reasons = ingest_mod.parse_lines(lines, meter=meter)
    index_obj = index_mod.build(records, meter=meter)
    return {
        "capacity": capacity,
        "records": records,
        "index": index_obj,
        "cache": cache_mod.Cache(capacity),
        "meter": Meter(),
        "stats": {
            "accepted": len(records),
            "rejected": sum(reasons.values()),
            "reject_reasons": reasons,
            "requests": 0,
            "hits": 0,
        },
    }


def search(state, spec):
    """Answer one condition.

    Returns ``{"ok": True, "hits": [...]}`` for a valid condition and
    ``{"ok": False, "reason": "..."}`` for an out-of-range or malformed one.
    Refusal happens before any request/hit/cache/meter bookkeeping, so the
    refusal cannot move the summary, the export or any counter.
    """
    ok, reason = query_mod.validate(spec)
    if not ok:
        return {"ok": False, "reason": reason}

    stats = state["stats"]
    stats["requests"] += 1
    hits = query_mod.run(
        state["index"], state["cache"], spec, meter=state["meter"]
    )
    stats["hits"] += len(hits)
    return {"ok": True, "hits": hits}


def summarize(state):
    """Return the run summary for a state."""
    return report_mod.build(state)


def text(state):
    """Return the rendered run summary for a state."""
    return report_mod.render(report_mod.build(state))
