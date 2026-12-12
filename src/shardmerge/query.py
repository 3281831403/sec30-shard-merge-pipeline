"""Condition validation and hit assembly.

A condition carries exactly four segments: a shard name, a state floor, a
cut-off time and a limit.  :func:`validate` is strict about shape and ranges
so an out-of-range or malformed condition is refused *before* any counter,
cache or meter state is touched; :func:`run` answers a condition that has
already passed validation.

Assembly uses the shard posting list, applies the state floor and the
cut-off window while walking the candidates (charging one unit per posting
entry examined), orders the survivors by the archive key
``(-version, -at, id)`` and keeps the requested limit.  The result is cached as
an immutable tuple of ids keyed by the whole condition; every answer is
materialised as fresh hit dictionaries so callers may freely mutate the list
they receive.
"""

from __future__ import annotations

import re

from . import (
    ENTITY_KEY,
    FLOOR_KEY,
    LIMIT_MAX,
    POSITIONAL,
    RANK,
    WINDOW_KEY,
    Meter,
)

_ENTITY = re.compile(r"[a-z][a-z0-9-]{2,23}\Z")
_SPEC_KEYS = frozenset((ENTITY_KEY, FLOOR_KEY, WINDOW_KEY, "limit"))


def validate(spec):
    """Return ``(ok, reason)`` for a condition.

    A condition must be a plain mapping with exactly the four documented
    keys, a well-formed shard, a ladder floor, an integer cut-off and an
    integer limit in ``[1, LIMIT_MAX]`` (booleans are not integers here).
    """
    if not isinstance(spec, dict):
        return False, "bad_spec"
    if frozenset(spec) != _SPEC_KEYS:
        return False, "bad_fields"

    entity = spec[ENTITY_KEY]
    if not isinstance(entity, str) or _ENTITY.fullmatch(entity) is None:
        return False, "bad_shard"

    floor = spec[FLOOR_KEY]
    if floor not in RANK:
        return False, "bad_state"

    until = spec[WINDOW_KEY]
    if isinstance(until, bool) or not isinstance(until, int):
        return False, "bad_at"
    # Any integer cut-off is meaningful: the assembly applies the same
    # ``at <= until`` comparison as the independent reference, so a cut-off
    # outside the event window simply yields a shorter (or empty) answer.

    limit = spec["limit"]
    if isinstance(limit, bool) or not isinstance(limit, int):
        return False, "bad_limit"
    if limit < 1 or limit > LIMIT_MAX:
        return False, "bad_limit"

    return True, ""


def cache_key(spec):
    """Canonical, collision-free key for a validated condition."""
    return (
        spec[ENTITY_KEY],
        spec[FLOOR_KEY],
        spec[WINDOW_KEY],
        spec["limit"],
    )


def _hit(record):
    return {name: record[name] for name in POSITIONAL}


def run(index, cache, spec, meter=None):
    """Assemble the hits for an already validated condition.

    Returns a fresh list of hit dicts in archive order.
    """
    meter = meter if meter is not None else Meter()
    entity = spec[ENTITY_KEY]
    floor_rank = RANK[spec[FLOOR_KEY]]
    until = spec[WINDOW_KEY]
    limit = spec["limit"]

    key = cache_key(spec)
    cached = cache.get(key)
    if cached is not None:
        ordered_ids = cached
    else:
        records = index["records"]
        survivors = []
        for identifier in index["postings"].get(entity, ()):
            meter.charge(1)
            record = records[identifier]
            if RANK[record["state"]] < floor_rank:
                continue
            if record["at"] > until:
                continue
            survivors.append(identifier)
        survivors.sort(
            key=lambda identifier: (
                -records[identifier]["version"],
                -records[identifier]["at"],
                identifier,
            )
        )
        ordered_ids = tuple(survivors[:limit])
        cache.put(key, ordered_ids)

    return [_hit(index["records"][identifier]) for identifier in ordered_ids]
