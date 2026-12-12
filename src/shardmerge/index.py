"""Lookup structures over accepted snapshots.

Postings are filed under the shard and every event is also filed under a
numeric rank for its state name so a floor question never has to compare
strings.  All three ladder names map to their real position; an unknown name
(which intake never admits) falls back to the lowest rank.

The package export is a compact, self-describing JSON document.  It projects
only the positional hit columns (the query contract) and encodes shard/state
names through small vocabularies, which keeps the whole catalog far under the
export byte budget while restoring every id a query can return.  Encoding is
canonical (compact separators, sorted keys, no clock or random stamp), so two
replays of the same batch produce byte-identical exports and
``serialize(deserialize(serialize(x)))`` is the same bytes.

One unit is charged per event filed.
"""

from __future__ import annotations

import json

from . import ENTITY_KEY, LADDER, MID_KEY, RANK, RANK_KEY, Meter

_MAGIC = "MRG1"
_FORMAT = "pos1"

_RANK = dict(RANK)


def rank_of(name):
    """Numeric rank for a level name; unknown names sort with the lowest one."""
    return _RANK.get(name, 0)


def _structure(records, postings):
    ranks = [rank_of(record[RANK_KEY]) for record in records]
    by_floor = {rank: [] for rank in range(len(LADDER))}
    for record, rank in zip(records, ranks):
        by_floor[rank].append(record["id"])
    return {
        "records": records,
        "postings": dict(postings),
        "ranks": ranks,
        "by_floor": by_floor,
        "vocab": sorted(postings),
    }


def build(records, meter=None):
    """Build the lookup structures; one unit is charged per event filed."""
    meter = meter if meter is not None else Meter()
    postings = {}
    for record in records:
        meter.charge(1)
        postings.setdefault(record[ENTITY_KEY], []).append(record["id"])
    return _structure(records, postings)


def serialize(index):
    """Write the positional catalog as canonical compact JSON bytes."""
    records = index["records"]
    shards = sorted({record[ENTITY_KEY] for record in records})
    shard_index = {name: position for position, name in enumerate(shards)}

    rows = []
    for record in records:
        rows.append(
            [
                int(record["at"]),
                shard_index[record[ENTITY_KEY]],
                int(record[MID_KEY]),
                rank_of(record[RANK_KEY]),
            ]
        )

    payload = {
        "magic": _MAGIC,
        "fmt": _FORMAT,
        "shards": shards,
        "states": list(LADDER),
        "rows": rows,
    }
    return json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")


def deserialize(data):
    """Rebuild lookup structures from :func:`serialize` output."""
    payload = json.loads(data.decode("utf-8"))
    if not isinstance(payload, dict) or payload.get("magic") != _MAGIC:
        raise ValueError("unknown payload")
    if payload.get("fmt") != _FORMAT:
        raise ValueError("unsupported export format")
    shards = payload["shards"]
    states = payload["states"]
    if list(states) != list(LADDER):
        raise ValueError("unknown state ladder")

    records = []
    postings = {}
    for identifier, row in enumerate(payload["rows"]):
        at, shard_pos, version, state_pos = row
        entity = shards[shard_pos]
        state = states[state_pos]
        record = {
            "id": identifier,
            "at": int(at),
            ENTITY_KEY: entity,
            MID_KEY: int(version),
            RANK_KEY: state,
        }
        records.append(record)
        postings.setdefault(entity, []).append(identifier)
    return _structure(records, postings)
