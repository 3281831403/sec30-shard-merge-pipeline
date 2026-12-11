"""Print the current value of every counted target next to its threshold.

Run from the repository root::

    python tools/bench.py

The batch is generated here, so the numbers move only when the implementation
moves.  Every line is one target: current value, comparison, threshold, verdict.
"""

from __future__ import annotations

import gc
import json
import random
import re
import sys
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from shardmerge import Meter, index, pipeline  # noqa: E402

CAPACITY = 8
CORPUS = 300
BATCH_BAD = 15
QUERIES = 30
LARGE_CORPUS = 3000
LARGE_BAD = 150
LARGE_QUERIES = 300

ACC_MIN = 0.95
QUERY_OPS_MAX = 1252
QUERY_OPS_ONE_MAX = 1086
WARM_RATIO_MAX = 0.05
INDEX_BYTES_MAX = 13329
BUILD_OPS_MAX = 2190
LARGE_QUERY_OPS_MAX = 95382
LARGE_MEMORY_MAX = 2662668
ACCEPTED_EXPECT = 285
FIELD_COUNT = 11


DELIM = "/"
FIELDS = 5
AT_MIN = 1600000000
AT_MAX = 1900000000
NOTE_MAX = 150
MID_MIN = 1
MID_MAX = 9999
LIMIT_MAX = 40
ENTITY_KEY = "shard"
MID_KEY = "version"
RANK_KEY = "state"
FLOOR_KEY = "min_state"
WINDOW_KEY = "until"
VERSION = "merge-2"
POSITIONAL = ("id", "at", "shard", "version", "state")
ENTITIES = ("shard-ax", "shard-by", "shard-cz", "shard-dw", "shard-ev", "shard-ft", "shard-gu", "shard-hs")
ITEMS = ("bundle-a", "bundle-b", "bundle-c", "bundle-d")
VOCAB = ("merge", "lineage", "epoch", "seal", "copy", "verify", "promote", "retire", "split", "compact", "rebuild", "digest", "batch", "stamp", "chunk", "prune", "scan", "fold", "sweep", "replay", "checksum", "ledger", "cordon", "rejoin")
LADDER = ("frozen", "drained", "live")
WEIGHTS = (0.18, 0.24, 0.58)
RANK = {name: position for position, name in enumerate(LADDER)}
POISON_ENTITY = "shard-poison"
WINDOW_POINTS = (1700004000, 1700008000, 1900000000)

_AT = re.compile(r"[0-9]{10}\Z")
_ENTITY = re.compile(r"[a-z][a-z0-9-]{2,23}")
_MID = re.compile(r"[1-9][0-9]{0,3}")


def row(at, entity, mid, rank, note="merge pending"):
    return "%d/%s/%s/%s/%s" % (at, entity, mid, rank, note)


def crafted_lines():
    """Eight events for one shard; the newest half sits below the floor."""
    entity = ENTITIES[2]
    rows = []
    for position in range(8):
        at = 1700000000 + 100 - position * 10
        rank = LADDER[-1] if position < 4 else LADDER[0]
        rows.append(row(at, entity, position + 1, rank))
    return rows


def bad_lines():
    """Ten lines that must not survive intake."""
    return [
        "not-a-record-line",
        "1700000000/shard-ax/3",
        "1700000000/shard-ax/3/live/merge pending/extra",
        "170000000/shard-ax/3/live/merge pending",
        "1500000000/shard-ax/3/live/merge pending",
        "1950000000/shard-ax/3/live/merge pending",
        "1700000x00/shard-ax/3/live/merge pending",
        "/shard-ax/3/live/merge pending",
        "1700000000/SHARD-AX/3/live/merge pending",
        "1700000000/9shard/3/live/merge pending",
    ]


def malformed_24():
    """Twenty four malformed lines paired with the reason each one earns."""
    entity = ENTITIES[0]
    mid = MID_MIN
    return [
        ("not-a-record-line", "bad_fields"),
        ("1700000000/shard-ax/3", "bad_fields"),
        ("1700000000/shard-ax/3/live/merge pending/extra", "bad_fields"),
        ("170000000/shard-ax/3/live/merge pending", "bad_at"),
        ("1500000000/shard-ax/3/live/merge pending", "bad_at"),
        ("1950000000/shard-ax/3/live/merge pending", "bad_at"),
        ("1700000x00/shard-ax/3/live/merge pending", "bad_at"),
        ("/shard-ax/3/live/merge pending", "bad_at"),
        ("1700000000/SHARD-AX/3/live/merge pending", "bad_shard"),
        ("1700000000/9shard/3/live/merge pending", "bad_shard"),
        ("1700000000/ab/3/live/merge pending", "bad_shard"),
        ("1700000000/zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz/3/live/merge pending", "bad_shard"),
        ("1700000000/shard-ax/0/live/merge pending", "bad_version"),
        ("1700000000/shard-ax/00/live/merge pending", "bad_version"),
        ("1700000000/shard-ax/10000/live/merge pending", "bad_version"),
        ("1700000000/shard-ax/1x/live/merge pending", "bad_version"),
        ("1700000000/shard-ax/3/retired/merge pending", "bad_state"),
        ("1700000000/shard-ax/3//merge pending", "bad_state"),
        ("1700000000/shard-ax/3/Live/merge pending", "bad_state"),
        ("1700000000/shard-ax/3/live/", "empty_note"),
        ("1700000000/shard-ax/3/live/   ", "empty_note"),
        ("1700000000/shard-ax/3/live/	", "empty_note"),
        ("1700000000/shard-ax/3/live/xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", "long_note"),
        ("1700000000/shard-ax/3/live/word word word word word word word word word word word word word word word word word word word word word word word word word word word word word word word word word word word word word word word word ", "long_note")
    ]


def malformed_7():
    """Seven malformed lines of mixed shape."""
    entity = ENTITIES[0]
    mid = MID_MIN
    return [
        "broken-line-without-separators",
        "1700000000/%s/%s/%s" % (entity, mid, LADDER[0]),
        "170000000/%s/%s/%s/note" % (entity, mid, LADDER[0]),
        "1700000000/%s/%s/%s/note" % (entity.upper(), mid, LADDER[0]),
        "1700000000/%s/%s/retired/note" % (entity, mid),
        "1700000000/%s/%s/%s/" % (entity, mid, LADDER[0]),
        "1700000000/%s/%s/%s/" % (entity, mid, LADDER[0]) + "q" * (150 + 10),
    ]


def malformed_5():
    """Five rejected lines, every one of them carrying the poison shard."""
    poison = POISON_ENTITY
    mid = MID_MIN
    return [
        "170000000/%s/%s/%s/note" % (poison, mid, LADDER[0]),
        "1700000000/%s/%s/%s/note" % (poison.upper(), mid, LADDER[0]),
        "1700000000/%s/%s/retired/note" % (poison, mid),
        "1700000000/%s/%s/%s/" % (poison, mid, LADDER[0]),
        "1700000000/%s/%s/%s/note/extra" % (poison, mid, LADDER[0]),
    ]


def extreme_lines():
    """Four accepted boundary rows and eight rejected ones."""
    entity = ENTITIES[3]
    good = [
        row(AT_MIN, entity, MID_MIN, LADDER[-1]),
        row(AT_MAX, entity, MID_MAX, LADDER[0]),
        row(AT_MIN, ENTITIES[4], MID_MIN, LADDER[1]),
        row(AT_MAX, ENTITIES[5], MID_MAX, LADDER[2]),
    ]
    bad = [
        row(AT_MIN - 1, entity, MID_MIN, LADDER[0]),
        row(AT_MAX + 1, entity, MID_MIN, LADDER[0]),
        "1700000000/%s/%s/%s/note" % (entity.upper(), MID_MIN, LADDER[0]),
        "1700000000/%s/%s/retired/note" % (entity, MID_MIN),
        "not-a-record-line",
        "1700000000/%s/%s/%s" % (entity, MID_MIN, LADDER[0]),
        "1700000000/%s/%s/%s/note/extra" % (entity, MID_MIN, LADDER[0]),
        "1700000000/%s/%s/%s/" % (entity, MID_MIN, LADDER[0]) + "x" * (150 + 10),
    ]
    return good, bad


def make_lines(seed, n):
    """Deterministic batch of well formed lines."""
    rng = random.Random(seed)
    at = 1700000000
    lines = []
    for _ in range(n):
        at += rng.randint(17, 57)
        rank = rng.choices(LADDER, weights=WEIGHTS)[0]
        entity = rng.choice(ENTITIES)
        mid = rng.randint(MID_MIN, MID_MAX)
        note = "%s %s merge pending" % (rng.choice(VOCAB), rng.choice(VOCAB))
        lines.append(row(at, entity, mid, rank, note))
    return lines


def batch_with_rejects(seed, total, bad):
    """A batch of ``total`` lines that carries ``bad`` malformed ones."""
    good = make_lines(seed, total - bad)
    half = len(good) // 2
    pool = bad_lines()
    noisy = [pool[position % len(pool)] for position in range(bad)]
    return good[:half] + noisy + good[half:]


def parse_reference(lines):
    """Independent reading of a batch, used as ground truth."""
    records = []
    for line in lines:
        if not isinstance(line, str):
            continue
        parts = line.strip().split(DELIM)
        if len(parts) != FIELDS:
            continue
        at_text, entity, mid_text, rank, note = parts
        if not _AT.match(at_text):
            continue
        if not AT_MIN <= int(at_text) <= AT_MAX:
            continue
        if not _ENTITY.fullmatch(entity):
            continue
        if not _MID.fullmatch(mid_text):
            continue
        if not MID_MIN <= int(mid_text) <= MID_MAX:
            continue
        if rank not in RANK:
            continue
        text = " ".join(note.split())
        if not text or len(text) > NOTE_MAX:
            continue
        records.append(
            {
                "id": len(records),
                "at": int(at_text),
                ENTITY_KEY: entity,
                MID_KEY: int(mid_text),
                RANK_KEY: rank,
                "note": text,
            }
        )
    return records


def reference_hits(records, spec):
    floor = RANK[spec[FLOOR_KEY]]
    hits = [
        {name: record[name] for name in POSITIONAL}
        for record in records
        if record[ENTITY_KEY] == spec[ENTITY_KEY]
        and RANK[record[RANK_KEY]] >= floor
        and record["at"] <= spec["until"]
    ]
    hits.sort(key=lambda item: (-item["version"], -item["at"], item["id"]))
    return hits[: spec["limit"]]


def make_specs(seed, n, limit=5):
    rng = random.Random(seed)
    return [
        {
            ENTITY_KEY: rng.choice(ENTITIES),
            FLOOR_KEY: rng.choice(LADDER),
            "until": rng.choice(WINDOW_POINTS),
            "limit": limit,
        }
        for _ in range(n)
    ]


def busiest_entity(records):
    counts = {}
    for record in records:
        counts[record[ENTITY_KEY]] = counts.get(record[ENTITY_KEY], 0) + 1
    return max(sorted(counts), key=lambda name: counts[name])


def f1(got, want):
    got_ids = {hit["id"] for hit in got}
    want_ids = {hit["id"] for hit in want}
    if not want_ids:
        return 1.0 if not got_ids else 0.0
    if not got_ids:
        return 0.0
    common = len(got_ids & want_ids)
    if not common:
        return 0.0
    precision = common / len(got_ids)
    recall = common / len(want_ids)
    return 2 * precision * recall / (precision + recall)


def ids(hits):
    return [hit["id"] for hit in hits]


def key_of(spec):
    return (spec[ENTITY_KEY], spec[FLOOR_KEY], spec["until"], spec["limit"])


def rows():
    out = []
    lines = batch_with_rejects(1500 + 41, CORPUS, BATCH_BAD)
    reference = parse_reference(lines)

    build_meter = Meter()
    state = pipeline.build(lines, capacity=CAPACITY, meter=build_meter)
    out.append(("ingest+build ops", build_meter.ops, "<=", BUILD_OPS_MAX))

    report = pipeline.summarize(state)
    out.append(("accepted count", report.get("accepted"), "==", ACCEPTED_EXPECT))
    out.append(("rejected count", report.get("rejected"), "==", BATCH_BAD))
    out.append(("summary fields", len(report), "==", FIELD_COUNT))

    try:
        data = index.serialize(state["index"])
        out.append(("serialized bytes", len(data), "<=", INDEX_BYTES_MAX))
    except Exception as exc:
        out.append(("serialized bytes", repr(exc)[:20], "<=", INDEX_BYTES_MAX))

    scores = []
    for spec in make_specs(1500 + 101, QUERIES):
        got = pipeline.search(state, spec).get("hits", [])
        scores.append(f1(got, reference_hits(reference, spec)))
    out.append(("mean f1", round(sum(scores) / len(scores), 4), ">=", ACC_MIN))

    ops_lines = batch_with_rejects(1500 + 21, CORPUS, BATCH_BAD)
    state2 = pipeline.build(ops_lines, capacity=CAPACITY)
    for spec in make_specs(1500 + 31, QUERIES):
        pipeline.search(state2, spec)
    out.append(("query ops", state2["meter"].ops, "<=", QUERY_OPS_MAX))

    state3 = pipeline.build(ops_lines, capacity=CAPACITY)
    for spec in make_specs(1500 + 32, QUERIES, limit=1):
        pipeline.search(state3, spec)
    out.append(("query ops (limit 1)", state3["meter"].ops, "<=", QUERY_OPS_ONE_MAX))

    large_lines = batch_with_rejects(1500 + 71, LARGE_CORPUS, LARGE_BAD)
    large_reference = parse_reference(large_lines)
    large_state = pipeline.build(large_lines, capacity=CAPACITY)
    large_specs = make_specs(1500 + 201, LARGE_QUERIES)
    large_scores = [
        f1(pipeline.search(large_state, spec).get("hits", []),
           reference_hits(large_reference, spec))
        for spec in large_specs
    ]
    out.append(("10x mean f1", round(sum(large_scores) / len(large_scores), 4), ">=", ACC_MIN))
    out.append(("10x query ops", large_state["meter"].ops, "<=", LARGE_QUERY_OPS_MAX))

    memory_lines = batch_with_rejects(1500 + 72, LARGE_CORPUS, LARGE_BAD)
    memory_specs = make_specs(1500 + 202, LARGE_QUERIES)
    gc.collect()
    tracemalloc.start()
    try:
        memory_state = pipeline.build(memory_lines, capacity=CAPACITY)
        for spec in memory_specs[:100]:
            pipeline.search(memory_state, spec)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    out.append(("10x peak memory", peak, "<=", LARGE_MEMORY_MAX))

    state4 = pipeline.build(lines, capacity=CAPACITY)
    warm_specs = [
        {
            ENTITY_KEY: ENTITIES[position % 3],
            FLOOR_KEY: LADDER[(position // 3) % len(LADDER)],
            "until": WINDOW_POINTS[1],
            "limit": 5,
        }
        for position in range(8)
    ]
    before = state4["meter"].ops
    first = [pipeline.search(state4, spec).get("hits", []) for spec in warm_specs]
    first_cost = state4["meter"].ops - before
    before = state4["meter"].ops
    second = [pipeline.search(state4, spec).get("hits", []) for spec in warm_specs]
    second_cost = state4["meter"].ops - before
    ratio = 1.0 if not first_cost else second_cost / first_cost
    out.append(("warm/cold ops ratio", round(ratio, 3), "<=", WARM_RATIO_MAX))
    warm_wrong = sum(
        1
        for spec, hits in zip(warm_specs, second)
        if f1(hits, reference_hits(reference, spec)) < 1.0
    )
    out.append(("warm answers wrong", warm_wrong, "==", 0))

    cold = pipeline.build(lines, capacity=CAPACITY)
    mismatches = 0
    for spec in make_specs(1500 + 105, 12):
        want = reference_hits(reference, spec)
        a = pipeline.search(cold, spec).get("hits", [])
        b = pipeline.search(cold, spec).get("hits", [])
        if a != b or f1(a, want) < 1.0:
            mismatches += 1
    out.append(("consistency mismatches", mismatches, "==", 0))

    malformed_state = pipeline.build(bad_lines())
    bad_report = pipeline.summarize(malformed_state)
    out.append(("malformed rejected", bad_report.get("rejected"), "==", len(bad_lines())))

    probe = pipeline.build(make_lines(1500 + 22, 60), capacity=CAPACITY)
    snapshot = (pipeline.text(probe), index.serialize(probe["index"]))
    invalid = [
        {ENTITY_KEY: ENTITIES[0].upper(), FLOOR_KEY: LADDER[0], WINDOW_KEY: WINDOW_POINTS[2], "limit": 5},
        {ENTITY_KEY: ENTITIES[0], FLOOR_KEY: "retired", WINDOW_KEY: WINDOW_POINTS[2], "limit": 5},
        {ENTITY_KEY: ENTITIES[0], FLOOR_KEY: LADDER[0], WINDOW_KEY: WINDOW_POINTS[2], "limit": 0},
        {ENTITY_KEY: ENTITIES[0], FLOOR_KEY: LADDER[0], WINDOW_KEY: WINDOW_POINTS[2], "limit": 41},
        {ENTITY_KEY: ENTITIES[0], FLOOR_KEY: LADDER[0], WINDOW_KEY: WINDOW_POINTS[2], "limit": True},
        {ENTITY_KEY: ENTITIES[0], FLOOR_KEY: LADDER[0], WINDOW_KEY: WINDOW_POINTS[2], "limit": "5"},
        {ENTITY_KEY: "", FLOOR_KEY: LADDER[0], WINDOW_KEY: WINDOW_POINTS[2], "limit": 5},
        {ENTITY_KEY: 7, FLOOR_KEY: LADDER[0], WINDOW_KEY: WINDOW_POINTS[2], "limit": 5},
        {ENTITY_KEY: ENTITIES[0], FLOOR_KEY: LADDER[0], WINDOW_KEY: "1900000000", "limit": 5},
        {ENTITY_KEY: ENTITIES[0], FLOOR_KEY: LADDER[0], "limit": 5},
        {ENTITY_KEY: ENTITIES[0], FLOOR_KEY: LADDER[0], WINDOW_KEY: WINDOW_POINTS[2], "limit": 5, "extra": 1},
        "not a condition",
    ]
    leaked = 0
    for spec in invalid:
        try:
            answer = pipeline.search(probe, spec)
            if answer.get("ok"):
                leaked += 1
        except Exception:
            leaked += 1
    out.append(("bad requests accepted", leaked, "==", 0))
    moved = 0
    try:
        if (pipeline.text(probe), index.serialize(probe["index"])) != snapshot:
            moved = 1
    except Exception:
        moved = 1
    out.append(("rejected state untouched", moved, "==", 0))

    one = pipeline.build(make_lines(1500 + 23, 200), capacity=CAPACITY)
    two = pipeline.build(make_lines(1500 + 23, 200), capacity=CAPACITY)
    same_bytes = index.serialize(one["index"]) == index.serialize(two["index"])
    out.append(("identical bytes", 1 if same_bytes else 0, "==", 1))
    same_text = pipeline.text(one) == pipeline.text(two)
    out.append(("identical summary", 1 if same_text else 0, "==", 1))
    return out


def main():
    print("%-24s %14s %5s %-12s %s" % ("target", "value", "", "threshold", "verdict"))
    failures = 0
    try:
        measured = rows()
    except Exception as exc:  # pragma: no cover - the initial build can raise
        print("measurement failed: %r" % (exc,))
        return 1
    for name, value, op, limit in measured:
        if op == "<=":
            ok = value <= limit
        elif op == ">=":
            ok = value >= limit
        else:
            ok = value == limit
        failures += 0 if ok else 1
        print(
            "%-24s %14s %5s %-12s %s"
            % (name, value, "", op + " " + str(limit), "PASS" if ok else "FAIL")
        )
    print("\n%d/%d targets met" % (len(measured) - failures, len(measured)))
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
