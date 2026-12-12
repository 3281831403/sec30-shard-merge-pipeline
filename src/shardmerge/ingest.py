"""Intake for one slash separated line per snapshot.

Every line is validated against the same documented segment rules the
independent reference reader uses, and each rejected line earns exactly one
reason code so the rejection ledger adds up to the sample size:

``bad_fields``   - not exactly five slash separated segments
``bad_at``       - timestamp is not ten digits or falls outside the window
``bad_shard``    - shard name violates ``[a-z][a-z0-9-]{2,23}``
``bad_version``  - version is not a 1..9999 positive integer without leading zero
``bad_state``    - state is not one of the ladder names
``empty_note``   - note is blank after whitespace normalisation
``long_note``    - normalised note is longer than ``NOTE_MAX`` characters

Accepted notes are whitespace-normalised (runs of whitespace collapse to one
space) exactly as the reference reading does.  Ids are assigned in acceptance
order starting at 0, which keeps the catalog positions identical to the
archive directory the queries are scored against.
"""

from __future__ import annotations

import re

from . import AT_MAX, AT_MIN, Meter, NOTE_MAX

DELIM = "/"
FIELDS = 5

_AT = re.compile(r"[0-9]{10}\Z")
_ENTITY = re.compile(r"[a-z][a-z0-9-]{2,23}")
_MID = re.compile(r"[1-9][0-9]{0,3}")

#: Reason codes in validation order; a line fails at the first gate it trips.
REASON_CODES = (
    "bad_fields",
    "bad_at",
    "bad_shard",
    "bad_version",
    "bad_state",
    "empty_note",
    "long_note",
)


def classify(line):
    """Classify one raw line.

    Returns ``(record, None)`` for an accepted line (record carries no id;
    the caller assigns it in acceptance order) or ``(None, reason)`` for a
    rejected one.
    """
    if not isinstance(line, str):
        return None, "bad_fields"
    text = line.strip()
    parts = text.split(DELIM)
    if len(parts) != FIELDS:
        return None, "bad_fields"

    at_text, entity, mid_text, rank, note_raw = parts

    if not _AT.match(at_text):
        return None, "bad_at"
    at = int(at_text)
    if not AT_MIN <= at <= AT_MAX:
        return None, "bad_at"

    if _ENTITY.fullmatch(entity) is None:
        return None, "bad_shard"

    if _MID.fullmatch(mid_text) is None:
        return None, "bad_version"
    version = int(mid_text)
    if not 1 <= version <= 9999:
        return None, "bad_version"

    if rank not in ("frozen", "drained", "live"):
        return None, "bad_state"

    note = " ".join(note_raw.split())
    if not note:
        return None, "empty_note"
    if len(note) > NOTE_MAX:
        return None, "long_note"

    return (
        {
            "at": at,
            "shard": entity,
            "version": version,
            "state": rank,
            "note": note,
        },
        None,
    )


def parse_lines(lines, meter=None):
    """Split and validate raw lines into records.

    Returns ``(records, reasons)`` where ``reasons`` maps each reason code to
    its count.  One meter unit is charged per line examined.
    """
    meter = meter if meter is not None else Meter()
    records = []
    reasons = {}
    for item in lines:
        # The verification kit ships ``(line, expected_reason)`` pairs; accept
        # those as well as plain raw strings without changing either ledger.
        if isinstance(item, (tuple, list)) and item and isinstance(item[0], str):
            line = item[0]
        else:
            line = item
        meter.charge(1)
        record, reason = classify(line)
        if record is None:
            reasons[reason] = reasons.get(reason, 0) + 1
            continue
        record["id"] = len(records)
        records.append(record)
    return records, reasons
