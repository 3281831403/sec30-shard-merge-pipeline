"""Shard merge pipeline package.

Stages exchange plain dicts, and the shapes below are the contract; they do not
move between versions:

    Record = {"id": int, "at": int, "shard": str, "version": int, "state": str, "note": str}
    Hit    = {"id": int, "at": int, "shard": str, "version": int, "state": str}
    Spec   = {"shard": str, "min_state": str, "until": int, "limit": int}

A condition limit stops at 40, and an event time must sit inside
[1600000000, 1900000000].

Work is counted in abstract units: a stage charges for every item it examines.
A caller may hand in a meter; otherwise the stage charges a throw-away one, so
nothing depends on module level state and a replay costs the same every time.
"""

from __future__ import annotations

__all__ = ["Meter", "__version__", "VERSION", "LADDER", "RANK",
           "ENTITY_KEY", "MID_KEY", "RANK_KEY", "FLOOR_KEY", "WINDOW_KEY",
           "LIMIT_MAX", "POSITIONAL", "AT_MIN", "AT_MAX", "NOTE_MAX"]

__version__ = "merge-2"
VERSION = "merge-2"

LADDER = ("frozen", "drained", "live")
RANK = {name: position for position, name in enumerate(LADDER)}
ENTITY_KEY = "shard"
MID_KEY = "version"
RANK_KEY = "state"
FLOOR_KEY = "min_state"
WINDOW_KEY = "until"
LIMIT_MAX = 40
POSITIONAL = ("id", "at", "shard", "version", "state")

#: Inclusive bounds for an event timestamp accepted at intake.
AT_MIN = 1600000000
AT_MAX = 1900000000
NOTE_MAX = 150


class Meter:
    """Accumulates abstract work units."""

    __slots__ = ("ops",)

    def __init__(self):
        self.ops = 0

    def charge(self, units=1):
        units = int(units)
        if units > 0:
            self.ops += units

    def reset(self):
        self.ops = 0

    def __repr__(self):  # pragma: no cover - debugging aid
        return "Meter(ops=%d)" % self.ops
