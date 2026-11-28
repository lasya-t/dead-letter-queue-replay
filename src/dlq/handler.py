"""Applying a plan change, with the ways it can fail."""
from __future__ import annotations

import json


class Permanent(Exception):
    """Retrying won't help: the message itself is wrong (or the code doesn't understand it yet)."""


class Transient(Exception):
    """Retrying later will help: something downstream is unavailable."""


class Provisioning:
    def __init__(self, plans: set[str], outage: tuple[int, int] = (0, 0)):
        self.plans = set(plans)
        self.outage = outage
        self.applied: dict[str, str] = {}   # event_id -> plan; the downstream system's state
        self.calls = 0
        self.tick = 0

    def handle(self, payload: str) -> None:
        self.calls += 1
        try:
            ev = json.loads(payload)
        except json.JSONDecodeError as e:
            raise Permanent(f"bad json: {e.msg}") from None
        if "subscriber" not in ev:
            raise Permanent("missing field: subscriber")
        if ev["plan"] not in self.plans:
            raise Permanent(f"unknown plan: {ev['plan']}")
        if self.outage[0] <= self.tick < self.outage[1]:
            raise Transient("provisioning API returned 503")
        # applying the same event twice is a no-op, so a replay can't double-apply
        self.applied.setdefault(ev["event_id"], ev["plan"])
