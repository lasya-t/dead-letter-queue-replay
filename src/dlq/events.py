"""Plan-change orders on a Redis Stream. Most are fine; some are not, in different ways.

- bad JSON          a producer bug truncated the payload: never processable
- unknown plan      'unlimited-5g' launched before the consumer's plan table was updated: fixable later
- missing field     no subscriber id: never processable
- downstream outage the provisioning API is down for a while: every message fails, then works again
"""
from __future__ import annotations

import json
import os
import random

import redis

STREAM, GROUP, DLQ = "orders", "provisioning", "orders.dlq"
PLANS = {"basic", "plus", "max"}


def client() -> redis.Redis:
    return redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6390/0"), decode_responses=True)


def reset(r) -> None:
    r.delete(STREAM, DLQ)
    r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)


def produce(r, n: int = 3_000, seed: int = 0) -> dict:
    rng = random.Random(seed)
    kinds = {"ok": 0, "bad json": 0, "unknown plan": 0, "missing field": 0}
    for i in range(n):
        ev = {"event_id": f"o-{i:06d}", "subscriber": rng.randint(1, 10_000), "plan": rng.choice(sorted(PLANS))}
        x = rng.random()
        if x < 0.004:
            payload, kind = json.dumps(ev)[:-7], "bad json"
        elif x < 0.020:
            ev["plan"] = "unlimited-5g"
            payload, kind = json.dumps(ev), "unknown plan"
        elif x < 0.024:
            del ev["subscriber"]
            payload, kind = json.dumps(ev), "missing field"
        else:
            payload, kind = json.dumps(ev), "ok"
        kinds[kind] += 1
        r.xadd(STREAM, {"payload": payload})
    return kinds
