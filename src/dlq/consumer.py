"""One consumer, three policies for a message that fails. Time moves in ticks so runs are repeatable."""
from __future__ import annotations

import json

from dlq.events import DLQ, GROUP, STREAM
from dlq.handler import Permanent, Transient

MAX_TRIES = 6


def run(r, prov, policy: str, batch: int = 20, max_ticks: int = 400, backoff: bool = True) -> dict:
    """policy: 'retry forever' | 'drop on error' | 'retry, then dead-letter'."""
    tries: dict[str, int] = {}
    due: dict[str, int] = {}
    stats = {"lost": 0, "dead_lettered": 0, "drained_at_tick": None}
    for tick in range(max_ticks):
        prov.tick = tick
        _, pending, _ = r.xautoclaim(STREAM, GROUP, "c1", min_idle_time=0, start_id="0-0", count=1000)
        retry = [(sid, m) for sid, m in pending if due.get(sid, 0) <= tick][:batch]
        room = batch - len(retry)
        fresh = (r.xreadgroup(GROUP, "c1", {STREAM: ">"}, count=room) or [[None, []]])[0][1] if room else []
        msgs = retry + fresh
        if not msgs and not pending:
            stats["drained_at_tick"] = tick
            break
        for sid, m in msgs:
            tries[sid] = tries.get(sid, 0) + 1
            try:
                prov.handle(m["payload"])
                r.xack(STREAM, GROUP, sid)
            except (Permanent, Transient) as e:
                permanent = isinstance(e, Permanent)
                if policy == "drop on error":
                    r.xack(STREAM, GROUP, sid)
                    stats["lost"] += 1
                elif policy == "retry, then dead-letter" and (permanent or tries[sid] >= MAX_TRIES):
                    reason = str(e) if permanent else f"gave up after {tries[sid]} tries: {e}"
                    r.xadd(DLQ, {"payload": m["payload"], "reason": reason, "source_id": sid,
                                 "replays": m.get("replays", "0")})
                    r.xack(STREAM, GROUP, sid)
                    stats["dead_lettered"] += 1
                else:
                    # leave it pending; with backoff wait 1, 2, 4 ... ticks before the next try
                    due[sid] = tick + (2 ** min(tries[sid] - 1, 6) if backoff else 1)
    stats["still_pending"] = r.xpending(STREAM, GROUP)["pending"]
    stats["applied"] = len(prov.applied)
    stats["handler_calls"] = prov.calls
    return stats


def dlq_summary(r) -> dict[str, int]:
    out: dict[str, int] = {}
    for _, m in r.xrange(DLQ):
        key = m["reason"].split(":")[0] if not m["reason"].startswith("gave up") else "gave up (transient)"
        out[key] = out.get(key, 0) + 1
    return out


def replay(r, only=lambda reason: True, max_replays: int = 1) -> dict:
    """Move dead letters back onto the main stream. Each keeps a replay count so a message that keeps failing
    can't bounce between the two streams forever."""
    moved = kept = 0
    for did, m in r.xrange(DLQ):
        n = int(m.get("replays", "0"))
        if only(m["reason"]) and n < max_replays:
            r.xadd(STREAM, {"payload": m["payload"], "replays": str(n + 1)})
            r.xdel(DLQ, did)
            moved += 1
        else:
            kept += 1
    return {"replayed": moved, "left_in_dlq": kept}


def expected_ok(payloads, plans) -> int:
    n = 0
    for p in payloads:
        try:
            ev = json.loads(p)
        except json.JSONDecodeError:
            continue
        n += "subscriber" in ev and ev["plan"] in plans
    return n
