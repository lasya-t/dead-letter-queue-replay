from __future__ import annotations

import pandas as pd

from dlq.consumer import dlq_summary, replay, run
from dlq.events import PLANS, client, produce, reset
from dlq.handler import Provisioning

OUTAGE = (40, 56)  # the provisioning API is down for 16 ticks


def policies() -> pd.DataFrame:
    rows = []
    for policy, backoff in (("retry forever", False), ("retry forever", True), ("drop on error", True),
                            ("retry, then dead-letter", False), ("retry, then dead-letter", True)):
        r = client()
        reset(r)
        kinds = produce(r)
        s = run(r, Provisioning(PLANS, OUTAGE), policy, backoff=backoff)
        rows.append({"policy": policy, "backoff": backoff, "good_orders": kinds["ok"], "applied": s["applied"],
                     "good_orders_lost": kinds["ok"] - s["applied"] - s["still_pending"] if policy == "drop on error" else 0,
                     "still_pending": s["still_pending"], "dead_lettered": s["dead_lettered"],
                     "drained_by_tick": s["drained_at_tick"] if s["drained_at_tick"] is not None else "never (400+)",
                     "handler_calls": s["handler_calls"], "dlq": dlq_summary(r) or "-"})
    return pd.DataFrame(rows)


def fix_and_replay() -> pd.DataFrame:
    """Dead-letter during the outage without backoff, then ship the plan fix and replay what can now work."""
    r = client()
    reset(r)
    produce(r)
    prov = Provisioning(PLANS, OUTAGE)
    run(r, prov, "retry, then dead-letter", backoff=False)
    steps = [{"step": "after the first run", "applied": len(prov.applied), "dlq": dlq_summary(r)}]
    prov.plans.add("unlimited-5g")  # the plan table is updated
    prov.outage = (0, 0)
    rep = replay(r, only=lambda reason: not reason.startswith(("bad json", "missing field")))
    run(r, prov, "retry, then dead-letter")
    steps.append({"step": f"fix shipped, {rep['replayed']} replayed", "applied": len(prov.applied), "dlq": dlq_summary(r)})
    # replaying everything again: the unfixable ones fail, return to the DLQ, and stop at the replay limit
    rep2 = replay(r)
    run(r, prov, "retry, then dead-letter")
    rep3 = replay(r)
    steps.append({"step": f"replay all ({rep2['replayed']} sent back, then {rep3['replayed']} on a second try)",
                  "applied": len(prov.applied), "dlq": dlq_summary(r)})
    return pd.DataFrame(steps)
