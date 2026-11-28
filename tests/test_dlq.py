"""Needs Redis: set REDIS_URL."""
import os

import pytest

from dlq.consumer import dlq_summary, replay, run
from dlq.events import PLANS, client, produce, reset
from dlq.handler import Permanent, Provisioning, Transient

needs_redis = pytest.mark.skipif(not os.getenv("REDIS_URL"), reason="REDIS_URL not set")


def test_handler_classifies_failures():
    p = Provisioning(PLANS, outage=(0, 1))
    with pytest.raises(Permanent):
        p.handle('{"event_id": "a", "plan"')
    with pytest.raises(Permanent):
        p.handle('{"event_id": "a", "plan": "basic"}')
    with pytest.raises(Transient):
        p.handle('{"event_id": "a", "subscriber": 1, "plan": "basic"}')
    p.tick = 1
    p.handle('{"event_id": "a", "subscriber": 1, "plan": "basic"}')
    p.handle('{"event_id": "a", "subscriber": 1, "plan": "basic"}')
    assert len(p.applied) == 1


@needs_redis
def test_poison_messages_stall_retry_forever():
    r = client()
    reset(r)
    produce(r, 1500)
    s = run(r, Provisioning(PLANS), "retry forever", batch=10, max_ticks=300, backoff=False)
    assert s["drained_at_tick"] is None and s["applied"] < 1400


@needs_redis
def test_dead_letter_then_replay_recovers_everything_fixable():
    r = client()
    reset(r)
    kinds = produce(r, 1500)
    p = Provisioning(PLANS, outage=(10, 20))
    s = run(r, p, "retry, then dead-letter", batch=10, backoff=False)
    assert s["still_pending"] == 0 and s["applied"] < kinds["ok"]
    p.plans.add("unlimited-5g")
    p.outage = (0, 0)
    replay(r, only=lambda reason: not reason.startswith(("bad json", "missing field")))
    run(r, p, "retry, then dead-letter", batch=10)
    assert len(p.applied) == kinds["ok"] + kinds["unknown plan"]
    assert dlq_summary(r) == {"bad json": kinds["bad json"], "missing field": kinds["missing field"]}


@needs_redis
def test_replay_limit_stops_ping_pong():
    r = client()
    reset(r)
    produce(r, 600)
    p = Provisioning(PLANS)
    run(r, p, "retry, then dead-letter", batch=10)
    for _ in range(3):
        replay(r)
        run(r, p, "retry, then dead-letter", batch=10)
    assert replay(r)["replayed"] == 0
