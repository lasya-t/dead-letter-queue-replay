# dead-letter-queue-replay

What a stream consumer should do with a message it can't process: retry it, drop it, or set it aside in a
dead-letter queue (DLQ) and fix it later. Plan-change orders flow through a Redis Stream to a provisioning
service. The tracker listed Kafka; Redis Streams has the same model of consumer groups, pending messages and
claiming, and needs no broker cluster.

## The orders

3,000 orders, of which 82 are bad in different ways, plus an outage:

| problem | count | fixable? |
|---|---|---|
| bad JSON (a producer bug truncated it) | 17 | never |
| missing subscriber id | 16 | never |
| unknown plan `unlimited-5g` (launched before the consumer's plan table was updated) | 49 | yes, once the table is updated |
| provisioning API down for ticks 40–55 | every order in that window | yes, by waiting |

Time moves in ticks, 20 messages per tick, so runs repeat exactly. Failures are either **permanent** (the
message is wrong, or the code doesn't understand it yet) or **transient** (downstream is unavailable).

## Results

`python -m dlq` (needs `REDIS_URL`).

| policy | backoff | good orders applied (of 2,918) | lost | stuck pending | dead-lettered | drained by tick |
|---|---|---|---|---|---|---|
| retry forever | no | **566** | 0 | 20 | 0 | **never** |
| retry forever | yes | 2,918 | 0 | 82 | 0 | never |
| drop on error | – | 2,607 | **311** | 0 | 0 | 150 |
| retry, then dead-letter | no | 2,878 | 0 | 0 | 122 | 164 |
| retry, then dead-letter | yes | **2,918** | 0 | 0 | 82 | 166 |

- **Retrying forever stalls the stream.** Without backoff, the bad messages are retried every tick. Once 20 of
  them are pending, they fill every batch and the consumer never reads another new order: 566 applied, then
  nothing. Backoff spreads the retries out so good orders keep flowing, but 82 messages stay pending forever and
  the stream never drains.
- **Dropping on error loses real orders.** It never stalls, but every order that arrived during the 16-tick
  outage is acknowledged and thrown away: 311 good plan changes lost with no record.
- **Dead-lettering with a reason keeps the stream moving and loses nothing.** Each bad message goes to
  `orders.dlq` with its error, original payload and source id, and is acknowledged. With backoff (1, 2, 4 …
  ticks, up to 6 tries) the outage passes before the retries run out, and only the 82 really bad messages end up in
  the DLQ. Without backoff, 40 orders exhausted their tries during the outage and were dead-lettered as
  "gave up (transient)", which is still recoverable.

**Fix and replay** (starting from the no-backoff run, so the DLQ holds both kinds):

| step | applied | DLQ |
|---|---|---|
| after the first run | 2,878 | bad JSON 17, missing field 16, unknown plan 49, gave up (transient) 40 |
| plan table updated, 89 replayed | **2,967** | bad JSON 17, missing field 16 |
| replay everything again | 2,967 | bad JSON 17, missing field 16 |

The DLQ grouped by reason says what to fix. After updating the plan table, replaying the fixable ones applied
all 49 new-plan orders and the 40 outage orders. A replay can't double-apply anything, because the handler
ignores an `event_id` it has already applied. Replaying the unfixable 33 sends them straight back. Each dead
letter carries a replay count and stops after one replay, so they can't bounce between the two streams forever.

## Layout

```
src/dlq/events.py       the orders and the Redis stream
src/dlq/handler.py      provisioning, with permanent and transient failures, idempotent by event_id
src/dlq/consumer.py     the three policies, dead-lettering, DLQ summary, replay with a limit
src/dlq/experiments.py  the tables above
tests/                  pytest (needs REDIS_URL for most)
```

## Run

```
pip install -r requirements.txt
export REDIS_URL=redis://localhost:6379/0
PYTHONPATH=src python -m dlq
pytest -q
```
