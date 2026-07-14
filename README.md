# tx-pipeline

Small pipeline for transaction events: an HTTP API accepts events and pushes
them onto a Redis Stream, a worker consumes them, dedupes by `id`, converts
the amount to USD and writes the result to Postgres.

```
client --POST /events--> api --XADD--> redis stream --XREADGROUP--> worker --INSERT--> postgres
                                                                      |
                                                                      +--GET /rates--> rates (mock FX)
```

`rates` stands in for an external FX provider. It's a separate container on
purpose: you can stop it and watch the worker deal with a dead downstream
for real, instead of taking my word for it.

## Running it

```bash
docker compose up --build
```

Send an event:

```bash
curl -X POST http://localhost:8000/events \
  -H 'content-type: application/json' \
  -d '{"id":"tx-1","user_id":"alice","amount":"100.00","currency":"EUR","timestamp":"2026-07-13T10:00:00Z"}'
```

Note that `amount` has to be a string. A JSON number goes through float64 in
every JSON parser on the way and I don't want floats anywhere near money, so
the API rejects numeric amounts with a 422.

Read it back:

```bash
curl http://localhost:8000/users/alice/summary
curl 'http://localhost:8000/users/alice/transactions?from=2026-07-01T00:00:00Z&limit=50&offset=0'
```

There's a small event generator for playing around (stdlib only, no venv
needed); `--dupes 0.1` sends 10% of the events twice to exercise the dedup:

```bash
python3 scripts/send_events.py --count 1000 --dupes 0.1
```

And the actual point of the exercise, killing a dependency:

```bash
docker compose stop rates        # or: docker compose stop postgres
python3 scripts/send_events.py --count 20
docker compose logs -f worker    # retries with growing backoff
docker compose start rates       # queue drains, nothing lost
```

## Tests

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/pytest
```

Covers dedup, conversion (rounding, precision, unknown currencies),
event validation and the backoff math.

## Why Redis Streams

What I needed from the queue: explicit acks, redelivery of unacked
messages, and a way for a live consumer to take over messages from a dead
one. Without those, "don't lose events" is hand-waving. Redis Streams has
all three (XACK, the XREADGROUP history cursor, XAUTOCLAIM) in one small
container, and with AOF on the queue survives restarts.

Kafka is the answer at serious scale, but for 100/s with bursts to 1k/s
it's a lot of operational weight for zero benefit. RabbitMQ would work too,
I just couldn't name a thing it buys me for this particular problem.

Known weakness: AOF gets fsynced roughly once per second (everysec), so a
hard redis crash can eat up to ~1s of acknowledged events. Accepted at this
scale, listed under trade-offs.

## Delivery semantics: at-least-once

I went with at-least-once plus idempotent writes, which ends up
effectively-once in the store. True exactly-once between separate systems
isn't really achievable - the worker can always crash after the INSERT but
before the XACK, no protocol fixes that. So:

1. the worker acks an entry only after the row is in Postgres
2. a crash in between means redelivery
3. the redelivered INSERT hits `ON CONFLICT (id) DO NOTHING` and is a no-op

Duplicates are harmless wherever they come from: client retries, redelivery
after a crash, two workers racing. The unique constraint is the single
source of truth for "already seen this id", so dedup survives worker
restarts too - nothing lives in worker memory. If the same id arrives with
a different payload, the first write wins.

## When things break

- rates or postgres down: processing raises, the entry stays unacked in the
  stream, the worker sleeps with exponential backoff (0.5s doubling up to a
  30s cap, with jitter) and retries. Nothing is dropped, throughput just
  stalls until the dependency comes back.
- worker crashes mid-batch: its unacked entries sit in the pending list,
  any other consumer picks them up via XAUTOCLAIM once they've been idle
  for 60s.
- redis down: ingest returns 503 and the producer is expected to retry.
  There is deliberately no buffering inside the API (see trade-off below).
- postgres down on the read path: 503 within ~5s (pool checkout timeout)
  instead of a hanging request. Both clients also have socket timeouts, so
  a hung dependency fails like a dead one instead of pinning threads.
- poison events (unparseable payload, a currency nobody has a rate for,
  values that don't fit the schema): retrying won't fix these, they go to a
  dead-letter stream `events:dead` with the error attached and the queue
  keeps moving.
- rate lookups are cached for 60s so the FX service isn't hit per event.
  If the cache is stale and the service is down, processing blocks - I'd
  rather delay events than convert them with rates of unknown age.

## The main trade-off

The API does not buffer events when redis is down, it returns 503 and puts
the retry on the producer. I could accept writes into some local fallback
buffer instead, but then every API replica becomes a tiny stateful queue
with its own durability and recovery story - the exact problem the real
queue exists to solve, duplicated in n places. A clear 503 is simpler and
more honest. The price: ingest availability is tied to redis availability.

Smaller ones:

- the stream is not capped at ingest. XADD MAXLEN would quietly throw away
  the oldest *unprocessed* events during a long outage, which is about the
  worst possible behaviour. Instead the worker trims entries that are
  already delivered and acked (XTRIM MINID up to the oldest still-pending
  entry, every 60s). Memory stays bounded in normal operation and grows
  with the backlog during an outage - that's what queue_backlog is for.
- pagination is plain LIMIT/OFFSET, deep pages get slow.

## What I'd change at 10x load (1k/s sustained, 10k/s bursts)

- batch the writes. One INSERT per event falls over first. Read a batch
  from the stream, one multi-row insert, ack the whole batch. Probably an
  order of magnitude right there.
- more workers, sharded streams. Consumer groups already let me add workers
  with no code changes, but a single stream is ordered, so past some point
  I'd shard into N streams by hash(user_id) - keeps per-user ordering.
- keyset pagination (`WHERE (timestamp, id) < (last_ts, last_id)`) instead
  of OFFSET.
- pre-aggregated summaries. SUM over a user's whole history on every
  request doesn't age well; keep a running total per user, updated in the
  same transaction as the insert.
- backpressure at ingest once queue_backlog passes a threshold, instead of
  letting redis absorb the entire outage.
- kafka, once someone actually asks for replay, multiple consumer groups or
  cross-DC replication.
- partition the transactions table by month, read replicas for the reads.

## Metrics

Prometheus text format in two places:

- api, `http://localhost:8000/metrics`: `events_received_total`,
  `queue_backlog` (undelivered + pending, i.e. consumer lag) and `redis_up`
  (when it's 0, queue_backlog is a stale last-known value).
- worker, `http://localhost:9100/metrics`: `events_processed_total`,
  `events_duplicate_total`, `events_failed_total`,
  `events_dead_lettered_total`.

queue_backlog is the one to alert on: it growing means the worker is down
or a downstream is failing.

## API

- `POST /events` - body `{id, user_id, amount, currency, timestamp}`.
  202 accepted, 422 validation, 503 queue down. amount is a decimal string.
- `GET /users/{user_id}/summary` - `{transaction_count, total_usd}`
- `GET /users/{user_id}/transactions?from=&to=&limit=&offset=` - newest
  first
- `GET /metrics`, `GET /health`

Money is Decimal end to end; in JSON it's always strings.
