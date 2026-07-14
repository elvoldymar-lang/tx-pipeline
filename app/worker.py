"""Queue consumer: reads events from the redis stream, converts to USD,
writes to Postgres.

At-least-once: an entry is XACKed only after the row is stored (or turned
out to be a duplicate / went to the DLQ). Crash before the ack -> redelivery
-> the unique id constraint makes the second insert a no-op. Transient
failures (db or rates down) retry forever with backoff; hopeless events go
to the events:dead stream so they don't block the queue.
"""

import logging
import signal
import socket
import time

import psycopg
import redis
from prometheus_client import Counter, start_http_server
from pydantic import ValidationError

from app import settings
from app.backoff import Backoff
from app.currency import UnknownCurrencyError
from app.models import Event
from app.processor import process_event
from app.rates_client import RateProvider
from app.storage import PostgresStore

log = logging.getLogger("worker")

PROCESSED = Counter("events_processed_total", "Events converted and stored")
DUPLICATES = Counter("events_duplicate_total", "Events skipped as duplicates")
FAILURES = Counter("events_failed_total", "Failed processing attempts (will retry)")
DEAD_LETTERED = Counter("events_dead_lettered_total", "Events moved to the DLQ")

# errors that no amount of retrying will fix -> dead-letter queue.
# deliberately narrow: anything unexpected is treated as transient and
# retried, because retrying too much beats dropping an event
PERMANENT_ERRORS = (ValidationError, UnknownCurrencyError, psycopg.DataError)

running = True


def _stop(signum, frame):
    global running
    running = False


def ensure_group(r: redis.Redis) -> None:
    try:
        r.xgroup_create(settings.STREAM, settings.GROUP, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def fetch_batch(r: redis.Redis, consumer: str) -> list:
    """Pick the next entries to work on, in order of priority:

    1. entries stuck with dead/stalled consumers (XAUTOCLAIM)
    2. our own pending entries, i.e. earlier attempts that failed
    3. new entries (blocks up to BLOCK_MS when the stream is idle)
    """
    resp = r.xautoclaim(
        settings.STREAM, settings.GROUP, consumer,
        min_idle_time=settings.CLAIM_IDLE_MS, count=settings.BATCH_SIZE,
    )
    claimed = [(mid, fields) for mid, fields in resp[1] if fields]
    if claimed:
        return claimed

    for start_id in ("0", ">"):  # "0" = own pending history, ">" = new
        resp = r.xreadgroup(
            settings.GROUP, consumer, {settings.STREAM: start_id},
            count=settings.BATCH_SIZE,
            block=settings.BLOCK_MS if start_id == ">" else None,
        )
        if resp and resp[0][1]:
            return resp[0][1]
    return []


def _id_tuple(stream_id: str) -> tuple:
    # stream ids are "<ms>-<seq>"; compare numerically, not as strings
    ms, _, seq = stream_id.partition("-")
    return (int(ms), int(seq))


def trim_acked(r: redis.Redis) -> None:
    """Delete entries the group has both delivered and acked.

    Everything below last-delivered-id is done except entries still in the
    PEL, so the oldest pending entry caps how far we can trim. This keeps
    redis memory bounded in normal operation without ever touching an
    unprocessed event (unlike XADD MAXLEN, which trims blindly).
    """
    group = next(
        (g for g in r.xinfo_groups(settings.STREAM) if g["name"] == settings.GROUP),
        None,
    )
    if group is None:
        return
    minid = group["last-delivered-id"]
    pending = r.xpending(settings.STREAM, settings.GROUP)
    if pending["pending"] and pending["min"]:
        minid = min(minid, pending["min"], key=_id_tuple)
    r.xtrim(settings.STREAM, minid=minid, approximate=True)


def dead_letter(r: redis.Redis, msg_id: str, fields: dict, error: Exception) -> None:
    pipe = r.pipeline()
    pipe.xadd(settings.DLQ_STREAM, {**fields, "error": repr(error)})
    pipe.xack(settings.STREAM, settings.GROUP, msg_id)
    pipe.execute()
    DEAD_LETTERED.inc()


def handle_entry(r: redis.Redis, store: PostgresStore, rates: RateProvider,
                 msg_id: str, fields: dict) -> None:
    data = fields.get("data") if fields else None
    if data is None:
        # entry has no payload (malformed producer, or a tombstone for a
        # deleted entry) -- nothing to retry, nothing to recover
        log.warning("dead-lettering %s: no data field", msg_id)
        dead_letter(r, msg_id, fields or {}, KeyError("data"))
        return

    try:
        event = Event.model_validate_json(data)
        stored = process_event(event, store, rates)
    except PERMANENT_ERRORS as exc:
        log.warning("dead-lettering %s: %r", msg_id, exc)
        dead_letter(r, msg_id, fields, exc)
        return

    r.xack(settings.STREAM, settings.GROUP, msg_id)
    if stored:
        PROCESSED.inc()
    else:
        DUPLICATES.inc()
        log.info("skipped duplicate: %s", data[:80])


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    r = redis.Redis.from_url(
        settings.REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=5,
        # must sit above BLOCK_MS or blocking reads would time out
        socket_timeout=settings.BLOCK_MS / 1000 + 5,
    )
    store = PostgresStore(settings.DATABASE_URL)
    rates = RateProvider(settings.RATES_URL, ttl=settings.RATES_CACHE_TTL)
    consumer = socket.gethostname()

    start_http_server(settings.METRICS_PORT)
    log.info("worker %s starting, metrics on :%s", consumer, settings.METRICS_PORT)

    backoff = Backoff(base=0.5, cap=30.0)
    last_trim = 0.0
    while running:
        try:
            # cheap and idempotent; also recreates the group if redis
            # ever comes back empty
            ensure_group(r)
            if time.monotonic() - last_trim >= settings.TRIM_INTERVAL:
                trim_acked(r)
                last_trim = time.monotonic()
            entries = fetch_batch(r, consumer)
        except redis.RedisError as exc:
            FAILURES.inc()
            log.warning("redis unavailable (%s), backing off", exc)
            backoff.sleep()
            continue

        for msg_id, fields in entries:
            if not running:
                break
            try:
                handle_entry(r, store, rates, msg_id, fields)
                backoff.reset()
            except Exception as exc:
                # transient failure (DB, rates or redis down): the entry
                # stays pending and is retried on the next pass
                FAILURES.inc()
                log.warning("failed to process %s (%r), backing off", msg_id, exc)
                backoff.sleep()
                break  # downstream is likely down for the whole batch

    log.info("worker %s stopped", consumer)


if __name__ == "__main__":
    main()
