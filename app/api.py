from contextlib import asynccontextmanager
from datetime import datetime, timezone

import psycopg
import redis
from fastapi import FastAPI, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from psycopg_pool import ConnectionPool, PoolTimeout

from app import settings
from app.models import Event

# socket timeouts so a hung (not just refused) redis fails fast instead of
# pinning request threads forever
queue = redis.Redis.from_url(
    settings.REDIS_URL,
    decode_responses=True,
    socket_connect_timeout=2,
    socket_timeout=2,
)
# check= discards connections killed by a db restart instead of serving them;
# timeout= turns "postgres is down" into a fast 503 instead of a 30s stall
pool = ConnectionPool(
    settings.DATABASE_URL,
    min_size=1,
    max_size=10,
    open=False,
    timeout=5.0,
    check=ConnectionPool.check_connection,
)

EVENTS_RECEIVED = Counter("events_received_total", "Events accepted into the queue")
QUEUE_BACKLOG = Gauge(
    "queue_backlog", "Events not yet processed (undelivered + pending)"
)
REDIS_UP = Gauge("redis_up", "1 if the api can reach redis (else queue_backlog is stale)")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    pool.open()
    yield
    pool.close()
    queue.close()


app = FastAPI(title="tx-pipeline", lifespan=lifespan)


@app.post("/events", status_code=202)
def ingest(event: Event):
    try:
        # no maxlen here: capping the stream at ingest would silently drop
        # the oldest *unprocessed* events under backlog; the worker trims
        # acked entries instead
        queue.xadd(settings.STREAM, {"data": event.model_dump_json()})
    except redis.RedisError:
        # no local buffering by design (see README) -- the producer retries
        raise HTTPException(status_code=503, detail="queue unavailable, retry later")
    EVENTS_RECEIVED.inc()
    return {"queued": True, "id": event.id}


@app.get("/users/{user_id}/summary")
def user_summary(user_id: str):
    rows = _query(
        "SELECT count(*), coalesce(sum(amount_usd), 0)"
        " FROM transactions WHERE user_id = %s",
        [user_id],
    )
    row = rows[0]
    return {
        "user_id": user_id,
        "transaction_count": row[0],
        # money stays a string end to end, floats never touch it
        "total_usd": str(row[1]),
    }


@app.get("/users/{user_id}/transactions")
def user_transactions(
    user_id: str,
    from_: datetime | None = Query(None, alias="from"),
    to: datetime | None = Query(None),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    where = ["user_id = %s"]
    params: list = [user_id]
    if from_ is not None:
        where.append("timestamp >= %s")
        params.append(_as_utc(from_))
    if to is not None:
        where.append("timestamp < %s")
        params.append(_as_utc(to))

    sql = f"""
        SELECT id, amount, currency, amount_usd, timestamp
        FROM transactions
        WHERE {" AND ".join(where)}
        ORDER BY timestamp DESC, id
        LIMIT %s OFFSET %s
    """
    rows = _query(sql, params + [limit, offset])

    return {
        "user_id": user_id,
        "items": [
            {
                "id": r[0],
                "amount": str(r[1]),
                "currency": r[2],
                "amount_usd": str(r[3]),
                "timestamp": r[4].isoformat(),
            }
            for r in rows
        ],
        "limit": limit,
        "offset": offset,
    }


@app.get("/metrics")
def metrics():
    try:
        groups = queue.xinfo_groups(settings.STREAM)
        REDIS_UP.set(1)
        for group in groups:
            if group["name"] == settings.GROUP:
                # lag = entries never delivered, pending = delivered but unacked
                QUEUE_BACKLOG.set((group.get("lag") or 0) + group["pending"])
    except redis.ResponseError:
        # stream doesn't exist yet (nothing ingested) -> no backlog
        REDIS_UP.set(1)
        QUEUE_BACKLOG.set(0)
    except redis.RedisError:
        # a scrape shouldn't fail because redis is down, but it must not
        # look healthy either -- queue_backlog is stale, redis_up says so
        REDIS_UP.set(0)
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health")
def health():
    return {"status": "ok"}


def _as_utc(dt: datetime) -> datetime:
    # naive query params are treated as UTC, same as event timestamps
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt


def _query(sql: str, params: list) -> list:
    try:
        with pool.connection() as conn:
            return conn.execute(sql, params).fetchall()
    except (psycopg.OperationalError, PoolTimeout):
        raise HTTPException(status_code=503, detail="database unavailable, retry later")
