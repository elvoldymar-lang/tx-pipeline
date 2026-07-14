import os

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://tx:tx@localhost:5432/tx")
RATES_URL = os.getenv("RATES_URL", "http://localhost:8001")

STREAM = os.getenv("STREAM", "events")
DLQ_STREAM = os.getenv("DLQ_STREAM", "events:dead")
GROUP = os.getenv("GROUP", "processors")

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))
BLOCK_MS = int(os.getenv("BLOCK_MS", "5000"))
# how long an entry may sit unacked with another consumer before we steal it
CLAIM_IDLE_MS = int(os.getenv("CLAIM_IDLE_MS", "60000"))

RATES_CACHE_TTL = float(os.getenv("RATES_CACHE_TTL", "60"))
METRICS_PORT = int(os.getenv("METRICS_PORT", "9100"))
# how often the worker deletes stream entries everyone has acked
TRIM_INTERVAL = float(os.getenv("TRIM_INTERVAL", "60"))
