import time
from decimal import Decimal

import httpx


class RateProvider:
    """Fetches currency -> USD rates from the rates service, cached for a
    short TTL.

    If the service is down and the cache has expired, get_rates() raises
    and the caller retries later -- better to delay events than to convert
    them with rates of unknown age.
    """

    def __init__(self, base_url: str, ttl: float = 60.0):
        self._url = f"{base_url.rstrip('/')}/rates"
        self._ttl = ttl
        self._rates: dict | None = None
        self._fetched_at = 0.0

    def get_rates(self) -> dict:
        now = time.monotonic()
        if self._rates is None or now - self._fetched_at > self._ttl:
            resp = httpx.get(self._url, timeout=5.0)
            resp.raise_for_status()
            # rates come as strings, straight into Decimal (never float)
            self._rates = {c: Decimal(r) for c, r in resp.json()["rates"].items()}
            self._fetched_at = now
        return self._rates
