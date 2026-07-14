#!/usr/bin/env python3
"""Fire random events at the API (stdlib only, no deps). Handy for demos:

    python3 scripts/send_events.py --count 500 --dupes 0.1
"""

import argparse
import json
import random
import urllib.request
import uuid
from datetime import datetime, timezone

CURRENCIES = ["USD", "EUR", "GBP", "JPY", "PLN", "UAH"]
USERS = [f"user-{i}" for i in range(1, 6)]


def post(url, event):
    req = urllib.request.Request(
        f"{url}/events",
        data=json.dumps(event).encode(),
        headers={"content-type": "application/json"},
    )
    urllib.request.urlopen(req, timeout=10).close()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://localhost:8000")
    p.add_argument("--count", type=int, default=100)
    p.add_argument("--dupes", type=float, default=0.0,
                   help="fraction of events sent a second time")
    args = p.parse_args()

    sent = 0
    for _ in range(args.count):
        event = {
            "id": str(uuid.uuid4()),
            "user_id": random.choice(USERS),
            # amounts are strings on purpose, the API rejects JSON numbers
            "amount": f"{random.uniform(1, 500):.2f}",
            "currency": random.choice(CURRENCIES),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        post(args.url, event)
        sent += 1
        if random.random() < args.dupes:
            post(args.url, event)
            sent += 1
    print(f"sent {sent} requests")


if __name__ == "__main__":
    main()
