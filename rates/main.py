"""Stand-in for an external FX rate provider (openexchangerates, ECB,
a bank feed, whatever). Runs as its own container so it can actually be
down: `docker compose stop rates` and watch the worker back off and retry.
"""

from fastapi import FastAPI

app = FastAPI(title="rates")

# USD per one unit of currency; strings so clients can go straight to
# Decimal without a float in between
RATES = {
    "USD": "1.0",
    "EUR": "1.0850",
    "GBP": "1.2700",
    "JPY": "0.0067",
    "CHF": "1.1300",
    "CAD": "0.7300",
    "AUD": "0.6600",
    "PLN": "0.2500",
    "UAH": "0.0240",
}


@app.get("/rates")
def rates():
    return {"base": "USD", "rates": RATES}
