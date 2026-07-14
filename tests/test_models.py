from decimal import Decimal

import pytest
from pydantic import ValidationError

from app.models import Event


def valid(**overrides):
    data = dict(
        id="e1",
        user_id="u1",
        amount="10.00",
        currency="EUR",
        timestamp="2026-07-13T10:00:00Z",
    )
    data.update(overrides)
    return data


def test_string_amount_is_parsed_exactly():
    e = Event(**valid(amount="12345678901234.5678"))
    assert e.amount == Decimal("12345678901234.5678")


def test_float_amount_is_rejected():
    # 19.99 has already been through IEEE-754 by the time we see it
    with pytest.raises(ValidationError):
        Event(**valid(amount=19.99))


def test_currency_is_normalized():
    assert Event(**valid(currency=" eur ")).currency == "EUR"


def test_non_ascii_currency_is_rejected():
    with pytest.raises(ValidationError):
        Event(**valid(currency="ＥＵＲ"))  # fullwidth latin passes isalpha()


def test_nul_bytes_in_id_are_rejected():
    with pytest.raises(ValidationError):
        Event(**valid(id="a\x00b"))


def test_naive_timestamp_is_assumed_utc():
    e = Event(**valid(timestamp="2026-07-13T10:00:00"))
    assert e.timestamp.tzinfo is not None
    assert e.timestamp.isoformat() == "2026-07-13T10:00:00+00:00"
