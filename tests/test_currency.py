from decimal import Decimal

import pytest

from app.currency import UnknownCurrencyError, convert_to_usd

RATES = {"EUR": Decimal("1.0850"), "JPY": Decimal("0.0067")}


def test_eur_to_usd():
    assert convert_to_usd(Decimal("100"), "EUR", RATES) == Decimal("108.50")


def test_usd_passes_through_but_is_normalized_to_cents():
    assert convert_to_usd(Decimal("12.3456"), "USD", RATES) == Decimal("12.35")


def test_rounds_half_up():
    # 7 * 1.0850 = 7.5950, an exact half -> must round up, not to even
    assert convert_to_usd(Decimal("7"), "EUR", RATES) == Decimal("7.60")


def test_small_rate_currencies():
    assert convert_to_usd(Decimal("1000"), "JPY", RATES) == Decimal("6.70")


def test_result_always_has_two_decimal_places():
    result = convert_to_usd(Decimal("1"), "JPY", RATES)  # 0.0067 -> 0.01
    assert result == Decimal("0.01")
    assert result.as_tuple().exponent == -2


def test_unknown_currency_raises():
    with pytest.raises(UnknownCurrencyError):
        convert_to_usd(Decimal("5"), "SEK", RATES)


def test_no_float_dust():
    # 0.1 + 0.2 style cases must stay exact
    rates = {"AAA": Decimal("3")}
    assert convert_to_usd(Decimal("0.1"), "AAA", rates) == Decimal("0.30")
