from decimal import ROUND_HALF_UP, Decimal

TWO_PLACES = Decimal("0.01")


class UnknownCurrencyError(Exception):
    def __init__(self, currency: str):
        super().__init__(f"no USD rate for currency {currency!r}")
        self.currency = currency


def convert_to_usd(amount: Decimal, currency: str, rates: dict) -> Decimal:
    """Convert an amount to USD, rounded half-up to cents.

    `rates` maps a currency code to the price of one unit in USD.
    """
    if currency == "USD":
        rate = Decimal(1)
    else:
        try:
            rate = rates[currency]
        except KeyError:
            raise UnknownCurrencyError(currency) from None
    return (amount * rate).quantize(TWO_PLACES, rounding=ROUND_HALF_UP)
