from app.currency import convert_to_usd
from app.models import Event


def process_event(event: Event, store, rate_provider) -> bool:
    """Convert an event's amount to USD and store it.

    Returns True if the event was stored, False if it was a duplicate
    (an id we've already stored). Raises on any downstream failure --
    the caller decides how to retry.
    """
    rates = rate_provider.get_rates()
    amount_usd = convert_to_usd(event.amount, event.currency, rates)
    return store.insert(event, amount_usd)
