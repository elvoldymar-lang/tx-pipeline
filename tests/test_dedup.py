from datetime import datetime, timezone
from decimal import Decimal

from app.models import Event
from app.processor import process_event


class InMemoryStore:
    """Mimics the ON CONFLICT (id) DO NOTHING behaviour of the real store."""

    def __init__(self):
        self.rows = {}

    def insert(self, event, amount_usd):
        if event.id in self.rows:
            return False
        self.rows[event.id] = (event, amount_usd)
        return True


class StaticRates:
    def __init__(self, rates):
        self._rates = rates

    def get_rates(self):
        return self._rates


RATES = StaticRates({"EUR": Decimal("1.0850")})


def make_event(**overrides):
    data = dict(
        id="evt-1",
        user_id="u-1",
        amount=Decimal("10.00"),
        currency="EUR",
        timestamp=datetime(2026, 7, 1, 12, 0, tzinfo=timezone.utc),
    )
    data.update(overrides)
    return Event(**data)


def test_first_delivery_is_stored():
    store = InMemoryStore()
    assert process_event(make_event(), store, RATES) is True
    assert len(store.rows) == 1


def test_redelivery_of_same_event_is_ignored():
    store = InMemoryStore()
    event = make_event()
    process_event(event, store, RATES)
    assert process_event(event, store, RATES) is False
    assert len(store.rows) == 1


def test_duplicate_id_keeps_the_first_write():
    # same id, different payload: first write wins, we never overwrite
    store = InMemoryStore()
    process_event(make_event(amount=Decimal("10.00")), store, RATES)
    process_event(make_event(amount=Decimal("99.99")), store, RATES)
    _, amount_usd = store.rows["evt-1"]
    assert amount_usd == Decimal("10.85")


def test_distinct_ids_are_both_stored():
    store = InMemoryStore()
    assert process_event(make_event(id="a"), store, RATES) is True
    assert process_event(make_event(id="b"), store, RATES) is True
    assert len(store.rows) == 2
