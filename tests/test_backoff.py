from app.backoff import Backoff


def test_delays_grow_exponentially_and_hit_the_cap():
    b = Backoff(base=1.0, cap=8.0)
    raw = [1, 2, 4, 8, 8, 8]  # jitter keeps each delay in [raw/2, raw]
    for expected in raw:
        d = b.next_delay()
        assert expected * 0.5 <= d <= expected


def test_reset_starts_over():
    b = Backoff(base=1.0, cap=8.0)
    for _ in range(5):
        b.next_delay()
    b.reset()
    assert b.next_delay() <= 1.0
