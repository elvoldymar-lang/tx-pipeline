from decimal import Decimal

import psycopg

from app.models import Event

INSERT_SQL = """
    INSERT INTO transactions (id, user_id, amount, currency, amount_usd, timestamp)
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (id) DO NOTHING
"""


class PostgresStore:
    """A single lazily-opened connection with reconnect on failure.

    One connection is plenty for one worker process; the API side uses a
    proper pool instead.
    """

    def __init__(self, conninfo: str):
        self._conninfo = conninfo
        self._conn: psycopg.Connection | None = None

    def _connection(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self._conninfo, autocommit=True)
        return self._conn

    def insert(self, event: Event, amount_usd: Decimal) -> bool:
        """Insert a processed transaction.

        Returns False when the id already exists (duplicate delivery),
        True when a new row was written. The unique constraint is what
        makes redelivery from the queue harmless.
        """
        try:
            cur = self._connection().execute(
                INSERT_SQL,
                (event.id, event.user_id, event.amount, event.currency,
                 amount_usd, event.timestamp),
            )
        except psycopg.Error:
            # drop the connection so the next attempt starts fresh
            self._close()
            raise
        return cur.rowcount == 1

    def _close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None
