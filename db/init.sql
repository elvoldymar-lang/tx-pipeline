CREATE TABLE IF NOT EXISTS transactions (
    id          text PRIMARY KEY,
    user_id     text NOT NULL,
    amount      numeric(18, 4) NOT NULL,
    currency    char(3) NOT NULL,
    amount_usd  numeric(18, 2) NOT NULL,
    timestamp   timestamptz NOT NULL,
    inserted_at timestamptz NOT NULL DEFAULT now()
);

-- summaries and range queries are always per user
CREATE INDEX IF NOT EXISTS transactions_user_ts_idx
    ON transactions (user_id, timestamp DESC);
