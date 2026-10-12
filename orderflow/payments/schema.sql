CREATE TABLE IF NOT EXISTS payments (
    order_id     UUID        PRIMARY KEY,
    amount_cents INT         NOT NULL CHECK (amount_cents > 0),
    status       TEXT        NOT NULL CHECK (status IN ('captured', 'declined')),
    reason       TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
