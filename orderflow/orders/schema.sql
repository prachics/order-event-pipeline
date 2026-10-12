CREATE TABLE IF NOT EXISTS orders (
    id              UUID        PRIMARY KEY,
    customer        TEXT        NOT NULL,
    items           JSONB       NOT NULL,
    total_cents     INT         NOT NULL CHECK (total_cents > 0),
    status          TEXT        NOT NULL DEFAULT 'pending'
                                CHECK (status IN ('pending', 'confirmed', 'rejected', 'cancelled')),
    reason          TEXT,
    -- A retried POST with the same key returns the first order instead of a second one.
    idempotency_key TEXT        UNIQUE,
    request_hash    TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
