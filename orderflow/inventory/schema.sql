CREATE TABLE IF NOT EXISTS stock (
    sku      TEXT PRIMARY KEY,
    on_hand  INT  NOT NULL CHECK (on_hand >= 0),
    reserved INT  NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    -- Never promise more than is on the shelf.
    CHECK (reserved <= on_hand)
);

-- One per order: what was held for it and what became of the hold.
CREATE TABLE IF NOT EXISTS reservations (
    order_id   UUID        PRIMARY KEY,
    items      JSONB       NOT NULL,
    -- Carried on to payments in StockReserved, so payments never reads orders.
    total_cents BIGINT     NOT NULL,
    status     TEXT        NOT NULL
               CHECK (status IN ('reserved', 'rejected', 'released', 'committed')),
    reason     TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A database made before total_cents existed gets it here; every statement is safe to
-- run again. Holds made before then record 0: their totals were not kept.
ALTER TABLE reservations ADD COLUMN IF NOT EXISTS total_cents BIGINT;
UPDATE reservations SET total_cents = 0 WHERE total_cents IS NULL;
ALTER TABLE reservations ALTER COLUMN total_cents SET NOT NULL;
ALTER TABLE reservations ALTER COLUMN total_cents TYPE BIGINT;
