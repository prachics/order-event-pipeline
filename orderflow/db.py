"""Connections and schema setup. Each service's tables, outbox included, live in
its own database and are created from that service's schema.sql."""

from __future__ import annotations

from pathlib import Path

import psycopg
from psycopg.rows import dict_row

PACKAGE = Path(__file__).resolve().parent

OUTBOX = """
-- Written in the same transaction as the state it describes; Debezium reads new
-- rows from the WAL and publishes each to `<aggregatetype>.events`, keyed by
-- aggregateid, so all events of one order land on one partition, in order.
CREATE TABLE IF NOT EXISTS outbox (
    id            UUID        PRIMARY KEY,
    aggregatetype TEXT        NOT NULL,
    aggregateid   TEXT        NOT NULL,
    type          TEXT        NOT NULL,
    payload       JSONB       NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Events a consumer has applied, recorded in the same transaction as their
-- effect: a redelivered event finds its id here and changes nothing.
CREATE TABLE IF NOT EXISTS processed_events (
    consumer     TEXT        NOT NULL,
    event_id     UUID        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
"""


def connect(url: str) -> psycopg.Connection:
    return psycopg.connect(url, autocommit=True, row_factory=dict_row)


def create_schema(conn: psycopg.Connection, service: str) -> None:
    with conn.transaction():
        conn.execute(OUTBOX)
        conn.execute((PACKAGE / service / "schema.sql").read_text())


def migrate(urls: dict[str, str]) -> None:
    """Create every service's tables, outbox included, in its own database. Safe to
    run again: every statement creates only what is missing."""
    for service, url in urls.items():
        with connect(url) as conn:
            create_schema(conn, service)
