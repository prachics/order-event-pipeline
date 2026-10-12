"""The transactional outbox: an event is recorded in the same transaction as the
state change it announces, so the two are committed together or not at all."""

from __future__ import annotations

import json
import uuid
from typing import Any

import psycopg


def record(conn: psycopg.Connection, aggregate_type: str, aggregate_id: str, event_type: str,
           payload: dict[str, Any]) -> str:
    """Add an event to the outbox. Must run inside the caller's transaction."""
    if conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE:
        raise RuntimeError("outbox.record must be called inside a transaction")
    event_id = str(uuid.uuid4())
    conn.execute(
        "INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload) "
        "VALUES (%s, %s, %s, %s, %s)",
        (event_id, aggregate_type, aggregate_id, event_type, json.dumps(payload)),
    )
    return event_id
