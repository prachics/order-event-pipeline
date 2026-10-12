"""The transactional outbox: an event is recorded in the same transaction as the
state change it announces, so the two are committed together or not at all."""

from __future__ import annotations

import json
import uuid
from typing import Any

import psycopg


def record(conn: psycopg.Connection, aggregate_type: str, aggregate_id: str, event_type: str,
           payload: dict[str, Any]) -> str:
    """Add an event to the outbox. Must run inside the caller's transaction.

    Fields that are None are left out: Debezium's outbox router drops null fields
    when it expands a JSON payload, so writing them would make the outbox and the
    topic disagree. A consumer reads a field that may be absent with .get()."""
    if conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE:
        raise RuntimeError("outbox.record must be called inside a transaction")
    event_id = str(uuid.uuid4())
    conn.execute(
        "INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload) "
        "VALUES (%s, %s, %s, %s, %s)",
        (event_id, aggregate_type, aggregate_id, event_type, json.dumps(_without_nulls(payload))),
    )
    return event_id


def _without_nulls(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _without_nulls(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_without_nulls(v) for v in value]
    return value
