"""Orders: placed as pending, then confirmed, rejected or cancelled by what the
other services report. Every change is announced through the outbox."""

from __future__ import annotations

import hashlib
import json
import uuid
from typing import Any

import psycopg
from pydantic import BaseModel, Field, field_validator

from orderflow import outbox

SKU = r"^[A-Z0-9-]{3,32}$"
MAX_LINES, MAX_QUANTITY, MAX_UNIT_PRICE_CENTS = 20, 100, 10_000_000
MAX_TOTAL_CENTS = MAX_LINES * MAX_QUANTITY * MAX_UNIT_PRICE_CENTS


class Item(BaseModel):
    sku: str = Field(pattern=SKU)
    quantity: int = Field(ge=1, le=MAX_QUANTITY)
    unit_price_cents: int = Field(ge=1, le=MAX_UNIT_PRICE_CENTS)


class NewOrder(BaseModel):
    customer: str = Field(min_length=1, max_length=80)
    items: list[Item] = Field(min_length=1, max_length=MAX_LINES)

    @field_validator("items")
    @classmethod
    def _one_line_per_sku(cls, items: list[Item]) -> list[Item]:
        if len({i.sku for i in items}) != len(items):
            raise ValueError("each sku may appear once")
        return items

    @property
    def total_cents(self) -> int:
        return sum(i.quantity * i.unit_price_cents for i in self.items)


class IdempotencyConflict(Exception):
    """The idempotency key was already used for a different order."""


class InvalidTransition(Exception):
    """The order is in a final status the change does not fit."""


class UnknownOrder(LookupError):
    """No order has this id."""


def place(conn: psycopg.Connection, order: NewOrder,
          idempotency_key: str | None = None) -> tuple[dict[str, Any], bool]:
    """Create a pending order and its OrderPlaced event. Returns the order and
    whether it was created now; a repeated key with the same body returns the
    original, with a different body raises IdempotencyConflict."""
    body = order.model_dump()
    digest = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
    with conn.transaction():
        row = conn.execute(
            "INSERT INTO orders (id, customer, items, total_cents, idempotency_key, request_hash) "
            "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (idempotency_key) DO NOTHING "
            "RETURNING *",
            (str(uuid.uuid4()), order.customer, json.dumps(body["items"]), order.total_cents,
             idempotency_key, digest),
        ).fetchone()
        if row is None:
            existing = conn.execute("SELECT * FROM orders WHERE idempotency_key = %s",
                                    (idempotency_key,)).fetchone()
            if existing["request_hash"] != digest:
                raise IdempotencyConflict(idempotency_key)
            return existing, False
        outbox.record(conn, "order", str(row["id"]), "OrderPlaced", {
            "order_id": str(row["id"]), "customer": order.customer,
            "items": body["items"], "total_cents": order.total_cents})
        return row, True


def get(conn: psycopg.Connection, order_id: str) -> dict[str, Any] | None:
    return conn.execute("SELECT * FROM orders WHERE id = %s", (order_id,)).fetchone()


_EVENTS = {"confirmed": "OrderConfirmed", "rejected": "OrderRejected",
           "cancelled": "OrderCancelled"}


def settle(conn: psycopg.Connection, order_id: str, status: str, reason: str | None = None) -> bool:
    """Move a pending order to its final status and announce it. Returns False
    if the order is already in that status (a repeated event); any other move
    out of a final status is an error."""
    if status not in _EVENTS:
        raise ValueError(f"not a final status: {status}")
    with conn.transaction():
        row = conn.execute("SELECT status FROM orders WHERE id = %s FOR UPDATE",
                           (order_id,)).fetchone()
        if row is None:
            raise UnknownOrder(order_id)
        if row["status"] == status:
            return False
        if row["status"] != "pending":
            raise InvalidTransition(f"order {order_id} is {row['status']}, not pending")
        conn.execute("UPDATE orders SET status = %s, reason = %s, updated_at = now() "
                     "WHERE id = %s", (status, reason, order_id))
        outbox.record(conn, "order", order_id, _EVENTS[status],
                      {"order_id": order_id, "reason": reason})
        return True
