"""Payments: one charge per order, captured or declined. The card network is
simulated: a charge above the card limit is declined."""

from __future__ import annotations

from typing import Any

import psycopg

from orderflow import outbox

CARD_LIMIT_CENTS = 500_000


def charge(conn: psycopg.Connection, order_id: str, amount_cents: int) -> str:
    """Charge the order once. Returns 'captured' or 'declined'; a repeated call
    returns the first outcome and charges nothing."""
    with conn.transaction():
        status, reason = (("declined", "over the card limit") if amount_cents > CARD_LIMIT_CENTS
                          else ("captured", None))
        row = conn.execute(
            "INSERT INTO payments (order_id, amount_cents, status, reason) "
            "VALUES (%s, %s, %s, %s) ON CONFLICT (order_id) DO NOTHING RETURNING status",
            (order_id, amount_cents, status, reason)).fetchone()
        if row is None:
            return conn.execute("SELECT status FROM payments WHERE order_id = %s",
                                (order_id,)).fetchone()["status"]
        outbox.record(conn, "payment", order_id,
                      "PaymentCaptured" if status == "captured" else "PaymentDeclined",
                      {"order_id": order_id, "amount_cents": amount_cents, "reason": reason})
        return status


def get(conn: psycopg.Connection, order_id: str) -> dict[str, Any] | None:
    return conn.execute("SELECT * FROM payments WHERE order_id = %s", (order_id,)).fetchone()
