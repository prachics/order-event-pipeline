"""Inventory: holds stock for an order (all lines or none), then releases the
hold or commits it when the order ends. Each order's hold is decided once; a
repeated event finds the decision already made and does nothing."""

from __future__ import annotations

import json
from typing import Any

import psycopg

from orderflow import outbox


def set_stock(conn: psycopg.Connection, sku: str, on_hand: int) -> None:
    conn.execute("INSERT INTO stock (sku, on_hand) VALUES (%s, %s) "
                 "ON CONFLICT (sku) DO UPDATE SET on_hand = EXCLUDED.on_hand", (sku, on_hand))


def get_stock(conn: psycopg.Connection, sku: str) -> dict[str, Any] | None:
    return conn.execute("SELECT sku, on_hand, reserved, on_hand - reserved AS available "
                        "FROM stock WHERE sku = %s", (sku,)).fetchone()


def reserve(conn: psycopg.Connection, order_id: str, items: list[dict], total_cents: int) -> str:
    """Hold every line of the order, or none. Returns 'reserved' or 'rejected'."""
    with conn.transaction():
        # One decision per order: a second delivery of the same order waits here,
        # then finds the decision instead of trying to make it again.
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                     (f"reservation:{order_id}",))
        done = conn.execute("SELECT status FROM reservations WHERE order_id = %s",
                            (order_id,)).fetchone()
        if done is not None:
            return done["status"]
        wanted = {i["sku"]: i["quantity"] for i in items}
        # Rows are locked in byte order of their skus (COLLATE "C"), the order sorted()
        # gives release and commit, so no two of them wait on each other's rows.
        rows = {r["sku"]: r for r in conn.execute(
            "SELECT sku, on_hand - reserved AS available FROM stock WHERE sku = ANY(%s) "
            "ORDER BY sku COLLATE \"C\" FOR UPDATE", (sorted(wanted),)).fetchall()}
        short = [sku for sku, qty in wanted.items()
                 if sku not in rows or rows[sku]["available"] < qty]
        if short:
            reason = f"not enough stock: {', '.join(sorted(short))}"
            conn.execute("INSERT INTO reservations (order_id, items, total_cents, status, reason) "
                         "VALUES (%s, %s, %s, 'rejected', %s)",
                         (order_id, json.dumps(items), total_cents, reason))
            outbox.record(conn, "inventory", order_id, "StockRejected",
                          {"order_id": order_id, "reason": reason})
            return "rejected"
        for sku, qty in wanted.items():
            conn.execute("UPDATE stock SET reserved = reserved + %s WHERE sku = %s", (qty, sku))
        conn.execute("INSERT INTO reservations (order_id, items, total_cents, status) "
                     "VALUES (%s, %s, %s, 'reserved')", (order_id, json.dumps(items), total_cents))
        outbox.record(conn, "inventory", order_id, "StockReserved",
                      {"order_id": order_id, "items": items, "total_cents": total_cents})
        return "reserved"


class InvalidTransition(Exception):
    """The order's reservation is missing, or in a state the change does not fit."""


def release(conn: psycopg.Connection, order_id: str) -> bool:
    """Give the held stock back (the order was cancelled). Returns False if it was
    already given back (a repeated event)."""
    return _finish(conn, order_id, "released", "StockReleased",
                   "UPDATE stock SET reserved = reserved - %(q)s WHERE sku = %(s)s")


def commit(conn: psycopg.Connection, order_id: str) -> bool:
    """Take the held stock off the shelf (the order was confirmed). Returns False if
    it was already taken (a repeated event)."""
    return _finish(conn, order_id, "committed", "StockCommitted",
                   "UPDATE stock SET reserved = reserved - %(q)s, on_hand = on_hand - %(q)s "
                   "WHERE sku = %(s)s")


def _finish(conn: psycopg.Connection, order_id: str, status: str, event: str, sql: str) -> bool:
    with conn.transaction():
        row = conn.execute("SELECT status, items FROM reservations WHERE order_id = %s "
                           "FOR UPDATE", (order_id,)).fetchone()
        if row is None:
            raise InvalidTransition(f"no reservation for order {order_id}")
        if row["status"] == status:
            return False                                   # already done
        if row["status"] != "reserved":
            raise InvalidTransition(f"the reservation for order {order_id} is "
                                    f"{row['status']}, not reserved")
        for item in sorted(row["items"], key=lambda i: i["sku"]):
            conn.execute(sql, {"q": item["quantity"], "s": item["sku"]})
        conn.execute("UPDATE reservations SET status = %s, updated_at = now() "
                     "WHERE order_id = %s", (status, order_id))
        outbox.record(conn, "inventory", order_id, event, {"order_id": order_id})
        return True
