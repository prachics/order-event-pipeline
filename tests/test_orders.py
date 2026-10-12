"""Orders: state and its event are committed together; retries are idempotent."""

import threading

import pytest
from conftest import events

from orderflow import outbox
from orderflow.orders import service as orders
from orderflow.orders.service import IdempotencyConflict, InvalidTransition, NewOrder

ORDER = NewOrder(customer="ada", items=[{"sku": "SKU-1", "quantity": 2, "unit_price_cents": 1500},
                                        {"sku": "SKU-2", "quantity": 1, "unit_price_cents": 999}])


def test_an_order_and_its_event_are_written_together(db):
    row, created = orders.place(db["orders"], ORDER)
    assert created and row["status"] == "pending" and row["total_cents"] == 3999
    assert events(db["orders"]) == [("OrderPlaced", str(row["id"]))]
    payload = db["orders"].execute("SELECT payload FROM outbox").fetchone()["payload"]
    assert payload["total_cents"] == 3999 and payload["items"][0]["sku"] == "SKU-1"


def test_if_the_event_cannot_be_written_the_order_is_not_either(db, monkeypatch):
    def broken(*_args, **_kwargs):
        raise RuntimeError("outbox unavailable")

    monkeypatch.setattr(outbox, "record", broken)
    with pytest.raises(RuntimeError):
        orders.place(db["orders"], ORDER)
    assert db["orders"].execute("SELECT count(*) AS n FROM orders").fetchone()["n"] == 0


def test_the_outbox_refuses_to_write_outside_a_transaction(db):
    with pytest.raises(RuntimeError, match="inside a transaction"):
        outbox.record(db["orders"], "order", "x", "OrderPlaced", {})


def test_a_retried_request_returns_the_first_order(db):
    first, created = orders.place(db["orders"], ORDER, idempotency_key="k-1")
    again, created_again = orders.place(db["orders"], ORDER, idempotency_key="k-1")
    assert created and not created_again and again["id"] == first["id"]
    assert len(events(db["orders"])) == 1
    other = NewOrder(customer="ada", items=[{"sku": "SKU-1", "quantity": 9,
                                             "unit_price_cents": 1500}])
    with pytest.raises(IdempotencyConflict):
        orders.place(db["orders"], other, idempotency_key="k-1")


def test_concurrent_retries_create_one_order(db, urls):
    from orderflow.db import connect

    ids, barrier = [], threading.Barrier(8)

    def place():
        with connect(urls["orders"]) as conn:
            barrier.wait()
            ids.append(orders.place(conn, ORDER, idempotency_key="k-race")[0]["id"])

    threads = [threading.Thread(target=place) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(set(ids)) == 1 and len(events(db["orders"])) == 1


def test_an_order_settles_once(db):
    row, _ = orders.place(db["orders"], ORDER)
    order_id = str(row["id"])
    assert orders.settle(db["orders"], order_id, "confirmed") is True
    assert orders.settle(db["orders"], order_id, "confirmed") is False     # a repeated event
    with pytest.raises(InvalidTransition):
        orders.settle(db["orders"], order_id, "cancelled", "late decline")
    assert [e for e, _ in events(db["orders"], order_id)] == ["OrderPlaced", "OrderConfirmed"]


def test_an_order_lists_each_sku_once():
    with pytest.raises(ValueError, match="each sku may appear once"):
        NewOrder(customer="ada", items=[{"sku": "SKU-1", "quantity": 1, "unit_price_cents": 1}] * 2)
