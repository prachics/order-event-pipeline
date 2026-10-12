"""Inventory: all lines or none, never more than is on the shelf, each order once."""

import threading
import uuid

from conftest import events

from orderflow.db import connect
from orderflow.inventory import service as inventory


def order_id() -> str:
    return str(uuid.uuid4())


def stock(conn, sku):
    return inventory.get_stock(conn, sku)


def test_a_reservation_holds_every_line(db):
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", 5)
    inventory.set_stock(conn, "SKU-2", 5)
    oid = order_id()
    items = [{"sku": "SKU-1", "quantity": 2}, {"sku": "SKU-2", "quantity": 1}]
    assert inventory.reserve(conn, oid, items) == "reserved"
    assert (stock(conn, "SKU-1")["available"], stock(conn, "SKU-2")["available"]) == (3, 4)
    assert events(conn) == [("StockReserved", oid)]


def test_one_short_line_rejects_the_whole_order(db):
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", 5)
    inventory.set_stock(conn, "SKU-2", 0)
    oid = order_id()
    assert inventory.reserve(conn, oid, [{"sku": "SKU-1", "quantity": 2},
                                         {"sku": "SKU-2", "quantity": 1}]) == "rejected"
    assert stock(conn, "SKU-1")["reserved"] == 0
    assert events(conn) == [("StockRejected", oid)]


def test_a_repeated_reservation_is_decided_once(db):
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", 1)
    oid, items = order_id(), [{"sku": "SKU-1", "quantity": 1}]
    assert inventory.reserve(conn, oid, items) == "reserved"
    assert inventory.reserve(conn, oid, items) == "reserved"
    assert stock(conn, "SKU-1")["reserved"] == 1 and len(events(conn)) == 1


def test_release_returns_stock_and_commit_ships_it(db):
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", 5)
    kept, cancelled = order_id(), order_id()
    inventory.reserve(conn, kept, [{"sku": "SKU-1", "quantity": 2}])
    inventory.reserve(conn, cancelled, [{"sku": "SKU-1", "quantity": 1}])
    assert inventory.release(conn, cancelled) and not inventory.release(conn, cancelled)
    assert inventory.commit(conn, kept) and not inventory.commit(conn, kept)
    assert not inventory.release(conn, kept), "a shipped order cannot be released"
    assert dict(stock(conn, "SKU-1")) == {"sku": "SKU-1", "on_hand": 3, "reserved": 0,
                                         "available": 3}


def test_concurrent_orders_never_oversell(db, urls):
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    outcomes, barrier = [], threading.Barrier(12)

    def reserve():
        with connect(urls["inventory"]) as conn:
            barrier.wait()
            outcomes.append(inventory.reserve(conn, order_id(), [{"sku": "SKU-1", "quantity": 1}]))

    threads = [threading.Thread(target=reserve) for _ in range(12)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert outcomes.count("reserved") == 5 and outcomes.count("rejected") == 7
    assert stock(db["inventory"], "SKU-1")["reserved"] == 5


def test_the_same_order_reserved_at_once_is_decided_once(db, urls):
    """Every delivery gets the decision; one hold, one event."""
    from concurrent.futures import ThreadPoolExecutor
    inventory.set_stock(db["inventory"], "SKU-1", 10)
    oid, barrier = order_id(), threading.Barrier(6)

    def reserve():
        with connect(urls["inventory"]) as conn:
            barrier.wait(timeout=10)
            return inventory.reserve(conn, oid, [{"sku": "SKU-1", "quantity": 4}])

    with ThreadPoolExecutor(6) as pool:
        results = [f.result(timeout=10) for f in [pool.submit(reserve) for _ in range(6)]]
    assert results == ["reserved"] * 6
    assert stock(db["inventory"], "SKU-1")["reserved"] == 4
    assert events(db["inventory"]) == [("StockReserved", oid)]


def test_if_the_event_cannot_be_written_nothing_is_held_or_released(db, monkeypatch):
    from orderflow import outbox
    inventory.set_stock(db["inventory"], "SKU-1", 10)
    held = order_id()
    inventory.reserve(db["inventory"], held, [{"sku": "SKU-1", "quantity": 4}])

    def broken(*_args, **_kwargs):
        raise RuntimeError("outbox unavailable")

    monkeypatch.setattr(outbox, "record", broken)
    other = order_id()
    conn = db["inventory"]
    for attempt in (lambda: inventory.reserve(conn, other, [{"sku": "SKU-1", "quantity": 1}]),
                    lambda: inventory.release(conn, held),
                    lambda: inventory.commit(conn, held)):
        try:
            attempt()
        except RuntimeError:
            pass
        else:
            raise AssertionError("the broken outbox went unnoticed")
    assert stock(db["inventory"], "SKU-1") == {"sku": "SKU-1", "on_hand": 10, "reserved": 4,
                                               "available": 6}
    rows = conn.execute("SELECT order_id::text, status FROM reservations").fetchall()
    assert rows == [{"order_id": held, "status": "reserved"}]
