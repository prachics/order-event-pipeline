"""Inventory: all lines or none, never more than is on the shelf, each order once."""

import threading
import uuid

import pytest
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
    assert inventory.reserve(conn, oid, items, 100) == "reserved"
    assert (stock(conn, "SKU-1")["available"], stock(conn, "SKU-2")["available"]) == (3, 4)
    assert events(conn) == [("StockReserved", oid)]


def test_one_short_line_rejects_the_whole_order(db):
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", 5)
    inventory.set_stock(conn, "SKU-2", 0)
    oid = order_id()
    assert inventory.reserve(conn, oid, [{"sku": "SKU-1", "quantity": 2},
                                         {"sku": "SKU-2", "quantity": 1}], 100) == "rejected"
    assert stock(conn, "SKU-1")["reserved"] == 0
    assert events(conn) == [("StockRejected", oid)]


def test_a_repeated_reservation_is_decided_once(db):
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", 1)
    oid, items = order_id(), [{"sku": "SKU-1", "quantity": 1}]
    assert inventory.reserve(conn, oid, items, 100) == "reserved"
    assert inventory.reserve(conn, oid, items, 100) == "reserved"
    assert stock(conn, "SKU-1")["reserved"] == 1 and len(events(conn)) == 1


def test_release_returns_stock_and_commit_ships_it(db):
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", 5)
    kept, cancelled = order_id(), order_id()
    inventory.reserve(conn, kept, [{"sku": "SKU-1", "quantity": 2}], 100)
    inventory.reserve(conn, cancelled, [{"sku": "SKU-1", "quantity": 1}], 100)
    assert inventory.release(conn, cancelled) and not inventory.release(conn, cancelled)
    assert inventory.commit(conn, kept) and not inventory.commit(conn, kept)
    assert dict(stock(conn, "SKU-1")) == {"sku": "SKU-1", "on_hand": 3, "reserved": 0,
                                         "available": 3}


def test_a_change_that_does_not_fit_the_reservation_is_refused_and_changes_nothing(db):
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", 5)
    shipped, released, rejected = order_id(), order_id(), order_id()
    inventory.reserve(conn, shipped, [{"sku": "SKU-1", "quantity": 2}], 100)
    inventory.reserve(conn, released, [{"sku": "SKU-1", "quantity": 1}], 100)
    inventory.reserve(conn, rejected, [{"sku": "SKU-1", "quantity": 99}], 100)
    inventory.commit(conn, shipped)
    inventory.release(conn, released)
    before = dict(stock(conn, "SKU-1")), len(events(conn))
    for change, order in ((inventory.release, shipped), (inventory.commit, released),
                          (inventory.commit, rejected), (inventory.release, order_id())):
        with pytest.raises(inventory.InvalidTransition):
            change(conn, order)
    assert (dict(stock(conn, "SKU-1")), len(events(conn))) == before


def test_concurrent_orders_never_oversell(db, urls):
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    outcomes, barrier = [], threading.Barrier(12)

    def reserve():
        with connect(urls["inventory"]) as conn:
            barrier.wait()
            outcomes.append(inventory.reserve(conn, order_id(), [{"sku": "SKU-1", "quantity": 1}],
                                              100))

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
            return inventory.reserve(conn, oid, [{"sku": "SKU-1", "quantity": 4}], 100)

    with ThreadPoolExecutor(6) as pool:
        results = [f.result(timeout=10) for f in [pool.submit(reserve) for _ in range(6)]]
    assert results == ["reserved"] * 6
    assert stock(db["inventory"], "SKU-1")["reserved"] == 4
    assert events(db["inventory"]) == [("StockReserved", oid)]


def test_if_the_event_cannot_be_written_nothing_is_held_or_released(db, monkeypatch):
    from orderflow import outbox
    inventory.set_stock(db["inventory"], "SKU-1", 10)
    held = order_id()
    inventory.reserve(db["inventory"], held, [{"sku": "SKU-1", "quantity": 4}], 100)

    def broken(*_args, **_kwargs):
        raise RuntimeError("outbox unavailable")

    monkeypatch.setattr(outbox, "record", broken)
    other = order_id()
    conn = db["inventory"]
    for attempt in (lambda: inventory.reserve(conn, other, [{"sku": "SKU-1", "quantity": 1}], 100),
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


def test_a_reservation_and_a_release_lock_skus_in_the_same_order(db, urls):
    """In this database's collation "SKU1" sorts before "SKU-2"; in byte order, as
    Python sorts, after. A release that has locked one row and a reservation that
    locked the other first would each wait for the other: a deadlock."""
    import time
    from concurrent.futures import ThreadPoolExecutor

    for sku in ("SKU-2", "SKU1"):
        inventory.set_stock(db["inventory"], sku, 10)
    lines = [{"sku": "SKU-2", "quantity": 1}, {"sku": "SKU1", "quantity": 1}]
    held = order_id()
    assert inventory.reserve(db["inventory"], held, lines, 200) == "reserved"
    first_row = threading.Event()

    class PausesAfterFirstRow:
        """The release's connection: it stops for a second once it holds one row."""

        def __init__(self, conn):
            self.conn = conn

        def __getattr__(self, name):
            return getattr(self.conn, name)

        def execute(self, sql, *args, **kwargs):
            result = self.conn.execute(sql, *args, **kwargs)
            if sql.startswith("UPDATE stock") and not first_row.is_set():
                first_row.set()
                time.sleep(1)
            return result

    def release():
        with connect(urls["inventory"]) as conn:
            return inventory.release(PausesAfterFirstRow(conn), held)

    def reserve():
        assert first_row.wait(timeout=10)
        with connect(urls["inventory"]) as conn:
            return inventory.reserve(conn, order_id(), lines, 200)

    with ThreadPoolExecutor(2) as pool:
        released, reserved = pool.submit(release), pool.submit(reserve)
        assert released.result(timeout=20) is True
        assert reserved.result(timeout=20) == "reserved"
