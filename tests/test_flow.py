"""An order's whole flow, end to end: the services' outboxes through Debezium and
Redpanda to the three consumers, running as their own processes, and back. Needs the
compose stack, `python -m orderflow migrate` and `python -m connect.register`, then
ORDERFLOW_INTEGRATION=1 pytest tests/test_flow.py."""

import os
import subprocess
import sys
import time
import uuid

import pytest

from orderflow.config import get_settings
from orderflow.db import connect
from orderflow.inventory import service as inventory
from orderflow.orders import service as orders
from orderflow.orders.service import NewOrder
from orderflow.payments import service as payments

pytestmark = pytest.mark.skipif(not os.environ.get("ORDERFLOW_INTEGRATION"),
                                reason="needs the compose stack (ORDERFLOW_INTEGRATION=1)")

WAIT_SECONDS = 120


@pytest.fixture(scope="module")
def consumers():
    running = [subprocess.Popen([sys.executable, "-m", "orderflow.consumer", name],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
               for name in ("inventory", "payments", "orders")]
    yield
    for process in running:
        process.terminate()
    for process in running:
        process.wait(timeout=30)


def db(service: str):
    return connect(get_settings().database_url(service))


def wait_for(check, what: str):
    deadline = time.monotonic() + WAIT_SECONDS
    while time.monotonic() < deadline:
        found = check()
        if found:
            return found
        time.sleep(0.5)
    raise AssertionError(f"{what} within {WAIT_SECONDS} s")


def place(sku: str, quantity: int, unit_price_cents: int, stock: int | None) -> str:
    if stock is not None:
        with db("inventory") as conn:
            inventory.set_stock(conn, sku, stock)
    with db("orders") as conn:
        row, _ = orders.place(conn, NewOrder(customer="flow-test", items=[
            {"sku": sku, "quantity": quantity, "unit_price_cents": unit_price_cents}]))
    return str(row["id"])


def status(order_id: str) -> str | None:
    with db("orders") as conn:
        order = orders.get(conn, order_id)
    return order["status"] if order and order["status"] != "pending" else None


def reservation(order_id: str) -> str | None:
    with db("inventory") as conn:
        row = conn.execute("SELECT status FROM reservations WHERE order_id = %s",
                           (order_id,)).fetchone()
    return row["status"] if row else None


def test_an_order_with_stock_and_a_good_card_is_confirmed_and_its_stock_taken(consumers):
    sku = f"FLOW-{uuid.uuid4().hex[:8].upper()}"
    order_id = place(sku, 2, 1_000, stock=5)
    assert wait_for(lambda: status(order_id), "the order settled") == "confirmed"
    assert wait_for(lambda: reservation(order_id) == "committed", "the stock committed")
    with db("payments") as conn:
        assert payments.get(conn, order_id)["status"] == "captured"
    with db("inventory") as conn:
        stock = inventory.get_stock(conn, sku)
    assert (stock["on_hand"], stock["reserved"]) == (3, 0)


def test_an_order_without_stock_is_rejected_and_never_charged(consumers):
    order_id = place(f"FLOW-{uuid.uuid4().hex[:8].upper()}", 1, 1_000, stock=None)
    assert wait_for(lambda: status(order_id), "the order settled") == "rejected"
    with db("payments") as conn:
        assert payments.get(conn, order_id) is None


def test_a_declined_payment_cancels_the_order_and_frees_its_stock(consumers):
    sku = f"FLOW-{uuid.uuid4().hex[:8].upper()}"
    order_id = place(sku, 1, payments.CARD_LIMIT_CENTS + 1, stock=1)
    assert wait_for(lambda: status(order_id), "the order settled") == "cancelled"
    assert wait_for(lambda: reservation(order_id) == "released", "the stock released")
    with db("inventory") as conn:
        stock = inventory.get_stock(conn, sku)
    assert (stock["on_hand"], stock["reserved"]) == (1, 0)
