"""Consumers apply each event once, retry what may clear and park what cannot.
`Bus` stands in for Debezium and Kafka: it reads each service's outbox in order
and delivers every new event to the consumers subscribed to its topic."""

import uuid

import psycopg
import pytest

from orderflow.consumer import TOPICS, Event, apply, handle
from orderflow.inventory import service as inventory
from orderflow.orders import service as orders
from orderflow.orders.service import NewOrder
from orderflow.payments import service as payments

TOPIC_OF = {"order": "order.events", "inventory": "inventory.events",
            "payment": "payment.events"}
OWNER = {"order": "orders", "inventory": "inventory", "payment": "payments"}


class Bus:
    def __init__(self, db, duplicate: bool = False):
        self.db, self.duplicate, self.seen, self.parked = db, duplicate, set(), []

    def pending(self) -> list[Event]:
        out = []
        for owner in ("orders", "inventory", "payments"):
            for row in self.db[owner].execute(
                    "SELECT * FROM outbox ORDER BY created_at, id").fetchall():
                if str(row["id"]) not in self.seen:
                    out.append(Event(str(row["id"]), row["type"], row["aggregateid"],
                                     row["payload"], TOPIC_OF[row["aggregatetype"]]))
        return out

    def drain(self) -> None:
        while events := self.pending():
            for event in events:
                self.seen.add(event.id)
                for consumer, topics in TOPICS.items():
                    if event.topic in topics:
                        for _ in range(2 if self.duplicate else 1):
                            handle(self.db[consumer], consumer, event,
                                   lambda e, reason: self.parked.append((e.type, reason)))


def place(db, quantity=1, price=1000) -> str:
    row, _ = orders.place(db["orders"], NewOrder(customer="ada", items=[
        {"sku": "SKU-1", "quantity": quantity, "unit_price_cents": price}]))
    return str(row["id"])


def outcome(db, order_id) -> tuple:
    order = orders.get(db["orders"], order_id)["status"]
    payment = payments.get(db["payments"], order_id)
    stock = inventory.get_stock(db["inventory"], "SKU-1")
    return order, payment and payment["status"], stock["on_hand"], stock["reserved"]


@pytest.mark.parametrize("duplicate", [False, True])
def test_an_order_with_stock_and_a_good_card_is_confirmed_and_shipped(db, duplicate):
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    order_id = place(db, quantity=2)
    Bus(db, duplicate).drain()
    assert outcome(db, order_id) == ("confirmed", "captured", 3, 0)


@pytest.mark.parametrize("duplicate", [False, True])
def test_an_order_without_stock_is_rejected_and_never_charged(db, duplicate):
    inventory.set_stock(db["inventory"], "SKU-1", 1)
    order_id = place(db, quantity=2)
    Bus(db, duplicate).drain()
    assert outcome(db, order_id) == ("rejected", None, 1, 0)


@pytest.mark.parametrize("duplicate", [False, True])
def test_a_declined_payment_cancels_the_order_and_frees_the_stock(db, duplicate):
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    order_id = place(db, quantity=1, price=payments.CARD_LIMIT_CENTS + 1)
    Bus(db, duplicate).drain()
    assert outcome(db, order_id) == ("cancelled", "declined", 5, 0)


def test_every_event_delivered_twice_produces_no_extra_events(db):
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    place(db)
    once = Bus(db)
    once.drain()
    counts = {s: db[s].execute("SELECT count(*) AS n FROM outbox").fetchone()["n"]
              for s in ("orders", "inventory", "payments")}
    redelivered = Bus(db, duplicate=True)
    redelivered.drain()                      # everything again, twice
    assert {s: db[s].execute("SELECT count(*) AS n FROM outbox").fetchone()["n"]
            for s in counts} == counts
    assert not redelivered.parked


def test_an_event_already_applied_is_reported_as_a_duplicate(db):
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    event = Event(str(uuid.uuid4()), "OrderPlaced", "o", {
        "order_id": str(uuid.uuid4()), "items": [{"sku": "SKU-1", "quantity": 1}],
        "total_cents": 100})
    assert apply(db["inventory"], "inventory", event) == "applied"
    assert apply(db["inventory"], "inventory", event) == "duplicate"
    assert apply(db["inventory"], "inventory", Event(str(uuid.uuid4()), "OrderRejected", "o",
                                                     {})) == "skipped"


def test_a_malformed_event_is_parked_and_leaves_no_trace(db):
    parked = []
    event = Event(str(uuid.uuid4()), "OrderPlaced", "o", {"order_id": str(uuid.uuid4())})
    assert handle(db["inventory"], "inventory", event,
                  lambda e, reason: parked.append(reason)) == "dead_lettered"
    assert parked == ["KeyError: 'items'"]
    assert db["inventory"].execute("SELECT count(*) AS n FROM processed_events").fetchone()[
        "n"] == 0, "a parked event is not marked processed"


def test_an_event_that_does_not_fit_the_order_is_parked(db):
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    order_id = place(db)
    Bus(db).drain()                                           # confirmed
    late = Event(str(uuid.uuid4()), "PaymentDeclined", order_id,
                 {"order_id": order_id, "reason": "late"}, "payment.events")
    parked = []
    assert handle(db["orders"], "orders", late, lambda e, r: parked.append(r)) == "dead_lettered"
    assert parked[0].startswith("InvalidTransition") and \
        orders.get(db["orders"], order_id)["status"] == "confirmed"


def test_a_transient_failure_is_retried_with_backoff(db, monkeypatch):
    from orderflow import consumer

    calls, slept = [], []

    def flaky(conn, payload):
        calls.append(1)
        if len(calls) < 3:
            raise psycopg.OperationalError("connection reset")
    monkeypatch.setitem(consumer.HANDLERS["payments"], "StockReserved", flaky)
    event = Event(str(uuid.uuid4()), "StockReserved", "o", {})
    assert handle(db["payments"], "payments", event, lambda e, r: None,
                  sleep=slept.append) == "applied"
    assert len(calls) == 3 and slept == [0.2, 0.4]


def test_a_failure_that_persists_stops_the_consumer_uncommitted(db, monkeypatch):
    from orderflow import consumer

    def down(conn, payload):
        raise psycopg.OperationalError("database is down")
    monkeypatch.setitem(consumer.HANDLERS["payments"], "StockReserved", down)
    with pytest.raises(psycopg.OperationalError):
        handle(db["payments"], "payments", Event(str(uuid.uuid4()), "StockReserved", "o", {}),
               lambda e, r: None, attempts=3, sleep=lambda s: None)
