"""Consumers apply each event once, retry what may clear and park what cannot.
`Bus` stands in for Debezium and Kafka: it reads each service's outbox in order
and delivers every new event to the consumers subscribed to its topic."""

import json
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from orderflow.consumer import TOPICS, Database, DeadLetterFailed, Event, apply, handle, serve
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


def order_placed(order_id: str, *lines: tuple[str, int, int], total: int | None = None) -> dict:
    items = [{"sku": sku, "quantity": q, "unit_price_cents": p} for sku, q, p in lines]
    return {"order_id": order_id, "customer": "ada", "items": items,
            "total_cents": sum(q * p for _, q, p in lines) if total is None else total}


def stock_reserved(order_id: str, total: int = 1000) -> dict:
    return {"order_id": order_id, "items": [{"sku": "SKU-1", "quantity": 1}], "total_cents": total}


def new_id() -> str:
    return str(uuid.uuid4())


def count(conn, table: str) -> int:
    return conn.execute(f"SELECT count(*) AS n FROM {table}").fetchone()["n"]


def test_an_event_already_applied_is_reported_as_a_duplicate(db):
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    event = Event(new_id(), "OrderPlaced", "o", order_placed(new_id(), ("SKU-1", 1, 100)))
    assert apply(db["inventory"], "inventory", event) == "applied"
    assert apply(db["inventory"], "inventory", event) == "duplicate"
    assert apply(db["inventory"], "inventory", Event(new_id(), "OrderRejected", "o",
                                                     {})) == "skipped"


def test_only_the_checked_fields_are_applied_and_stored(db):
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    order = new_id()
    payload = order_placed(order, ("SKU-1", 1, 100))
    payload["items"][0]["note"] = "unchecked"
    assert apply(db["inventory"], "inventory", Event(new_id(), "OrderPlaced", order,
                                                     payload)) == "applied"
    held = db["inventory"].execute("SELECT items FROM reservations").fetchone()["items"]
    announced = db["inventory"].execute("SELECT payload FROM outbox").fetchone()["payload"]
    assert held == announced["items"] == [{"sku": "SKU-1", "quantity": 1,
                                           "unit_price_cents": 100}]


def test_a_malformed_event_is_parked_and_leaves_no_trace(db):
    parked = []
    event = Event(new_id(), "OrderPlaced", "o", {"order_id": new_id()})
    assert handle(db["inventory"], "inventory", event,
                  lambda e, reason: parked.append(reason)) == "dead_lettered"
    assert parked == ["Invalid: OrderPlaced: total_cents: Field required; items: Field required"]
    assert count(db["inventory"], "processed_events") == 0, "a parked event is not processed"


@pytest.mark.parametrize("payload", [
    order_placed(new_id(), ("SKU-1", -2, 100)),                    # would free others' stock
    order_placed(new_id(), ("SKU-1", 1, 100), ("SKU-1", 1, 100)),  # one sku, two lines
    order_placed(new_id(), ("SKU-1", 1, 100), total=1),            # total is not the lines
    order_placed("not-an-order-id", ("SKU-1", 1, 100)),
    {**order_placed(new_id(), ("SKU-1", 1, 100)),
     "items": [{"sku": "SKU-1", "quantity": "1", "unit_price_cents": 100}]},
    order_placed(new_id(), ("sku 1", 1, 100)),
])
def test_a_payload_its_type_does_not_allow_is_parked_and_changes_nothing(db, payload):
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", 5)
    assert apply(conn, "inventory", Event(new_id(), "OrderPlaced", "o",
                                          order_placed(new_id(), ("SKU-1", 3, 100)))) == "applied"
    before = (dict(inventory.get_stock(conn, "SKU-1")), count(conn, "reservations"),
              count(conn, "processed_events"), count(conn, "outbox"))
    parked = []
    assert handle(conn, "inventory", Event(new_id(), "OrderPlaced", "o", payload),
                  lambda e, reason: parked.append(reason)) == "dead_lettered"
    assert parked[0].startswith("Invalid: OrderPlaced")
    assert (dict(inventory.get_stock(conn, "SKU-1")), count(conn, "reservations"),
            count(conn, "processed_events"), count(conn, "outbox")) == before


@pytest.mark.parametrize("payload", [
    stock_reserved(new_id(), total=0),
    {"order_id": new_id(), "items": [], "total_cents": 100},
])
def test_a_charge_for_nothing_is_parked(db, payload):
    parked = []
    assert handle(db["payments"], "payments", Event(new_id(), "StockReserved", "o", payload),
                  lambda e, reason: parked.append(reason)) == "dead_lettered"
    assert count(db["payments"], "payments") == 0


def test_an_inventory_change_the_reservation_does_not_fit_is_parked(db):
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", 5)
    shipped, released = new_id(), new_id()
    for order in (shipped, released):
        apply(conn, "inventory", Event(new_id(), "OrderPlaced", order,
                                       order_placed(order, ("SKU-1", 1, 100))))
    apply(conn, "inventory", Event(new_id(), "OrderConfirmed", shipped, {"order_id": shipped}))
    apply(conn, "inventory", Event(new_id(), "OrderCancelled", released, {"order_id": released}))
    before = dict(inventory.get_stock(conn, "SKU-1")), count(conn, "outbox")
    parked = []
    for kind, order in (("OrderConfirmed", released), ("OrderCancelled", shipped),
                        ("OrderConfirmed", new_id())):
        assert handle(conn, "inventory", Event(new_id(), kind, order, {"order_id": order}),
                      lambda e, reason: parked.append(reason)) == "dead_lettered"
    assert [r.split(":")[0] for r in parked] == ["InvalidTransition"] * 3
    assert (dict(inventory.get_stock(conn, "SKU-1")), count(conn, "outbox")) == before


def test_a_repeated_change_of_the_same_kind_is_applied_as_a_no_op(db):
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", 5)
    order = new_id()
    apply(conn, "inventory", Event(new_id(), "OrderPlaced", order,
                                   order_placed(order, ("SKU-1", 1, 100))))
    for _ in range(2):                  # two events, two ids: the second finds it done
        assert apply(conn, "inventory", Event(new_id(), "OrderConfirmed", order,
                                              {"order_id": order})) == "applied"
    assert inventory.get_stock(conn, "SKU-1")["on_hand"] == 4


def test_an_event_that_does_not_fit_the_order_is_parked(db):
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    order_id = place(db)
    Bus(db).drain()                                           # confirmed
    late = Event(new_id(), "PaymentDeclined", order_id,
                 {"order_id": order_id, "reason": "late"}, "payment.events")
    parked = []
    assert handle(db["orders"], "orders", late, lambda e, r: parked.append(r)) == "dead_lettered"
    assert parked[0].startswith("InvalidTransition") and \
        orders.get(db["orders"], order_id)["status"] == "confirmed"
    unknown = Event(new_id(), "PaymentCaptured", "o", {"order_id": new_id(), "amount_cents": 5})
    assert handle(db["orders"], "orders", unknown, lambda e, r: parked.append(r)) == \
        "dead_lettered"
    assert parked[1].startswith("UnknownOrder")


@pytest.mark.parametrize("failure", ["a bug", "a missing table"])
def test_a_failure_that_is_not_the_events_stops_the_consumer_and_parks_nothing(
        db, monkeypatch, failure):
    from orderflow import consumer

    def broken(conn, payload):
        if failure == "a bug":
            raise KeyError("total")
        conn.execute("SELECT * FROM no_such_table")
    monkeypatch.setitem(consumer.HANDLERS["payments"], "StockReserved", broken)
    parked = []
    with pytest.raises((KeyError, psycopg.errors.UndefinedTable)):
        handle(db["payments"], "payments", Event(new_id(), "StockReserved", "o",
                                                 stock_reserved(new_id())),
               lambda e, r: parked.append(r))
    assert parked == [] and count(db["payments"], "processed_events") == 0


def test_a_transient_failure_is_retried_with_backoff(db, monkeypatch):
    from orderflow import consumer

    calls, slept = [], []

    def flaky(conn, payload):
        calls.append(1)
        if len(calls) < 3:
            raise psycopg.OperationalError("connection reset")
    monkeypatch.setitem(consumer.HANDLERS["payments"], "StockReserved", flaky)
    event = Event(new_id(), "StockReserved", "o", stock_reserved(new_id()))
    assert handle(db["payments"], "payments", event, lambda e, r: None,
                  sleep=slept.append) == "applied"
    assert len(calls) == 3 and slept == [0.2, 0.4]


def test_a_failure_that_persists_stops_the_consumer_uncommitted(db, monkeypatch):
    from orderflow import consumer

    def down(conn, payload):
        raise psycopg.OperationalError("database is down")
    monkeypatch.setitem(consumer.HANDLERS["payments"], "StockReserved", down)
    with pytest.raises(psycopg.OperationalError):
        handle(db["payments"], "payments", Event(new_id(), "StockReserved", "o",
                                                 stock_reserved(new_id())),
               lambda e, r: None, attempts=3, sleep=lambda s: None)


def test_a_dropped_connection_is_replaced_and_the_event_applied_once(db, urls):
    from orderflow.db import connect

    database = Database(lambda: connect(urls["payments"]))
    lost = database.connection().info.backend_pid
    db["payments"].execute("SELECT pg_terminate_backend(%s)", (lost,))
    order = new_id()
    slept = []
    assert handle(database, "payments", Event(new_id(), "StockReserved", order,
                                              stock_reserved(order)),
                  lambda e, r: None, sleep=slept.append) == "applied"
    assert len(slept) == 1 and database.connection().info.backend_pid != lost
    assert count(db["payments"], "payments") == 1 and count(db["payments"], "processed_events") == 1
    database.close()


def test_a_database_that_comes_back_is_reconnected_to(db, urls):
    from orderflow.db import connect

    tries = []

    def opens_on_the_third_try():
        tries.append(1)
        if len(tries) < 3:
            raise psycopg.OperationalError("connection refused")
        return connect(urls["payments"])
    database = Database(opens_on_the_third_try)
    order = new_id()
    assert handle(database, "payments", Event(new_id(), "StockReserved", order,
                                              stock_reserved(order)),
                  lambda e, r: None, sleep=lambda s: None) == "applied"
    assert len(tries) == 3 and count(db["payments"], "payments") == 1
    database.close()


@pytest.mark.parametrize("same_event", [True, False])
def test_two_charges_for_one_order_at_once_charge_it_once(db, urls, same_event):
    from orderflow.db import connect

    order = new_id()
    first = Event(new_id(), "StockReserved", order, stock_reserved(order))
    second = first if same_event else Event(new_id(), "StockReserved", order,
                                            stock_reserved(order))
    barrier = threading.Barrier(2)

    def deliver(event):
        with connect(urls["payments"]) as conn:
            barrier.wait()
            return handle(conn, "payments", event, lambda e, r: None)

    with ThreadPoolExecutor(2) as pool:
        outcomes = sorted(pool.map(deliver, (first, second)))
    assert outcomes == (["applied", "duplicate"] if same_event else ["applied", "applied"])
    assert count(db["payments"], "payments") == 1 and count(db["payments"], "outbox") == 1


def test_an_outbox_write_that_fails_undoes_the_settlement(db, monkeypatch):
    from orderflow import outbox

    inventory.set_stock(db["inventory"], "SKU-1", 5)
    order_id = place(db)

    def boom(*args, **kwargs):
        raise RuntimeError("outbox unavailable")
    monkeypatch.setattr(outbox, "record", boom)
    with pytest.raises(RuntimeError):
        handle(db["orders"], "orders", Event(new_id(), "PaymentCaptured", order_id,
                                             {"order_id": order_id, "amount_cents": 1000}),
               lambda e, r: None)
    assert orders.get(db["orders"], order_id)["status"] == "pending"
    assert count(db["orders"], "processed_events") == 0


# The loop, with stand-ins for the Kafka consumer and producer.

class Message:
    def __init__(self, value, key=b"o", headers=None, offset=0, topic="order.events"):
        self._value, self._key, self._headers = value, key, headers
        self._offset, self._topic = offset, topic

    def topic(self): return self._topic
    def partition(self): return 0
    def offset(self): return self._offset
    def key(self): return self._key
    def value(self): return self._value
    def headers(self): return self._headers
    def error(self): return None


class Source:
    def __init__(self, *messages):
        self.messages, self.committed = list(messages), []

    def poll(self, timeout):
        return self.messages.pop(0) if self.messages else None

    def commit(self, message, asynchronous):
        self.committed.append(message.offset())

    def more(self) -> bool:
        return bool(self.messages)


class Broker:
    """confirms, times out (nothing confirmed) or refuses what it is sent."""
    def __init__(self, behaviour="confirms"):
        self.behaviour, self.sent, self.waiting = behaviour, [], []

    def produce(self, topic, key, value, headers, on_delivery):
        self.sent.append((topic, key, value, headers))
        self.waiting.append(on_delivery)

    def flush(self, timeout):
        if self.behaviour == "times out":
            return len(self.waiting)
        for confirm in self.waiting:
            confirm(None if self.behaviour == "confirms" else "broker down", None)
        self.waiting = []
        return 0


def message_for(event_type: str, payload: dict, offset: int = 0) -> Message:
    return Message(json.dumps(payload).encode(), payload["order_id"].encode(),
                   [("eventId", new_id().encode()), ("eventType", event_type.encode())], offset)


@pytest.mark.parametrize("behaviour", ["times out", "refuses"])
def test_a_dead_letter_the_broker_does_not_confirm_stops_the_loop_uncommitted(db, behaviour):
    order = new_id()
    source = Source(Message(b"not json", offset=7),
                    message_for("OrderPlaced", order_placed(order, ("SKU-1", -2, 100)), 8))
    for _ in range(2):                                # a malformed message, then an invalid one
        with pytest.raises(DeadLetterFailed):
            serve("inventory", source, Broker(behaviour), db["inventory"], source.more)
    assert source.committed == []
    assert count(db["inventory"], "processed_events") == 0


def test_a_message_that_is_not_an_event_is_parked_byte_for_byte_and_passed(db):
    bad_utf8 = b"\xff\xfe"
    order = new_id()
    source = Source(
        Message(b"{}", headers=[("eventId", bad_utf8), ("eventType", b"OrderPlaced")], offset=1),
        Message(b'{"order_id": "x"}', key=bad_utf8,
                headers=[("eventId", b"e"), ("eventType", b"OrderPlaced")], offset=2),
        Message(bad_utf8, headers=[("eventId", b"e"), ("eventType", b"OrderPlaced")], offset=3),
        message_for("OrderPlaced", order_placed(order, ("SKU-1", 1, 100)), 4))
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    broker = Broker()
    serve("inventory", source, broker, db["inventory"], source.more)
    assert source.committed == [1, 2, 3, 4]
    assert len(broker.sent) == 3
    for (topic, _key, _value, headers), original in zip(broker.sent, (1, 2, 3), strict=True):
        assert topic == "order.events.dlq"
        assert dict(headers)["source"] == f"order.events/0/{original}".encode()
        assert dict(headers)["reason"].startswith(b"Malformed")
    assert broker.sent[0][3][0] == ("eventId", bad_utf8)          # the original header, kept
    assert broker.sent[1][1] == bad_utf8 and broker.sent[2][2] == bad_utf8
    assert inventory.get_stock(db["inventory"], "SKU-1")["reserved"] == 1   # the event applied


def test_an_event_id_that_is_not_a_uuid_is_parked_and_the_next_event_applied(db):
    order = new_id()
    bad = message_for("OrderPlaced", order_placed(new_id(), ("SKU-1", 1, 100)), 1)
    bad._headers = [("eventId", b"not-a-uuid"), ("eventType", b"OrderPlaced")]
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    source = Source(bad, message_for("OrderPlaced", order_placed(order, ("SKU-1", 1, 100)), 2))
    with pytest.raises(DeadLetterFailed):                      # unconfirmed: not committed
        serve("inventory", source, Broker("times out"), db["inventory"], source.more)
    assert source.committed == []
    source = Source(bad, message_for("OrderPlaced", order_placed(order, ("SKU-1", 1, 100)), 2))
    broker = Broker()
    serve("inventory", source, broker, db["inventory"], source.more)
    assert source.committed == [1, 2]
    assert dict(broker.sent[0][3])["reason"] == b"Malformed: eventId is not a UUID"
    assert inventory.get_stock(db["inventory"], "SKU-1")["reserved"] == 1


def test_an_event_id_with_a_trailing_newline_is_parked_and_the_next_event_applied(db):
    order = new_id()
    bad = message_for("OrderPlaced", order_placed(new_id(), ("SKU-1", 1, 100)), 1)
    bad._headers = [("eventId", (new_id() + "\n").encode()), ("eventType", b"OrderPlaced")]
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    good = message_for("OrderPlaced", order_placed(order, ("SKU-1", 1, 100)), 2)
    source = Source(bad, good)
    with pytest.raises(DeadLetterFailed):
        serve("inventory", source, Broker("refuses"), db["inventory"], source.more)
    assert source.committed == []
    source = Source(bad, good)
    serve("inventory", source, Broker(), db["inventory"], source.more)
    assert source.committed == [1, 2]
    assert inventory.get_stock(db["inventory"], "SKU-1")["reserved"] == 1


def test_a_reason_postgres_cannot_store_is_parked_and_the_next_event_applied(db):
    inventory.set_stock(db["inventory"], "SKU-1", 5)
    poisoned, fine = place(db), place(db)
    source = Source(
        message_for("PaymentDeclined", {"order_id": poisoned, "reason": "bad\x00card"}, 1),
        message_for("PaymentDeclined", {"order_id": fine, "reason": "over the card limit"}, 2))
    with pytest.raises(DeadLetterFailed):
        serve("orders", source, Broker("times out"), db["orders"], source.more)
    assert source.committed == [] and orders.get(db["orders"], poisoned)["status"] == "pending"
    source = Source(
        message_for("PaymentDeclined", {"order_id": poisoned, "reason": "bad\x00card"}, 1),
        message_for("PaymentDeclined", {"order_id": fine, "reason": "over the card limit"}, 2))
    broker = Broker()
    serve("orders", source, broker, db["orders"], source.more)
    assert source.committed == [1, 2]
    assert dict(broker.sent[0][3])["reason"].startswith(b"Invalid: PaymentDeclined: a NUL")
    assert orders.get(db["orders"], poisoned)["status"] == "pending"
    assert orders.get(db["orders"], fine)["status"] == "cancelled"
    assert count(db["orders"], "processed_events") == 1


def test_a_total_beyond_any_order_is_parked_and_the_next_charge_made(db):
    order = new_id()
    source = Source(
        message_for("StockReserved", stock_reserved(new_id(), total=2 ** 63), 1),
        message_for("StockReserved", stock_reserved(order), 2))
    broker = Broker()
    serve("payments", source, broker, db["payments"], source.more)
    assert source.committed == [1, 2] and len(broker.sent) == 1
    assert dict(broker.sent[0][3])["reason"].startswith(b"Invalid: StockReserved: total_cents")
    assert count(db["payments"], "payments") == 1 and payments.get(db["payments"], order)


def test_a_failure_that_is_not_the_events_stops_the_loop_before_its_offset(db, monkeypatch):
    from orderflow import consumer

    monkeypatch.setitem(consumer.HANDLERS["inventory"], "OrderPlaced",
                        lambda conn, payload: conn.execute("SELECT * FROM no_such_table"))
    source = Source(message_for("OrderPlaced", order_placed(new_id(), ("SKU-1", 1, 100)), 5))
    broker = Broker()
    with pytest.raises(psycopg.errors.UndefinedTable):
        serve("inventory", source, broker, db["inventory"], source.more)
    assert source.committed == [] and broker.sent == []
