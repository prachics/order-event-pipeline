"""Consumers: each service applies the events it cares about, once.

`python -m orderflow.consumer inventory` (or orders, payments). An offset is
committed only after its message was applied, found already applied, skipped (a
type this consumer ignores), or parked in `<topic>.dlq` with the broker's
confirmation: delivery is at least once, and the processed-events row written in
the effect's transaction makes the effect happen once.

Failures that may clear (a dropped connection, a deadlock) are retried, on a new
connection if the old one broke. A message that is not an event, a payload its
type does not allow, or an event the state does not fit is the event's fault and
is parked. Anything else stops the consumer uncommitted, so a broken deployment
cannot drain the backlog into the dead-letter topic.
"""

from __future__ import annotations

import json
import logging
import re
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import psycopg

from orderflow import events
from orderflow.inventory import service as inventory
from orderflow.orders import service as orders
from orderflow.payments import service as payments

log = logging.getLogger(__name__)

TOPICS = {
    "inventory": ["order.events"],
    "payments": ["inventory.events"],
    "orders": ["inventory.events", "payment.events"],
}
HANDLERS: dict[str, dict[str, Callable[[psycopg.Connection, dict], Any]]] = {
    "inventory": {
        "OrderPlaced": lambda c, p: inventory.reserve(c, p["order_id"], p["items"],
                                                      p["total_cents"]),
        "OrderConfirmed": lambda c, p: inventory.commit(c, p["order_id"]),
        "OrderCancelled": lambda c, p: inventory.release(c, p["order_id"]),
    },
    "payments": {
        "StockReserved": lambda c, p: payments.charge(c, p["order_id"], p["total_cents"]),
    },
    "orders": {
        "StockRejected": lambda c, p: orders.settle(c, p["order_id"], "rejected", p["reason"]),
        "PaymentCaptured": lambda c, p: orders.settle(c, p["order_id"], "confirmed"),
        "PaymentDeclined": lambda c, p: orders.settle(c, p["order_id"], "cancelled", p["reason"]),
    },
}

TRANSIENT = (psycopg.OperationalError, psycopg.errors.SerializationFailure,
             psycopg.errors.DeadlockDetected)
PERMANENT = (events.Invalid, orders.InvalidTransition, orders.UnknownOrder,
             inventory.InvalidTransition)
EVENT_ID = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
                      r"[0-9a-fA-F]{12}$")


@dataclass(frozen=True)
class Event:
    id: str
    type: str
    key: str
    payload: dict
    topic: str = ""
    partition: int = 0
    offset: int = 0


class Malformed(Exception):
    """The message is not an event this system can read."""


class DeadLetterFailed(Exception):
    """The broker did not confirm a dead letter: its offset must not be committed."""


class Database:
    """A consumer's connection, opened again once it has broken (a restarted server,
    a dropped network), so a retry runs on a working one."""

    def __init__(self, open_connection: Callable[[], psycopg.Connection]):
        self._open, self._conn = open_connection, None

    def connection(self) -> psycopg.Connection:
        if self._conn is None or self._conn.broken or self._conn.closed:
            if self._conn is not None:
                self._conn.close()
            self._conn = None
            self._conn = self._open()
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()


def apply(conn: psycopg.Connection, consumer: str, event: Event) -> str:
    """Apply the event in one transaction with its processed-events row.
    Returns 'applied', 'duplicate' or 'skipped'."""
    handler = HANDLERS[consumer].get(event.type)
    if handler is None:
        return "skipped"
    payload = events.check(event.type, event.payload)
    with conn.transaction():
        first = conn.execute(
            "INSERT INTO processed_events (consumer, event_id) VALUES (%s, %s) "
            "ON CONFLICT DO NOTHING RETURNING 1", (consumer, event.id)).fetchone()
        if first is None:
            return "duplicate"
        handler(conn, payload)
    return "applied"


def handle(db: Database | psycopg.Connection, consumer: str, event: Event,
           dead_letter: Callable[[Event, str], None], *, attempts: int = 5,
           backoff: float = 0.2, max_backoff: float = 5.0,
           sleep: Callable[[float], None] = time.sleep) -> str:
    """Apply with retries for transient errors; park the event's own failures.
    Returns the outcome, 'dead_lettered' included; raises once retries run out, and
    for any other failure."""
    for attempt in range(1, attempts + 1):
        try:
            conn = db.connection() if isinstance(db, Database) else db
            return apply(conn, consumer, event)
        except TRANSIENT:
            if attempt == attempts:
                raise
            sleep(min(max_backoff, backoff * 2 ** (attempt - 1)))
        except PERMANENT as exc:
            reason = f"{type(exc).__name__}: {exc}"
            log.warning("%s: dead-lettering %s %s: %s", consumer, event.type, event.id, reason)
            dead_letter(event, reason)
            return "dead_lettered"
    raise AssertionError("unreachable")


def decode(topic: str, partition: int, offset: int, key: bytes | None, value: bytes | None,
           headers: list[tuple[str, bytes]] | None) -> Event:
    """A Debezium outbox message: the payload as JSON, id and type in headers."""
    try:
        meta = {k: v.decode() for k, v in (headers or []) if v is not None}
        order = (key or b"").decode()
    except UnicodeDecodeError as exc:
        raise Malformed("a header or the key is not UTF-8") from exc
    try:
        payload = json.loads(value) if value else None
    except (ValueError, RecursionError) as exc:
        raise Malformed("value is not JSON") from exc
    if not isinstance(payload, dict) or "eventId" not in meta or "eventType" not in meta:
        raise Malformed("missing payload, eventId or eventType")
    if not EVENT_ID.fullmatch(meta["eventId"]):
        raise Malformed("eventId is not a UUID")
    return Event(meta["eventId"], meta["eventType"], order, payload, topic, partition, offset)


def park(producer, consumer_name: str, msg, reason: str, timeout: float = 10.0) -> None:
    """Write the message to `<topic>.dlq` as it came (key, value and headers, byte for
    byte), with who parked it, why and where it was read; return only once the broker
    has confirmed it."""
    delivered: list = []
    producer.produce(f"{msg.topic()}.dlq", key=msg.key(), value=msg.value(), headers=[
        *(msg.headers() or []), ("consumer", consumer_name.encode()),
        ("reason", reason[:1000].encode()),
        ("source", f"{msg.topic()}/{msg.partition()}/{msg.offset()}".encode())],
        on_delivery=lambda error, _message: delivered.append(error))
    if producer.flush(timeout) != 0 or not delivered:
        raise DeadLetterFailed(f"no confirmation from the broker within {timeout} s")
    if delivered[0] is not None:
        raise DeadLetterFailed(f"the broker refused it: {delivered[0]}")


def serve(consumer_name: str, consumer, producer, db: Database | psycopg.Connection,
          running: Callable[[], bool] = lambda: True) -> None:
    """Each message is applied or parked, then its offset committed. Any exception
    ends the loop with that message's offset uncommitted."""
    while running():
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.warning("%s: %s", consumer_name, msg.error())
            continue
        try:
            event = decode(msg.topic(), msg.partition(), msg.offset(), msg.key(), msg.value(),
                           msg.headers())
        except Malformed as exc:
            park(producer, consumer_name, msg, f"Malformed: {exc}")
        else:
            handle(db, consumer_name, event,
                   lambda _event, reason, msg=msg: park(producer, consumer_name, msg, reason))
        consumer.commit(message=msg, asynchronous=False)


def run(consumer_name: str) -> None:
    from confluent_kafka import Consumer, Producer

    from orderflow.config import get_settings
    from orderflow.db import connect

    settings = get_settings()
    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap,
                         "group.id": f"{consumer_name}-service",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap, "acks": "all",
                         "enable.idempotence": True})
    consumer.subscribe(TOPICS[consumer_name])
    db = Database(lambda: connect(settings.database_url(consumer_name)))
    log.info("%s consuming %s", consumer_name, ", ".join(TOPICS[consumer_name]))
    try:
        serve(consumer_name, consumer, producer, db)
    finally:
        consumer.close()
        db.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run(sys.argv[1])
