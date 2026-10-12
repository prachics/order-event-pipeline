"""Consumers: each service applies the events it cares about, once.

`python -m orderflow.consumer inventory` (or orders, payments) reads its topics
with offsets committed by hand: an event's offset is committed only after the
event was applied, found already applied, or parked in the dead-letter topic, so
delivery is at least once and the processed-events table makes the effect
happen once. Kafka keeps one order's events in order (they share a key, so a
partition); a consumer handles a partition's events one at a time.

Errors that may clear (a dropped connection, a deadlock) are retried with capped
backoff; if they persist, the consumer stops without committing, and the event is
redelivered when it restarts. Errors that cannot clear (a malformed event, an
order in a state the event does not fit) go to `<topic>.dlq` with the reason.
"""

from __future__ import annotations

import json
import logging
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import psycopg

from orderflow.inventory import service as inventory
from orderflow.orders import service as orders
from orderflow.payments import service as payments

log = logging.getLogger(__name__)

# What each consumer reads and does. Events it has no handler for are skipped.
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

# Failures that may succeed on a later try; anything else is the event's fault.
TRANSIENT = (psycopg.OperationalError, psycopg.errors.SerializationFailure,
             psycopg.errors.DeadlockDetected)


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


def apply(conn: psycopg.Connection, consumer: str, event: Event) -> str:
    """Apply the event in one transaction with its processed-events row.
    Returns 'applied', 'duplicate' or 'skipped'."""
    handler = HANDLERS[consumer].get(event.type)
    if handler is None:
        return "skipped"
    with conn.transaction():
        first = conn.execute(
            "INSERT INTO processed_events (consumer, event_id) VALUES (%s, %s) "
            "ON CONFLICT DO NOTHING RETURNING 1", (consumer, event.id)).fetchone()
        if first is None:
            return "duplicate"
        handler(conn, event.payload)
    return "applied"


def handle(conn: psycopg.Connection, consumer: str, event: Event,
           dead_letter: Callable[[Event, str], None], *, attempts: int = 5,
           backoff: float = 0.2, max_backoff: float = 5.0,
           sleep: Callable[[float], None] = time.sleep) -> str:
    """Apply with retries for transient errors; park permanent failures.
    Returns the outcome, 'dead_lettered' included; raises once retries run out."""
    for attempt in range(1, attempts + 1):
        try:
            return apply(conn, consumer, event)
        except TRANSIENT:
            if attempt == attempts:
                raise
            sleep(min(max_backoff, backoff * 2 ** (attempt - 1)))
        except Exception as exc:  # noqa: BLE001 - every other failure is the event's
            reason = f"{type(exc).__name__}: {exc}"
            log.warning("%s: dead-lettering %s %s: %s", consumer, event.type, event.id, reason)
            dead_letter(event, reason)
            return "dead_lettered"
    raise AssertionError("unreachable")


def decode(topic: str, partition: int, offset: int, key: bytes | None, value: bytes | None,
           headers: list[tuple[str, bytes]] | None) -> Event:
    """A Debezium outbox message: the payload as JSON, id and type in headers."""
    meta = {k: v.decode() for k, v in (headers or []) if v is not None}
    try:
        payload = json.loads(value) if value else None
    except ValueError as exc:
        raise Malformed("value is not JSON") from exc
    if not isinstance(payload, dict) or "eventId" not in meta or "eventType" not in meta:
        raise Malformed("missing payload, eventId or eventType")
    return Event(meta["eventId"], meta["eventType"], (key or b"").decode(), payload,
                 topic, partition, offset)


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

    def dead_letter(event: Event, reason: str) -> None:
        producer.produce(f"{event.topic}.dlq", key=event.key, value=json.dumps(event.payload),
                         headers={"eventId": event.id, "eventType": event.type,
                                  "consumer": consumer_name, "reason": reason[:1000],
                                  "source": f"{event.topic}/{event.partition}/{event.offset}"})
        producer.flush(10)   # parked durably before the offset moves past it

    with connect(settings.database_url(consumer_name)) as conn:
        log.info("%s consuming %s", consumer_name, ", ".join(TOPICS[consumer_name]))
        try:
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    log.warning("%s: %s", consumer_name, msg.error())
                    continue
                try:
                    event = decode(msg.topic(), msg.partition(), msg.offset(), msg.key(),
                                   msg.value(), msg.headers())
                except Malformed as exc:
                    event = Event("", "", (msg.key() or b"").decode(), {"raw": (msg.value() or b"")
                                  .decode(errors="replace")}, msg.topic(), msg.partition(),
                                  msg.offset())
                    dead_letter(event, f"Malformed: {exc}")
                else:
                    handle(conn, consumer_name, event, dead_letter)
                consumer.commit(message=msg, asynchronous=False)
        finally:
            consumer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run(sys.argv[1])
