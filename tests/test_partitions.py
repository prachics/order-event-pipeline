"""One order's events stay in order through a topic with several partitions, because
they share a key: a confirmation is never applied before its order's reservation.
Needs Redpanda (`docker compose up -d redpanda`), then
ORDERFLOW_INTEGRATION=1 pytest tests/test_partitions.py."""

import json
import os
import time
import uuid

import pytest

from orderflow.config import get_settings
from orderflow.consumer import serve
from orderflow.inventory import service as inventory

pytestmark = pytest.mark.skipif(not os.environ.get("ORDERFLOW_INTEGRATION"),
                                reason="needs Redpanda (ORDERFLOW_INTEGRATION=1)")

ORDERS = 30
PARTITIONS = 3
WAIT_SECONDS = 60


class Counting:
    """The producer the consumer parks with, counting what it parks."""

    def __init__(self, producer):
        self.producer, self.parked = producer, 0

    def produce(self, *args, **kwargs):
        self.parked += 1
        self.producer.produce(*args, **kwargs)

    def flush(self, timeout):
        return self.producer.flush(timeout)


def test_each_orders_events_are_applied_in_order_across_partitions(db):
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    bootstrap = get_settings().kafka_bootstrap
    topic = f"ordering-test-{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": bootstrap})
    admin.create_topics([NewTopic(topic, num_partitions=PARTITIONS,
                                  replication_factor=1)])[topic].result(30)
    conn = db["inventory"]
    inventory.set_stock(conn, "SKU-1", ORDERS)
    orders = [str(uuid.uuid4()) for _ in range(ORDERS)]
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all",
                         "enable.idempotence": True})
    partitions: dict[str, set[int]] = {}

    def sent(error, message):
        assert error is None
        partitions.setdefault(message.key().decode(), set()).add(message.partition())

    # Every order placed, then every order confirmed: without keys, a confirmation
    # could sit on a partition read before the one holding its order's placement.
    for kind in ("OrderPlaced", "OrderConfirmed"):
        for order in orders:
            payload = {"order_id": order}
            if kind == "OrderPlaced":
                payload |= {"items": [{"sku": "SKU-1", "quantity": 1, "unit_price_cents": 100}],
                            "total_cents": 100}
            producer.produce(topic, key=order, value=json.dumps(payload), on_delivery=sent,
                             headers=[("eventId", str(uuid.uuid4())), ("eventType", kind)])
    assert producer.flush(30) == 0

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"test-{uuid.uuid4()}",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    parking = Counting(producer)
    deadline = time.monotonic() + WAIT_SECONDS

    def committed() -> int:
        return conn.execute("SELECT count(*) AS n FROM reservations "
                            "WHERE status = 'committed'").fetchone()["n"]

    try:
        serve("inventory", consumer, parking, conn,
              lambda: time.monotonic() < deadline and committed() < ORDERS)
    finally:
        consumer.close()
        admin.delete_topics([topic, f"{topic}.dlq"])

    assert all(len(p) == 1 for p in partitions.values()), "an order's events on one partition"
    assert len(set().union(*partitions.values())) == PARTITIONS, "orders on every partition"
    assert committed() == ORDERS and parking.parked == 0
    assert inventory.get_stock(conn, "SKU-1")["on_hand"] == 0
