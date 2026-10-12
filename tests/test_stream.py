"""End to end through Debezium and Redpanda: `docker compose up -d`, then
`python -m orderflow migrate`, `python -m connect.register`, then
ORDERFLOW_INTEGRATION=1 pytest tests/test_stream.py."""

import json
import os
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

# A connector's first start snapshots its table before it streams, and the topic is
# created by the first event: the first run can take a while.
WAIT_SECONDS = 120


def place(conn) -> str:
    row, _ = orders.place(conn, NewOrder(customer="stream-test", items=[
        {"sku": "SKU-1", "quantity": 1, "unit_price_cents": 100}]))
    return str(row["id"])


def reject(conn) -> str:
    order_id = str(uuid.uuid4())                # a sku nobody stocks: rejected
    inventory.reserve(conn, order_id, [{"sku": f"STREAM-TEST-{order_id}", "quantity": 1}], 100)
    return order_id


def capture(conn) -> str:
    order_id = str(uuid.uuid4())
    payments.charge(conn, order_id, 100)
    return order_id


@pytest.mark.parametrize("service,topic,act,event_type", [
    ("orders", "order.events", place, "OrderPlaced"),
    ("inventory", "inventory.events", reject, "StockRejected"),
    ("payments", "payment.events", capture, "PaymentCaptured"),
])
def test_each_outbox_event_reaches_its_topic_keyed_by_order_with_its_id_and_type(
        service, topic, act, event_type):
    # Twice: on a fresh connector the first event may arrive with its initial snapshot;
    # the second is written after the first has arrived, so only streaming carries it.
    for _ in range(2):
        published(service, topic, act, event_type)


def published(service, topic, act, event_type) -> None:
    from confluent_kafka import Consumer

    with connect(get_settings().database_url(service)) as conn:
        order_id = act(conn)
        event = conn.execute("SELECT id, type, payload FROM outbox WHERE aggregateid = %s",
                             (order_id,)).fetchone()
    assert event["type"] == event_type

    # From the start of the topic, matched by key: the order id is new, so only this
    # event carries it, and it is found even if it was published before the consumer
    # joined. Metadata is refreshed every second, so a topic created by this very
    # event is seen.
    consumer = Consumer({"bootstrap.servers": get_settings().kafka_bootstrap,
                         "group.id": f"test-{uuid.uuid4()}", "auto.offset.reset": "earliest",
                         "enable.auto.commit": False, "topic.metadata.refresh.interval.ms": 1000})
    consumer.subscribe([topic])
    found = []
    deadline = time.monotonic() + WAIT_SECONDS
    try:
        while time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is not None and not msg.error() and msg.key() == order_id.encode():
                found.append(msg)
                deadline = min(deadline, time.monotonic() + 3)   # any duplicate shows up too
    finally:
        consumer.close()

    assert found, f"{event_type} did not reach {topic} within {WAIT_SECONDS} s"
    assert len(found) == 1
    headers = {k: v.decode() for k, v in found[0].headers()}
    assert headers["eventType"] == event_type
    assert headers["eventId"] == str(event["id"])
    assert json.loads(found[0].value()) == event["payload"]
