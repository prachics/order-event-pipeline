"""End to end through Debezium and Redpanda: `docker compose up -d`, then
`python -m connect.register`, then ORDERFLOW_INTEGRATION=1 pytest tests/test_stream.py."""

import os
import time
import uuid

import pytest

from orderflow.config import get_settings
from orderflow.db import connect
from orderflow.orders import service as orders
from orderflow.orders.service import NewOrder

pytestmark = pytest.mark.skipif(not os.environ.get("ORDERFLOW_INTEGRATION"),
                                reason="needs the compose stack (ORDERFLOW_INTEGRATION=1)")


def test_a_placed_order_reaches_kafka_keyed_by_order_with_its_event_headers():
    from confluent_kafka import Consumer

    consumer = Consumer({"bootstrap.servers": get_settings().kafka_bootstrap,
                         "group.id": f"test-{uuid.uuid4()}", "auto.offset.reset": "latest"})
    consumer.subscribe(["order.events"])
    deadline = time.monotonic() + 30
    while not consumer.assignment() and time.monotonic() < deadline:
        consumer.poll(0.5)                      # join the group before producing

    with connect(get_settings().database_url("orders")) as conn:
        row, _ = orders.place(conn, NewOrder(customer="stream-test", items=[
            {"sku": "SKU-1", "quantity": 1, "unit_price_cents": 100}]))
    order_id = str(row["id"])

    found = None
    while found is None and time.monotonic() < deadline:
        msg = consumer.poll(1.0)
        if msg is not None and not msg.error() and msg.key() == order_id.encode():
            found = msg
    consumer.close()
    assert found is not None, "OrderPlaced did not reach order.events within 30 s"
    headers = {k: v.decode() for k, v in found.headers()}
    assert headers["eventType"] == "OrderPlaced" and uuid.UUID(headers["eventId"])
