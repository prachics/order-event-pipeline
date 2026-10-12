"""A dead letter goes back to its topic once its cause is fixed, and is applied once,
even when it is delivered twice.
Needs Redpanda (`docker compose up -d redpanda`), then
ORDERFLOW_INTEGRATION=1 pytest tests/test_replay.py."""

import json
import os
import time
import uuid

import pytest

from orderflow.config import get_settings
from orderflow.consumer import Event, apply, serve
from orderflow.dlq import pending, replay

pytestmark = pytest.mark.skipif(not os.environ.get("ORDERFLOW_INTEGRATION"),
                                reason="needs Redpanda (ORDERFLOW_INTEGRATION=1)")

WAIT_SECONDS = 60


class Counting:
    def __init__(self, producer):
        self.producer, self.parked = producer, 0

    def produce(self, *args, **kwargs):
        self.parked += 1
        self.producer.produce(*args, **kwargs)

    def flush(self, timeout):
        return self.producer.flush(timeout)


class Seen:
    """The consumer, counting the messages it hands over."""

    def __init__(self, consumer):
        self.consumer, self.messages = consumer, 0

    def poll(self, timeout):
        msg = self.consumer.poll(timeout)
        if msg is not None and not msg.error():
            self.messages += 1
        return msg

    def commit(self, **kwargs):
        self.consumer.commit(**kwargs)


def test_a_parked_event_is_replayed_once_its_cause_is_fixed(db):
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    bootstrap = get_settings().kafka_bootstrap
    topic = f"replay-test-{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": bootstrap})
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[topic].result(30)
    conn = db["inventory"]
    conn.execute("INSERT INTO stock (sku, on_hand) VALUES ('SKU-1', 5)")
    order, event_id = str(uuid.uuid4()), str(uuid.uuid4())
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all",
                         "enable.idempotence": True})
    # A confirmation that arrives before its order's reservation exists: parked.
    producer.produce(topic, key=order, value=json.dumps({"order_id": order}),
                     headers=[("eventId", event_id), ("eventType", "OrderConfirmed")])
    assert producer.flush(30) == 0
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"test-{uuid.uuid4()}",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    parking = Counting(producer)
    deadline = time.monotonic() + WAIT_SECONDS

    def reservation() -> str | None:
        row = conn.execute("SELECT status FROM reservations WHERE order_id = %s",
                           (order,)).fetchone()
        return row["status"] if row else None

    try:
        serve("inventory", consumer, parking, conn,
              lambda: time.monotonic() < deadline and parking.parked == 0)
        assert parking.parked == 1 and reservation() is None
        letters, _ = pending(topic, bootstrap)
        assert [(d.event_id, d.event_type, d.consumer) for d in letters] == \
            [(event_id, "OrderConfirmed", "inventory")]
        assert letters[0].reason.startswith("InvalidTransition")

        # The cause fixed: the order's reservation is made.
        apply(conn, "inventory", Event(str(uuid.uuid4()), "OrderPlaced", order, {
            "order_id": order, "total_cents": 100,
            "items": [{"sku": "SKU-1", "quantity": 1, "unit_price_cents": 100}]}))
        assert [d.event_id for d in replay(topic, bootstrap)] == [event_id]
        assert pending(topic, bootstrap)[0] == [] and replay(topic, bootstrap) == []

        # The replayed event delivered twice: the second must change nothing.
        producer.produce(topic, key=order, value=json.dumps({"order_id": order}),
                         headers=[("eventId", event_id), ("eventType", "OrderConfirmed")])
        assert producer.flush(30) == 0
        seen = Seen(consumer)
        serve("inventory", seen, parking, conn,
              lambda: time.monotonic() < deadline and seen.messages < 2)
        assert seen.messages == 2
        assert reservation() == "committed" and parking.parked == 1
        stock = conn.execute("SELECT on_hand, reserved FROM stock WHERE sku = 'SKU-1'").fetchone()
        assert (stock["on_hand"], stock["reserved"]) == (4, 0)
        assert conn.execute("SELECT count(*) AS n FROM outbox WHERE aggregateid = %s AND "
                            "type = 'StockCommitted'", (order,)).fetchone()["n"] == 1
        assert conn.execute("SELECT count(*) AS n FROM processed_events WHERE event_id = %s",
                            (event_id,)).fetchone()["n"] == 1
    finally:
        consumer.close()
        admin.delete_topics([topic, f"{topic}.dlq"])


def test_a_replayed_event_goes_back_to_the_partition_its_order_is_on(db):
    """Debezium publishes with the Java client's partitioner; a replay must place each
    key the same way, or one order's events would be split across partitions."""
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    bootstrap = get_settings().kafka_bootstrap
    topic = f"replay-partitions-{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": bootstrap})
    admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])[topic].result(30)
    like_debezium = Producer({"bootstrap.servers": bootstrap, "partitioner": "murmur2_random"})
    first: dict[str, int] = {}
    orders = [str(uuid.uuid4()) for _ in range(20)]
    for order in orders:            # confirmations with no reservation: each is parked
        like_debezium.produce(topic, key=order, value=json.dumps({"order_id": order}),
                              headers=[("eventId", str(uuid.uuid4())),
                                       ("eventType", "OrderConfirmed")],
                              on_delivery=lambda e, m: first.__setitem__(m.key().decode(),
                                                                         m.partition()))
    assert like_debezium.flush(30) == 0 and len(set(first.values())) > 1
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"test-{uuid.uuid4()}",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    parking = Counting(Producer({"bootstrap.servers": bootstrap}))
    deadline = time.monotonic() + WAIT_SECONDS
    try:
        serve("inventory", consumer, parking, db["inventory"],
              lambda: time.monotonic() < deadline and parking.parked < len(orders))
        assert len(replay(topic, bootstrap)) == len(orders)
        reader = Consumer({"bootstrap.servers": bootstrap, "group.id": f"test-{uuid.uuid4()}",
                           "enable.auto.commit": False, "auto.offset.reset": "earliest"})
        reader.subscribe([topic])
        again: dict[str, int] = {}
        while len(again) < len(orders) and time.monotonic() < deadline:
            msg = reader.poll(1.0)
            if msg is not None and not msg.error() and \
                    any(k == "replayedFrom" for k, _ in msg.headers() or []):
                again[msg.key().decode()] = msg.partition()
        reader.close()
        assert again == first
    finally:
        consumer.close()
        admin.delete_topics([topic, f"{topic}.dlq"])
