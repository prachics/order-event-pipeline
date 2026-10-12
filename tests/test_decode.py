"""Reading a message and checking its payload: no database or broker needed, so these
run everywhere."""

import json
import uuid

import pytest

from orderflow import events
from orderflow.consumer import Malformed, decode

ID = str(uuid.uuid4())
ID_BYTES = ID.encode()


def message(value=b'{"order_id": "x"}', key=b"o", event_id=ID_BYTES,
            event_type=b"OrderPlaced"):
    headers = [(k, v) for k, v in (("eventId", event_id), ("eventType", event_type))
               if v is not None]
    return ("order.events", 0, 5, key, value, headers)


def test_a_well_formed_message_is_an_event():
    event = decode(*message())
    assert (event.id, event.type, event.key, event.payload, event.offset) == \
        (ID, "OrderPlaced", "o", {"order_id": "x"}, 5)


@pytest.mark.parametrize("parts,why", [
    ({"event_id": (ID + "\n").encode()}, "eventId is not a UUID"),
    ({"event_id": b"not-a-uuid"}, "eventId is not a UUID"),
    ({"event_id": None}, "missing payload, eventId or eventType"),
    ({"event_type": None}, "missing payload, eventId or eventType"),
    ({"event_id": b"\xff"}, "a header or the key is not UTF-8"),
    ({"key": b"\xff"}, "a header or the key is not UTF-8"),
    ({"value": b"\xff{}"}, "value is not JSON"),
    ({"value": b"[1]"}, "missing payload, eventId or eventType"),
    ({"value": b'{"a": ' * 100_000 + b"1" + b"}" * 100_000}, "value is not JSON"),
])
def test_a_message_that_is_not_an_event_is_malformed(parts, why):
    with pytest.raises(Malformed, match=why):
        decode(*message(**parts))


ORDER = str(uuid.uuid4())


@pytest.mark.parametrize("kind,payload", [
    ("PaymentDeclined", {"order_id": ORDER, "reason": "bad\x00card"}),
    ("StockRejected", {"order_id": ORDER, "reason": "fine", "note": ["\x00"]}),
    ("OrderConfirmed", {"order_id": ORDER + "\n"}),
])
def test_a_payload_postgres_could_not_store_is_invalid(kind, payload):
    with pytest.raises(events.Invalid):
        events.check(kind, payload)


def test_a_checked_payload_keeps_only_its_types_fields():
    placed = {"order_id": ORDER, "customer": "ada", "total_cents": 200, "debug": {"x": 1},
              "items": [{"sku": "SKU-1", "quantity": 2, "unit_price_cents": 100, "extra": "y"}]}
    assert events.check("OrderPlaced", placed) == {
        "order_id": ORDER, "total_cents": 200,
        "items": [{"sku": "SKU-1", "quantity": 2, "unit_price_cents": 100}]}
    assert json.dumps(events.check("OrderConfirmed", {"order_id": ORDER})) == \
        json.dumps({"order_id": ORDER, "reason": None})
