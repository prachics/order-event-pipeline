"""Payments: one charge per order, whatever is delivered twice."""

import uuid

from conftest import events

from orderflow.payments import service as payments


def test_a_charge_is_made_once(db):
    conn, oid = db["payments"], str(uuid.uuid4())
    assert payments.charge(conn, oid, 4_999) == "captured"
    assert payments.charge(conn, oid, 4_999) == "captured"
    assert events(conn) == [("PaymentCaptured", oid)]


def test_a_charge_over_the_card_limit_is_declined(db):
    conn, oid = db["payments"], str(uuid.uuid4())
    assert payments.charge(conn, oid, payments.CARD_LIMIT_CENTS + 1) == "declined"
    assert events(conn) == [("PaymentDeclined", oid)]
    assert payments.get(conn, oid)["reason"] == "over the card limit"


def test_if_the_event_cannot_be_written_nothing_is_charged(db, monkeypatch):
    import pytest

    from orderflow import outbox

    def broken(*_args, **_kwargs):
        raise RuntimeError("outbox unavailable")

    monkeypatch.setattr(outbox, "record", broken)
    with pytest.raises(RuntimeError):
        payments.charge(db["payments"], str(uuid.uuid4()), 1000)
    assert db["payments"].execute("SELECT count(*) AS n FROM payments").fetchone()["n"] == 0


def test_a_charge_past_the_32_bit_range_is_recorded(db):
    oid = str(uuid.uuid4())
    assert payments.charge(db["payments"], oid, 3_000_000_000) == "declined"
    assert payments.get(db["payments"], oid)["amount_cents"] == 3_000_000_000


def test_an_event_leaves_out_fields_that_are_empty(db):
    """Debezium drops null fields from the payload it publishes; the outbox holds
    the event as it will be published."""
    conn, oid = db["payments"], str(uuid.uuid4())
    payments.charge(conn, oid, 100)
    payload = conn.execute("SELECT payload FROM outbox WHERE aggregateid = %s",
                           (oid,)).fetchone()["payload"]
    assert payload == {"order_id": oid, "amount_cents": 100}
