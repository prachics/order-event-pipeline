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
