"""The HTTP surface of each service."""

import pytest
from fastapi.testclient import TestClient

from orderflow import api
from orderflow.config import Settings

ORDER = {"customer": "ada", "items": [{"sku": "SKU-1", "quantity": 1, "unit_price_cents": 500}]}


@pytest.fixture
def client(db, monkeypatch):
    """The apps, pointed at the test databases."""
    class TestSettings(Settings):
        def database_url(self, service: str) -> str:
            return super().database_url(f"{service}_test")

    monkeypatch.setattr(api, "get_settings", TestSettings)
    return {"orders": TestClient(api.create_orders_app()),
            "inventory": TestClient(api.create_inventory_app()),
            "payments": TestClient(api.create_payments_app())}


def test_placing_an_order_and_retrying_it(client):
    orders = client["orders"]
    first = orders.post("/orders", json=ORDER, headers={"Idempotency-Key": "k"})
    again = orders.post("/orders", json=ORDER, headers={"Idempotency-Key": "k"})
    assert first.status_code == again.status_code == 201
    assert first.json()["id"] == again.json()["id"] and first.json()["status"] == "pending"
    other = orders.post("/orders", headers={"Idempotency-Key": "k"},
                        json={**ORDER, "customer": "bob"})
    assert other.status_code == 409
    assert orders.get(f"/orders/{first.json()['id']}").json()["total_cents"] == 500


def test_bad_input_is_refused(client):
    orders = client["orders"]
    assert orders.post("/orders", json={"customer": "ada", "items": []}).status_code == 422
    bad_sku = {"customer": "ada", "items": [{"sku": "x", "quantity": 1, "unit_price_cents": 1}]}
    assert orders.post("/orders", json=bad_sku).status_code == 422
    assert orders.get("/orders/00000000-0000-0000-0000-000000000000").status_code == 404


def test_stock_cannot_be_set_below_what_is_reserved(client, db):
    from orderflow.inventory import service as inventory

    inv = client["inventory"]
    assert inv.put("/stock/SKU-1", json={"on_hand": 3}).json()["available"] == 3
    inventory.reserve(db["inventory"], "00000000-0000-0000-0000-000000000001",
                      [{"sku": "SKU-1", "quantity": 2}], 100)
    assert inv.put("/stock/SKU-1", json={"on_hand": 1}).status_code == 409
    assert inv.get("/stock/SKU-1").json() == {"sku": "SKU-1", "on_hand": 3, "reserved": 2,
                                              "available": 1}


def test_a_malformed_id_is_a_validation_error_not_a_server_error(client):
    assert client["orders"].get("/orders/not-a-uuid").status_code == 422
    assert client["payments"].get("/payments/not-a-uuid").status_code == 422


def test_the_largest_order_validation_allows_is_placed_whole(client):
    """20 lines of 100 units at the highest unit price: 20,000,000,000 cents."""
    items = [{"sku": f"SKU-{i}", "quantity": 100, "unit_price_cents": 10_000_000}
             for i in range(1, 21)]
    r = client["orders"].post("/orders", json={"customer": "ada", "items": items})
    assert r.status_code == 201, r.text
    assert r.json()["total_cents"] == 20_000_000_000
    too_many = [*items, {"sku": "SKU-21", "quantity": 1, "unit_price_cents": 1}]
    assert client["orders"].post("/orders", json={"customer": "ada",
                                                  "items": too_many}).status_code == 422
