"""HTTP APIs, one app per service: `uvicorn orderflow.api:orders` (or inventory,
payments). Each opens connections only to its own database.

No `from __future__ import annotations`: the route signatures use dependency
aliases defined inside each factory, which FastAPI resolves only when annotations
are evaluated where they are written.
"""

import uuid
from collections.abc import Iterator
from typing import Annotated, Any

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, status
from pydantic import BaseModel, Field

from orderflow.config import get_settings
from orderflow.db import connect
from orderflow.inventory import service as inventory_service
from orderflow.orders import service as order_service
from orderflow.payments import service as payment_service


def _db(service: str):
    def dependency() -> Iterator[psycopg.Connection]:
        with connect(get_settings().database_url(service)) as conn:
            yield conn
    return dependency


def create_orders_app() -> FastAPI:
    app = FastAPI(title="orders")
    DB = Annotated[psycopg.Connection, Depends(_db("orders"))]

    @app.post("/orders", status_code=status.HTTP_201_CREATED)
    def place(order: order_service.NewOrder, conn: DB,
              idempotency_key: Annotated[str | None, Header(max_length=100)] = None
              ) -> dict[str, Any]:
        try:
            row, _created = order_service.place(conn, order, idempotency_key)
        except order_service.IdempotencyConflict as exc:
            raise HTTPException(status.HTTP_409_CONFLICT,
                                "this Idempotency-Key was used for a different order") from exc
        return _order(row)

    @app.get("/orders/{order_id}")
    def get(order_id: uuid.UUID, conn: DB) -> dict[str, Any]:
        row = order_service.get(conn, str(order_id))
        if row is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"no order {order_id}")
        return _order(row)

    return app


def _order(row: dict) -> dict:
    return {"id": str(row["id"]), "customer": row["customer"], "items": row["items"],
            "total_cents": row["total_cents"], "status": row["status"], "reason": row["reason"]}


class StockLevel(BaseModel):
    on_hand: int = Field(ge=0, le=1_000_000)


def create_inventory_app() -> FastAPI:
    app = FastAPI(title="inventory")
    DB = Annotated[psycopg.Connection, Depends(_db("inventory"))]

    @app.put("/stock/{sku}")
    def set_stock(sku: str, level: StockLevel, conn: DB) -> dict[str, Any]:
        try:
            inventory_service.set_stock(conn, sku, level.on_hand)
        except psycopg.errors.CheckViolation as exc:
            raise HTTPException(status.HTTP_409_CONFLICT,
                                "on_hand cannot drop below what is reserved") from exc
        return inventory_service.get_stock(conn, sku)

    @app.get("/stock/{sku}")
    def get_stock(sku: str, conn: DB) -> dict[str, Any]:
        row = inventory_service.get_stock(conn, sku)
        if row is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"no stock for {sku}")
        return row

    return app


def create_payments_app() -> FastAPI:
    app = FastAPI(title="payments")
    DB = Annotated[psycopg.Connection, Depends(_db("payments"))]

    @app.get("/payments/{order_id}")
    def get(order_id: uuid.UUID, conn: DB) -> dict[str, Any]:
        row = payment_service.get(conn, str(order_id))
        if row is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"no payment for {order_id}")
        return {**row, "order_id": str(row["order_id"])}

    return app


orders = create_orders_app()
inventory = create_inventory_app()
payments = create_payments_app()
