"""Tests run against the compose Postgres, in databases of their own
(orders_test, inventory_test, payments_test), created for each run and emptied
before each test."""

import os

import psycopg
import pytest

from orderflow.config import SERVICES, get_settings
from orderflow.db import connect, create_schema

TABLES = {"orders": "orders", "inventory": "stock, reservations", "payments": "payments"}


def test_url(service: str) -> str:
    return get_settings().database_url(f"{service}_test")


@pytest.fixture(scope="session")
def urls():
    try:
        admin = psycopg.connect(get_settings().database_url("orderflow"), autocommit=True,
                                connect_timeout=3)
    except psycopg.OperationalError as exc:
        if os.environ.get("ORDERFLOW_REQUIRE_DB"):
            pytest.fail(f"database required: {exc}")
        pytest.skip("Postgres not reachable")
    with admin:
        # Made afresh for every run, so the tables always match the current schema.
        for service in SERVICES:
            admin.execute(f"DROP DATABASE IF EXISTS {service}_test WITH (FORCE)")
            admin.execute(f"CREATE DATABASE {service}_test")
    for service in SERVICES:
        with connect(test_url(service)) as conn:
            create_schema(conn, service)
    return {service: test_url(service) for service in SERVICES}


@pytest.fixture
def db(urls):
    conns = {service: connect(url) for service, url in urls.items()}
    for service, conn in conns.items():
        conn.execute(f"TRUNCATE outbox, processed_events, {TABLES[service]}")
    yield conns
    for conn in conns.values():
        conn.close()


def events(conn, aggregate_id=None) -> list[tuple[str, str]]:
    """(type, aggregateid) of the outbox rows, oldest first."""
    rows = conn.execute("SELECT type, aggregateid FROM outbox ORDER BY created_at, id").fetchall()
    return [(r["type"], r["aggregateid"]) for r in rows
            if aggregate_id is None or r["aggregateid"] == aggregate_id]
