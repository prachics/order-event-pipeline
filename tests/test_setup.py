"""Setting up from empty databases, as the README does."""

import psycopg

from orderflow.config import SERVICES, get_settings
from orderflow.db import migrate

TABLES = {"orders": {"orders", "outbox"}, "inventory": {"stock", "reservations", "outbox"},
          "payments": {"payments", "outbox"}}


def test_migrate_creates_every_service_s_tables_and_can_run_again(urls):
    settings = get_settings()
    names = {service: f"{service}_setup_test" for service in SERVICES}
    with psycopg.connect(settings.database_url("orderflow"), autocommit=True) as admin:
        for name in names.values():
            admin.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
            admin.execute(f"CREATE DATABASE {name}")
        try:
            fresh = {service: settings.database_url(name) for service, name in names.items()}
            migrate(fresh)
            migrate(fresh)                                   # again: nothing to do, no error
            for service, url in fresh.items():
                with psycopg.connect(url) as conn:
                    found = {r[0] for r in conn.execute(
                        "SELECT tablename FROM pg_tables WHERE schemaname = 'public'")}
                assert found == TABLES[service], service
        finally:
            for name in names.values():
                admin.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
