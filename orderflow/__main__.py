"""python -m orderflow migrate: create each service's tables in its database."""

from __future__ import annotations

import argparse

from orderflow.config import SERVICES, get_settings
from orderflow.db import migrate


def main() -> None:
    parser = argparse.ArgumentParser(prog="orderflow")
    parser.add_subparsers(dest="command", required=True).add_parser(
        "migrate", help="create every service's tables (run before registering connectors)")
    parser.parse_args()
    settings = get_settings()
    migrate({service: settings.database_url(service) for service in SERVICES})
    print("schema ready:", ", ".join(SERVICES))


if __name__ == "__main__":
    main()
