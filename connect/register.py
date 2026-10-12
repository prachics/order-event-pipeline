"""Register one Debezium connector per service database: `python -m connect.register`.

Each connector reads only that database's `outbox` table from the WAL and, through
Debezium's outbox event router, publishes every new row to `<aggregatetype>.events`
with the aggregate id as the message key (so an order's events stay in order on one
partition) and the event id and type as headers (consumers deduplicate by id).
"""

from __future__ import annotations

import os
import sys

import httpx

from orderflow.config import SERVICES, get_settings


def connector(service: str) -> dict:
    return {
        "name": f"{service}-outbox",
        "config": {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "plugin.name": "pgoutput",
            "database.hostname": os.environ.get("CONNECT_DB_HOST", "postgres"),
            "database.port": "5432",
            "database.user": "orderflow",
            "database.password": os.environ.get("POSTGRES_PASSWORD", "orderflow_dev_password"),
            "database.dbname": service,
            "topic.prefix": service,
            "table.include.list": "public.outbox",
            "slot.name": f"{service}_outbox",
            "publication.name": f"{service}_outbox",
            "publication.autocreate.mode": "filtered",
            "tombstones.on.delete": "false",
            "key.converter": "org.apache.kafka.connect.storage.StringConverter",
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable": "false",
            "transforms": "outbox",
            "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
            "transforms.outbox.route.by.field": "aggregatetype",
            "transforms.outbox.route.topic.replacement": "${routedByValue}.events",
            "transforms.outbox.table.field.event.id": "id",
            "transforms.outbox.table.field.event.key": "aggregateid",
            "transforms.outbox.table.field.event.payload": "payload",
            "transforms.outbox.table.expand.json.payload": "true",
            "transforms.outbox.table.fields.additional.placement":
                "type:header:eventType,id:header:eventId",
        },
    }


def register(connect_url: str) -> None:
    with httpx.Client(base_url=connect_url, timeout=30) as http:
        for service in SERVICES:
            spec = connector(service)
            r = http.put(f"/connectors/{spec['name']}/config", json=spec["config"])
            r.raise_for_status()
            print(f"{spec['name']}: {'created' if r.status_code == 201 else 'updated'}")


if __name__ == "__main__":
    register(sys.argv[1] if len(sys.argv) > 1 else get_settings().connect_url)
