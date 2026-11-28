# Order Event Pipeline

Three services (orders, inventory, payments) that stay consistent through events instead of shared tables or distributed transactions.

```
POST /orders ─> orders: pending ──OrderPlaced──> inventory: hold every line, or none
                                                    │
                   ┌────── StockRejected ───────────┤
                   v                                v StockReserved
         orders: rejected                   payments: charge once
                                                    │
            ┌───────── PaymentDeclined ─────────────┤
            v                                       v PaymentCaptured
orders: cancelled ─> inventory: release     orders: confirmed ─> inventory: commit
```

## How it works

- **Transactional outbox:** a state change and its event are written in one Postgres transaction, the event as a row in the service's `outbox` table. Neither can exist without the other.
- **Change data capture:** Debezium reads new outbox rows from the WAL and publishes them to Redpanda (Kafka-compatible), keyed by order id, so one order's events stay in order on one partition.
- **Idempotent consumers:** each consumer records the event id in `processed_events` in the same transaction as the effect, so a redelivered event changes nothing. Offsets are committed only after the event is applied, found already applied, skipped, or parked.
- **Dead-letter queue and replay:** a bad message is parked byte for byte in `<topic>.dlq` with the reason. Once fixed, `orderflow.dlq replay` sends it back to its original topic.
- **No deadlocks, no oversell:** stock is reserved all lines or none, rows locked in a fixed order, with a check constraint on reserved stock.

## Run it

Needs Docker and Python 3.11+.

```bash
docker compose up -d                       # Postgres, Redpanda, Debezium
python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
.venv/bin/python -m orderflow migrate      # each service's tables, outbox included
.venv/bin/python -m connect.register       # one outbox connector per service database
.venv/bin/uvicorn orderflow.api:orders --port 8301
.venv/bin/python -m orderflow.consumer inventory   # then payments, orders
```

Inventory and payments APIs: `orderflow.api:inventory`, `orderflow.api:payments`.

Dead letters:

```bash
.venv/bin/python -m orderflow.dlq list order.events
.venv/bin/python -m orderflow.dlq replay order.events
```

## Layout

| Path | What is there |
|---|---|
| `orderflow/orders`, `inventory`, `payments` | The three services: domain logic and HTTP APIs |
| `orderflow/outbox.py`, `consumer.py`, `dlq.py` | Outbox writes, idempotent consumer loop, dead-letter list and replay |
| `orderflow/events.py` | Event payload validation |
| `connect/` | Registers the Debezium outbox connectors |
| `db/init.sql` | Creates each service's database |

## Tests

```bash
.venv/bin/pytest -q                                   # needs the compose Postgres
ORDERFLOW_INTEGRATION=1 .venv/bin/pytest -q tests/test_stream.py tests/test_flow.py \
    tests/test_partitions.py tests/test_replay.py     # full stack: Debezium, Redpanda, real consumers
```

The integration tests follow whole orders through the three services, check per-order ordering across partitions, and replay a dead letter to confirm it is applied exactly once. CI runs the unit tests against Postgres.

Design notes, consumer rules and dead-letter details: [docs/DESIGN.md](docs/DESIGN.md).

## Stack

Python, FastAPI, PostgreSQL, Debezium, Redpanda (Kafka), Docker Compose · MIT licensed
