# Order event pipeline

Three services, orders, inventory and payments, that keep each other consistent
through events instead of shared tables or distributed transactions.

**Status:** services, the transactional outbox and the consumers done; replay, the
chaos suite and dashboards in progress.

## How an order moves

Each arrow is an event a consumer applies in the service it points to.

```
POST /orders ──> orders: pending ──OrderPlaced──> inventory: hold every line, or none
                                                      │
                     ┌─────── StockRejected ──────────┤
                     v                                v StockReserved
           orders: rejected                    payments: charge once
                                                      │
              ┌────────── PaymentDeclined ────────────┤
              v                                       v PaymentCaptured
  orders: cancelled ─> inventory: release      orders: confirmed ─> inventory: commit
```

Each service owns its own database. A state change and the event announcing it
are written in one transaction, the event as a row in the service's `outbox`
table, so neither can exist without the other. Debezium reads new outbox rows
from the Postgres WAL and publishes each to `<aggregate>.events` in Redpanda (a
Kafka-compatible broker), keyed by the aggregate id, so each service's events about
one order land on one partition of its topic in the order they were written. There
is no single order across the three topics: `order.events`, `inventory.events` and
`payment.events` are ordered each on its own.

Every operation can be delivered more than once and still happens once: an order
placed with a repeated `Idempotency-Key` returns the first order (a different body
is a 409), a reservation is decided once per order, a payment is charged once per
order, and an order moves from pending to a final status once. Stock is reserved
all lines or none, with the rows locked in a fixed order so that two orders for
the same items cannot deadlock, and a check constraint keeps reserved stock from
exceeding what is on hand.

## Consumers

Each service runs a consumer (`python -m orderflow.consumer <service>`) for the
topics it reacts to: inventory reads `order.events`, payments `inventory.events`,
orders both `inventory.events` and `payment.events`.

- **Once, though delivered at least once.** A consumer records each event's id in
  its service's `processed_events` table in the same transaction as the event's
  effect, so a redelivered event changes nothing. Offsets are committed by hand,
  only after an event was applied, found already applied, or parked.
- **In order per order.** Events are keyed by the order id, so one order's events
  share a partition, and a consumer applies a partition's events one at a time.
- **Retry what may clear, park what cannot.** A dropped connection or a deadlock is
  retried with capped backoff; if it persists the consumer stops without committing,
  and the event comes back when it restarts. A malformed event, or one that does not
  fit the order's state (a payment for an order already cancelled, say), goes to
  `<topic>.dlq` with the reason and where it came from.
- StockReserved carries the order's total, so payments never reads the orders
  database.

## Run it

```bash
docker compose up -d                     # Postgres, Redpanda, Debezium (Kafka Connect)
python3.12 -m venv .venv && .venv/bin/pip install -e ".[dev]"
.venv/bin/python -m orderflow migrate    # each service's tables, outbox included
.venv/bin/python -m connect.register     # one outbox connector per service database
.venv/bin/uvicorn orderflow.api:orders --port 8301
.venv/bin/python -m orderflow.consumer inventory  # and payments, orders: one process each
```

The inventory and payments APIs are `orderflow.api:inventory` and
`orderflow.api:payments`.

## Tests

```bash
.venv/bin/pytest -q                                           # needs the compose Postgres
ORDERFLOW_INTEGRATION=1 .venv/bin/pytest -q tests/test_stream.py tests/test_flow.py
```

`test_stream.py` follows each service's events through Debezium to its topic;
`test_flow.py` runs the three consumers as processes and follows whole orders:
confirmed with their stock taken, rejected without a charge, and cancelled with their
stock freed.

The tests make their own databases afresh on each run. Without Postgres they are
skipped; `ORDERFLOW_REQUIRE_DB=1` makes that a failure. The stream tests are the
exception: Debezium reads the service databases, so they write their orders,
reservations and payments there, and those rows stay.
