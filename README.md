# Order event pipeline

Three services, orders, inventory and payments, that keep each other consistent
through events instead of shared tables or distributed transactions.

**Status:** services, the transactional outbox, the consumers and dead-letter replay
done; the chaos suite and dashboards in progress.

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
  only after an event was applied, found already applied, skipped (a type the
  consumer does not handle), or parked and the broker confirmed the dead letter.
- **In order per order.** Events are keyed by the order id, so one order's events
  share a partition, and a consumer applies a partition's events one at a time.
- **Checked before applied.** Each event type's payload is validated first
  (`orderflow/events.py`): ids are UUIDs, quantities and totals positive, one line
  per sku, an order's total the sum of its lines. A payload that fails changes
  nothing.
- **Retry what may clear, park what cannot, stop on anything else.** A dropped
  connection or a deadlock is retried with capped backoff, on a new connection if
  the old one broke. A message that is not an event (not JSON, not UTF-8), a payload
  its type does not allow, or an event that does not fit the state (a payment for an
  order already cancelled, a confirmation for stock already released) goes to
  `<topic>.dlq` byte for byte, with the reason and where it came from. Anything else
  (retries run out, a missing table, a bug) stops the consumer without committing,
  and the event comes back when it restarts: a broken deployment does not drain the
  backlog into the dead-letter topic.
- StockReserved carries the order's total, so payments never reads the orders
  database.

## Dead letters

A parked message waits in `<topic>.dlq` as it came, with headers saying which
consumer parked it, why, and where it was read. Once the cause is fixed (a missing
reservation made, a bug deployed away), send it back:

```bash
.venv/bin/python -m orderflow.dlq list order.events        # what is waiting, and why
.venv/bin/python -m orderflow.dlq replay order.events      # all of it, or --event-id ID
```

`list` prints one JSON object per line. A replay sends the original key, value and
headers back to the original topic, plus `replayedFrom`. The event was never marked
processed, so the consumer applies it once, or parks it again if the cause is still
there. A message without a UUID event id cannot be applied once, so it is never
replayed; it also stays at the front of its partition's pending letters, so letters
behind it are offered again on later replays (harmless, but repeated) until it is
dealt with by hand. The replayer's consumer group (`dlq-replayer`) moves past each
letter it sent once the broker confirms the resend, so `list` shows only what is
still waiting. A letter left out by `--event-id` stays waiting, and so does
everything after it on its partition: one of those already replayed may be offered
again, which is harmless, since its event id is applied once.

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
ORDERFLOW_INTEGRATION=1 .venv/bin/pytest -q tests/test_stream.py tests/test_flow.py \
    tests/test_partitions.py tests/test_replay.py
```

`test_stream.py` follows each service's events through Debezium to its topic;
`test_flow.py` runs the three consumers as processes and follows whole orders:
confirmed with their stock taken, rejected without a charge, and cancelled with their
stock freed; `test_partitions.py` sends thirty orders' events through a topic with
three partitions and checks no confirmation is applied before its order's
reservation (in one run with random keys instead, 10 of 30 were); `test_replay.py`
parks a confirmation that arrives before its reservation, makes the reservation,
replays it, delivers it a second time, and checks it is applied once and nothing is
left pending for the replayer group.

The tests make their own databases afresh on each run. Without Postgres they are
skipped; `ORDERFLOW_REQUIRE_DB=1` makes that a failure. The stream and flow tests are
the exception: Debezium reads the service databases, so they write their orders,
reservations and payments there, and those rows stay. The flow tests' consumers also
commit their offsets in the services' own consumer groups (`inventory-service` and so
on), as a deployed consumer would; run them with no other consumers attached. Each
consumer's output is kept in a log file, and a consumer that exits fails the test
with the end of its log.
