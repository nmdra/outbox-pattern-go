# Outbox Pattern with Go, PostgreSQL WAL, and Kafka

This repository demonstrates the **Transactional Outbox Pattern** using:

- Go
- PostgreSQL
- Logical replication (WAL / `pgoutput`)
- Kafka

The app creates an order and an outbox event in one DB transaction, then a WAL listener publishes outbox events to Kafka.

## Why this exists

In distributed systems, writing business data to a database and publishing an event to a broker is a classic dual-write problem:

1. DB write succeeds, publish fails → state is inconsistent.
2. Publish succeeds, DB write fails → consumers receive a ghost event.

The outbox pattern solves this by writing both business data and an event record to the **same transaction** in the service database.

## How this project works

1. `POST /create-order` is called.
2. The app inserts:
   - a row in `orders`
   - a row in `outbox_events`
   in a single PostgreSQL transaction.
3. A background WAL listener streams logical replication events from PostgreSQL.
4. On `outbox_events` inserts, the listener publishes event payloads to Kafka (`orders.events` topic).

## Architecture

- `cmd/relay/main.go`: app entrypoint, HTTP server, dependency wiring.
- `internal/postgres/db.go`: transactional order + outbox write.
- `internal/cdc/wal_listener.go`: PostgreSQL WAL logical replication listener.
- `internal/kafka/producer.go`: Kafka producer wrapper.
- `sql/migrations/000001_init_schema.up.sql`: schema for `orders` and `outbox_events`.

## Prerequisites

- Docker + Docker Compose
- Go (for local build/test)
- Optional: `make`

## Quick start

From repo root:

```bash
make up
```

Then create an order:

```bash
make trigger-order
```

Watch logs:

```bash
make logs
```

Stop and clean everything:

```bash
make down
```

## Useful development commands

```bash
make help         # list available targets
make tidy         # go mod tidy + go fmt
make test         # run go tests
make build        # build cmd/relay into ./bin
make sqlc         # regenerate sqlc code
make watch        # docker compose watch (live rebuild)
```

## Schema

Initial migration creates:

- `orders(id, product_name, quantity)`
- `outbox_events(id, aggregate_type, aggregate_id, topic, payload, created_at)`

## Notes

- PostgreSQL is configured with `wal_level=logical` for CDC.
- Kafka topic used by this demo is `orders.events`.
- This example focuses on pattern mechanics, not production hardening.
