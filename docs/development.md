# Local development

## Validate a connector

From the repository root with Go 1.24 or later, run the checker with a synthetic DSN. It validates configuration locally and exits without opening network connections.

```sh
go build -o bin/cdc ./cmd/cdc
POSTGRES_DSN='postgres://localhost/commerce' ./bin/cdc run --config configs/example.yaml
```

Expected stdout

```text
Configuration validated. Connectors: 1. Streaming is not available yet.
```

On success, stderr receives one JSON record per connector with time, level, message, component and connector name. An invalid configuration exits with status 1. No connector is reported as validated until all checks pass.

## Continuous integration

The [CI workflow](../.github/workflows/ci.yml) runs on branch pushes and pull requests. Reproduce it with `make check` from the repository root. CI uses Go `1.24.6` from [.go-version](../.go-version) and Staticcheck `v0.6.1` from the [Makefile](../Makefile). The first lint run downloads the pinned tool into the Go module cache. No global linter installation is required.

| CI step | Local command |
| --- | --- |
| Formatting | `make fmt-check` |
| Module consistency | `make modules` |
| Go vet | `make vet` |
| Staticcheck | `make lint` |
| Tests | `make test` |
| Build CLI | `make build` |

The [documentation workflow](../.github/workflows/docs.yml) also runs `make docs-check`, `docker compose config --quiet` and `sh -n dev/scripts/check-outbox.sh` on pull requests and pushes to main. For changes to SQL or services, run the local transaction check below.

## Developer commands

| Command | Purpose |
| --- | --- |
| `make check` | Run all six CI steps, including the documentation tests. |
| `make fmt` | Format Go sources. |
| `make race` | Run the Go race detector. |
| `make docs-check` | Run documentation tests without cached results. |
| `make dev-check` | Start the local stack and run the transaction checks. |
| `make dev-down` | Stop the local stack while retaining volumes. |

## Local PostgreSQL and Kafka

Use a POSIX shell and Docker Compose with `--wait` support. Run all commands from the repository root.

```sh
docker compose up -d --wait
./dev/scripts/check-outbox.sh
```

On the first start, [init.sql](../dev/postgres/init.sql) creates order `1001` in state `PENDING`, an empty outbox and the insert-only `order_outbox_pub` publication. The PostgreSQL health check requires logical WAL and the outbox table. The Kafka health check lists topics on a single KRaft broker.

The check connects to Kafka, applies the [payment statement](../examples/sql/pay-order.sql) twice in one transaction, verifies exactly one matching event, then rolls back and verifies the original state. Run it before committing the example below.

## Connection settings

| Service | Host endpoint | Compose network |
| --- | --- | --- |
| PostgreSQL | `127.0.0.1:15432` | `postgres:5432` |
| Kafka | `127.0.0.1:29092` | `kafka:9092` |

Use database `commerce`, user `cdc` and password `local-only` for this development fixture. Host ports bind to loopback. To change them, export `CDC_POSTGRES_PORT` and `CDC_KAFKA_PORT` before starting Compose. The sample YAML uses the internal Kafka address.

## Commit a payment

With both services running (`docker compose up -d --wait`), run the single atomic SQL statement in autocommit mode and inspect the event.

```sh
docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U cdc -d commerce < examples/sql/pay-order.sql
docker compose exec -T postgres psql -U cdc -d commerce -c 'SELECT aggregate_id, event_type, payload FROM public.outbox_events'
```

Expect one `OrderPaid` event for order `1001` in PostgreSQL. Repeating the statement leaves the event count unchanged. The CLI does not forward it to Kafka yet.

## Stop or reset

Use `docker compose down` to stop services and retain data. To reset the fixture after committing the payment, `docker compose down -v` **deletes both project volumes**. Start Compose again to rerun initialization.
