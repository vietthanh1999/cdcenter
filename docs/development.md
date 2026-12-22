# Local PostgreSQL and Kafka

Use a POSIX shell and Docker Compose with `--wait` support. Run all commands from the repository root.

```sh
docker compose up -d --wait
./dev/check-outbox.sh
```

On the first start, [init.sql](../dev/init.sql) creates order `1001` in state `PENDING`, an empty outbox and the insert-only `order_outbox_pub` publication. The PostgreSQL health check requires logical WAL and the outbox table. The Kafka health check lists topics on a single KRaft broker.

The check connects to Kafka, applies the [payment statement](../dev/pay-order.sql) twice in one transaction, verifies exactly one matching event, then rolls back and verifies the original state. Run it before committing the example below.

## Connection settings

| Service | Host endpoint | Compose network |
| --- | --- | --- |
| PostgreSQL | `127.0.0.1:15432` | `postgres:5432` |
| Kafka | `127.0.0.1:29092` | `kafka:9092` |

Use database `commerce`, user `cdc` and password `local-only` for this development fixture. Host ports bind to loopback. To change them, export `CDC_POSTGRES_PORT` and `CDC_KAFKA_PORT` before starting Compose. The sample YAML uses the internal Kafka address.

## Commit a payment

With both services running (`docker compose up -d --wait`), run the single atomic SQL statement in autocommit mode and inspect the event.

```sh
docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U cdc -d commerce < dev/pay-order.sql
docker compose exec -T postgres psql -U cdc -d commerce -c 'SELECT aggregate_id, event_type, payload FROM public.outbox_events'
```

Expect one `OrderPaid` event for order `1001` in PostgreSQL. Repeating the statement leaves the event count unchanged. The CLI does not forward it to Kafka yet.

## Stop or reset

Use `docker compose down` to stop services and retain data. To reset the fixture after committing the payment, `docker compose down -v` **deletes both project volumes**. Start Compose again to rerun initialization.
