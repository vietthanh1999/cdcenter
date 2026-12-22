# CDCenter

[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)
[![Open issues](https://img.shields.io/github/issues/vietthanh1999/cdcenter)](https://github.com/vietthanh1999/cdcenter/issues)
[![GitHub stars](https://img.shields.io/github/stars/vietthanh1999/cdcenter)](https://github.com/vietthanh1999/cdcenter/stargazers)

CDCenter is a **transactional outbox relay** for PostgreSQL and Apache Kafka, written in Go. An application records a business event in the same transaction as its business update. CDCenter aims to deliver that event to Kafka through PostgreSQL logical replication.

> **Early development.** The CLI loads and validates outbox configuration. WAL streaming and Kafka publishing are planned. Through v1.0.0, the project focuses exclusively on outbox events.

[Architecture](docs/architecture.md) · [Roadmap](ROADMAP.md) · [Contributing](CONTRIBUTING.md)

## Try the configuration checker

With Go 1.24 or later, run these commands from the repository root.

```sh
go build ./cmd/cdc
go test ./...
POSTGRES_DSN='postgres://localhost/commerce' ./cdc run --config configs/example.yaml
```

Expected output on stdout

```text
Configuration validated. Connectors: 1. Streaming is not available yet.
```

After validation succeeds, the CLI writes one JSON log per connector to stderr using Go’s `log/slog`. Each entry includes `time`, `level`, `msg`, `component` and `connector`. Use a non-sensitive connector name because it appears in logs. The validation log excludes connection strings and event payloads.

The [example](configs/example.yaml) uses a placeholder DSN. No database or broker is needed for this check. The CLI resolves `${NAME}` references, checks the configuration, and reports the first invalid field by its YAML path. Keep credentials outside version control.

## From a payment to a Kafka event

Suppose an order moves from `PENDING` to `PAID`. The order service updates the order and inserts an `OrderPaid` event into `public.outbox_events` in one transaction. A rollback cancels both writes. An order update without an outbox insert produces no event.

```text
Order service ── one transaction ──┬── orders
                                  └── outbox_events ── WAL ──▶ CDCenter ──▶ Kafka
```

The planned relay reads committed outbox inserts, preserves the application event ID, and routes the example to `order.events` with key `1001`. The Kafka value is a versioned JSON event. Optional headers travel separately.

[See the SQL transaction](docs/architecture.md#atomic-write) · [Inspect the event](docs/architecture.md#kafka-contract) · [Configure the relay](docs/architecture.md#configuration-rules)

## Delivery and recovery

The [v0.4.0 MVP](https://github.com/vietthanh1999/cdcenter/milestone/4) targets at-least-once delivery from a valid replication slot with retained WAL. A crash after Kafka acknowledgment can replay events. Consumers should deduplicate by event ID.

[Outbox retention and replay](https://github.com/vietthanh1999/cdcenter/milestone/7) are planned for v0.7.0. Generic business-table replication and snapshots are outside the [v1.0.0 roadmap](ROADMAP.md).

## Contributing

Read the [contribution guide](CONTRIBUTING.md) or browse [open issues](https://github.com/vietthanh1999/cdcenter/issues). Examples of failure scenarios are especially useful for [checkpoint recovery](docs/architecture.md#checkpoints-and-recovery) and [replay](docs/architecture.md#retention-and-replay).

## License

CDCenter is licensed under the [Apache License, Version 2.0](LICENSE).
