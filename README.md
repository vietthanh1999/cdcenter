# CDCenter

[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)
[![Open issues](https://img.shields.io/github/issues/vietthanh1999/cdcenter)](https://github.com/vietthanh1999/cdcenter/issues)
[![GitHub stars](https://img.shields.io/github/stars/vietthanh1999/cdcenter)](https://github.com/vietthanh1999/cdcenter/stargazers)

CDCenter is a change data capture (CDC) project for streaming committed row changes from **PostgreSQL to Apache Kafka**. The goal is a single Go binary that reads PostgreSQL's logical replication stream and publishes directly to Kafka.

> **Early development.** The CLI loads and validates YAML configuration. PostgreSQL streaming and Kafka publishing are planned.

[Architecture](docs/architecture.md) · [Roadmap](ROADMAP.md) · [Contributing](CONTRIBUTING.md)

## Build from source

With Go 1.24 or later, run these commands from the repository root.

```sh
go build ./cmd/cdc
go test ./...
./cdc --help
./cdc run --help
POSTGRES_DSN='postgres://localhost/commerce' ./cdc run --config configs/example.yaml
```

The `run` command loads [the example configuration](configs/example.yaml) and reports the connector count without connecting to PostgreSQL or Kafka. Validation stops at the first invalid field and reports its YAML path, such as `connectors[0].source.dsn`. See the [configuration rules](docs/architecture.md#configuration-rules).

Use `${NAME}` in YAML values to reference environment variables. Leave numeric and boolean references unquoted. An unset variable stops the command with an error. Keep credentials out of committed files.

## How it works

```text
PostgreSQL  ── logical replication ──▶  CDCenter  ── keyed events ──▶  Kafka
```

Suppose a customer pays for order `1001`. The application commits its usual update.

```sql
UPDATE public.orders SET status = 'PAID' WHERE id = 1001;
```

Under the proposed design, CDCenter publishes an `UPDATE` event to `cdc.public.orders` with key `1001`. Consumers can follow the order's status changes in sequence without polling the orders table or adding a database trigger.

[See the full JSON event](docs/architecture.md#proposed-event-format) · [Explore the YAML configuration](docs/architecture.md#8-proposed-connector-configuration)

## What to expect from the MVP

- **Direct replication.** Read inserts, updates, and deletes from selected tables through PostgreSQL's `pgoutput` plugin. No JVM or Kafka Connect cluster is required in the proposed deployment.
- **Ordering by key.** Route changes for the same primary key to the same Kafka partition. The design does not guarantee ordering across keys.
- **At-least-once delivery.** Advance the PostgreSQL checkpoint only after Kafka acknowledges every event through that transaction. Consumers should deduplicate replayed events by ID.

The MVP targets new changes from the replication start point. Copying existing rows is planned for [v0.7.0](https://github.com/vietthanh1999/cdcenter/milestone/7).

## Project roadmap

The [first milestone](https://github.com/vietthanh1999/cdcenter/milestone/1) covers the Go module, CLI, configuration, and local development environment. The [v0.4.0 MVP](https://github.com/vietthanh1999/cdcenter/milestone/4) adds recovery testing to the PostgreSQL-to-Kafka pipeline.

See the [full roadmap](ROADMAP.md) for all eight milestones.

## Contributing

Start with the [contribution guide](CONTRIBUTING.md) or browse [good first issues](https://github.com/vietthanh1999/cdcenter/issues?q=is%3Aissue%20is%3Aopen%20label%3A%22good%20first%20issue%22). Design feedback is especially useful on [checkpoint recovery](docs/architecture.md#4-checkpoints-and-recovery) and [backpressure](docs/architecture.md#6-backpressure-and-wal-retention).

## License

CDCenter is licensed under the [Apache License, Version 2.0](LICENSE).
