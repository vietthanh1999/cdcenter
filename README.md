<h1 align="center">
  <img src="docs/brand/cdcenter.png" width="305" alt="CDCenter">
</h1>

<p align="center">A transactional outbox relay for PostgreSQL and Apache Kafka, written in Go.</p>

<p align="center">
  <a href="go.mod"><img src="https://img.shields.io/badge/Go-1.24%2B-007d9c?logo=go&amp;logoColor=white" alt="Go 1.24+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-2563eb" alt="Apache 2.0 license"></a>
  <a href="https://github.com/vietthanh1999/cdcenter/issues"><img src="https://img.shields.io/github/issues/vietthanh1999/cdcenter" alt="Open issues"></a>
</p>

[Documentation](docs/README.md) · [Quick start](#quick-start) · [Architecture](docs/architecture.md) · [Local development](docs/development.md) · [Roadmap](ROADMAP.md) · [Contributing](CONTRIBUTING.md)

An order service needs to record a payment and notify other services. If it crashes after updating the order but before publishing to Kafka, the notification can be lost. With the transactional outbox pattern, the service saves the order update and an `OrderPaid` event in one PostgreSQL transaction. CDCenter is designed to deliver the committed event to Kafka.

> [!IMPORTANT]
> **Early development.** You can validate connector configuration and run the outbox example locally today. The [PostgreSQL adapter](docs/architecture.md#postgresql-sessions) can [verify or create an insert-only publication](docs/architecture.md#outbox-publication) and [provision or reopen a logical slot](docs/architecture.md#logical-replication-slot) without resetting saved progress. Reading PostgreSQL’s write-ahead log (WAL) and publishing to Kafka are still on the [roadmap](ROADMAP.md).

## How it works

The planned relay delivers application-authored events. Updating a business table alone produces no event.

![Planned outbox delivery from PostgreSQL through CDCenter to Kafka, with acknowledgments flowing back](docs/images/outbox-relay.svg)

For order `1001`, the application commits the payment and its `OrderPaid` event together. CDCenter will publish the [versioned event](docs/architecture.md#kafka-contract) to `order.events` using the order ID as the key.

The dashed arrows show how the relay tracks progress. CDCenter can advance its [checkpoint](docs/architecture.md#checkpoints-and-recovery) only after Kafka acknowledges every event through that transaction. Consumers should deduplicate by `event_id` because a restart can replay an acknowledged event.

## Planned Kafka formats

Each connector will use one value format. Both preserve the application event ID, aggregate key, event version and Kafka headers.

| Format | When to use it | Infrastructure |
| --- | --- | --- |
| JSON (default) | Consumers expect readable UTF-8 events | Kafka only for delivery |
| Apache Avro | Consumers need typed events and centrally managed schema compatibility | Kafka and an external Schema Registry |

Both formats are [planned for v0.3.0](ROADMAP.md#event-encoding) with production validation by v1.0.0. The current CLI does not support serialization settings yet.

## Quick start

Run from a checkout of this branch with Go 1.24+, Make and Docker Compose. Each check can run independently.

```sh
make check
make dev-check
make dev-down
```

The first command tests and builds the CLI. The second checks Kafka connectivity, payment, retry and rollback using the local outbox. The last command stops the services and retains their volumes.

[Run the CLI without Docker](docs/development.md#validate-a-connector) · [Inspect a committed payment](docs/development.md#commit-a-payment)

## Documentation

| Guide | What it covers |
| --- | --- |
| [Configuration](docs/configuration.md) | Table selection, column mappings, Kafka keys and validation rules |
| [Architecture](docs/architecture.md) | Event contract, checkpoints, backpressure and recovery |
| [Project structure](docs/architecture.md#project-structure) | Current Go packages and planned relay boundaries |
| [Local development](docs/development.md) | Service endpoints, test data and resetting the environment |
| [Roadmap](ROADMAP.md) | Milestones from the first connector to v1.0.0 |

## Contributing

Run `make check` to check your changes. See the [contribution guide](CONTRIBUTING.md) and [open issues](https://github.com/vietthanh1999/cdcenter/issues) for ways to help.

## License

Released under the [Apache License, Version 2.0](LICENSE).
