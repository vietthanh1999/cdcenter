# CDCenter

**A transactional outbox relay for PostgreSQL and Apache Kafka, written in Go.**

[![Go 1.24+](https://img.shields.io/badge/Go-1.24%2B-007d9c?logo=go&logoColor=white)](go.mod)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-2563eb)](LICENSE)
[![Open issues](https://img.shields.io/github/issues/vietthanh1999/cdcenter)](https://github.com/vietthanh1999/cdcenter/issues)

[Documentation](docs/README.md) · [Quick start](#quick-start) · [Architecture](docs/architecture.md) · [Local development](docs/development.md) · [Roadmap](ROADMAP.md) · [Contributing](CONTRIBUTING.md)

An order service needs to record a payment and notify other services. If it crashes after updating the order but before publishing to Kafka, the notification can be lost. With the transactional outbox pattern, the service saves the order update and an `OrderPaid` event in one PostgreSQL transaction. CDCenter is designed to deliver the committed event to Kafka.

> [!IMPORTANT]
> **Early development.** You can validate connector configuration and run the outbox example locally today. Reading PostgreSQL’s write-ahead log (WAL) and publishing to Kafka are still on the [roadmap](ROADMAP.md).

## How it works

```mermaid
flowchart LR
    A[Order service] -->|One transaction| DB[(PostgreSQL)]
    DB -->|Committed outbox inserts| R[CDCenter]
    R -->|OrderPaid| K[Kafka]
    K -->|Delivery acknowledgment| R
    R -->|Confirmed WAL position| DB
```

1. **Write atomically.** The application updates order `1001` and inserts an event into `public.outbox_events`. A rollback cancels both writes.
2. **Route by aggregate.** The planned relay reads committed inserts through PostgreSQL logical replication. For this example, it sends a [versioned JSON event](docs/architecture.md#kafka-contract) to `order.events` with key `1001`.
3. **Recover safely.** The relay will advance its checkpoint only after Kafka acknowledges all events through that transaction. A restart can replay events, so consumers should deduplicate by the original `event_id`.

Through v1.0.0, the project focuses on application-authored outbox events. Updates to business tables alone produce no events.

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
