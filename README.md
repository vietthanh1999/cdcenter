<h1 align="center">
  <img src="docs/brand/cdconnector.png" width="360" alt="CDConnector">
</h1>

<p align="center">Transactional outbox CDC for PostgreSQL and Kafka</p>

<p align="center">
  <a href="go.mod"><img src="https://img.shields.io/badge/Go-1.24%2B-007d9c?logo=go&amp;logoColor=white" alt="Go 1.24+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-2563eb" alt="Apache 2.0 license"></a>
  <a href="https://github.com/vietthanh1999/cdconnector/issues"><img src="https://img.shields.io/github/issues/vietthanh1999/cdconnector" alt="Open issues"></a>
</p>

[Quick start](#quick-start) · [How it works](#how-it-works) · [Kafka contract](#kafka-contract) · [Documentation](docs/README.md) · [Roadmap](ROADMAP.md) · [Contributing](CONTRIBUTING.md)

CDConnector is a Go relay designed to deliver business events from a PostgreSQL outbox to Apache Kafka. The application writes the business change and its event in one transaction. CDConnector reads committed outbox inserts through logical replication, so a failed transaction produces no event.

> [!IMPORTANT]
> **Early development.** The CLI validates configuration offline and exits. The PostgreSQL adapter [builds committed events](docs/architecture.md#domain-events). The relay [tracks delivery per transaction](docs/architecture.md#transaction-delivery) and requires a successful callback for every submitted event. It [retries transient failures](docs/architecture.md#delivery-retry) with exponential backoff. The [Kafka producer](docs/architecture.md#kafka-producer) routes events by [aggregate type](docs/configuration.md#topic-naming) and uses the [aggregate ID as the record key](docs/configuration.md#record-keys). The producer supports JSON and Avro with separate Kafka headers. The [checkpoint manager](docs/architecture.md#checkpoints-and-recovery) tracks read, candidate and reported positions per session. The [ACK coordinator](docs/architecture.md#acknowledgment-coordination) advances the candidate through fully delivered transactions, and the stream reader [reports it to PostgreSQL](docs/architecture.md#status-feedback). It [reconnects](docs/architecture.md#reconnection) after a lost connection. Continuous CLI streaming is [planned](ROADMAP.md).

## Quick start

Validate the [example connector](configs/example.yaml) from the repository root with Go 1.24 or later. This check requires no running services.

```sh
go build -o bin/cdc ./cmd/cdc
POSTGRES_DSN='postgres://localhost/commerce' ./bin/cdc run --config configs/example.yaml
```

Expected output on stdout

```text
Configuration validated. Connectors: 1. Streaming is not available yet.
```

### Try the outbox locally

With Make and Docker running, verify [PostgreSQL outbox capture](docs/development.md#isolated-outbox-capture) in a disposable database.

```sh
make capture-check
```

The test reads two committed events in order, even after their outbox rows are deleted. It also checks that rollbacks, order-only updates and cleanup produce no events. An in-memory sink verifies the delivery results without a broker. Testcontainers removes the database when the test finishes.

Run `make e2e-check` for [PostgreSQL to Kafka delivery](docs/development.md#outbox-delivery-check) with disposable services. An independent consumer compares the JSON and Avro records for the same committed payment.

Use Docker Compose to test the [PostgreSQL adapter](docs/development.md#postgresql-connection-check), [Kafka producer](docs/development.md#kafka-producer-check) and local outbox transaction independently.

```sh
make postgres-check
make kafka-check
make dev-check
make dev-down
```

The final command stops the services and keeps their data volumes.

## How it works

The planned delivery path follows a payment for order `1001`.

![PostgreSQL commits OrderPaid, CDConnector routes the event to Kafka as JSON or Avro, and delivery acknowledgments determine the safe WAL position](docs/images/outbox-relay.svg)

1. **Commit.** The order service marks the order as paid and inserts an `OrderPaid` event in the same PostgreSQL transaction.
2. **Relay.** CDConnector reads the committed outbox insert, routes it by aggregate type and uses the order ID as the Kafka key.
3. **Acknowledge.** CDConnector advances its [checkpoint](docs/architecture.md#checkpoints-and-recovery) only after Kafka acknowledges every event through that transaction. A restart can redeliver events, so consumers should deduplicate by `event_id`.

## Kafka contract

The [example connector](configs/example.yaml) uses the topic template `commerce.{{aggregate_type}}.events.v1`. For `aggregate_type=order`, the producer selects `commerce.order.events.v1`. Both `OrderPaid` and `OrderShipped` for order `1001` use the same key, even though each event has its own ID. Optional string headers travel separately from the JSON value.

| Record property | Example | Purpose |
| --- | --- | --- |
| Topic | `commerce.order.events.v1` | Order events in the commerce domain |
| Key | `1001` | Route events for one order to the same partition |
| Event type | `OrderPaid` | Identify the business event within the stream |
| Header | `correlation_id=checkout-42` | Correlate the event with the checkout request |

The producer batches and compresses records. The example connector sets these [batching options](docs/configuration.md).

```yaml
producer:
  batch_size: 131072 # 128 KiB
  linger: 10ms
  compression: zstd
```

Each connector uses **JSON** by default without a Schema Registry. Omit `serialization` or set `serialization.format` to `json`. For **Apache Avro**, [pre-register a writer schema](docs/configuration.md#avro-writers) in an external Schema Registry and use a separate topic. See the [JSON example and schema rules](docs/architecture.md#kafka-contract).

## Documentation

| Guide | What it covers |
| --- | --- |
| [Configuration](docs/configuration.md) | Table selection, column mappings, Kafka keys and validation rules |
| [Architecture](docs/architecture.md) | Event contract, checkpoints, backpressure and recovery |
| [Project structure](docs/architecture.md#project-structure) | Current Go packages and planned relay boundaries |
| [Local development](docs/development.md) | Service endpoints, test data and resetting the environment |
| [Roadmap](ROADMAP.md) | Milestones from the first connector to v1.0.0 |

## Contributing

Run `make check` before opening a pull request. See the [contribution guide](CONTRIBUTING.md) and [open issues](https://github.com/vietthanh1999/cdconnector/issues) for ways to help.

## License

Released under the [Apache License, Version 2.0](LICENSE).
