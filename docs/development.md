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

## Production image

Build the image from the repository root, then mount a configuration file at `/etc/cdconnector/config.yaml`, the path read by the default command.

```sh
docker build -t cdconnector:local .
docker run --rm \
  -e POSTGRES_DSN='postgres://localhost/commerce' \
  -v "$PWD/configs/example.yaml:/etc/cdconnector/config.yaml:ro" \
  cdconnector:local
```

The container validates the configuration and exits, like the local binary. Pass credentials through environment variables referenced in the YAML. The process runs as UID 65532, so that user must be able to read the mounted file. The image includes public CA certificates and has no shell. Run `make docker-check` to build it and test these properties.

## Checkpoint tests

Run `go test -race -count=1 ./internal/checkpoint` to exercise the [per-session progress rules](architecture.md#checkpoints-and-recovery) without services. Tests cover independent connectors, duplicate and stale updates, in-flight feedback and concurrent snapshots.

Run `go test -race -count=1 ./internal/relay` for [acknowledgment coordination](architecture.md#acknowledgment-coordination). Tests cover out-of-order completion, failed rows, duplicate results, empty transactions and concurrent callbacks. The same command tests [delivery retry](architecture.md#delivery-retry), including resend order, permanent failures, cancellation and delay limits.

## Status feedback tests

Run `go test -race -count=1 ./internal/source/postgres` to test [status feedback](architecture.md#status-feedback) against an in-memory server. Tests cover prompt replies, periodic updates, frames split across updates and failed writes. `make postgres-check` holds one delivery, confirms that the slot stays behind it, then reconnects without replaying acknowledged events. It also writes to an unrelated table to check that an [idle slot](architecture.md#idle-slots) advances, that a held delivery stops it and that an outbox transaction left open meanwhile still arrives.

## Reconnection tests

Run `go test -race -count=1 ./internal/source/postgres` to test how [reconnection](architecture.md#reconnection) classifies errors, retries an unreachable server and detects a silent one. `make postgres-check` ends the stream's server session during a held delivery and verifies which events return. It also covers a dropped slot, an advanced slot, a missing publication, a slot held by another consumer and failures that must not be retried.

## Project lint

Run `make spec-check` to validate every [Vietnamese task spec](spec-first.md) and the nine-section [template](spec-template.md). The same tests run under `make lint`. Run `SPEC_BASE=origin/main make spec-check` to include commit order. For stacked branches, use the actual PR target in place of `origin/main`. The PR lint step supplies both commit IDs. Branch pushes check content only.

The [architecture tests](../tests/architecture/architecture_test.go) inspect production dependencies for the active Go build. Cobra belongs in the CLI, pgx and pglogrepl in the PostgreSQL source, franz-go in the Kafka sink, and Hamba Avro in encoding or the registry client. Configuration, routing, outbox, checkpoint and relay must stay independent of HTTP, Cobra, Avro, the registry and concrete source or sink adapters, including indirect dependencies. Integration tests may import drivers directly.

## Continuous integration

The [CI workflow](../.github/workflows/ci.yml) runs on branch pushes and pull requests. Reproduce the Go job with `make check` and the PostgreSQL job with `make postgres-check` followed by `make capture-check` from the repository root. Run `make e2e-check` followed by `make kafka-check` for the Kafka job. CI uses Go `1.24.6` from [.go-version](../.go-version) and Staticcheck `v0.6.1` from the [Makefile](../Makefile). The first lint run downloads the pinned tool into the Go module cache. No global linter installation is required.

| CI step | Local command |
| --- | --- |
| Formatting | `make fmt-check` |
| Module consistency | `make modules` |
| Go vet | `make vet` |
| Project lint and Staticcheck | `make lint` |
| Tests | `make test` |
| Build CLI | `make build` |

The [documentation workflow](../.github/workflows/docs.yml) also runs `make docs-check`, `docker compose config --quiet` and `sh -n dev/scripts/check-outbox.sh` on pull requests and pushes to main. For changes to SQL or services, run the local transaction check below.

## Developer commands

| Command | Purpose |
| --- | --- |
| `make check` | Run the six Go job steps, including the documentation tests. |
| `make codegraph` | Build or refresh the optional local code index and show its status. |
| `make lint` | Check [Go function names](../CONTRIBUTING.md#go-function-names), [specs](spec-first.md), production imports and Staticcheck results. |
| `make fmt` | Format Go sources. |
| `make race` | Run the Go race detector. |
| `make docs-check` | Run documentation tests without cached results. |
| `make e2e-check` | Verify committed PostgreSQL events on separate JSON and Avro Kafka topics. |
| `make kafka-check` | Start Kafka and verify producer delivery with the race detector. |
| `make postgres-check` | Start PostgreSQL and test SQL, replication connections, outbox publications, logical slots, streaming and pgoutput decoding with the race detector. |
| `make capture-check` | Verify committed outbox capture in a fresh PostgreSQL 17 Testcontainers instance with the race detector. |
| `make docker-check` | Build the production image and run its smoke test. |
| `make dev-check` | Start the local stack and run the transaction checks. |
| `make dev-down` | Stop the local stack while retaining volumes. |

## CodeGraph

[CodeGraph](https://github.com/colbymchenry/codegraph) provides local symbol search and call graphs. It is optional for contributors. The Go build and CI run independently of it.

With the `codegraph` CLI on your PATH, run these commands at the repository root. The examples were tested with `@colbymchenry/codegraph` version `0.9.8`.

```sh
make codegraph
codegraph query PublishEvent
codegraph callers ResolveKey
```

The first run initializes `.codegraph/`. Run `make codegraph` again after a branch switch or pull to sync changes. Git ignores the local database and cache.

For an MCP client, configure `codegraph serve --mcp` with this repository as its working directory. If the client already has CodeGraph in a parent workspace, pass the absolute repository root as `projectPath` to `codegraph_status` and `codegraph_context`. Check that the paths start in this checkout before using the results.

## Isolated outbox capture

Run `make capture-check` from the repository root with Docker running and a Go toolchain that supports the race detector. The first run may pull container images. This check requires neither a Compose stack nor a configured database. The integration build tag keeps Docker out of `make check`.

The [capture test](../tests/capture/postgres_test.go) starts `postgres:17-alpine` on a dynamically assigned port with logical replication enabled. It uses the [fixture schema](../dev/postgres/init.sql) and [example connector](../configs/example.yaml), verifies the insert-only publication and creates the slot before any test writes. Testcontainers removes the database and its slot after the test.

| Database action | Expected capture |
| --- | --- |
| Run the [payment statement](../examples/sql/pay-order.sql) and roll back | No events |
| Commit the payment and a receipt in one transaction | One batch containing `OrderPaid` then `ReceiptIssued` |
| Update only the order, then delete both outbox rows | No additional events |
| Commit a final marker | A separate batch containing only `CaptureMarker` |

Reading starts after cleanup. The marker proves the reader passed the delete in the WAL stream. The test checks event IDs, transaction boundaries and unchanged confirmed slot progress. The committed pair is passed to a [recording sink](../tests/capture/sink_test.go) that completes both records inline. The test verifies each result against the source transaction and row index. Kafka is not required.

## Sink contract tests

Run `go test -race -count=1 ./internal/relay` without Docker. The [fake sink](../internal/relay/sink_test.go) holds completions until the test releases them. The [transaction tests](../internal/relay/delivery_test.go) cover delayed, duplicate and concurrent callbacks, independent attempts, partial rejection and waiting again after a deadline. These tests also run in `make check` without the race detector.

## PostgreSQL connection check

Run `make postgres-check` with Docker Compose and a Go toolchain supporting the race detector. The target starts only the PostgreSQL fixture, waits for readiness and runs the integration tests on the loopback port. To avoid a port conflict, use `CDC_POSTGRES_PORT=25432 make postgres-check`.

The tests use a SQL query and the replication command `IDENTIFY_SYSTEM` to check two independent sessions. They exercise repeated close, startup failure and cancellation. No Kafka broker is required. The local target leaves PostgreSQL running for reuse. Run `make dev-down` to stop the project services when finished.

The [publication tests](../internal/source/postgres/publication_integration_test.go) use the disposable Compose database. They create uniquely named publications, exercise reuse and missing privileges with a restricted SQL role, and verify rejection of mismatched tables, filters, projections and operations. They also verify rollback for a partitioned parent. Cleanup removes only the test objects. Keep these tests on a local fixture.

The [stream tests](../internal/source/postgres/stream_integration_test.go) commit a uniquely marked outbox insert before starting the reader and verify the insert arrives from the saved position. A separate idle reader uses a two-second sender timeout. The test advances the server WAL end without publishing an event, observes the reply in `pg_stat_replication`, cancels the reader and verifies slot release with unchanged progress. The timeout applies only to the test sessions.

The [decoder integration test](../internal/source/postgres/decoder_integration_test.go) writes two outbox rows in one transaction and checks both inserts in order, SQL nulls, commit positions and unchanged slot progress. The [wire fixtures](../internal/source/postgres/decoder_test.go) also cover relation changes, unrelated tables, non-insert operations and malformed messages. Run the decoder fuzz test without Docker with `go test -run '^$' -fuzz '^FuzzDecoder$' -fuzztime=5s ./internal/source/postgres`.

The [mapping integration test](../internal/source/postgres/mapping_integration_test.go) creates an isolated table with custom names and a different column order. It adds an unrelated column, then renames the mapped payload column. The first two transactions reach the handler. The third stops at the missing column, and the slot retains its original position. [Unit tests](../internal/source/postgres/mapping_test.go) also cover reordering, type errors, null values and cache isolation.

The [event integration test](../internal/source/postgres/events_integration_test.go) compares the same `OrderPaid` event from the example mapping and a table with all eight columns renamed. It then checks that a JSON null payload in the second row prevents the entire transaction from reaching the handler and leaves the slot position unchanged.

The [transaction test](../internal/source/postgres/transaction_integration_test.go) writes two inserts in one commit. A one-row limit interrupts the first attempt without releasing rows. A fresh connection with a two-row limit then receives the complete batch in source order. Both attempts leave the slot position unchanged. [Unit tests](../internal/source/postgres/transaction_test.go) check byte limits, incomplete transactions and batch ownership.

The [slot tests](../internal/source/postgres/slot_integration_test.go) create uniquely named slots on the same fixture. They advance a test slot, generate additional WAL, reopen the slot through a new connection and compare the saved position. They also check physical slot conflicts and a live replication consumer. Only the test harness advances and drops its own slots. The [unit tests](../internal/source/postgres/slot_test.go) cover invalidation and unsafe WAL states without forcing WAL loss on a running server.

## Outbox delivery check

Run `make e2e-check` with Docker Compose and Testcontainers. The target starts a disposable Kafka project on loopback port 39092. Set `CDC_E2E_KAFKA_PORT` to choose a different free port. Testcontainers starts an isolated PostgreSQL database. The test exercises the adapters directly while the CLI remains offline.

1. Roll back a payment, commit one `OrderPaid`, update the business row, delete the outbox row and commit a final `CaptureMarker`. Read the two committed inserts from WAL and check the original payment ID.
2. Submit the captured batches to `commerce.order.events.v1` as JSON and consume through the marker before starting any registry.
3. Start Apicurio Registry 3.1.2, pre-register two writers and send the same batches to `commerce.order.events.v2` as Avro. A proxy returns HTTP 503 for the first two lookups of each writer, and delivery must recover in order without a JSON fallback. An intentionally invalid payload must fail without a delivery report or fallback record. For both formats, the candidate LSN must reach each transaction's end only after its results are collected.
4. The [independent consumer](../tests/capture/delivery_test.go) resolves each framed schema ID and decodes the bytes with goavro. It compares IDs, event types, versions, UTC times, typed payloads, keys and headers. Each fresh single-partition topic must contain the payment at offset zero and the marker at offset one.
5. Stream the same history again through Kafka with feedback enabled. The slot's `confirmed_flush_lsn` must reach at least the end of the final transaction.

The test removes the temporary services and Kafka volume. Run `make capture-check` for the separate PostgreSQL-only fixture that includes a receipt.

## Kafka producer check

Run `make kafka-check` with Docker Compose. The [integration test](../internal/sink/kafka/producer_integration_test.go) creates a temporary topic with three partitions and sends `OrderPaid` and `OrderShipped` with different event IDs through a custom topic template. An independent consumer verifies that both records carry key `1001` and arrive in order on the same partition. The relay waits for broker callbacks before closing the producer and checks each transaction reference, row index and event ID. A second attempt sends the payment again, then encounters invalid JSON. The test verifies that the accepted payment reaches Kafka with its headers and the transaction still fails. The consumer checks all three envelopes and their headers. The test deletes its topic. Run `make dev-down` to stop the services.

The [batching test](../internal/sink/kafka/batching_integration_test.go) in the same target sends 300 events with each compression mode. A consumer reads them back in order. The test then inspects the stored batches for the codec, the record count and the configured size limit.

The target uses `127.0.0.1:29092` by default. Set `CDC_KAFKA_PORT` before starting Compose to change the host port. The example connector’s `kafka:9092` address is for the Compose network.

Run `go test -count=1 ./internal/encoding ./internal/config` to compare default and explicit JSON against the [golden fixture](../internal/encoding/testdata/order-paid.json) and check offline format validation. The fixture covers a nested payload, an integer above 2⁵³, a version and a UTC timestamp.

Run `go test -race -count=1 ./internal/routing ./internal/sink/kafka` without Docker to check custom templates, invalid routes, topic length limits, unreachable brokers, rejected events and canceled shutdown. The [producer tests](../internal/sink/kafka/producer_test.go) also inject a schema lookup error through the encoder and verify that it leaves the Kafka buffer empty. This test requires no registry. The [PostgreSQL mapping test](../internal/source/postgres/events_integration_test.go) in `make postgres-check` also verifies that a renamed column preserves the original UTF-8 key bytes. The documentation tests resolve the example configuration with the same router and compare the topic with the guides and diagram.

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
