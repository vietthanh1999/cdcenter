# CDCenter architecture

CDCenter is a proposed change data capture (CDC) service written in Go. It streams committed row changes from PostgreSQL to Apache Kafka without polling tables, installing triggers, or changing application code.

**Project status** · Early development. The CLI loads and validates YAML configuration. Streaming and deployment are planned.

| First release | Design choice |
| --- | --- |
| Source | PostgreSQL logical replication with `pgoutput` |
| Changes | `INSERT`, `UPDATE`, and `DELETE` on selected tables |
| Destination | One Kafka topic per table, keyed by primary key |
| Delivery | At least once, with consumer-side deduplication |
| Deployment | A single Go binary with no JVM or Kafka Connect dependency |
| Deferred | Initial snapshots, additional sources, and a management UI |

## 1. Architecture

PostgreSQL records changes in the write-ahead log (WAL). A **publication** selects the tables and operations to stream. A **replication slot** tracks progress so PostgreSQL can retain the WAL needed for recovery, subject to retention limits.

![Application writes flow through PostgreSQL and CDCenter to Kafka. Progress flows back to PostgreSQL.](images/architecture.svg)

CDCenter reads logical replication messages over a dedicated connection. Kafka acknowledgments (ACKs) determine how far CDCenter can safely advance the position it reports to PostgreSQL.

## 2. From an order update to a Kafka event

Suppose order `1001` is awaiting payment. After receiving payment, the application runs the following statement and commits the transaction.

```sql
UPDATE public.orders
SET status = 'PAID'
WHERE id = 1001;
```

![Sequence from writing the order update to acknowledging its WAL position](images/update-flow.svg)

1. PostgreSQL writes the change to the WAL. The `pgoutput` plugin emits logical replication messages for the published table.
2. CDCenter reads `BEGIN`, uses column metadata from `RELATION` to decode the `UPDATE`, and buffers the change until `COMMIT`.
3. The router selects topic `cdc.public.orders` and key `1001`. The overview diagram abbreviates topic names.
4. The producer sends the event. CDCenter advances the checkpoint only after Kafka acknowledges every event in this transaction and all preceding transactions.

### Proposed event format

```json
{
  "event_id": "orders:0/16B3740:0",
  "source": {
    "database": "commerce",
    "schema": "public",
    "table": "orders",
    "lsn": "0/16B3740",
    "tx_id": 1205
  },
  "operation": "UPDATE",
  "before": { "id": 1001, "status": "PENDING" },
  "after": { "id": 1001, "status": "PAID" },
  "timestamp": "2026-12-22T16:26:00Z"
}
```

- `source.lsn` identifies the transaction end position in the WAL. The timestamp records commit time in UTC.
- `event_id` combines the table, transaction end position, and zero-based change index. Replaying the change must produce the same ID. Consumers combining multiple streams should scope IDs by source and schema.
- `before` and `after` hold the old and new row values. Inserts have a null `before`, and deletes have a null `after`.

The example assumes `REPLICA IDENTITY FULL` on `orders` so the old status is available. With default replica identity, consumers should allow for missing old column values.

## 3. Components

![Replication and publishing stages alongside schema caching, flow control, and checkpoint tracking](images/components.svg)

| Component | Responsibility |
| --- | --- |
| Connector manager | Load configuration, start connectors, reconnect, and shut down |
| Replication reader | Maintain the PostgreSQL connection and read messages |
| Logical decoder and schema cache | Decode messages and refresh column metadata on `RELATION` |
| Transaction manager | Group changes by transaction and release them after commit |
| Event processor | Filter and normalize changes into the event format |
| Event router | Select the topic and partition key |
| Kafka sink | Batch records, handle errors, and report delivery results |
| ACK coordinator and checkpoint manager | Track acknowledgments by transaction and report progress to PostgreSQL |
| Backpressure controller | Bound memory use and slow reads when Kafka falls behind |

## 4. Checkpoints and recovery

A log sequence number (LSN) identifies a position in the WAL. **Advance the checkpoint only through consecutive, fully acknowledged transactions.** The reader can be ahead of this position.

![Positions 100 through 102 are acknowledged, 103 is in progress, and 104 and 105 are pending](images/checkpoint.svg)

The numbers in the diagram are illustrative. If transaction 104 finishes before 103, the checkpoint stays at 102. Once 103 receives its last ACK, the checkpoint can advance directly to 104.

![Retry publishing until Kafka acknowledges the transaction, then report progress](images/retry.svg)

| Interruption | Recovery behavior |
| --- | --- |
| Before publishing | Read from the slot again and send outstanding changes |
| While waiting for ACKs | Retry unconfirmed work. Kafka may already have some records |
| After all ACKs but before reporting progress | The entire transaction may replay |
| After PostgreSQL persists the checkpoint | Resume from the position retained by the slot |

At-least-once delivery depends on a valid slot and available WAL. An idempotent producer limits duplicates during retries. A process restart can still cause a replay, so consumers should deduplicate by stable event ID before applying side effects.

## 5. Concurrency and batching

### Ordering by key

For order `1001`, the consumer should see `CREATED → PAID → COMPLETED`. Assigning each change to the next free worker could publish payment before order creation.

![A dispatcher assigns keys to workers that share a producer and an ACK coordinator](images/workers.svg)

The dispatcher assigns a worker using the event key.

```go
workerIndex := hash(event.Key) % workerCount
```

Workers process their queues sequentially. With a stable key, partitioner, and partition count, changes for one order go to the same Kafka partition. Ordering applies per key. ACKs for different keys can arrive out of order, so the coordinator tracks transaction completion separately.

### Kafka producer settings

![Eight events grouped into two batches by Kafka partition](images/batching.svg)

The producer batches records per partition to reduce request volume. Benchmark these starting values against the expected throughput and latency requirements.

| Setting | Initial value |
| --- | --- |
| Batch size | 128 KiB (131,072 bytes) |
| Linger | 10 ms |
| Compression | Zstd |
| Acknowledgments | `acks=all` |
| Idempotence | Enabled |
| Record key | Row primary key |

## 6. Backpressure and WAL retention

At 50,000 incoming events per second and 30,000 deliveries per second, the backlog grows by 20,000 events per second. An empty queue reaches **100,000 pending events in five seconds**.

![The backlog grows linearly from zero to 100,000 events over five seconds](images/backlog.svg)

Blue and green show incoming and outgoing rates in events per second. Orange shows the cumulative number of pending events. Axis labels use `k` for thousands.

| Condition | Response |
| --- | --- |
| Buffer approaching capacity | Slow reads and enforce limits on both event count and bytes |
| Buffer full | Pause intake, maintain heartbeats, and report only safe progress |
| Transaction exceeds memory budget | Spool to disk if supported or stop safely before exhausting memory |
| Extended Kafka outage | Monitor replication lag, retained WAL bytes, slot health, and free disk space |

Limiting CDCenter's memory shifts the backlog to PostgreSQL. Retained WAL can fill the disk, and retention limits can invalidate a slot. If required WAL is missing, reconcile the source and destination before resuming delivery guarantees.

## 7. Initial snapshots

The first release streams changes from the replication start point. Existing rows that never change will be absent from Kafka. A future `initial` mode will support a consistent baseline.

![The slot retains concurrent changes while the connector copies existing rows](images/snapshot.svg)

1. Create a replication slot and obtain its exported snapshot and consistent point.
2. Import the snapshot into a read transaction while it remains valid.
3. Publish existing rows while the slot retains concurrent changes.
4. After the snapshot completes, stream from the original consistent point to capture updates made during the copy.

## 8. Proposed connector configuration

This example selects three tables in the `commerce` database. The publication must include those tables. The connection string comes from the `POSTGRES_DSN` environment variable.

```yaml
connectors:
  - name: commerce-cdc
    source:
      type: postgres
      dsn: ${POSTGRES_DSN}
      slot: commerce_cdc_slot
      publication: commerce_publication
      tables:
        - public.orders
        - public.users
        - public.payments

    pipeline:
      workers: 8
      buffer_size: 10000

    sink:
      type: kafka
      brokers:
        - kafka:9092
      topic_template: "cdc.{{schema}}.{{table}}"
      partition_key: primary_key
      producer:
        batch_size: 131072
        linger: 10ms
        compression: zstd
        acks: all

    delivery:
      guarantee: at_least_once

metrics:
  enabled: true
  port: 9090
```

The template maps `public.orders` to `cdc.public.orders`. Once snapshot support is available, the proposed option is `snapshot: { mode: initial }` under `source`.

Set `POSTGRES_DSN` and load the [example file](../configs/example.yaml) from the repository root. The CLI reports the connector count without starting replication.

```bash
./cdc run --config configs/example.yaml
```

### Configuration rules

The CLI checks the following rules after expanding environment variables. Array indices in error messages start at zero.

| Setting | Requirement |
| --- | --- |
| Connectors | Provide at least one connector. Names must be nonblank and unique after trimming surrounding whitespace. Comparisons are case-sensitive. |
| Source | Use `postgres` and provide a DSN, slot, publication, and at least one table. Each table name must be nonblank. |
| Pipeline | Set `workers` and `buffer_size` to positive integers. |
| Sink | Use `kafka` and provide at least one broker, a topic template, and a partition key. Each broker entry must be nonblank. |
| Producer | Set a positive `batch_size` and use `acks: all`. A zero or omitted `linger` means no batching delay. Negative durations are invalid. |
| Delivery | Use `guarantee: at_least_once`. |
| Metrics | When enabled, set `port` between 1 and 65535 inclusive. |

Validation runs locally. It does not check connectivity, credentials, or the existence of PostgreSQL and Kafka resources.

## 9. Technology and proposed layout

| Area | Tools |
| --- | --- |
| Language and CLI | Go, Cobra |
| PostgreSQL clients | `jackc/pgx`, `jackc/pglogrepl` |
| Logical decoding | `pgoutput` |
| Kafka producer | `twmb/franz-go` |
| Configuration | YAML |
| Logging, metrics, and tracing | `log/slog`, Prometheus, OpenTelemetry |
| Integration testing | Testcontainers |
| Deployment | Docker, Kubernetes |

Source and sink interfaces separate the PostgreSQL reader and Kafka publisher from shared transaction processing and checkpoint coordination.

```text
cdc-engine/
├── cmd/cdc/main.go
├── internal/
│   ├── engine/
│   ├── connector/manager.go
│   ├── source/postgres/
│   │   ├── replication.go
│   │   ├── publication.go
│   │   ├── slot.go
│   │   ├── decoder.go
│   │   ├── schema.go
│   │   └── snapshot.go
│   ├── pipeline/
│   │   ├── transaction.go
│   │   ├── dispatcher.go
│   │   ├── processor.go
│   │   ├── router.go
│   │   └── backpressure.go
│   ├── event/event.go
│   ├── sink/kafka/
│   │   ├── producer.go
│   │   └── publisher.go
│   ├── checkpoint/
│   │   ├── manager.go
│   │   └── coordinator.go
│   ├── config/
│   └── observability/
├── configs/
├── deployments/
├── examples/
├── tests/
├── docs/
├── Dockerfile
├── docker-compose.yml
└── README.md
```

## 10. Roadmap

| Phase | Deliverables |
| --- | --- |
| 1. Core streaming | Decode row changes, publish to Kafka, checkpoint, and reconnect |
| 2. Reliability and performance | Test recovery, ordering, bounded buffers, and batching under load |
| 3. Operations | Add snapshots, schema evolution, metrics, health checks, and graceful shutdown |
| 4. Extensibility | Support multiple connectors, transformations, additional sinks, and high availability |
| 5. Management | Provide a REST API, connector UI, and replication lag dashboard |

![Potential extensions include MySQL, MongoDB, Pulsar, and webhooks](images/extensions.svg)

Before adding more connectors, validate the PostgreSQL-to-Kafka path with three tests.

- **Recovery** — Stop the process after Kafka acknowledges a transaction but before PostgreSQL receives the checkpoint. Verify that all committed changes arrive and replayed events retain their IDs.
- **Ordering** — Update one order repeatedly while multiple workers run. Verify the sequence of state changes in the destination partition.
- **Backpressure** — Throttle Kafka and observe memory, checkpoints, and WAL growth. Verify that the backlog drains when delivery capacity exceeds the incoming rate again.
