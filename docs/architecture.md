# CDCenter architecture

**Scope through v1.0.0** · Relay application-authored transactional outbox events from PostgreSQL to Kafka. The Go CLI currently loads and validates configuration. The replication, publishing and recovery stages below describe the [implementation plan](../ROADMAP.md).

## Responsibilities

The application owns the business decision, event identity, payload and version. PostgreSQL commits the business write and its outbox insert atomically. CDCenter will read inserts through an insert-only publication and publish them to Kafka. Consumers own deduplication and the effects of handling each event.

```mermaid
flowchart LR
    A[Order service] --> T
    subgraph T[One PostgreSQL transaction]
      B[Update orders]
      O[Insert outbox_events]
    end
    O -->|Committed INSERT via pgoutput| R[CDCenter]
    R -->|JSON keyed by aggregate ID| K[Kafka]
    K -->|Delivery ACK| R
    R -->|Safe LSN| S[Replication slot]
```

A direct change to a business table has no event semantics here. The relay does not infer a payment from an order status or emit row images.

## Project structure

The current executable validates configuration and exits. The dependency direction is `cmd/cdc → internal/cli → internal/config`. Tests live beside the code they exercise.

| Path | Current responsibility |
| --- | --- |
| [cmd/cdc](../cmd/cdc) | Process entry point, standard streams and exit status |
| [internal/cli](../internal/cli) | Cobra commands, configuration checks and structured validation logs |
| [internal/config](../internal/config) | Typed YAML settings, environment expansion and local validation |
| [configs](../configs) | Example connector configuration shared with the tests |
| [dev](../dev) | Local SQL fixtures and the rollback check for [Compose](../compose.yaml) |

### Planned relay packages

Introduce these packages as the corresponding behavior ships. Keep command parsing in the CLI and start the relay only after validation succeeds.

| Proposed package | Owns |
| --- | --- |
| `internal/postgres` | Publication and slot checks, replication messages, transaction boundaries and WAL feedback |
| `internal/outbox` | Mapping outbox columns to the application event contract |
| `internal/relay` | Connector lifecycle, bounded queues, per-aggregate ordering, retries and shutdown |
| `internal/kafka` | Topic selection, JSON encoding, record keys, headers and delivery reports |
| `internal/checkpoint` | Tracking which consecutive transactions have received all required delivery acknowledgments |

The relay coordinates source and sink through small interfaces defined where they are used. Keep PostgreSQL and Kafka client types inside their respective packages. A delivery report must identify the original transaction and record even when reports arrive out of order. Only the checkpoint tracker decides which position is safe to send back to PostgreSQL.

## Atomic write

The following example uses an existing `public.orders` table with `id` and `status` columns. The application owns the outbox schema. This illustrative setup is separate from the CLI.

```sql
CREATE TABLE public.outbox_events (
    id uuid PRIMARY KEY,
    aggregate_type text NOT NULL,
    aggregate_id text NOT NULL,
    event_type text NOT NULL,
    event_version integer NOT NULL CHECK (event_version > 0),
    payload jsonb NOT NULL,
    headers jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE PUBLICATION order_outbox_pub
    FOR TABLE public.outbox_events
    WITH (publish = 'insert');
```

Treat rows as immutable until they are eligible for cleanup. Use a new application-generated UUID for each event. The fixed values below make the example reproducible.

```sql
BEGIN;
WITH paid AS (
    UPDATE public.orders
       SET status = 'PAID'
     WHERE id = 1001 AND status = 'PENDING'
    RETURNING id
)
INSERT INTO public.outbox_events
    (id, aggregate_type, aggregate_id, event_type, event_version,
     payload, headers, created_at)
SELECT 'b4a87327-647f-4a74-bfc1-8cb24f90fb24'::uuid,
       'order', id::text, 'OrderPaid', 1,
       jsonb_build_object('order_id', id),
       '{"correlation_id":"checkout-42"}'::jsonb,
       '2026-12-22T16:26:00Z'::timestamptz
  FROM paid;
COMMIT;
```

If the order was already paid, the update returns no row and the insert creates no event. If the transaction fails, neither write commits. A successful commit makes the event durable in PostgreSQL. Kafka delivery happens asynchronously.

## Configuration rules

Run the [example configuration](../configs/example.yaml) using the [build instructions](../README.md#try-the-configuration-checker). The file is the canonical YAML fixture used by the tests.

| Field | Rule |
| --- | --- |
| `connectors` | At least one entry. Names must be unique after trimming whitespace. Names are case-sensitive. |
| `source` | Use `postgres`, a nonblank DSN, replication slot, publication and one schema-qualified `table` per connector. |
| `outbox` | Map each logical field to a distinct column. Omit `headers` if the table has no header column. |
| `pipeline` | Positive worker count and buffer size. |
| `sink` | Use `kafka` with one or more nonblank brokers. Set `partition_key` to `aggregate_id`. |
| `sink.topic_template` | Include exactly one `{{aggregate_type}}` token. Literal prefixes and suffixes may contain ASCII letters, numbers, dots, underscores and hyphens. |
| `sink.producer` | Positive batch size in bytes, nonnegative linger duration and `acks: all`. Zero linger adds no intentional delay. |
| `delivery.guarantee` | Only `at_least_once` is supported by the design. |
| `metrics.port` | From 1 to 65535 inclusive when metrics are enabled. |

Schema, table and column names use simple identifiers beginning with an ASCII letter or underscore followed by letters, digits or underscores. The CLI resolves `${NAME}` in YAML values before validation. Leave numeric and boolean references unquoted. Unset variables stop loading.

**Migration from the earlier draft.** Replace `source.tables` with a single `source.table`, add the `outbox` mappings, and replace table-based topic and primary-key routing. There is no direct CDC mode. Validation is local. Actual column compatibility, permissions and publication membership must be checked when the source connects.

## Kafka contract

The planned mapper separates physical column names from the public event contract. With the sample configuration, the topic is `order.events`, the record key is the string `1001`, and the Kafka header `correlation_id` carries `checkout-42`.

| Logical mapping | Example column | Destination |
| --- | --- | --- |
| `id` | `id` | Application-supplied `event_id` for deduplication |
| `aggregate_type` | `aggregate_type` | Topic token and JSON field |
| `aggregate_id` | `aggregate_id` | Kafka record key and JSON field |
| `event_type` | `event_type` | Business event name |
| `event_version` | `event_version` | Positive application contract version |
| `payload` | `payload` | Embedded JSON value |
| `timestamp` | `created_at` | UTC `occurred_at` from the application |
| `headers` | `headers` | Optional string map sent as Kafka headers |

```json
{
  "event_id": "b4a87327-647f-4a74-bfc1-8cb24f90fb24",
  "aggregate_type": "order",
  "aggregate_id": "1001",
  "event_type": "OrderPaid",
  "event_version": 1,
  "occurred_at": "2026-12-22T16:26:00Z",
  "payload": { "order_id": 1001 }
}
```

Through v1.0.0 the planned wire format is UTF-8 JSON. Keep encoding separate from transport. Avro and a Schema Registry are outside this release scope. Producers and consumers must agree on compatible versions. The version field alone cannot enforce compatibility.

## Replication and routing

1. Open a dedicated replication connection. Verify that the publication covers exactly the configured outbox and publishes inserts only. Reuse a compatible logical slot without resetting it.
2. Decode `pgoutput` relation metadata and map columns by name. Refresh on schema changes. Halt safely on an incompatible mapping.
3. Buffer outbox inserts until commit. Discard interrupted transactions. Never publish cleanup deletes or business table changes.
4. Route by aggregate type, keeping a consistent key and partitioner for a stable partition count. Send changes for one aggregate in source order. There is no global ordering across partitions.
5. Batch records by partition and track delivery results per transaction. Keep transaction IDs and WAL positions internal. A database transaction spanning Kafka partitions does not imply atomic visibility to consumers.

![Batching by Kafka partition](images/batching.svg)

## Checkpoints and recovery

A log sequence number (LSN) marks a WAL position. Advance feedback only through the contiguous prefix of fully acknowledged transactions. If transaction 104 completes while 103 is pending, keep progress at 102 until every record in 103 succeeds.

![Example checkpoint positions](images/checkpoint.svg)

| Failure | Recovery |
| --- | --- |
| Before commit | No business event becomes eligible for delivery. |
| After commit and before Kafka confirmation | Resume from the last safe slot position and retry pending events. |
| After Kafka ACK and before checkpoint feedback | The same event may arrive again. Preserve its original ID. |
| Missing WAL or invalid slot | Stop and report the gap. Reconcile retained history before resuming. |

At-least-once delivery requires a valid slot and retained WAL from the agreed start point. Consumers should persist the event ID and the resulting state change atomically where possible. An idempotent Kafka producer alone cannot eliminate replay after process restarts.

## Backpressure

At 50,000 incoming events per second and 30,000 deliveries per second, the backlog grows by 100,000 events in five seconds. The horizontal lines below show incoming and outgoing rates. The rising line shows cumulative pending events.

![Incoming and outgoing rates and backlog over time](images/backlog.svg)

Bound queued events by count and bytes. Slow intake while maintaining replication heartbeats and safe feedback. Spool large transactions within a disk budget or stop safely. Monitor delivery failures, queue saturation, lag, retained WAL bytes, slot health and free disk space.

## Retention and replay

WAL retention protects replication recovery. Outbox retention preserves the event rows available for explicit replay. A newly created slot does not deliver rows already present before its start point.

- **MVP** — Establish the slot before accepting live writes. Account for existing rows separately. Do not delete rows solely because they are old.
- **v0.7.0** — Define durable delivery evidence and a replay window before enabling cleanup. Protect unconfirmed rows and active replay ranges. Delete eligible rows in bounded batches.
- **Replay** — Read only retained outbox events. Preserve their original IDs, timestamps, versions, payloads, headers and keys. Track replay separately from live checkpoints. Coordinate the cutover with live traffic to avoid gaps and document ordering limits.
- **Missing history** — If neither WAL nor retained events cover a gap, report it and reconcile with the application owner. A current business row cannot recreate past domain events.

See the [retention and replay milestone](https://github.com/vietthanh1999/cdcenter/milestone/7) for the planned safeguards and tests.
