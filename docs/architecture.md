# CDConnector architecture

**Scope through v1.0.0** · Relay application-authored transactional outbox events from PostgreSQL to Kafka. The CLI validates configuration offline. The PostgreSQL adapter builds [domain events](#domain-events) from committed transaction batches. The relay submits them through a [sink interface](#sink-contract) and [tracks transaction delivery](#transaction-delivery) and [retries transient failures](#delivery-retry). The [Kafka producer](#kafka-producer) routes events by aggregate type and keys them by aggregate ID. The producer supports JSON by default and Avro with an external registry. The [checkpoint manager](#checkpoints-and-recovery) tracks progress in memory. The [ACK coordinator](#acknowledgment-coordination) advances it through fully delivered transactions. The stream reader [reports it to PostgreSQL](#status-feedback) and [reconnects after a lost connection](#reconnection). Connecting these steps in the CLI remains on the [roadmap](../ROADMAP.md).

## Responsibilities

The application owns the business decision, event identity, payload and version. PostgreSQL commits the business write and its outbox insert atomically. CDConnector will read inserts through an insert-only publication and publish them to Kafka. Consumers own deduplication and the effects of handling each event.

![Planned outbox delivery from PostgreSQL through CDConnector to Kafka, with acknowledgments flowing back](images/outbox-relay.svg)

A direct change to a business table has no event semantics here. The relay does not infer a payment from an order status or emit row images.

## Project structure

The current executable validates configuration and exits. The entry point constructs the logger and calls `internal/cli → internal/app → internal/config`. See [ADR 0006](adr/0006-packages.md) for the dependency rules.

| Path | Current responsibility |
| --- | --- |
| [cmd/cdc](../cmd/cdc) | Process entry point, standard streams and exit status |
| [internal/cli](../internal/cli) | Cobra commands, flags and terminal output |
| [internal/app](../internal/app) | Startup checks and reporting successful validation after the entire file passes |
| [internal/observability](../internal/observability) | JSON logger construction with an injected writer, plus [health and readiness probes](#health-and-readiness) |
| [internal/config](../internal/config) | Typed YAML settings, environment expansion and local validation |
| [internal/source/postgres](../internal/source/postgres) | Manages sessions, publications and logical slots, decodes pgoutput, maps columns and buffers rows until commit, reports safe progress and reconnects after a lost connection |
| [internal/outbox](../internal/outbox) | Defines the application event, validates the envelope and parses optional headers |
| [internal/checkpoint](../internal/checkpoint) | Tracks read, candidate and reported LSNs for one connector session |
| [internal/relay](../internal/relay) | Defines the sink interface, submits committed batches, tracks per-record and transaction outcomes, retries transient failures and advances the candidate LSN in commit order |
| [internal/encoding](../internal/encoding) | Selects the value encoder and serializes the event envelope as JSON or framed Avro |
| [internal/schemaregistry](../internal/schemaregistry) | Fetches pinned Avro writers and caches them per connector |
| [internal/routing](../internal/routing) | Parses topic templates and resolves Kafka topic names and record keys from logical aggregate fields |
| [internal/sink/kafka](../internal/sink/kafka) | Routes events, maps headers, sends records with franz-go and reports delivery outcomes |
| [configs](../configs) | Example connector configuration shared with the tests |
| [dev](../dev) | Local database initialization and the rollback check for [Compose](../compose.yaml) |
| [examples/avro](../examples/avro) | Sample OrderPaid writer used by the integration suite |
| [examples/sql](../examples/sql) | Application SQL shared by the guide and the rollback check |
| [tests/capture](../tests/capture) | Exercises the PostgreSQL adapter from committed writes through domain events in an isolated Testcontainers database |
| [tests/architecture](../tests/architecture) | Checks [production dependency boundaries](development.md#project-lint) |
| [tests/specs](../tests/specs) | Validates Vietnamese task specs and their order in PR history |
| [tests/naming](../tests/naming) | Enforces the Go function and method naming rule across source and tests |
| [tests/docs](../tests/docs) | Cross-package checks for published documentation |

### Relay integration

The bounded buffer, ordered workers and shutdown sequence exist as separate components. Connecting them in a continuous connector runtime is planned. The relay defines the interfaces it consumes. Keep PostgreSQL and Kafka client types inside their respective packages. A delivery report must identify the original transaction and record even when reports arrive out of order. The [ACK coordinator](#acknowledgment-coordination) establishes the contiguous delivery prefix before updating the checkpoint manager.

[`relay.ProcessRecords`](../internal/relay/dispatcher.go) distributes records across a fixed set of workers by a stable hash of aggregate type and ID. Records of one aggregate run one at a time in input order. The capacity covers queued and active records across all workers and must be at least the worker count. The first error or a canceled context stops every worker and drops queued records. The dispatcher is not connected to a sink yet. The [sink contract](#sink-contract) requires serialized calls, so workers cannot share a sink directly.

## PostgreSQL sessions

The [PostgreSQL adapter](../internal/source/postgres/connections.go) opens two sessions from one DSN. A regular pgx connection handles SQL. A dedicated pgconn connection uses `replication=database` for the logical replication protocol. The adapter sets the mode for each session independently of any replication setting in the DSN. The [integration test](development.md#postgresql-connection-check) verifies both sessions on the same database.

The caller supplies a context for startup. If the second connection fails or startup is canceled during that dial, the adapter gives the SQL session up to five seconds to close independently of cancellation. Errors identify the connection stage and may include a PostgreSQL SQLSTATE. Driver messages and DSNs are excluded.

After a successful open, the caller owns the pair. Stop using both sessions before closing them. Closing attempts both sessions and can be repeated. The startup context does not manage their lifetime.

The CLI validates configuration offline. The integration tests exercise the adapter directly.

## Outbox publication

The adapter exposes [Connections.EnsurePublication](../internal/source/postgres/publication.go) as an explicit operation on the SQL session. It takes the configured publication name and schema-qualified outbox table. Opening sessions alone does not change the database.

| State at startup | Result |
| --- | --- |
| Missing publication | Create it for the configured table with `publish = 'insert'`. Verify the catalog in the same transaction before committing. |
| Compatible publication | Reuse it without changing its definition, owner or object ID. |
| Incompatible publication | Return an error. The operator can select another publication or correct the existing definition separately. |
| Missing table or insufficient privileges | Report the failed prerequisite without exposing the DSN. No new publication is committed. |

A compatible publication explicitly lists one ordinary table, publishes every inserted row and includes all columns. The adapter rejects row filters, explicit column lists, other operations, extra tables, schema-wide and database-wide publications. A partitioned parent implicitly includes future partitions, so it is excluded from this single-table contract.

The catalog checks use PostgreSQL 15+ publication metadata and are tested on PostgreSQL 17. Standard identifiers are limited to 63 bytes each. If the connector role lacks the `CREATE` privilege on the database or does not own the table, have the owner provision the publication first. See [PostgreSQL CREATE PUBLICATION](https://www.postgresql.org/docs/17/sql-createpublication.html) and the [local fixture](../dev/postgres/init.sql).

The [integration suite](development.md#postgresql-connection-check) exercises creation, reuse and rejection. The adapter never issues `ALTER PUBLICATION` or `DROP PUBLICATION` during setup.

## Logical replication slot

The [slot adapter](../internal/source/postgres/slot.go) separates first setup from recovery. Opening connections or running the CLI creates no slot. Use one persistent slot per connector. Slot names are cluster-wide and must match `[a-z0-9_]{1,63}`.

| Operation | Missing slot | Existing slot |
| --- | --- | --- |
| `Connections.EnsureSlot` during initial provisioning | Create a persistent logical slot with `pglogrepl` and `pgoutput` on the replication session, without exporting a snapshot. Recheck the catalog. | Validate and return the saved position. |
| `Connections.ReadSlotPosition` during recovery | Return `ErrSlotMissing`. Stop and reconcile history. | Validate and return the saved position. |

Both operations read [pg_replication_slots](https://www.postgresql.org/docs/17/view-pg-replication-slots.html) on the SQL session. The return value is `confirmed_flush_lsn`, the consumer’s confirmed position. PostgreSQL uses `restart_lsn` to track WAL retention. These operations never advance the slot. The adapter never drops or resets one. Only [status feedback](#status-feedback) moves the confirmed position.

- Require an inactive, persistent logical slot for the connected database using `pgoutput`. Resolve conflicting consumers before retrying. Inspection does not reserve the slot for a future stream.
- Require a restart position, a nonzero confirmed position and WAL status `reserved` or `extended`. Treat `unreserved` as unsafe even if the files are still present. Check invalidation, conflicts and standby synchronization where the server exposes them.
- Provide replication privileges and sufficient slot capacity. Monitor retained WAL even when the connector is offline. If a previously used slot disappears or becomes invalid, reconcile retained outbox events before explicitly provisioning a replacement. A new slot cannot recover earlier events.

## Logical replication stream

[Connections.ReadStream](../internal/source/postgres/stream.go) reads one existing slot and one publication on the dedicated replication session. Before starting, verify the insert-only publication and provision the slot if this is the first deployment. The reader calls `ReadSlotPosition` and starts [logical replication](https://www.postgresql.org/docs/17/protocol-replication.html) at the saved `confirmed_flush_lsn`. A missing or incompatible slot stops startup. Use [`RunEventStream`](#reconnection) to repeat these steps after a lost connection. Pass a [checkpoint session](#checkpoints-and-recovery) started at that same position. A session from an earlier connection returns `ErrStaleSession`.

The reader requests `pgoutput` protocol version 1. It passes each WAL frame to a synchronous handler in receive order. The handler owns the copied payload and must return promptly and honor cancellation. While it runs, the reader cannot process another frame or answer a keepalive. The [decoder](#pgoutput-decoding) consumes these frames in order. The [transaction reader](#transaction-buffering) groups mapped inserts by commit boundary.

### Status feedback

The reader sends the session's candidate LSN to PostgreSQL every second and immediately when a keepalive requests a reply. It uses that position for write, flush and apply. Neither receipt nor a successful handler call advances it. Only [acknowledged transactions](#acknowledgment-coordination) and [idle positions](#idle-slots) do.

For example, start at 100 and receive transactions ending at 120 and 140. If only the second is delivered, every status still reports 100. After the first is delivered, the next status reports 140 and the slot's `confirmed_flush_lsn` follows.

- A successful write updates `ReportedLSN`. A failed write leaves it unchanged and stops the reader.
- A confirmed position cannot move back. Keep outbox rows for as long as you may need to replay them.
- Stopping the reader does not send a final status. Events delivered since the last one can arrive again.

#### Idle slots

PostgreSQL 15 and later omit transactions without outbox inserts from the stream. To keep a quiet outbox from retaining WAL, `ReadTransactions` offers the position of each keepalive to the ACK coordinator. The coordinator accepts it only when no transaction is open, buffered or awaiting acknowledgment. [ADR 0008](adr/0008-idle-slot-advance.md) explains why that position is safe.

For example, a held transaction ending at 620 keeps the slot below 620 even when a keepalive reports 900. After its delivery, a later keepalive moves the slot to 900. The slot can therefore pass the end of the last outbox transaction.

A handler without a coordinator never advances the slot. A long-running PostgreSQL transaction or an undelivered event still retains WAL, so keep monitoring it.

Cancellation interrupts network I/O. Handler failures, malformed frames and server errors stop the reader. Once streaming starts, exit closes the replication session to release the slot. The caller still closes the connection pair and opens a fresh pair before retrying.

### Reconnection

[`postgres.RunEventStream`](../internal/source/postgres/reconnect.go) keeps events flowing across lost connections. For each connection it opens a new pair, validates the existing publication and slot, and starts a new checkpoint session at the slot's confirmed position. It never creates a publication or slot. Provision both first.

The `startSession` callback runs once per connection and returns the event handler. Create the [ACK coordinator](#acknowledgment-coordination) there. A late result from an old connection then updates only the old session.

For example, event 1 is confirmed and event 2 is waiting for Kafka when the connection drops. Event 3 is written during the outage. The new session receives events 2 and 3. A late acknowledgment of event 2 from the old session does not move the slot.

| Condition | Handling |
| --- | --- |
| Network loss, server shutdown or startup, connection limit reached | Retry with a new connection. |
| Slot held by another session | Retry until it is released. PostgreSQL may need time to notice that the old connection is gone. |
| No server message for 60 seconds, despite a request for a reply | Treat the connection as lost. Time spent in the handler does not count. |
| Missing slot or publication | Stop with `ErrSlotMissing` or `ErrPublicationMissing`. |
| Slot confirmed beyond the previous session's candidate | Stop with `ErrSlotAdvanced`. Another consumer used the slot, so events may be missing. |
| Invalid slot, incompatible publication, rejected credentials, invalid data or a handler error | Stop and return the error. |

Waits follow the [delivery retry](#delivery-retry) policy, and `OnRetry` reports each cause. A session that lasts at least the maximum delay resets the wait. Each connection attempt is limited to 30 seconds. Attempts are unlimited, so alert on repeated retries. A slot that another consumer holds permanently also looks like a temporary failure.

A normal PostgreSQL shutdown waits until the connected reader confirms all WAL sent to it. Stop the connector before planned maintenance. Otherwise an undelivered event can delay the shutdown until the service manager forces it. The stream then resumes from the confirmed position.

### Graceful shutdown

[`app.RunConnector`](../internal/app/connector.go) connects a source stream, an ACK coordinator and a sink. It is not wired into `cdc run` yet, so the command does not handle SIGTERM or SIGINT itself. When the caller's context ends, it stops in this order:

1. Refuse new transactions. They stay registered as undelivered, so the checkpoint cannot pass them.
2. Wait for the current delivery within the `Drain` limit, then cancel it and return `ErrDrainTimeout`.
3. Close the sink while the replication connection still sends feedback.
4. Wait until the reported LSN reaches the candidate LSN, then stop the stream to release the slot.

For example, transaction 1 is acknowledged and transaction 2 is waiting for Kafka when the stop begins. If Kafka answers in time, the slot moves to the end of transaction 2. Otherwise it stays at the end of transaction 1 and the next run receives transaction 2 again. Each step after the drain has its own `Cleanup` limit. The final report is a socket write, so a connection lost at that moment can still cause a replay.

## pgoutput decoding

[Connections.ReadOutbox](../internal/source/postgres/decoder.go) wraps the raw reader with a decoder scoped to one stream and one schema-qualified table. It passes [protocol v1 messages](https://www.postgresql.org/docs/17/protocol-logicalrep-message-formats.html) to a synchronous handler in wire order.

| Message | Handler input |
| --- | --- |
| `BEGIN` | Transaction ID, final LSN and commit timestamp. Opens a transaction. |
| `RELATION` | Ordered column metadata for the configured table. A new definition replaces the previous one for that relation ID. |
| `INSERT` | The matching relation ID and ordered tuple fields, including SQL nulls. Each insert is provisional until commit. |
| `COMMIT` | Commit LSN, transaction end LSN and commit timestamp. The end LSN identifies the [checkpoint](#checkpoints-and-recovery) boundary. |

Relation metadata survives transaction boundaries within a stream. The decoder skips unrelated tables, updates, deletes, truncations, type declarations and origin metadata. A transaction can therefore produce boundaries with no matching inserts.

The adapter checks lengths and field tags before parsing. Unknown relation IDs on inserts, inconsistent column counts, invalid transaction boundaries and malformed messages stop the reader. Discard any incomplete transaction on exit. Neither decoding nor observing a commit advances slot progress.

## Outbox column mapping

[Connections.ReadMappedOutbox](../internal/source/postgres/mapping.go) consumes the decoded stream for one connector. The handler receives transaction boundaries and provisional rows. The adapter consumes relation metadata internally.

1. On each matching `RELATION`, clear the previous mapping. Resolve the configured column names against the schema-qualified table and verify their [PostgreSQL types](configuration.md#outbox-column-types). Cache the relation ID, tuple width and column positions for this stream.
2. On `INSERT`, check the relation ID and tuple width. Copy only the configured field references into an `OutboxRow`. For example, moving `payload` from the sixth column to the second changes its cached position. The handler still reads `Payload`.
3. Reuse the mapping across commits until PostgreSQL sends new metadata. Each new stream starts empty. An unknown relation ID, missing mapped column or incompatible type stops processing without advancing the slot. Correct the mapping or schema before resuming.

Rows preserve PostgreSQL text-format bytes. An empty string remains distinct from SQL NULL. Omitted headers and null headers both produce a nil headers field. This mapping step preserves the source values for [event validation](#domain-events) after commit.

## Transaction buffering

[Connections.ReadTransactions](../internal/source/postgres/transaction.go) is the adapter entry point for consumers that need committed rows. It keeps one pending transaction per protocol v1 stream. Lower-level readers expose provisional inserts for decoding and mapping.

| Input | Result |
| --- | --- |
| `BEGIN` | Remember the transaction ID and expected commit position. |
| Matching `INSERT` | Retain the mapped row in receive order. The handler receives nothing yet. |
| Matching `COMMIT` | Pass the entire nonempty batch to the synchronous handler once, with the transaction ID, commit time and transaction end LSN. Skip transactions with no matching rows. |
| Disconnect, cancellation or decoding failure before commit | Discard the pending batch. On reconnect, start from the slot’s confirmed position. |

The caller supplies two positive limits in `TransactionLimits`. `MaxRows` bounds the number of retained rows, including rows with empty values. `MaxBytes` counts bytes across all eight mapped fields, including headers. Projection and byte accounting use the same field definitions. Nulls and unmapped columns contribute zero bytes. This byte count excludes Go allocation overhead, incoming replication frames and any batches retained by the handler.

If the next row would exceed either limit, the reader returns `ErrTransactionLimit` and discards the entire pending batch. It never splits a transaction or spills it to disk. Resolve the capacity issue before reopening the stream. With sufficient limits and retained WAL, the whole transaction can be read again.

The handler owns the released batch and must honor cancellation. A handler error stops the stream. Receiving a batch does not acknowledge delivery or advance the checkpoint. The [ACK coordinator](#acknowledgment-coordination) uses the end LSN to order transactions.

## Domain events

[Connections.ReadEvents](../internal/source/postgres/events.go) converts a committed transaction into one ordered batch of [application events](../internal/outbox/event.go). Both the example connector and custom mappings use the same logical fields.

- Preserve the application ID and aggregate ID as strings, including leading zeros. Convert the application timestamp to UTC without substituting the database commit time.
- Keep the JSON payload as raw bytes so nested data and large integers survive mapping. Carry optional headers separately from the event value.
- Keep the transaction ID and end LSN on the internal batch for [delivery tracking](#acknowledgment-coordination). The event contains no WAL coordinates or source table metadata.

Every row must pass the [value checks](configuration.md#outbox-event-values) before the handler receives the batch. A failure stops the stream and identifies the row number and logical field without including row contents. No part of the failed batch reaches the handler. The slot stays at its confirmed position. Investigate the source event before retrying, since replay can encounter the same invalid value.

The [isolated capture test](development.md#isolated-outbox-capture) verifies the path through the event handler, including the case where cleanup removes committed rows before the reader starts.

## Atomic write

The [local schema](../dev/postgres/init.sql) creates the orders table, outbox and insert-only publication. The application owns both tables. The [payment statement](../examples/sql/pay-order.sql) updates only a pending order, then inserts one event using the updated row. Each new event gets a UUID and creation timestamp. Treat the row as immutable until cleanup.

If the order was already paid, the update returns no row and the insert creates no event. If the transaction fails, neither write commits. A successful commit makes the event durable in PostgreSQL. Kafka delivery happens asynchronously.

## Configuration rules

See the [configuration reference](configuration.md) for supported fields and migration from the former table list.

## Sink contract

[relay.PublishBatch](../internal/relay/sink.go) takes a sink, a transaction reference, the committed events in source order and a result handler. The caller supplies the connector name, transaction ID and end LSN. Only the application event goes to the sink. The relay captures the source reference, zero-based row index and event ID in each completion callback.

| Operation | Contract |
| --- | --- |
| `PublishEvent` | A nil return accepts one event. The sink must call its completion function exactly once with the final result, including failures. An immediate error rejects the event and produces no callback. |
| `FlushEvents` | Wait for previously accepted callbacks to finish. Inspect each result for delivery failures even when the flush succeeds. |
| `CloseSink` | Stop accepting events, drain outstanding work and release resources. Repeating a successful close is safe. |

The caller serializes sink operations and keeps payloads and headers immutable until completion. Callbacks may run inline, concurrently or out of order. The result handler must be concurrency-safe. A canceled flush or close cannot establish delivery.

For example, if a sink accepts two events and rejects the third, `PublishBatch` returns `2` and the error. Submission stops at that record. The first two callbacks are still required. Cancellation also stops further submissions. The caller must account for accepted records before retrying. A repeated application ID alone cannot distinguish separate delivery attempts.

The [sink tests](../internal/relay/sink_test.go) exercise this contract without Kafka. A [recording sink](../tests/capture/sink_test.go) also receives committed events from the PostgreSQL capture test. The [Kafka check](development.md#kafka-producer-check) exercises broker delivery independently.

## Transaction delivery

[`relay.SubmitTransaction`](../internal/relay/delivery.go) wraps `PublishBatch` and returns a separate handle for each attempt. A nil submission error means every row was accepted. Kafka can still fail delivery. The handle remains valid when submission stops early.

Call `WaitForDelivery(ctx)` on the handle even after a submission error. It waits for every accepted row, returns one result per accepted row in source order and combines any submission and delivery errors. Only a nil wait error confirms the entire transaction. A canceled wait returns a context error without a partial success report. Wait again with a fresh context before retrying.

| Situation | Outcome |
| --- | --- |
| A callback arrives inline or out of order | The relay records its original zero-based row index. Repeated event IDs are safe across attempts. |
| A callback repeats while another is missing | The first result for that row stands. The transaction stays pending. |
| Routing, encoding or schema lookup fails | Submission stops before enqueueing the failed row. It receives no callback. Earlier accepted rows can still reach Kafka. |
| A broker rejects one record | The wait returns an error even if every other callback succeeds. A successful flush cannot reverse the failure. |
| A later transaction succeeds first | Its result belongs only to that attempt. The [ACK coordinator](#acknowledgment-coordination) holds the checkpoint behind the earlier transaction. |

Keep event data immutable until the accepted callbacks finish. A retry can duplicate an earlier successful record. Every copy carries the application's original event ID and version in both formats, even when the row arrives at a different LSN or row index. A blank ID is rejected, never replaced. Consumers should deduplicate by event ID. The encoder path propagates errors without a fallback. The [delivery test](development.md#outbox-delivery-check) verifies both formats against disposable services.

## Delivery retry

[`relay.DeliverTransaction`](../internal/relay/retry.go) submits a transaction, waits for every outcome and retries transient failures until all rows are delivered. On success it returns one result per row with the original index. Pass them to the [ACK coordinator](#acknowledgment-coordination). A permanent failure or cancellation returns an error and no results, so the checkpoint stays behind the transaction.

| Failure | Handling |
| --- | --- |
| Delivery timeout, full producer queue or a Kafka error marked retriable | Transient. Retry after a delay. A missing topic is in this group. |
| Registry timeout, HTTP 408, 429 or 5xx | Transient. The connector keeps its Avro encoder and never falls back to JSON. |
| Denied access, missing or incompatible schema, invalid event or oversized record | Permanent. Stop and return the error with its row number. |
| Unrecognized error | Permanent, so that it surfaces instead of repeating. |

The sink marks transient errors with `relay.ErrTransient`. If one attempt has both kinds, it stops. `BuildRetryPolicy` starts with a delay of up to 200 ms and doubles the limit after each failure to at most 30 seconds. Each wait is random within the upper half of its limit. Attempts are unlimited. Cancel the context to stop, and use `OnRetry` to log each failure.

A retry resumes each affected aggregate at its first failed row. For rows A1, B1 and A2, a failure of A1 sends A1 and A2 again but not B1. A2 can appear twice, and the final copies are in source order. The franz-go client also retries within its delivery timeout. The relay waits for that final outcome, so two copies of a row are never in flight together.

Retries block the caller. Inside a `ReadEvents` handler they also block [status feedback](#status-feedback). PostgreSQL can close the connection when an outage exceeds `wal_sender_timeout`, 60 seconds by default. The slot stays in place and the events stream again after a [reconnection](#reconnection). The [event buffer](#backpressure) can separate reading from delivery but is not connected to the pipeline yet.

## Kafka producer

[OpenProducer](../internal/sink/kafka/producer.go) checks the [topic template](configuration.md#topic-naming) and transport settings, then pings the configured brokers with a five-second deadline or the caller’s earlier deadline. Startup failure closes the client. The CLI still runs offline.

For each event, `PublishEvent` resolves the topic from `AggregateType` and the [record key](configuration.md#record-keys) from `AggregateID` before encoding the value. The [router](../internal/routing/topic.go) has no access to PostgreSQL schema or table names. Invalid routes return an error without invoking the encoder, contacting Kafka for that record or calling the completion callback.

The [key resolver](../internal/routing/key.go) copies the original UTF-8 bytes of each nonblank aggregate ID. The connector’s value encoder receives the resolved topic and a copy of the event without headers. It cannot override the topic or key. An encoding error rejects the event immediately. Once handed to franz-go, a record completes through the callback, including when the client queue is full. Keep callbacks short and avoid calling flush or close from a callback.

The producer uses `acks=all` and franz-go’s default idempotent writes. The broker request timeout is 10 seconds. The record delivery timeout is the configured linger plus 30 seconds, measured from enqueue. A one-minute linger sets a 90-second timeout so a sparse batch still has time to reach the broker. The limit is approximate because retries can back off and an in-flight request with an unknown outcome may need to finish to preserve sequence numbers. Use a context deadline to limit the wait for a flush. Close releases the client even when flushing fails and returns the flush error.

Producer idempotence covers retries within a session. A replay after restart can still duplicate an event. The slot advances only through [status feedback](#status-feedback).

## Kafka contract

The producer uses logical fields independently of physical column order. With the sample configuration, the [topic template](configuration.md#topic-naming) resolves to `commerce.order.events.v1` for `order`. The producer sets the key to `1001`. The producer maps each entry in the optional string map to a separate Kafka header, such as `correlation_id=checkout-42`. It sorts names and copies values as UTF-8 bytes. Omitted, null or empty header maps produce no Kafka headers.

| Logical mapping | Example column | Destination |
| --- | --- | --- |
| `id` | `id` | Application-supplied `event_id` for deduplication |
| `aggregate_type` | `aggregate_type` | Topic token and event field |
| `aggregate_id` | `aggregate_id` | Kafka record key and event field |
| `event_type` | `event_type` | Business event name |
| `event_version` | `event_version` | Positive application contract version |
| `payload` | `payload` | Embedded JSON value or typed Avro payload |
| `timestamp` | `created_at` | UTC `occurred_at` from the application |
| `headers` | `headers` | Optional string map sent as Kafka headers |

The default JSON encoder produces this Kafka value, shown with indentation for readability.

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

### Value encoding

[OpenProducer](../internal/sink/kafka/producer.go) selects one [encoder](../internal/encoding/encoder.go) per connector before connecting to Kafka. The CLI checks the same format selection offline. Omitting `serialization.format` and setting it to `json` produce identical values without a registry.

Both encoders check cancellation first, normalize the timestamp to UTC and validate the event before route-specific writer lookup or serialization. Invalid Unicode escapes fail the [event checks](configuration.md#outbox-event-values) before a decoder can replace them.

**JSON** embeds the payload as a JSON value, preserving nested objects and large integers. The encoder validates the event and writes `occurred_at` in UTC with fractional seconds when present. The envelope excludes Kafka headers, row images, connection settings and WAL coordinates. Application teams control payload content and should keep secrets out of events.

**Avro** uses an external Confluent-compatible Schema Registry as described in [ADR 0007](adr/0007-event-formats.md). The application still writes JSON to PostgreSQL. Each [writer mapping](configuration.md#avro-writers) binds a destination topic, event type and application version to a subject and pinned revision. The registry ID in the wire frame identifies that writer independently of the event version.

1. Resolve the pinned writer schema and ID. Cache them by registry, subject and revision with bounded capacity. Never select the latest revision implicitly.
2. Encode the entire event as an Avro record. Map the JSON payload to its declared Avro fields without lossy coercion. Reject duplicate member names within each JSON object, including escaped equivalents, before building the Avro record. For the example above, the payload contains a numeric `order_id`.
3. Prefix the binary record with a zero byte and the four-byte big-endian schema ID. Consumers use that ID to fetch the writer schema and decode the record.

Each connector owns a read-only [registry client](../internal/schemaregistry/client.go). It coalesces concurrent misses and caches up to 128 successful lookups in insertion order. Canceling a caller stops its wait. A shared request may finish for other callers within a five-second HTTP timeout. Responses are limited to 1 MiB. Errors distinguish temporary failures, access denial, missing schemas and invalid writers. Failed lookups are never cached. The client does not retry. [Delivery retry](#delivery-retry) repeats temporary failures.

Validate schema compatibility before deployment and retain mappings and schemas for historical replay. A missing mapping, incompatible payload or unresolved schema blocks delivery and checkpoint advancement for that transaction. Never fall back to JSON.

**Migration** requires a new topic. Provision its schemas and consumers, coordinate a cutover at a known delivery boundary and reconcile event IDs before retiring the old topic. Keep the previous route available for rollback. Reject conflicting formats on a shared topic within a configuration.

## Replication and routing

1. Open a dedicated replication connection. Verify that the publication covers exactly the configured outbox and publishes inserts only. Reuse a compatible logical slot without resetting it.
2. Decode `pgoutput` relation metadata and map columns by name. Refresh on schema changes. Halt safely on an incompatible mapping.
3. Buffer outbox inserts until commit. Discard interrupted transactions. Never publish cleanup deletes or business table changes.
4. Route by aggregate type, keeping a consistent key and partitioner for a stable partition count. Send changes for one aggregate in source order. There is no global ordering across partitions.
5. Batch records by partition and track delivery results per transaction. Keep transaction IDs and WAL positions internal. A database transaction spanning Kafka partitions does not imply atomic visibility to consumers.

![Batching by Kafka partition](images/batching.svg)

## Checkpoints and recovery

A log sequence number (LSN) marks a WAL position. The [checkpoint manager](../internal/checkpoint/manager.go) tracks one connector session in memory. Call `checkpoint.StartSession` with the slot's confirmed position on every connection. That value seeds all three fields returned by `ReadProgress`.

| Position | What moves it |
| --- | --- |
| `ReadLSN` | `ReadTransactions` calls `UpdateReadLSN` at each commit before its handler runs. A keepalive outside a transaction also moves it when a coordinator is attached. |
| `CandidateLSN` | `UpdateCandidateLSN` accepts a transaction end LSN after the caller establishes that every required delivery through that transaction succeeded. The coordinator also applies [idle positions](#idle-slots). |
| `ReportedLSN` | After a successful write, `ReadStream` passes the exact report used for that write to `UpdateReportedLSN`. The slot may still confirm a different position on reconnect. |

Snapshots satisfy `ReportedLSN ≤ CandidateLSN ≤ ReadLSN`. Equal updates succeed. Regressions, candidates beyond the read position and reports from other sessions fail without changing progress.

For example, starting at 100 and reading through 150 leaves both delivery positions at 100. Once 120 is safe, `BuildProgressReport` captures 120. Send the value from `report.GetLSN()`. If the candidate reaches 140 during the write, recording that report still advances only to 120. On write failure, leave reported progress unchanged. [Run the checkpoint tests](development.md#checkpoint-tests) to reproduce this sequence.

The manager performs no network I/O and cannot infer gaps from LSN values. The coordinator below supplies safe candidates and [status feedback](#status-feedback) sends them.

### Acknowledgment coordination

The [coordinator](../internal/relay/coordinator.go) is the only writer of `CandidateLSN`. Create one with `relay.StartCoordinator` for each connector session.

1. Pass the same checkpoint session to `ReadEvents` or `ReadTransactions`. The reader records the consumed position.
2. In the handler, call `RegisterTransaction` in commit order with the number of rows, before submitting any of them.
3. Pass every `DeliveryResult` to `ApplyDeliveryResult`. Use the results returned by `DeliverTransaction` or `WaitForDelivery`, or the callback of `PublishBatch`.

With progress at 102, finishing transaction 104 while 103 is pending leaves the candidate at 102. The last missing success for 103 moves it directly to 104.

| Input | Effect |
| --- | --- |
| Failed row | The row stays outstanding and blocks the prefix until a retry with the same transaction and row index succeeds. |
| Repeated result | The first success for a row stands. A result at or below the candidate is ignored as a late duplicate. |
| Transaction with no rows | It needs no delivery but waits for earlier transactions. The PostgreSQL reader currently omits these batches. |
| Out-of-order registration, unread LSN, foreign connector, negative row count, unknown transaction or invalid row | The call returns an error and leaves progress unchanged. |

A permanently failed row therefore holds the candidate. [Delivery retry](#delivery-retry) handles transient failures. The coordinator does not limit the number of pending transactions.

![Example checkpoint positions](images/checkpoint.svg)

| Failure | Recovery |
| --- | --- |
| Before commit | No business event becomes eligible for delivery. |
| After commit and before Kafka confirmation | Resume from the last safe slot position and retry pending events. |
| After Kafka ACK and before checkpoint feedback | The same event may arrive again. Preserve its original ID. |
| Lost PostgreSQL connection | [Reconnect](#reconnection) with a new session at the confirmed position. |
| Missing WAL or invalid slot | Stop and report the gap. Reconcile retained history before resuming. |

At-least-once delivery requires a valid slot and retained WAL from the agreed start point. Consumers should persist the event ID and the resulting state change atomically where possible. An idempotent Kafka producer alone cannot eliminate replay after process restarts.

## Backpressure

At 50,000 incoming events per second and 30,000 deliveries per second, the backlog grows by 100,000 events in five seconds. The horizontal lines below show incoming and outgoing rates. The rising line shows cumulative pending events.

![Incoming and outgoing rates and backlog over time](images/backlog.svg)

The [transaction limits](#transaction-buffering) apply to a single pending batch. [`relay.EventBuffer`](../internal/relay/buffer.go) bounds queued events across transactions. It is a FIFO queue with separate event and byte limits. No reader or worker uses it yet, and `pipeline.buffer_size` does not configure it.

| Situation | Behavior |
| --- | --- |
| Either limit is reached | `AddEvent` waits. Writers take turns, so a small event cannot overtake a large one. |
| An event exceeds the whole byte limit | `AddEvent` returns `ErrEventTooLarge` at once. Stop the stream. Skipping the event would lose it. |
| `RemoveEvent` returns an event | Its capacity is free. Events in delivery no longer count. |
| Context canceled | The waiting call returns the context error and leaves the queue unchanged. |
| `CloseBuffer` | Writers get `ErrBufferClosed`. Readers drain the remaining events first. |

The byte count covers text fields, payload, header keys and header values. Go adds memory overhead per event, which the event limit bounds.

The following policies are planned. Slow intake while maintaining replication heartbeats and safe feedback. Spool large transactions within a disk budget or stop safely. Monitor delivery failures, queue saturation, lag, retained WAL bytes, slot health and free disk space.

## Health and readiness

The [status server](../internal/observability/server.go) separates process liveness from readiness to stream. It is tested as a component. `cdc run` still validates configuration and exits, so the CLI does not open a probe port yet.

| Probe | Result |
| --- | --- |
| `GET /livez` | 200 while the process serves HTTP, regardless of its dependencies |
| `GET /readyz` | 200 when every connector is ready, otherwise 503 |
| `GET /readyz/{connector}` | The same check for one connector, or 404 for an unknown name |

Each connector registers the components it needs. Only Avro connectors register `registry`, so a registry outage leaves JSON connectors ready. The combined `/readyz` still returns 503 when an Avro connector is blocked. Use the connector path to probe them separately. Probes read memory without contacting PostgreSQL or the registry.

| Code | Meaning |
| --- | --- |
| `starting` | The component has not reported yet, or no connector is registered |
| `source_unavailable` | The PostgreSQL connection is lost and will be retried |
| `source_blocked` | The source needs an operator, for example because the slot is missing |
| `schema_unavailable` | The registry lookup failed temporarily |
| `schema_blocked` | The required schema is missing, denied or invalid |
| `stopping` | Shutdown has begun. Readiness cannot recover |

Responses contain connector names and these codes. Status reports accept no error text, which keeps DSNs and credentials out. The connector runtime will translate adapter errors into codes, mark the process as stopping before it drains, and stop the server last.

## Retention and replay

WAL retention protects replication recovery. Outbox retention preserves the event rows available for explicit replay. A newly created slot does not deliver rows already present before its start point.

- **MVP** — Establish the slot before accepting live writes. Account for existing rows separately. Do not delete rows solely because they are old.
- **v0.7.0** — Define durable delivery evidence and a replay window before enabling cleanup. Protect unconfirmed rows and active replay ranges. Delete eligible rows in bounded batches.
- **Replay** — Read only retained outbox events. Resolve the original writer schema for Avro replay. Preserve their original IDs, timestamps, versions, payloads, headers and keys. Track replay separately from live checkpoints. Coordinate the cutover with live traffic to avoid gaps and document ordering limits.
- **Missing history** — If neither WAL nor retained events cover a gap, report it and reconcile with the application owner. A current business row cannot recreate past domain events.

See the [retention and replay milestone](https://github.com/vietthanh1999/cdconnector/milestone/7) for the planned safeguards and tests.
