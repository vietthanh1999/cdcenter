# Connector configuration

The CLI accepts one YAML mapping. Unknown fields at any level fail loading. For example, a misspelled `serialization.formta` causes an error. Remove unused fields or correct the spelling before upgrading. Start with the [tested example](../configs/example.yaml) and [run the checker](development.md#validate-a-connector). Paths below are relative to each entry in `connectors`, except for the root fields `connectors` and `metrics.*`. Each required outbox mapping must name a distinct column. Configuring delivery options does not start a producer.

The [JSON encoder](architecture.md#value-encoding) needs no registry or network access. Existing connectors can omit the entire `serialization` block. The CLI validates [Avro settings](#avro-writers) offline. Only the running adapter looks up writer schemas.

| Field | Current rule or purpose |
| --- | --- |
| `connectors` | Nonempty list of connector definitions. |
| `name` | Nonblank and unique after trimming whitespace. Names are case-sensitive and appear in logs. |
| `source.type` | Use `postgres`. |
| `source.dsn` | Nonblank connection string. Supply it via `${POSTGRES_DSN}`. |
| `source.slot` | The CLI requires a nonblank name. The [slot adapter](architecture.md#logical-replication-slot) accepts 1–63 lowercase ASCII letters, digits or underscores. Reserve a distinct slot for each connector. |
| `source.publication` | Nonblank publication name. See [database-side checks](architecture.md#outbox-publication) for the insert-only contract. |
| `source.table` | One schema-qualified outbox table, for example `public.outbox_events`. |
| `outbox.id` | Application event ID column. |
| `outbox.aggregate_type` | Aggregate type column used for topic routing. |
| `outbox.aggregate_id` | Aggregate ID column used as the record key. |
| `outbox.event_type` | Business event name column. |
| `outbox.event_version` | Event version column. |
| `outbox.payload` | JSON payload column. |
| `outbox.timestamp` | Event creation time column. |
| `outbox.headers` | Optional column of Kafka headers. Omit when unused. |
| `pipeline.workers` | Positive worker count. |
| `pipeline.buffer_size` | Positive queue capacity in events. The adapter’s [per-transaction limits](architecture.md#transaction-buffering) are supplied in Go and have no YAML settings yet. |
| `serialization.format` | Use `json` (default) or `avro`. An omitted or empty setting selects JSON. |
| `serialization.schema_registry.url` | Required HTTP(S) base URL for Avro. Use HTTPS in production. |
| `serialization.schema_registry.auto_register` | Omit or set to `false`. Registration is an operator action. |
| `serialization.mappings` | Nonempty list for Avro. Omit for JSON. Fields below apply to each entry. |
| `serialization.mappings.topic` | Exact destination matching the topic template. |
| `serialization.mappings.event_type` | Nonblank application event type. |
| `serialization.mappings.event_version` | Positive integer application version. Each topic, event type and version must be unique together. |
| `serialization.mappings.subject` | Registry subject for the writer. |
| `serialization.mappings.revision` | Positive integer pinned subject version. Never use `latest`. |
| `sink.type` | Use `kafka`. |
| `sink.brokers` | Nonempty list of nonblank broker addresses. |
| `sink.topic_template` | Exactly one `{{aggregate_type}}` token. Prefix and suffix may use ASCII letters, digits, dots, underscores and hyphens. |
| `sink.partition_key` | Use `aggregate_id`. See [record keys](#record-keys). |
| `sink.producer.batch_size` | Required. Maximum batch size per partition before compression, 512–104857600 bytes. The example uses `131072` (128 KiB). Observe the broker and topic limits too. |
| `sink.producer.linger` | Go duration from zero through `1m`, such as `10ms`. Defaults to zero, which adds no delay. Higher values allow fuller batches at the cost of latency. |
| `sink.producer.compression` | Use `none`, `gzip`, `snappy`, `lz4` or `zstd`. Defaults to `none`. |
| `sink.producer.acks` | Use `all` for acknowledgments from all in-sync replicas. See [producer timeouts](architecture.md#kafka-producer). |
| `delivery.guarantee` | Use `at_least_once`. |
| `metrics.enabled` | Boolean. Defaults to false. |
| `metrics.port` | Port 1–65535 when enabled. |

Schema, table and column names use simple identifiers beginning with an ASCII letter or underscore followed by letters, digits or underscores. The CLI resolves `${NAME}` in YAML values before validation. Leave numeric and boolean references unquoted. Unset variables stop loading.

Use integer YAML values for worker counts, buffer and batch sizes, metrics ports, event versions and registry revisions. Floating-point forms such as `1.0`, `1.8` or `2e3` fail loading, including values supplied through environment variables. Use `1` for version one. Check existing files and environment variables before upgrading.

**Migration from the earlier draft.** Replace `source.tables` with a single `source.table`, add the `outbox` mappings, and replace table-based topic and primary-key routing. There is no direct CDC mode. Validation is local. The adapter checks publication scope and slot state on its SQL session. The CLI does not check database permissions or actual column compatibility.

## Outbox column types

The [stream adapter](architecture.md#outbox-column-mapping) checks these built-in PostgreSQL types when it receives relation metadata. The offline CLI checks names only. Match the exact spelling and case of each stored column name.

| Logical fields | Accepted PostgreSQL types |
| --- | --- |
| ID and aggregate ID | `uuid`, `text`, `varchar`, `smallint`, `integer`, `bigint` |
| Aggregate type and event type | `text`, `varchar` |
| Event version | `smallint`, `integer`, `bigint` |
| Payload and optional headers | `json`, `jsonb` |
| Timestamp | `timestamptz` (timestamp with time zone) |

For example, set `outbox.payload` to `body` when the table stores the JSON document in a column named `body`. Unmapped columns are ignored. If you configure `outbox.headers`, the column must exist even when a particular row has null headers. Omit the mapping to ignore headers entirely.

## Outbox event values

The [event reader](architecture.md#domain-events) validates values after commit. The offline CLI checks configuration only.

| Field | Accepted value |
| --- | --- |
| ID, aggregate ID, aggregate type and event type | Nonblank UTF-8 text. Original spelling and whitespace are preserved. |
| Event version | A positive signed 64-bit integer. |
| Timestamp | A finite application timestamp, converted to UTC in years 1–9999. The Go zero time is rejected. |
| Payload | A valid UTF-8 JSON value other than JSON null. SQL NULL and missing payloads are rejected. |
| Headers | Omitted, SQL NULL or a JSON object with distinct nonblank keys and string values. A JSON null value cannot stand in for a string. |

The reader checks Unicode escapes in JSON keys, values and headers. A high surrogate must be immediately paired with a low surrogate. For example, `\uD83D\uDE00` is valid. A lone `\uD800` fails the batch before delivery. The literal replacement character `\uFFFD` remains valid. Correct malformed JSON at its source before retrying.

The reader validates the envelope and JSON syntax. Applications own the meaning and schema of each payload. For example, the reader does not infer required business fields from the name `OrderPaid`.

## Topic naming

The project examples use `<domain>.<aggregate>.events.v<major>`. This is a convention for shared streams. Existing connectors may keep their own valid templates.

The [example connector](../configs/example.yaml) sets `sink.topic_template` to `commerce.{{aggregate_type}}.events.v1`. For an `order` aggregate, the producer selects `commerce.order.events.v1`. Both `OrderPaid` and `OrderShipped` belong on that topic. Both use the order ID as the record key.

- Use lowercase names with dots between segments and hyphens within multiword segments. Choose stable business names independent of database tables, deployments and service instances.
- Keep the topic major version stable across compatible event changes. The application owns `event_version` for each event type. Registry revisions identify schema changes independently.
- For a breaking stream change, including a JSON-to-Avro migration, provision a separate topic such as `commerce.order.events.v2`. Coordinate consumer cutover and retain the previous route for rollback.

The CLI and producer reject missing, repeated or unsupported placeholders, including `{{schema}}` and `{{table}}`. The prefix and suffix together can occupy at most 248 characters.

At publish time the producer substitutes the nonempty aggregate type verbatim. The final name must contain 1–249 ASCII letters, digits, dots, underscores or hyphens and cannot be `.` or `..`. For example, `Order_Item` keeps its case and underscore. An aggregate type such as `order/item` fails before publication. See the [Kafka topic validation rules](https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/common/internals/Topic.java).

## Record keys

Set `sink.partition_key` to the logical field `aggregate_id`, even when the source column has a different name. For example, with `outbox.aggregate_id: order_ref`, a text value of `001001` in `order_ref` produces the six UTF-8 bytes of `001001`. It remains distinct from `1001`.

The producer preserves case, leading zeros, Unicode spelling and surrounding whitespace. A missing, blank or invalid UTF-8 ID rejects the event before encoding or publication. The event ID is never a fallback key. Keep the partitioner and partition count stable to preserve the partition assignment for a given key within a topic.

## Avro writers

Every JSON object reaching the Avro encoder must have unique field names after decoding escapes. A duplicate in a nested object also rejects the record. Enforce uniqueness at the application boundary when using PostgreSQL `jsonb`, which can discard earlier values before capture.

Pre-register [OrderPaid](../examples/avro/order-paid.avsc) with a Confluent-compatible registry. For a fresh subject, define `SCHEMA_REGISTRY_URL` as the API base URL and run the following from the repository root with curl and jq.

```sh
jq -Rs '{schemaType:"AVRO", schema:.}' examples/avro/order-paid.avsc |
  curl -fsS -H 'Content-Type: application/json' --data-binary @- \
    "$SCHEMA_REGISTRY_URL/subjects/commerce.order.events.v2-OrderPaid/versions"
```

In the [example connector](../configs/example.yaml), change `sink.topic_template` to `commerce.{{aggregate_type}}.events.v2` and replace the connector’s serialization block with the following. The example assumes subject revision 1. Confirm the revision separately from the ID returned by registration.

```yaml
serialization:
  format: avro
  schema_registry:
    url: ${SCHEMA_REGISTRY_URL}
    auto_register: false
  mappings:
    - topic: commerce.order.events.v2
      event_type: OrderPaid
      event_version: 1
      subject: commerce.order.events.v2-OrderPaid
      revision: 1
```

Add a mapping for each additional event type or version. The same Avro topic can carry multiple event types. A JSON template in the same configuration cannot match any mapped Avro topic.

The envelope uses strings for IDs, event and aggregate types, and the UTC RFC 3339 timestamp. `event_version` is a long. Payloads support records, arrays, strings, booleans and exact signed Avro int and long values. All record fields must match. Missing or extra fields, out-of-range numbers, fractional values, unions, logical types and other unsupported types fail delivery. Use a string for exact decimal values when the application contract permits it. The producer never falls back to JSON. See [wire framing and lookup errors](architecture.md#value-encoding).
