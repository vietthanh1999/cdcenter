# Glossary

**Outbox event** — A business event stored in the same transaction as the change that caused it. Its identity survives retries.

**Domain event** — A validated application event built from a committed outbox row. The event carries the application ID, aggregate, type, version, occurrence time, payload and optional headers. Replication coordinates stay on the internal batch.

**Aggregate** — The business entity whose events must stay in sequence. Order 1001 is an aggregate. Its payment and shipment are different events.

**Connector** — One configured path from a PostgreSQL outbox to Kafka.

**Publication** — A PostgreSQL definition that selects the tables and operations available to logical replication. CDConnector expects inserts from one outbox table.

**Logical replication slot** — A named PostgreSQL resource that tracks a consumer’s progress and retains required WAL within server limits. Slot names are unique across a cluster.

**Relation** — A PostgreSQL table identified in the replication stream by an ID. Its metadata describes the schema, table name and ordered columns used to interpret a row.

**Keepalive** — A message from PostgreSQL that can request a status reply even when no outbox events are available. The reply reports confirmed progress.

**Transaction batch** — All mapped outbox rows from one committed PostgreSQL transaction, in source order. The batch carries the transaction ID, commit time and end LSN.

**Sink** — An adapter that accepts committed events for delivery and reports an outcome for each accepted event.

**Delivery result** — The final success or failure of one accepted event. Its connector, transaction ID, end LSN and row index identify the source record independently of the application event ID.

**Transaction delivery** — The outcome of one attempt to publish a committed batch. Success requires acceptance and successful delivery of every event in that attempt. An acknowledgment alone does not advance the PostgreSQL checkpoint.

**Checkpoint** — The latest consecutive transaction boundary the relay can safely acknowledge to PostgreSQL.

**ACK coordinator** — The per-session component that advances the checkpoint through the consecutive prefix of fully delivered transactions.

**Candidate LSN** — The position eligible for feedback. It is the end of an acknowledged transaction, or a keepalive position received with nothing left to acknowledge. Reading more WAL alone leaves this position unchanged.

**Progress report** — The session-bound snapshot of a candidate LSN selected for a feedback write. It retains that position even if the candidate advances during the write.

**Reported LSN** — The position recorded after a successful feedback write, initially seeded from the slot. On reconnect the slot's confirmed position determines where to resume.

**Status feedback** — A message that reports the candidate LSN to PostgreSQL, sent periodically or in reply to a keepalive.

**Retry policy** — The limits on the wait between attempts to deliver a transaction after a transient failure.

**Exponential backoff** — A wait between attempts that grows after each failure up to a limit.

**Replay** — Redelivery of a previously recorded event with its original identity.

**Retention window** — The period for which historical events remain available for replay.

**Event version** — The application’s version of a business event contract. It remains stable across encodings.

**Writer schema** — The Avro schema used to encode a particular record.

**Schema Registry** — An external service that stores schemas under named subjects. A subject revision selects a schema within that subject. The schema ID in an Avro record lets a consumer retrieve the writer schema.
