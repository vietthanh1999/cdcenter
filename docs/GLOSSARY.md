# Glossary

**Outbox event** — A business event stored in the same transaction as the change that caused it. Its identity survives retries.

**Aggregate** — The business entity whose events must stay in sequence. Order 1001 is an aggregate. Its payment and shipment are different events.

**Connector** — One configured path from a PostgreSQL outbox to Kafka.

**Publication** — A PostgreSQL definition that selects the tables and operations available to logical replication. CDCenter expects inserts from one outbox table.

**Checkpoint** — The latest consecutive transaction boundary the relay can safely acknowledge to PostgreSQL.

**Replay** — Redelivery of a previously recorded event with its original identity.

**Retention window** — The period for which historical events remain available for replay.
