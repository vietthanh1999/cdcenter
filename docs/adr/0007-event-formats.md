# 0007 · Select JSON or Avro per connector

**Accepted for v1.0.0.** Supersedes [ADR 0004](0004-encoding.md). Implementation starts in [v0.3.0](../../ROADMAP.md#event-encoding).

JSON keeps the simplest deployment independent of a registry. Teams sharing typed events across services also need a way to check schema compatibility before deployment.

Use one encoder per connector and one value format per topic. JSON is the default. Avro uses pre-registered schemas in an external Confluent-compatible Schema Registry. CDConnector owns the client and a bounded cache. Operators own registry availability, access policies, compatibility checks and schema retention.

Both encoders consume the same application event. The Kafka adapter owns routing, keys, headers and delivery reports. Changing formats requires a separate topic and a coordinated consumer migration. An encoding failure blocks progress for the affected transaction. Falling back to another format would violate the consumer contract.

See the [Kafka contract](../architecture.md#kafka-contract) for schema selection and recovery.
