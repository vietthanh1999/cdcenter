# CDCenter roadmap

Through v1.0.0, CDCenter targets a single use case — relaying committed PostgreSQL outbox inserts to Kafka. Generic table replication and business-table snapshots are outside this scope.

The [GitHub milestones](https://github.com/vietthanh1999/cdcenter/milestones) track current progress. Version numbers below describe planned scope. Each milestone links to its issues, including dependencies and acceptance criteria.

| Milestone | Focus | Completion goal |
| --- | --- | --- |
| [v0.1.0](https://github.com/vietthanh1999/cdcenter/milestone/1) | Project foundation | Validate outbox mappings and run a local PostgreSQL and Kafka fixture. |
| [v0.2.0](https://github.com/vietthanh1999/cdcenter/milestone/2) | PostgreSQL logical replication | [Verify committed inserts](docs/development.md#isolated-outbox-capture) from one configured outbox per connector. Ignore rollback and cleanup. |
| [v0.3.0](https://github.com/vietthanh1999/cdcenter/milestone/3) | Outbox mapping and Kafka | Deliver JSON by default or Avro with an external Schema Registry. Preserve aggregate routing, keys and headers. |
| [v0.4.0](https://github.com/vietthanh1999/cdcenter/milestone/4) | Recovery and MVP | Recover both formats across restarts, broker failures and registry outages with a valid slot and retained WAL. |
| [v0.5.0](https://github.com/vietthanh1999/cdcenter/milestone/5) | Performance | Benchmark both encoders, bound memory and schema caches, and preserve per-aggregate order. |
| [v0.6.0](https://github.com/vietthanh1999/cdcenter/milestone/6) | Observability | Expose health, encoding errors, registry availability, delivery metrics, replication lag and WAL retention risk. |
| [v0.7.0](https://github.com/vietthanh1999/cdcenter/milestone/7) | Outbox retention and replay | Protect pending events, replay both formats with original IDs and historical Avro schemas, and clean up eligible rows. |
| [v1.0.0](https://github.com/vietthanh1999/cdcenter/milestone/8) | Production readiness | Verify JSON and Avro evolution, secure registry access, deployment, topic migration, rollback and recovery. |

## Event encoding

The [Kafka contract](docs/architecture.md#kafka-contract) applies to live delivery and replay. The following work belongs to v0.3.0.

1. [Define the encoder and JSON default](https://github.com/vietthanh1999/cdcenter/issues/21). Keep existing connector files valid without registry settings.
2. [Resolve and cache writer schemas](https://github.com/vietthanh1999/cdcenter/issues/66) from an external Schema Registry.
3. [Encode typed Avro events](https://github.com/vietthanh1999/cdcenter/issues/67) using pre-registered schemas.
4. [Verify both formats end to end](https://github.com/vietthanh1999/cdcenter/issues/23) with independent consumers on separate topics.

The [v1.0.0 release checklist](https://github.com/vietthanh1999/cdcenter/issues/55) will require registry-free JSON delivery, Avro compatibility checks, historical replay and a rehearsed topic migration with rollback.

## MVP acceptance test

Run both formats. Interrupt an uncached schema lookup for Avro and verify that the checkpoint stays behind the blocked transaction. JSON must continue independently.

The [recovery test suite](https://github.com/vietthanh1999/cdcenter/issues/31) should interrupt delivery before publication, during publication, and after Kafka acknowledgment but before checkpoint feedback. Every committed outbox insert since the replication start point must reach Kafka after recovery. Replays must carry the original application IDs. Rollbacks, business-table updates and retention deletes must produce no events.

[Read the architecture](docs/architecture.md) · [Contribute](CONTRIBUTING.md)
