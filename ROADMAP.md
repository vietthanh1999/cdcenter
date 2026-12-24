# CDConnector roadmap

Through v1.0.0, CDConnector targets a single use case — relaying committed PostgreSQL outbox inserts to Kafka. Generic table replication and business-table snapshots are outside this scope.

The [GitHub milestones](https://github.com/vietthanh1999/cdconnector/milestones) track current progress. Version numbers below describe planned scope. Each milestone links to its issues, including dependencies and acceptance criteria.

| Milestone | Focus | Completion goal |
| --- | --- | --- |
| [v0.1.0](https://github.com/vietthanh1999/cdconnector/milestone/1) | Project foundation | Validate outbox mappings and run a local PostgreSQL and Kafka fixture. |
| [v0.2.0](https://github.com/vietthanh1999/cdconnector/milestone/2) | PostgreSQL logical replication | [Verify committed inserts](docs/development.md#isolated-outbox-capture) from one configured outbox per connector. Ignore rollback and cleanup. |
| [v0.3.0](https://github.com/vietthanh1999/cdconnector/milestone/3) | Outbox mapping and Kafka | Deliver JSON by default or Avro with an external Schema Registry. Preserve aggregate routing, keys and headers. |
| [v0.4.0](https://github.com/vietthanh1999/cdconnector/milestone/4) | Recovery and MVP | Recover both formats across restarts, broker failures and registry outages with a valid slot and retained WAL. |
| [v0.5.0](https://github.com/vietthanh1999/cdconnector/milestone/5) | Performance | Benchmark both encoders, bound memory and schema caches, and preserve per-aggregate order. |
| [v0.6.0](https://github.com/vietthanh1999/cdconnector/milestone/6) | Observability | Expose health, encoding errors, registry availability, delivery metrics, replication lag and WAL retention risk. |
| [v0.7.0](https://github.com/vietthanh1999/cdconnector/milestone/7) | Outbox retention and replay | Protect pending events, replay both formats with original IDs and historical Avro schemas, and clean up eligible rows. |
| [v1.0.0](https://github.com/vietthanh1999/cdconnector/milestone/8) | Production readiness | Verify JSON and Avro evolution, secure registry access, deployment, topic migration, rollback and recovery. |

## Event encoding

The [Kafka contract](docs/architecture.md#kafka-contract) applies to live delivery and replay. The following v0.3.0 capabilities are implemented in the adapters and integration suite.

1. [JSON encoding and Kafka headers](https://github.com/vietthanh1999/cdconnector/issues/21) are implemented. Existing connector files use JSON without registry settings.
2. [Writer schema resolution and caching](https://github.com/vietthanh1999/cdconnector/issues/66) from an external Schema Registry.
3. [Typed Avro encoding](https://github.com/vietthanh1999/cdconnector/issues/67) using pre-registered schemas.
4. [End-to-end tests for both formats](https://github.com/vietthanh1999/cdconnector/issues/23) with independent consumers on separate topics.

The [v1.0.0 release checklist](https://github.com/vietthanh1999/cdconnector/issues/55) will require registry-free JSON delivery, Avro compatibility checks, historical replay and a rehearsed topic migration with rollback.

## Checkpoint delivery

The [checkpoint manager](docs/architecture.md#checkpoints-and-recovery) tracks per-session positions in memory. The [ACK coordinator](docs/architecture.md#acknowledgment-coordination) advances the candidate through the fully acknowledged transaction prefix. The stream reader [reports that position to PostgreSQL](docs/architecture.md#status-feedback). The relay [retries transient delivery failures](docs/architecture.md#delivery-retry) in order. The PostgreSQL adapter [reconnects automatically](docs/architecture.md#reconnection) from the confirmed position. The next step is [advancing idle slots](https://github.com/vietthanh1999/cdconnector/issues/95).

## MVP acceptance test

Run both formats. Interrupt an uncached schema lookup for Avro and verify that the checkpoint stays behind the blocked transaction. JSON must continue independently.

The [recovery test suite](https://github.com/vietthanh1999/cdconnector/issues/31) should interrupt delivery before publication, during publication, and after Kafka acknowledgment but before checkpoint feedback. Every committed outbox insert since the replication start point must reach Kafka after recovery. Replays must carry the original application IDs. Rollbacks, business-table updates and retention deletes must produce no events.

[Read the architecture](docs/architecture.md) · [Contribute](CONTRIBUTING.md)
