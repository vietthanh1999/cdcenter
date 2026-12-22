# CDCenter roadmap

Through v1.0.0, CDCenter targets a single use case — relaying committed PostgreSQL outbox inserts to Kafka. Generic table replication and business-table snapshots are outside this scope.

The [GitHub milestones](https://github.com/vietthanh1999/cdcenter/milestones) track current progress. Version numbers below describe planned scope. Each milestone links to its issues, including dependencies and acceptance criteria.

| Milestone | Focus | Completion goal |
| --- | --- | --- |
| [v0.1.0](https://github.com/vietthanh1999/cdcenter/milestone/1) | Project foundation | Validate outbox mappings and run a local PostgreSQL and Kafka fixture. |
| [v0.2.0](https://github.com/vietthanh1999/cdcenter/milestone/2) | PostgreSQL logical replication | Read committed inserts from one configured outbox per connector. Ignore rollback and cleanup. |
| [v0.3.0](https://github.com/vietthanh1999/cdcenter/milestone/3) | Outbox mapping and Kafka | Deliver versioned JSON, route by aggregate type, key by aggregate ID, and preserve headers. |
| [v0.4.0](https://github.com/vietthanh1999/cdcenter/milestone/4) | Recovery and MVP | Demonstrate at-least-once delivery across restarts with a valid slot and retained WAL. |
| [v0.5.0](https://github.com/vietthanh1999/cdcenter/milestone/5) | Performance | Preserve per-aggregate ordering and bound memory usage under load. |
| [v0.6.0](https://github.com/vietthanh1999/cdcenter/milestone/6) | Observability | Expose health, delivery metrics, replication lag, and WAL retention risk. |
| [v0.7.0](https://github.com/vietthanh1999/cdcenter/milestone/7) | Outbox retention and replay | Protect pending events, replay retained history with original IDs, and clean up eligible rows. |
| [v1.0.0](https://github.com/vietthanh1999/cdcenter/milestone/8) | Production readiness | Verify outbox schema changes, secure connections, deployment, upgrades, and recovery. |

## MVP acceptance test

The [recovery test suite](https://github.com/vietthanh1999/cdcenter/issues/31) should interrupt delivery before publication, during publication, and after Kafka acknowledgment but before checkpoint feedback. Every committed outbox insert since the replication start point must reach Kafka after recovery. Replays must carry the original application IDs. Rollbacks, business-table updates and retention deletes must produce no events.

[Read the architecture](docs/architecture.md) · [Contribute](CONTRIBUTING.md)
