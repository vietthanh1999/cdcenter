# CDCenter roadmap

The [GitHub milestones](https://github.com/vietthanh1999/cdcenter/milestones) track current progress. Version numbers below describe planned scope. Each milestone links to its issues, including dependencies and acceptance criteria.

| Milestone | Focus | Completion goal |
| --- | --- | --- |
| [v0.1.0](https://github.com/vietthanh1999/cdcenter/milestone/1) | Project foundation | Load validated YAML through the CLI and run PostgreSQL and Kafka locally. |
| [v0.2.0](https://github.com/vietthanh1999/cdcenter/milestone/2) | PostgreSQL source | Print committed changes as structured events and exclude rolled-back changes. |
| [v0.3.0](https://github.com/vietthanh1999/cdcenter/milestone/3) | Kafka integration | Verify topic routing, record keys, and broker acknowledgments end to end. |
| [v0.4.0](https://github.com/vietthanh1999/cdcenter/milestone/4) | Recovery and MVP | Demonstrate at-least-once delivery across restarts with a valid slot and retained WAL. |
| [v0.5.0](https://github.com/vietthanh1999/cdcenter/milestone/5) | Performance | Preserve per-key ordering and bound memory usage under load. |
| [v0.6.0](https://github.com/vietthanh1999/cdcenter/milestone/6) | Observability | Expose health, delivery metrics, replication lag, and WAL retention risk. |
| [v0.7.0](https://github.com/vietthanh1999/cdcenter/milestone/7) | Initial snapshot | Copy existing rows and capture concurrent changes without gaps. |
| [v1.0.0](https://github.com/vietthanh1999/cdcenter/milestone/8) | Production readiness | Verify schema changes, secure connections, deployment, upgrades, and recovery. |

## MVP acceptance test

The [recovery test suite](https://github.com/vietthanh1999/cdcenter/issues/31) should interrupt delivery before publication, during publication, and after Kafka acknowledgment but before checkpoint feedback. Every committed change must reach Kafka after recovery. Replays must carry the same event IDs.

[Read the architecture](docs/architecture.md) · [Contribute](CONTRIBUTING.md)
