# CDConnector documentation

This directory is the source of truth for CDConnector's supported behavior and design. Read the version on the branch you are building. The root README is an introduction. The roadmap describes future work.

| Question | Authoritative reference |
| --- | --- |
| How do I start a task? | [Spec-first workflow](spec-first.md) · [Vietnamese template](spec-template.md) · [Task index by issue](specifications.md) |
| What can I run today? | [Development and CLI](development.md) |
| How do I navigate the code with a local index? | [CodeGraph](development.md#codegraph) |
| How do I compare JSON and Avro delivery? | [Outbox delivery check](development.md#outbox-delivery-check) |
| How do I configure an Avro connector? | [Avro writers](configuration.md#avro-writers) |
| How do I reproduce CI? | [CI steps and pinned tools](development.md#continuous-integration) |
| How do I verify outbox capture in a fresh database? | [Isolated outbox capture](development.md#isolated-outbox-capture) |
| How do I test SQL and replication connections? | [PostgreSQL connection check](development.md#postgresql-connection-check) |
| Which publications are compatible? | [Outbox publication](architecture.md#outbox-publication) |
| How do I provision a slot or resume safely? | [Logical replication slot](architecture.md#logical-replication-slot) |
| How does the reader resume and respond to keepalives? | [Logical replication stream](architecture.md#logical-replication-stream) |
| Which messages does the adapter deliver? | [pgoutput decoding](architecture.md#pgoutput-decoding) |
| Which PostgreSQL columns can I map? | [Compatible column types](configuration.md#outbox-column-types) and [mapping lifecycle](architecture.md#outbox-column-mapping) |
| When are buffered rows released? | [Commit boundaries, limits and replay](architecture.md#transaction-buffering) |
| How do committed rows become events? | [Domain events](architecture.md#domain-events) and [value rules](configuration.md#outbox-event-values) |
| What configuration is valid? | [Configuration](configuration.md) |
| Which package owns a change? | [Project structure](architecture.md#project-structure) |
| How are deliveries associated with source records? | [Sink contract](architecture.md#sink-contract) |
| How do read, candidate and reported LSNs differ? | [Checkpoints and recovery](architecture.md#checkpoints-and-recovery) · [Tests](development.md#checkpoint-tests) |
| When does the slot advance? | [Status feedback](architecture.md#status-feedback) · [Tests](development.md#status-feedback-tests) |
| What happens when the PostgreSQL connection drops? | [Reconnection](architecture.md#reconnection) · [Tests](development.md#reconnection-tests) |
| Which failures are retried, and in what order? | [Delivery retry](architecture.md#delivery-retry) |
| What happens when a later transaction finishes first? | [Acknowledgment coordination](architecture.md#acknowledgment-coordination) |
| When is a transaction fully delivered? | [Transaction delivery](architecture.md#transaction-delivery) |
| What goes into the JSON value and Kafka headers? | [Kafka contract](architecture.md#kafka-contract) · [Value encoding](architecture.md#value-encoding) |
| How does a custom column become a Kafka key? | [Record keys](configuration.md#record-keys) |
| How does the producer select a topic and deliver a record? | [Topic naming](configuration.md#topic-naming) · [Kafka producer](architecture.md#kafka-producer) · [Integration check](development.md#kafka-producer-check) |
| How will events reach Kafka? | [Proposed delivery design](architecture.md#replication-and-routing) |
| What do the domain terms mean? | [Glossary](GLOSSARY.md) |
| What is scheduled? | [Roadmap](../ROADMAP.md) |

## Project identity

The [CDConnector wordmark](brand/cdconnector.png) uses indigo lettering and an orange terminal square. Preserve its aspect ratio and transparent background on both light and dark surfaces.

## Decisions

- [0001 · Limit capture to the transactional outbox](adr/0001-outbox.md)
- [0002 · Capture inserts with logical replication](adr/0002-logical-replication.md)
- [0003 · Deliver at least once](adr/0003-delivery.md)
- [0004 · Start with versioned JSON (superseded)](adr/0004-encoding.md)
- [0005 · Order by aggregate](adr/0005-ordering.md)
- [0006 · Keep infrastructure dependencies at package boundaries](adr/0006-packages.md)
- [0007 · Select JSON or Avro per connector](adr/0007-event-formats.md)
- [0008 · Advance idle slots from keepalives](adr/0008-idle-slot-advance.md)

## Keeping the contract current

Update the relevant guide and its test in the same pull request as the behavior change. A difference between the documented contract and observed behavior is a defect to resolve before release. Mark proposed behavior explicitly. Link to runnable fixtures instead of maintaining a second copy. When a decision changes, record the replacement and mark the previous decision as superseded.

Run `make docs-check` to verify local Markdown links, package coverage, YAML field coverage, the example connector, CLI output, CI steps, pinned Go and Staticcheck versions, and the Kafka JSON example against the event model. These checks cannot determine whether prose matches business intent. Review the affected scenarios and run `make dev-check` for changes to the local stack.
