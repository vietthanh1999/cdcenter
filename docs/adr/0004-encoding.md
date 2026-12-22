# 0004 · Start with versioned JSON

**Superseded by [ADR 0007](0007-event-formats.md).** The following records the original decision.

The planned event format keeps deployment independent of a schema registry. Applications own event versions and compatibility tests. JSON makes records easy to inspect but cannot enforce compatibility by itself. Revisit Avro if consumers require centralized compatibility enforcement.
