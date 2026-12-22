# 0004 · Start with versioned JSON

The planned event format keeps deployment independent of a schema registry. Applications own event versions and compatibility tests. JSON makes records easy to inspect but cannot enforce compatibility by itself. Revisit Avro if consumers require centralized compatibility enforcement.
