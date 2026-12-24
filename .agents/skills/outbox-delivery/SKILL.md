---
name: outbox-delivery
description: Use when changing PostgreSQL outbox capture, transaction handling, routing, JSON or Avro encoding, schema lookup or Kafka delivery.
---

Read [the architecture](../../../docs/architecture.md) and relevant [decisions](../../../docs/adr). Trace one committed event and one failed transaction. Capture inserts from the configured outbox only. Release buffered events on commit. Preserve source order and distinguish submission from asynchronous completion. Never infer checkpoint safety from enqueue success.

Verify the documented topic, original aggregate ID bytes, headers and UTC timestamp. Keep WAL coordinates and credentials outside the envelope. Check JSON defaults and pinned Avro writers independently. Test ambiguous input, failed schema lookup and partial delivery when relevant.

Run the affected package tests and [integration checks](../../../docs/development.md#continuous-integration). For changes across adapters, run `make e2e-check` and compare both formats. Update the guide and examples for every observable change.
