---
name: spec-first
description: Start every CDConnector change, including docs, CI, fixes and refactors, with a Vietnamese task spec. Apply again when the scope changes or when reviewing a PR.
---

Read the issue, the [workflow](../../../docs/spec-first.md) and the affected contract. Identify observable success, failure cases and exclusions. Resolve material ambiguity before implementation.

Copy the [template](../../../docs/spec-template.md) into docs/specs with a fresh task slug. Write all sections in Vietnamese. Give each criterion a concrete input and expected result. Map each to a test or manual verification. Check the staged paths, run `make spec-check` and commit only the new spec first.

For an existing task, continue from its spec. Record scope changes before implementing them. Verify each criterion, update the English guides, run `make check` and check history with `SPEC_BASE=<target-ref> make spec-check`. Link the spec and actual results in the PR. Never mark unverified criteria complete.
