---
name: go-function-naming
description: Apply CDConnector's verb and noun convention when writing, renaming or reviewing Go functions, methods, interface methods and named closures, including tests.
---

# Name Go functions and methods

Read the [project naming rule](../../../CONTRIBUTING.md#go-function-names) and the [lint vocabulary](../../../tests/naming/naming_test.go).

1. Identify the action and the domain object from the behavior. Use a leading verb followed by a noun in the same identifier. Include both even when the package or receiver already names the object.
2. Prefer a specific operation. Use `ReadSlotPosition` for a read, `EnsureSlot` for provisioning and `ValidateEvent` for a check. Preserve Go initialisms such as `ID`, `DSN` and `LSN`.
3. Preserve Go entry points. For a new domain term, extend the appropriate vocabulary with a focused test. Avoid meaningless words added merely to pass lint.
4. Update declarations, callers, test helpers, comments, documentation and command examples together. Check integration-tagged callers too.
5. Run `make lint` and `make check`. For PostgreSQL API changes, run `make postgres-check` and `make capture-check`.
