---
name: go-function-naming
description: Choose and review Go function and method names in CDConnector when writing, refactoring or reviewing Go code. Apply the verb and noun rule and check that each name describes the actual behavior at the call site.
---

# Name Go operations by their observable behavior

Use the [contribution guide](../../../CONTRIBUTING.md#go-function-names) and [project glossary](../../../docs/GLOSSARY.md). Read the implementation and a representative caller before proposing a rename.

## Check the contract

- Start with a verb and include a specific noun in the identifier. Use at least two words even when the receiver identifies the object. Apply the rule to interface methods, helpers, tests and named closures. Preserve Go entry points.
- Name the action the caller can rely on. Distinguish parsing from validation, reading from modifying, and accepting work from completing it. For asynchronous APIs, state what a successful return guarantees and where later failures surface.
- Choose the domain object that changes the meaning. Prefer a transaction, slot, topic or delivery result over generic data. Keep established terms consistent across packages and preserve initialisms such as ID, JSON, SQL, WAL and LSN.
- Read the call aloud with the package, receiver and arguments. Remove repeated context, implementation details and filler. Keep a short name when the contract is already clear. If the name needs unrelated verbs, check whether the function combines responsibilities.
- Use predicates for boolean answers and validation verbs for errors. Name a test after the behavior or failure it protects. Describe the condition in a subtest when a table covers multiple cases.

## Review examples

| Too vague or misleading | Prefer when this is the behavior |
| --- | --- |
| `ProcessData` | `DecodeWALFrame` parses one frame into its fields. |
| `GetSlot` | `ReadSlotPosition` reads progress. `EnsureSlot` can create a missing slot. |
| `ConfirmTransaction` | `SubmitTransaction` returns after submission. `WaitForDelivery` waits for the accepted rows. |
| `CheckEvent` | `ValidateEvent` returns a reason for rejection. `IsDuplicateEvent` answers a yes-or-no question. |
| `TestTransactionResults` | `TestPartialSubmissionFailsTransaction` identifies the protected outcome. |

## Verify changes

Check callers and interface implementations with CodeGraph. Update affected tests, integration-tagged code, documentation and examples together. Preserve public compatibility unless the change explicitly calls for a breaking rename.

Run `make lint` and `make check` plus affected integration checks. The [naming test](../../../tests/naming/naming_test.go) checks word structure and vocabulary. A passing name still needs semantic review. Use the final noun of a glossary term when it fits. Prefer `AdvanceCheckpoint` to `ProcessData`. Add missing verbs or technical nouns with a focused example when justified. Never append a filler word to satisfy lint.
