# Contributing to CDConnector

CDConnector is in early development. Contributions can include a reproducible failure scenario, a correction to the [architecture](docs/architecture.md), or work on an [open issue](https://github.com/vietthanh1999/cdconnector/issues).

## Spec first

Use [one Vietnamese spec per task](docs/spec-first.md), including documentation changes. Complete all nine [template sections](docs/spec-template.md), including a numbered user story, acceptance checkboxes and a way to verify each outcome. Run `make spec-check` and commit only the new spec before implementation. Write commit subjects and bodies in English, including commits that add Vietnamese specs. Keep public guides and issue descriptions in English. Check each acceptance criterion against the final diff and link the spec in your PR.

## Documentation and code

Start with the [documentation index](docs/README.md). Update the affected guide, fixtures and tests in the same change. Keep package responsibilities in the [architecture guide](docs/architecture.md#project-structure) and configuration fields in the [configuration reference](docs/configuration.md). Explain design trade-offs in [decision records](docs/adr). Use the [project skills](.agents/README.md) when helpful.

## Go function names

Use at least two words in each Go function or method name. Start with a verb and include a noun describing the object or result. The package and receiver do not count. Use the same rule for interface methods, tests, helpers and local functions assigned to names. Preserve the Go entry points `main` in package main and package-level `init`.

| Avoid | Prefer | Reason |
| --- | --- | --- |
| `Load` | `LoadConfig` | Identify what is loaded. |
| `SlotPosition` | `ReadSlotPosition` | Name the operation. |
| `validPayload` | `isValidPayload` | Use a verb in a predicate. |
| `ReadFast` | `ReadEvents` | Specify the object of the action. |
| `ProcessData` | `DecodeWALFrame` | Identify the transformation and its input. |
| `ConfirmTransaction` | `SubmitTransaction` | Submission can finish before delivery. |

Read the name at a call site. Check what a successful return guarantees, whether the operation can change state, and which failure the caller must handle. For example, `WaitForDelivery` waits for accepted rows while `SubmitTransaction` only submits them. Follow the [naming guide](.agents/skills/go-function-naming/SKILL.md) for more examples.

Run `make lint` before review. The [naming check](tests/naming/naming_test.go) reads Go declarations in `cmd`, `internal` and `tests`, including files selected by integration build tags. It recognizes CamelCase words and initialisms. The final word of each [glossary](docs/GLOSSARY.md) term also counts as a domain noun. For example, `AdvanceCheckpoint` and `BuildReport` name specific objects. The word `Data` alone is too vague. Add a new domain concept to the glossary when it needs a definition. Extend the remaining vocabulary with a focused test for new verbs and technical nouns. Reviewers should still check that the name describes the behavior.

## Choose a task

Read the issue's dependencies and acceptance criteria. If a prerequisite is still open, check whether you can help with it first. A short comment describing your approach helps other contributors avoid duplicating work.

For a design change, describe the workload, the behavior you expect, and a concrete example. For instance, explain which events a consumer should see if a connector restarts between a Kafka acknowledgment and a PostgreSQL checkpoint.

## Prepare a pull request

1. Fork the repository and clone your fork. Create a branch from the latest `main`, such as `docs/31-recovery-example`.
2. Commit the [Vietnamese task spec](docs/spec-first.md) first. Keep the change focused on one issue. Write public guides in English and use relative paths for local links and images.
3. Preview changed Markdown and diagrams. Run `git diff --check` before staging and `git diff --cached --check` after staging. Run `make check` with Go 1.24 or later. Run [`make capture-check`](docs/development.md#isolated-outbox-capture) for changes to PostgreSQL capture. Use `make race` for concurrent code and `make dev-check` for Compose and SQL changes.
4. Open a pull request against `main`. Link the issue, summarize the behavior change, and describe your checks. Use `Closes #123` only when the change satisfies the entire issue.

Keep credentials, private connection strings, and customer data out of examples, logs, and screenshots. Use synthetic data to demonstrate problems.
