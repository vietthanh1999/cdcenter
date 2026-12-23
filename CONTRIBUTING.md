# Contributing to CDCenter

CDCenter is in early development. Contributions can include a reproducible failure scenario, a correction to the [architecture](docs/architecture.md), or work on an [open issue](https://github.com/vietthanh1999/cdcenter/issues).

## Documentation and code

Start with the [documentation index](docs/README.md). Update the affected guide, fixtures and tests in the same change. Keep package responsibilities in the [architecture guide](docs/architecture.md#project-structure) and configuration fields in the [configuration reference](docs/configuration.md). Explain design trade-offs in [decision records](docs/adr). Use the [project skills](.agents/README.md) when helpful.

## Choose a task

Read the issue's dependencies and acceptance criteria. If a prerequisite is still open, check whether you can help with it first. A short comment describing your approach helps other contributors avoid duplicating work.

For a design change, describe the workload, the behavior you expect, and a concrete example. For instance, explain which events a consumer should see if a connector restarts between a Kafka acknowledgment and a PostgreSQL checkpoint.

## Prepare a pull request

1. Fork the repository and clone your fork. Create a branch from the latest `main`, such as `docs/31-recovery-example`.
2. Keep the change focused on one issue. Write public documentation in English and use relative paths for local links and images.
3. Preview changed Markdown and diagrams. Run `git diff --check` before staging and `git diff --cached --check` after staging. Run `make check` with Go 1.24 or later. Run [`make capture-check`](docs/development.md#isolated-outbox-capture) for changes to PostgreSQL capture. Use `make race` for concurrent code and `make dev-check` for Compose and SQL changes.
4. Open a pull request against `main`. Link the issue, summarize the behavior change, and describe your checks. Use `Closes #123` only when the change satisfies the entire issue.

Keep credentials, private connection strings, and customer data out of examples, logs, and screenshots. Use synthetic data to demonstrate problems.
