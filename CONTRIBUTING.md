# Contributing to CDCenter

CDCenter is in the design phase. Contributions can include a reproducible failure scenario, a correction to the [architecture](docs/architecture.md), or work on an [open issue](https://github.com/vietthanh1999/cdcenter/issues).

## Choose a task

Read the issue's dependencies and acceptance criteria. If a prerequisite is still open, check whether you can help with it first. A short comment describing your approach helps other contributors avoid duplicating work.

For a design change, describe the workload, the behavior you expect, and a concrete example. For instance, explain which events a consumer should see if a connector restarts between a Kafka acknowledgment and a PostgreSQL checkpoint.

## Prepare a pull request

1. Fork the repository and clone your fork. Create a branch from the latest `main`, such as `docs/31-recovery-example`.
2. Keep the change focused on one issue. Write public documentation in English and use relative paths for local links and images.
3. Preview changed Markdown and diagrams. Run `git diff --check` before staging and `git diff --cached --check` after staging. The Go module and automated test suite are planned in the [first milestone](https://github.com/vietthanh1999/cdcenter/milestone/1).
4. Open a pull request against `main`. Link the issue, summarize the behavior change, and describe your checks. Use `Closes #123` only when the change satisfies the entire issue.

Keep credentials, private connection strings, and customer data out of examples, logs, and screenshots. Use synthetic data to demonstrate problems.
