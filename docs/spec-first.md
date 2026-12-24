# Spec-first workflow

Each new task has one branch, one PR and one Vietnamese specification, including fixes, refactors, CI and documentation work. Read the issue, affected guides and ADRs before writing it. Use the issue number in the slug when available.

1. Copy [the template](spec-template.md) to `docs/specs/<task>.md`, for example `docs/specs/24-checkpoint-recovery.md`. Replace every `[Cần điền]` prompt with specific Vietnamese prose. Keep identifiers, commands and API names literal. Use synthetic examples.
2. Run `make spec-check`. Stage only that new file and commit it separately before writing tests, code or guides. Preserve this commit until review. For a scope change, revise the same spec before implementing the revision.
3. Reproduce the failure or write a failing acceptance test. Implement the smallest change that satisfies the spec. Update affected English guides, examples and diagrams. The [documentation index](README.md) describes supported behavior. Specs record the intent of a task at the time it was written.
4. Run `make check` and relevant integration checks. Mark verified criteria and link the spec and evidence in the PR. Review the Vietnamese text for clarity, scope and completeness.

Before opening a PR, run `SPEC_BASE=origin/main make spec-check` with an up-to-date target ref. Use the parent branch for a stacked PR. The [lint job](development.md#project-lint) checks the first commit on the PR's first-parent history against its base, then checks the spec at the head. It checks required headings and Vietnamese characters in each section. Reviewers verify meaning and task coverage. Existing completed tasks require no retroactive spec.
