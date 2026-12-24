# Spec-first workflow

Every new task starts with a Vietnamese spec, including fixes, refactors, CI and documentation work. Use one branch and one PR per task. A spec records the intent of a change. The [guides](README.md) describe supported behavior on the current branch.

## Define a verifiable outcome

Read the issue, [glossary](GLOSSARY.md), relevant guides and [decisions](adr). Copy the [Vietnamese template](spec-template.md) to `docs/specs/<task>.md`. Use a lowercase hyphenated slug. For issue-backed tasks, pad the issue number to four digits so filenames sort numerically, for example `0001-go-module.md`, `0010-logical-slot.md` and `0024-lsn-checkpoint-manager.md`. Keep the original issue number in the title and GitHub links. For tasks without an issue, use the slug alone. See [a completed example](specs/project-guardrails.md).

Keep the nine numbered level-two headings in order and replace every `[Cần điền]` prompt. Write Vietnamese prose under each heading. Preserve literal identifiers and commands. Small changes can use one sentence per section. Explain why a risk or dependency is absent when relevant.

| Sections | What reviewers should learn |
| --- | --- |
| 1–3 | Who encounters the problem, what outcome changes and why it matters. Start the numbered user stories with `1. `. |
| 4–6 | What happens on success and failure, which design choices support that behavior, and what stays outside scope. |
| 7–9 | What counts as success, how each criterion will be tested and which compatibility risks remain. Start each criterion with `- [ ] ` and mark verified outcomes with `- [x] `. |

Prefer observable contracts over implementation details. For example, a misspelled serialization option should produce an offline validation error without exposing a DSN. Verify the error and redaction through the configuration checker. Avoid coupling the test to a particular YAML decoder.

## Use the skills

The local [spec-first skill](../.agents/skills/spec-first/SKILL.md) coordinates the work. Three optional Matt Pocock skills are available for explicit use.

| Skill | Application in CDConnector |
| --- | --- |
| [to-spec](../.agents/skills/to-spec/SKILL.md) | Synthesize decisions and identify the highest practical interface for testing. Use the local Vietnamese template. |
| [to-tickets](../.agents/skills/to-tickets/SKILL.md) | Split a larger plan into independently verifiable outcomes. Identify blockers. Each task gets its own spec before implementation. |
| [implement](../.agents/skills/implement/SKILL.md) | Work from the agreed spec, test behavior in small steps and review the complete diff. |

Keep the spec in Git. Publish issues, labels, dependency links or PRs only when authorized. Write public guides and GitHub summaries in English.

## Commit and verify

1. Run `make spec-check`. Stage only the new spec and inspect `git diff --cached --name-only`. Commit it alone before writing tests, code or guides. Write all commit messages in English, including the spec commit. Keep that commit separate through review.
2. Reproduce the failure or add a failing test. Implement the change and update affected guides, examples and diagrams. Revise the same spec before implementing changes in scope.
3. Run `make check` and relevant integration checks. Record evidence for each criterion and link the spec in the PR. Review meaning, coverage and Vietnamese clarity manually.

The [lint job](development.md#project-lint) checks headings, remaining placeholder labels and unchanged template prompts even after the labels are removed. It also checks Vietnamese characters per section, a numbered story and an acceptance checkbox. It checks the initial spec and the version at the PR head. For a local history check, run `SPEC_BASE=origin/main make spec-check` with an up-to-date target ref. Use the parent branch for a stacked PR. Link the new specification in the [task index](specifications.md). Historical entries are explicitly marked as retrospective and identify the revision used for verification.
