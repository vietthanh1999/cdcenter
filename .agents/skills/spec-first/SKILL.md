---
name: spec-first
description: Coordinate every CDConnector task from Vietnamese specification through acceptance review. Use before changing code, CI, tests or guides, when revising scope, and when reviewing a task PR.
---

Read the [workflow](../../../docs/spec-first.md), affected [guides](../../../docs/README.md), glossary, ADRs and issue. For work already in progress, locate its spec and continue there. Resolve open questions that materially change the contract before implementation.

## Draft the contract

Prefix issue-backed filenames with the four-digit issue number and a hyphen, such as `0025-transaction-ack.md`. Use the slug alone for unnumbered work. Use the [Vietnamese template](../../../docs/spec-template.md) for every task. Apply the synthesis approach in [to-spec](../to-spec/SKILL.md) to agreed requirements. Identify the actor, desired outcome, observable behavior and failure modes. Explain design choices through stable interfaces. Prefer an existing test boundary that shows the outcome. Map each acceptance checkbox to a test or manual observation. Replace each template question with an answer specific to the task. Removing the prompt marker alone fails lint. For small tasks, one concrete sentence per section can suffice.

## Choose the unit of work

Keep a single verifiable outcome on one branch. For a larger proposal, use [to-tickets](../to-tickets/SKILL.md) as a guide to draft independently testable slices and list blockers. Each separately implemented ticket gets its own Vietnamese spec. Use existing issues where available.

The three upstream commands are user-invoked. Apply their guidance locally. Publishing issues, assigning labels, adding blocking links or opening PRs requires authorization. Keep the Vietnamese spec in Git and use English for public GitHub summaries.

## Implement and verify

Run `make spec-check`, inspect staged paths and commit only the new spec first. Revise it before implementing scope changes. Follow the [implement](../implement/SKILL.md) approach with [TDD](../tdd/SKILL.md) at the chosen boundary. Run focused checks after each change. Update current guides and examples and link the spec in the [task index](../../../docs/specifications.md).

Run `make check`, relevant integration checks and `SPEC_BASE=<target-ref> make spec-check`. Review the complete diff against both the spec and [coding standards](../../../CONTRIBUTING.md). Record evidence for each criterion. Mark only verified items complete. Write all commit messages in English, including the initial spec commit. Preserve the first commit through review.
