# Project skills

## CDConnector conventions

- [spec-first](skills/spec-first/SKILL.md) coordinates the [nine-section Vietnamese spec workflow](../docs/spec-first.md), task breakdown, implementation and acceptance review.
- [cdconnector-architecture](skills/cdconnector-architecture/SKILL.md) guides dependency changes and offline validation.
- [outbox-delivery](skills/outbox-delivery/SKILL.md) covers transaction boundaries, encoding and acknowledgments.
- [go-function-naming](skills/go-function-naming/SKILL.md) guides Go naming and renames. The [contribution guide](../CONTRIBUTING.md#go-function-names) defines the rule enforced in CI.

## Upstream skills

These optional skills are vendored from [Matt Pocock’s skills](https://github.com/mattpocock/skills/tree/6634aff3416b6cd9cc6ac825ab68349096ff35eb) at `6634aff3416b6cd9cc6ac825ab68349096ff35eb`. They retain the upstream [MIT license](LICENSE.mattpocock). They are separate from the Go build.

| Skill | Use |
| --- | --- |
| [to-spec](skills/to-spec/SKILL.md) | Turn agreed requirements into a spec and select test boundaries. |
| [to-tickets](skills/to-tickets/SKILL.md) | Split a plan into verifiable tasks with explicit dependencies. |
| [implement](skills/implement/SKILL.md) | Implement a spec or ticket using TDD and review. |
| [codebase-design](skills/codebase-design/SKILL.md) | Simplify module interfaces and choose where behavior belongs. |
| [improve-codebase-architecture](skills/improve-codebase-architecture/SKILL.md) | Evaluate existing modules and propose targeted changes. |
| [domain-modeling](skills/domain-modeling/SKILL.md) | Refine vocabulary and architecture decisions. |
| [grill-with-docs](skills/grill-with-docs/SKILL.md) | Explore a design with the maintainer and record decisions. |
| [grilling](skills/grilling/SKILL.md) | Support the design interview used by the previous skills. |
| [tdd](skills/tdd/SKILL.md) | Implement tested behavior in small increments. |
| [diagnosing-bugs](skills/diagnosing-bugs/SKILL.md) | Reproduce and isolate failures. |
| [code-review](skills/code-review/SKILL.md) | Compare changes to the issue and repository standards. |
| [perfect-docs](skills/perfect-docs/SKILL.md) | Audit documentation structure and examples. Upstream marks this skill as experimental. |

The three commands `to-spec`, `to-tickets` and `implement` require explicit invocation. Follow the [local workflow](../docs/spec-first.md) for language, storage, commit order and GitHub actions.

Use [CDConnector documentation](../docs/README.md) for project behavior, [docs/GLOSSARY.md](../docs/GLOSSARY.md) for terms and [docs/adr](../docs/adr) for decisions. The issue tracker is GitHub. For an upgrade, review the upstream diff and license, replace only these directories, then update the pinned commit here. The upstream paths are `skills/engineering/<name>`, except for `skills/productivity/grilling` and `skills/in-progress/perfect-docs`.
