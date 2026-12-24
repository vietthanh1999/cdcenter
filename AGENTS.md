# Working on CDConnector

Start every task with the [spec-first skill](.agents/skills/spec-first/SKILL.md). Use the [nine-section template](docs/spec-template.md) for a new Vietnamese spec and commit it alone before changing code, tests, CI or guides. Update the spec first if scope changes. Use the [architecture](.agents/skills/cdconnector-architecture/SKILL.md) and [delivery](.agents/skills/outbox-delivery/SKILL.md) skills for changes in those areas.

Read [the documentation index](docs/README.md) and the affected guide before editing. The documented contract for this branch is authoritative. If the code, tests and guide disagree, identify the mismatch and reconcile it in the same change. Keep proposed behavior distinct from supported behavior.

- Use [GitHub issues](https://github.com/vietthanh1999/cdconnector/issues) for acceptance criteria and [the roadmap](ROADMAP.md) for planned scope.
- Read [the glossary](docs/GLOSSARY.md) and [architecture decisions](docs/adr) for domain language and design constraints.
- Follow [the contribution guide](CONTRIBUTING.md). Run `make check` and the relevant integration checks. Describe any checks that could not run.
- Follow the [Go function naming rule](CONTRIBUTING.md#go-function-names) for every function and method. Use the [naming guide](.agents/skills/go-function-naming/SKILL.md) when adding or renaming Go code.
- [Upstream skills](.agents/README.md) are optional references. CDConnector conventions and the user's instructions take precedence over upstream defaults.

## CodeGraph

Use CodeGraph for structural questions when available. Start with `codegraph_context`, use `codegraph_search` for named symbols and check `codegraph_callers` or `codegraph_impact` before changing shared APIs. Use text search for literal strings and comments.

When working from a parent workspace, pass this repository’s absolute root as `projectPath` to keep results scoped to CDConnector. Run [`make codegraph`](docs/development.md#codegraph) from this repository after switching branches or when results are stale. Keep the index local.
