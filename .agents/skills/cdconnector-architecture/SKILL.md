---
name: cdconnector-architecture
description: Use when changing CDConnector Go packages, imports, configuration, driver adapters or shared interfaces.
---

Locate the owner in [project structure](../../../docs/architecture.md#project-structure). Inspect callers with CodeGraph before changing a shared API. Keep domain types independent of drivers. Add an interface at the consumer when a real boundary needs one. Keep vendor types inside their adapter.

For configuration changes, preserve offline validation. Check unknown keys, defaults, environment substitution and error redaction with a synthetic secret. Update the [field reference](../../../docs/configuration.md) and tested example together.

Run `make lint` for [dependency checks](../../../docs/development.md#project-lint) and `make docs-check` for the contract. When a boundary changes, document the reason and test an allowed and a forbidden dependency.
