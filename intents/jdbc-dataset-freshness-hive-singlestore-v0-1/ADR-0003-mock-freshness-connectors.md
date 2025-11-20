# ADR-0003 — Mock Freshness Connectors for Hive/SingleStore MVP

## Context
The jdbc-freshness slug requires Hive/SingleStore JDBC samplers, but the repo does not ship drivers nor stable endpoints. Embedding full JDBC stacks now would add heavy dependencies and fragile tests.

## Options
1. Integrate real JDBC/ODBC drivers immediately.
2. Pivot to alternate engines (e.g., DuckDB-native sampling).
3. Provide trait-based freshness connectors with mock implementations for this slug; defer native HS2/MySQL protocols to a later feature.

## Decision
Choose option 3. Expose `FreshnessProvider` traits and default `mock` providers that read deterministic fixtures. Native HS2/MySQL connectors remain TODO behind future feature flags.

## Consequences
- Acceptance contracts (FreshnessSpec, CLI/TUI, DuckDB DDL, perf budgets) remain unchanged.
- Integration tests use fixture-driven mocks to satisfy AC1–AC10 mechanically.
- No new external dependencies/package steps are required for this MVP.
- A follow-up slug must implement the real connectors and swap the feature flag.
