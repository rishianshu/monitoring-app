# Plan

1. Document the bootstrap approach (ADR-0001) and create the workspace skeleton per RUNCARD blueprint. ✅
2. Implement the Tier-1 agent runtime across crates (core/store/tui/rules/connectors) plus config loaders and samplers.
3. Flesh out the integration suites (AC1–AC10) and wire perf/backpressure harnesses into `ci-check`.
