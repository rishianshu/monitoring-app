# Plan

1. Re-parse INTENT/SPEC/ACCEPTANCE plus the existing runtime/provider code to confirm requirements, constraints, and gaps.
2. Implement and stabilize the native SingleStore provider (pool, TLS, credential chain, record/replay) and wire it via `FreshnessSources` + `connectors.yaml`.
3. Extend integration tests/configs/docs to satisfy AC1–AC10, running targeted `cargo test`/`make ci-check` as needed.
4. Update run artefacts (LOG/TODO/STATE/STORY) and summarize once acceptance criteria are green.
