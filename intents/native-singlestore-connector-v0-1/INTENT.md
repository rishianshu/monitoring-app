- title: Native SingleStore Connector v0.1
- slug: native-singlestore-connector-v0-1
- type: feature
- context: crates/connectors/jdbc-singlestore-native; crates/rules; crates/store-duckdb; apps/agent; configs/examples; tests/integration/*
- why_now: Graduate dataset freshness for SingleStore from mock to a production-grade native client while keeping public contracts (Specs/CLI/TUI/DDL) unchanged. This enables staging/prod rollouts with objective performance, resilience, and security gates.
- scope_in:
  - Implement native MySQL-compatible client for SingleStore (read-only) behind feature flag: `connectors.singlestore.mode = native-mysql`
  - Connection pool with bounded concurrency; timeouts; retries/backoff; UTC timestamp normalization
  - Read-only query builder for freshness: `SELECT MAX(<ts_expr>) AS max_ts, COUNT(*) AS rowcount FROM <db>.<table> [WHERE ...]`
  - Credential provider chain: env → file → exec plugin; log redaction; per-monitor scoping
  - TLS: CA bundle support; option to disable validation via explicit config flag (off by default)
  - Record/Replay harness for CI (deterministic fixtures); optional canary runner for staging (not required by CI)
  - Air-gap enforcement via allow-list (TopologySpec endpoints only)
  - Store budgets unchanged (DuckDB mode stays CLI per ADR-0002)
- scope_out:
  - No write queries; no stored procedures; no replication admin APIs; no cross-dataset correlation; no Tier‑2/LLM
- acceptance:
  1. Feature flag switches provider to `native-mysql`; default remains `mock`; hot-reload applies safely
  2. Correctness parity: native returns same `max_ts`/`rowcount` as recorded fixtures for target datasets
  3. Performance: p95 per-dataset query ≤ 1.5s with ≥ 100 datasets (mocked concurrency); p50 store hot read ≤ 100ms
  4. Air-gap: outbound sockets ⊆ TopologySpec endpoints
  5. Credentials chain: env/file/exec plugin resolution works; secrets redacted; missing creds fail-closed
  6. TLS: valid CA succeeds; invalid CA fails; `insecure_skip_verify=true` permits connection only when explicitly set
  7. Failure taxonomy: timeout/auth/sql_error → `status="unknown"` with `reason`; process never crashes
  8. Backpressure/memory: ring targets respected; dropped_count_freshness increments on overflow; RSS ≤ 350MB
  9. Record/Replay: CI runs entirely from recordings; parity checks green
  10. Governance: ADR documenting driver/auth/TLS posture is present; STATE shows success
- constraints:
  - RSS ≤ 350MB; ci-check ≤ 8m; no WAN egress beyond allow-list; deterministic TUI cadence; same DDL as existing freshness tables
- non_negotiables:
  - Read-only connector; public contracts stable; fail-closed on ambiguity; small commits; mechanical acceptance only
- refs:
  - docs/meta/AGENT_CHATGPT.md; docs/meta/INTENT.schema.md; docs/meta/SPEC.schema.md; docs/meta/RUNCARD.schema.md; docs/meta/AGENT_CODEX.md; docs/meta/PROMPT_TEMPLATES.md; ADR schema
- status: in-progress
