# SPEC — Native SingleStore Connector v0.1

## Problem
- We must switch SingleStore freshness from `mock` to a **real, read-only client** while preserving public contracts (Specs/CLI/TUI/DDL) and meeting objective performance, resilience, and security budgets.

## Interfaces / Contracts
- Config
  - `connectors.singlestore.mode ∈ {mock, native-mysql}` (default `mock`)
  - Credentials chain: env (`S2_DSN` or `S2_USER`/`S2_PASS`), file (path), exec plugin (stdout JSON)
  - TLS: `ca_file`, `insecure_skip_verify` (default false)
- Query contract (read-only)
  - `SELECT MAX(<ts_expr>) AS max_ts, COUNT(*) AS rowcount FROM <db>.<table> [WHERE <predicate>]`
  - Inputs: `database`, `table`, `ts_expr`, optional `where` (from FreshnessSpec); UTC normalization at write
- Error model
  - E-S2-001 timeout → `status="unknown"`, `reason="timeout"`
  - E-S2-002 auth failure → `status="unknown"`, `reason="auth"`
  - E-S2-003 sql error → `status="unknown"`, `reason="sql_error:<code>"`
  - E-S2-004 invalid TLS → `status="unknown"`, `reason="tls"`
  - Startup/hot-reload spec errors → reject and keep last good; emit `health_state{reason="reload_rejected"}`
- CLI/TUI
  - Unchanged commands/panels from freshness MVP (CLI `ops freshness`, TUI Freshness panel). Provider mode is visible via `ops explain --query freshness`.

## Data & State
- Pooling
  - Bounded pool (size configurable); fair scheduling; per-dataset `poll_every` with ±10% jitter
- Idempotency
  - Same keys as freshness MVP: `(ts,dataset_id)` for timeseries; `dataset_id` for latest
- Backoff
  - 3 consecutive failures → backoff to 4× `poll_every` (cap 10m) but emit `unknown` observation each cycle
- Record/Replay
  - Capture: one-time run against staging to produce JSON fixtures (not required in CI)
  - Replay: CI loads fixtures; native code reads from provider shim that serves recorded payloads

## Constraints
- p95 per-dataset query ≤ 1.5s with ≥ 100 datasets under fixture load
- Hot read p50 ≤ 100ms (last 60m dashboard)
- RSS ≤ 350MB; ≤ 64 concurrent monitors; min poll 15s; air-gap enforced

## Acceptance Mapping
- AC1 → integration: `tests/integration/s2_mode_switch.rs` toggles `mode=native-mysql`; asserts hot-reload safe and default remains `mock`
- AC2 → integration: `tests/integration/s2_correctness.rs` runs native against replay fixtures; asserts `max_ts`/`rowcount` match recordings
- AC3 → integration: `tests/integration/s2_perf.rs` measures p95 ≤ 1.5s across ≥ 100 datasets (fixtures)
- AC4 → integration: `tests/integration/s2_airgap.rs` intercepts sockets; destinations ⊆ TopologySpec endpoints
- AC5 → integration: `tests/integration/s2_creds_chain.rs` proves env/file/exec plugin resolution and secret redaction; missing creds fail-closed
- AC6 → integration: `tests/integration/s2_tls.rs` validates CA success + invalid CA failure + `insecure_skip_verify=true` behavior
- AC7 → integration: `tests/integration/s2_failures.rs` forces timeout/auth/sql_error; asserts `status="unknown"` with `reason`; process continues
- AC8 → integration: `tests/integration/s2_backpressure.rs` floods monitors; asserts `dropped_count_freshness>0` and RSS ≤ 350MB
- AC9 → integration: `tests/integration/s2_store_read.rs` dashboard read p50 ≤ 100ms (last 60m)
- AC10 → integration: `tests/integration/s2_governance.rs` checks ADR exists and STATE=success on run completion

## Risks / Open Questions
- R1 TLS/CA pathing on air-gapped hosts; mitigate via explicit `ca_file` and docs
- R2 Driver behavior under network partitions; long timeouts can pin pool—ensure circuit-breaking backoff
- Q1 Need Kerberos or IAM plugin later? If yes, follow-up slug with ADR
