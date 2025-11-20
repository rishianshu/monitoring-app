## `intents/jdbc-dataset-freshness-hive-singlestore-v0-1/SPEC.md`

```markdown
# SPEC — JDBC Dataset Freshness (Hive/SingleStore) MVP v0.1

## Problem
- L1/L2 must see whether critical datasets are fresh without GUI dashboards. We will compute freshness from JDBC sources (Hive/Impala and SingleStore) and surface it in TUI/CLI with thresholds and local persistence.

## Interfaces / Contracts
- CLI
  - `ops freshness [--dataset <id>] [--since <dur>] [--json]`
    - Output: table (default) or JSON on `--json`
    - Fields: dataset_id, service_id, last_ts (UTC RFC3339), lag_s, status, reason, last_change_ts
    - `--dataset <id>`: limit to one dataset
    - `--since <dur>`: diff window (default 15m)
- Spec files (YAML)
  - FreshnessSpec v1
    - Root: `v: 1`, `datasets[]`
    - Dataset:
      - `id: string`
      - `service_id: string` (must match TopologySpec service)
      - `kind: enum{hive,singlestore}`
      - `database: string`
      - `table: string`
      - `ts_expr: string` (SQL TIMESTAMP or expression; epoch → converted to UTC)
      - `where: string` (optional)
      - `poll_every: duration` (default 60s; min 15s)
  - RulesSpec v1
    - thresholds[]:
      - Example: `{ name: "freshness_sales_daily", match: { dataset_id: "sales_daily" }, metric: "lag_s", window: "0s", rule: "value > 5400", severity: "critical" }`
- JDBC samplers
  - hive_freshness
    - Query: `SELECT MAX(<ts_expr>) AS max_ts, COUNT(*) AS rowcount FROM <db>.<table> [WHERE <where>]`
  - singlestore_freshness
    - Query: `SELECT MAX(<ts_expr>) AS max_ts, COUNT(*) AS rowcount FROM <db>.<table> [WHERE <where>]`
  - Common
    - `lag_s = now() - max_ts` (non-negative; UTC)
    - Concurrency: default 10 in-flight; connect timeout 2.0s; query timeout 2.0s (configurable)
    - On failure: result `status="unknown"` with `reason`; continue sampling (backoff to 4× poll interval, cap 10m)
  - Connector access mode: **mock** for this slug (fixtures drive deterministic observations); native HS2/MySQL implementations land in a follow-up slug without changing external contracts.
- TUI
  - Freshness panel columns: dataset_id, service_id, max_ts, lag_s, status
  - Sort: `lag_s DESC`; `d` toggles diff since `--since`
  - Redraw: ≤ 3s after observation
- Store (DuckDB DDL)
  - `dataset_freshness(ts TIMESTAMP, dataset_id TEXT, service_id TEXT, kind TEXT, max_ts TIMESTAMP, lag_s BIGINT, rowcount BIGINT, status TEXT, reason TEXT, last_change_ts TIMESTAMP, tags MAP)`
  - `dataset_latest(dataset_id TEXT PRIMARY KEY, service_id TEXT, kind TEXT, max_ts TIMESTAMP, lag_s BIGINT, rowcount BIGINT, status TEXT, reason TEXT, last_change_ts TIMESTAMP, updated_ts TIMESTAMP)`
  - Hot read patterns: last 60m by dataset/service; p50 ≤ 300 ms
- Status mapping
  - Status = first matching threshold by severity order `{critical, warning, info}`, else `green`
  - `last_change_ts` updates only when status value changes
- Error model
  - E-FRESH-001 invalid FreshnessSpec → startup exit(1); hot‑reload reject + keep last good; emit `health_state{reason="reload_rejected"}`
  - E-FRESH-002 timeout → `status="unknown"`, `reason="timeout"`
  - E-FRESH-003 SQL error → `status="unknown"`, `reason="sql_error:<code>"`
- Egress policy
  - Outbound connections restricted to HS2 and SingleStore endpoints declared in TopologySpec; no other egress

## Data & State
- Ingestion loops
  - One per dataset; write append row to `dataset_freshness` and upsert `dataset_latest`
- Hot‑reload
  - Atomic: apply only if both TopologySpec and FreshnessSpec validate; otherwise reject and keep last good; emit warning event
- Idempotency
  - Keys: `(ts,dataset_id)` in `dataset_freshness`; `dataset_id` in `dataset_latest`
- Backpressure
  - Freshness stream ring size target 5k entries; on overflow, drop oldest; increment `dropped_count_freshness`

## Constraints
- p50 sampler duration ≤ 1200 ms per dataset with ≥ 100 datasets (mocked)
- Hot‑path read p50 ≤ 300 ms @ ~1M rows
- TUI redraw ≤ 3s; memory ≤ 350 MB RSS
- Egress restricted to spec endpoints

## Acceptance Mapping
- AC1 → integration: `tests/integration/freshness_boot.rs` loads FreshnessSpec; asserts DuckDB tables exist
- AC2 → integration: `tests/integration/freshness_hive.rs` mocks HS2; writes rows; TUI shows Hive datasets
- AC3 → integration: `tests/integration/freshness_memsql.rs` mocks SingleStore; writes rows; TUI shows SingleStore datasets
- AC4 → integration: `tests/integration/freshness_cli.rs` asserts CLI output (table + `--json`), filters (`--dataset`), diff (`--since`)
- AC5 → integration: `tests/integration/freshness_status.rs` thresholds set via RulesSpec; status G/Y/R; `last_change_ts` only on transitions
- AC6 → integration: `tests/integration/freshness_perf.rs` ≥ 100 datasets (mocked) p50 sampler ≤ 1200 ms
- AC7 → integration: `tests/integration/freshness_hot_reload.rs` atomic apply; invalid pair rejected with warning; no restart
- AC8 → integration: `tests/integration/freshness_airgap.rs` destinations ⊆ TopologySpec endpoints
- AC9 → integration: `tests/integration/freshness_store_read.rs` dashboard read p50 ≤ 300 ms
- AC10 → integration: `tests/integration/freshness_failures.rs` timeouts/SQL errors → `status="unknown"` with `reason`; process continues

## Risks / Open Questions
- R1: HS2/Impala variance and timestamp semantics across clusters; mitigate by enforcing UTC at write
- Q1: Add metastore‑aware “partition introspection” later to avoid scanning wide tables (future slug/ADR)
```

---
