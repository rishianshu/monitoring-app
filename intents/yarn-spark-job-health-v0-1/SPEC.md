## `intents/yarn-spark-job-health-v0-1/SPEC.md`

```markdown
# SPEC — YARN / Spark Job Health MVP v0.1

## Problem
- Ops needs a terminal-first, offline-capable view of YARN job health (incl. Spark apps) to triage queue pressure, long wait times, and failure streaks quickly.

## Interfaces / Contracts
- CLI
  - `ops yarn jobs [--state <S>] [--queue <Q>] [--since <dur>] [--json]`
    - Output (table or JSON): app_id, name, user, queue, appType, state, finalStatus, started_ts, finished_ts, duration_s, wait_s
- Specs (YAML)
  - JobHealthSpec v1
    - `v: 1`, `monitors[]`
    - monitor: `service_id: string` (must match TopologySpec YARN service), `selectors: map` (e.g., `{appType: "spark", queue: "root.default"}`), `poll_every: duration` (default 30s, min 10s)
- Sampler (mock access for this slug)
  - Data source: **ResourceManager REST** shape (mock fixtures)
    - Example fields: `id,name,user,queue,applicationType,state,finalStatus,startedTime,finishedTime,trackingUrl`
  - Computed fields: `duration_s = finished-started`, `wait_s = started - submitted` (if `submitted` absent, wait_s=0)
  - Timeouts: connect 1.0s, fetch+parse 0.8s target; backoff to 4× poll on 3 consecutive failures (cap 10m)
- TUI
  - “Jobs” panel: columns app_id, queue, appType, state/finalStatus, duration_s, wait_s; filter by `queue`/`appType`
  - Sort: worst state first (failed → running → accepted → submitted → finished/succeeded), then longest wait_s
  - Redraw: ≤ 3s after observation
- Store (DuckDB DDL)
  - `yarn_apps(ts TIMESTAMP, app_id TEXT, name TEXT, user TEXT, queue TEXT, appType TEXT, state TEXT, finalStatus TEXT, started_ts TIMESTAMP, finished_ts TIMESTAMP, duration_s BIGINT, wait_s BIGINT, status TEXT, reason TEXT, last_change_ts TIMESTAMP, tags MAP)`
  - `yarn_latest(app_id TEXT PRIMARY KEY, name TEXT, user TEXT, queue TEXT, appType TEXT, state TEXT, finalStatus TEXT, started_ts TIMESTAMP, finished_ts TIMESTAMP, duration_s BIGINT, wait_s BIGINT, status TEXT, reason TEXT, last_change_ts TIMESTAMP, updated_ts TIMESTAMP)`
  - Hot read: last 60m for panel; p50 ≤ 100 ms
- Status mapping (RulesSpec)
  - Examples:
    - `queue_wait_critical`: `{ match: { queue: "root.default" }, metric: "wait_s", rule: "value > 600", severity: "critical" }`
    - `failure_streak`: count failures for same app name/user in trailing 60m → warn/critical
  - `last_change_ts` updates only on status value changes
- Error model
  - E-YARN-001 invalid JobHealthSpec → startup exit(1); hot‑reload reject + keep last good; emit `health_state{reason="reload_rejected"}`
  - E-YARN-002 timeout → `status="unknown"`, `reason="timeout"`
  - E-YARN-003 parse error → `status="unknown"`, `reason="parse_error"`
- Egress policy
  - Outbound connections restricted to TopologySpec YARN endpoints; mock mode yields zero sockets → destinations ⊆ allow‑list

## Data & State
- Ingestion loops: one per monitor; write append row to `yarn_apps` and upsert `yarn_latest`
- Hot‑reload: atomic apply when both TopologySpec+JobHealthSpec validate; diff monitors and reconcile start/stop/update
- Idempotency: keys `(ts,app_id)` in `yarn_apps`; `app_id` in `yarn_latest`
- Backpressure: ring 10k/stream; on overflow, drop oldest; increment `dropped_count_jobs`

## Constraints
- p95 sampler fetch+parse ≤ 800 ms (fixtures)
- TUI redraw ≤ 3s; hot read p50 ≤ 100 ms
- Memory ≤ 350 MB RSS; ≤ 8 concurrent YARN queries
- Egress restricted to spec endpoints

## Acceptance Mapping
- AC1 → integration: `tests/integration/yarn_boot.rs` loads JobHealthSpec; asserts DuckDB DDL exists
- AC2 → integration: `tests/integration/yarn_ingest.rs` feeds mock RM responses; asserts rows and snapshot updates
- AC3 → integration: `tests/integration/yarn_cli.rs` checks `ops yarn jobs` filters and `--json` schema
- AC4 → integration: `tests/integration/yarn_tui.rs` asserts Jobs panel shows rows, filters, and worst-first ordering
- AC5 → integration: `tests/integration/yarn_rules.rs` drives wait_s/failure streaks to trigger G/Y/R; asserts `last_change_ts` transitions
- AC6 → integration: `tests/integration/yarn_perf.rs` measures p95 fetch+parse ≤ 800 ms; store read p50 ≤ 100 ms
- AC7 → integration: `tests/integration/yarn_hot_reload.rs` edits spec; asserts atomic reconcile; invalid pair rejected with warning
- AC8 → integration: `tests/integration/yarn_airgap.rs` intercepts sockets; destinations ⊆ TopologySpec YARN endpoints
- AC9 → integration: `tests/integration/yarn_backpressure.rs` floods stream; asserts `dropped_count_jobs>0`
- AC10 → integration: `tests/integration/yarn_resilience.rs` timeouts/parse errors → `status="unknown"` with reason; process continues

## Risks / Open Questions
- R1 RM payload variance across Hadoop distros; mitigate with tolerant parser + fixtures
- Q1 Add Spark History Server enrichment (stages, tasks) in a follow‑up slug with clear budgets
```

(Conforms to **SPEC schema (v1)**.) 

---

