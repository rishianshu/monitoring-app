## `intents/yarn-spark-job-health-v0-1/ACCEPTANCE.md`

```markdown
# Acceptance Criteria

1) JobHealthSpec loads and validates; DDL exists
- Type: integration
- Evidence: `tests/integration/yarn_boot.rs` rejects invalid spec at startup; on hot‑reload, rejects invalid changes and emits `health_state{reason="reload_rejected"}`; DuckDB has `yarn_apps` and `yarn_latest`

2) Sampler ingests YARN job records (mock) and persists
- Type: integration
- Evidence: `tests/integration/yarn_ingest.rs` feeds fixtures; timeseries and snapshot rows present with computed fields

3) CLI filters and JSON output
- Type: integration
- Evidence: `tests/integration/yarn_cli.rs` asserts `--state`, `--queue`, `--since`, and `--json` schema/values

4) TUI Jobs panel visible, filtered, and ordered
- Type: integration
- Evidence: `tests/integration/yarn_tui.rs` asserts visibility, queue/appType filters, and worst-first ordering

5) Threshold mapping and `last_change_ts`
- Type: integration
- Evidence: `tests/integration/yarn_rules.rs` applies RulesSpec thresholds to `wait_s`/failure streaks; G/Y/R transitions and `last_change_ts` behavior

6) Sampler and read performance
- Type: integration
- Evidence: `tests/integration/yarn_perf.rs` p95 fetch+parse ≤ 800 ms (fixtures); hot read p50 ≤ 100 ms

7) Atomic hot‑reload
- Type: integration
- Evidence: `tests/integration/yarn_hot_reload.rs` adds/edits/removes monitors; valid apply w/o restart; invalid pair rejected

8) Air‑gapped egress
- Type: integration
- Evidence: `tests/integration/yarn_airgap.rs` intercepts sockets; destinations ⊆ TopologySpec YARN endpoints

9) Backpressure
- Type: integration
- Evidence: `tests/integration/yarn_backpressure.rs` floods stream; asserts `dropped_count_jobs>0`

10) Resilience
- Type: integration
- Evidence: `tests/integration/yarn_resilience.rs` simulates timeouts/parse errors; `status="unknown"` with `reason`; process stays up
```

(AC items are mechanically testable and map 1:1 to INTENT.) 

---

