## `intents/jdbc-dataset-freshness-hive-singlestore-v0-1/ACCEPTANCE.md`

```markdown
# Acceptance Criteria

1) FreshnessSpec loads and validates; hot‑reload is atomic
- Type: integration
- Evidence: `tests/integration/freshness_boot.rs` rejects invalid spec at startup; on hot‑reload, rejects invalid changes and emits `health_state{reason="reload_rejected"}`

2) Hive monitors write observations and appear in TUI
- Type: integration
- Evidence: `tests/integration/freshness_hive.rs` mocks HS2; agent writes rows with UTC `max_ts`/`lag_s`; TUI shows dataset rows

3) SingleStore monitors write observations and appear in TUI
- Type: integration
- Evidence: `tests/integration/freshness_memsql.rs` mocks SingleStore; agent writes rows; TUI shows dataset rows

4) CLI freshness output and filters
- Type: integration
- Evidence: `tests/integration/freshness_cli.rs` prints columns and `--json`; `--dataset` filters; `--since` drives diff

5) Threshold mapping and last_change_ts
- Type: integration
- Evidence: `tests/integration/freshness_status.rs` applies RulesSpec thresholds to `lag_s`; TUI/CLI show G/Y/R; `last_change_ts` only on transitions

6) Sampler concurrency/perf
- Type: integration
- Evidence: `tests/integration/freshness_perf.rs` with ≥ 100 datasets (mocked) p50 sampler ≤ 1200 ms

7) Atomic hot‑reload of dataset definitions
- Type: integration
- Evidence: `tests/integration/freshness_hot_reload.rs` adds/edits/removes datasets; valid apply without restart; invalid pair rejected with warning

8) Air‑gapped egress
- Type: integration
- Evidence: `tests/integration/freshness_airgap.rs` intercepts sockets; destinations ⊆ TopologySpec endpoints

9) Store hot‑path read
- Type: integration
- Evidence: `tests/integration/freshness_store_read.rs` queries last 60 minutes dashboard view; p50 ≤ 300 ms

10) Failure classification non‑fatal
- Type: integration
- Evidence: `tests/integration/freshness_failures.rs` simulates JDBC timeouts/errors; `status="unknown"` with `reason`; process continues running
```

---

