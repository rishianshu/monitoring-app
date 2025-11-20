- title: JDBC Dataset Freshness (Hive/SingleStore) MVP v0.1
- slug: jdbc-dataset-freshness-hive-singlestore-v0-1
- type: feature
- context: crates/connectors/jdbc-hive; crates/connectors/jdbc-singlestore; crates/rules; crates/tui; crates/store-duckdb; configs/examples; tests/integration/*
- why_now: After the spec-first agent baseline, L1/L2 users need actionable dataset freshness for Hive/Impala and SingleStore, visible in TUI/CLI with thresholds.
- scope_in:
  - Extend specs to declare datasets and freshness methods
  - Implement JDBC samplers: hive_freshness and singlestore_freshness
  - Add DuckDB tables for dataset freshness (timeseries + latest)
  - Add TUI Freshness panel (sorted by worst lag) and “diff since”
  - Add CLI: `ops freshness [--dataset <id>] [--since <dur>] [--json]`
  - Map lag thresholds (G/Y/R) via RulesSpec; anomaly flags optional
  - Atomic hot-reload of dataset definitions
- scope_out:
  - No YARN/Spark; no Informatica; no Tier‑2/LLM; no Outbox/Checker; no PDP
- acceptance:
  1. Spec declares datasets (hive/singlestore) and agent samples into DuckDB
  2. TUI shows Freshness panel sorted by largest lag
  3. CLI prints machine‑readable summary; filters by `--dataset`; honors `--since`
  4. Threshold rules map to status (green/yellow/red); last_change_ts only on transitions
  5. Hot‑reload applies dataset changes atomically without restart
  6. p50 sampler duration ≤ 1200 ms per dataset with ≥ 100 datasets (mocked)
  7. DuckDB hot‑path freshness read p50 ≤ 300 ms @ ~1M rows
  8. Egress limited to TopologySpec endpoints
  9. Failures mark `status=unknown` with `reason`; process does not crash
- constraints:
  - RSS ≤ 350 MB; default poll 60s (min 15s); max 64 concurrent monitors; ci-check ≤ 8m
  - Connector access mode: **mock fixtures** for Hive/SingleStore freshness during this MVP; native drivers arrive in a later slug without changing public contracts.
- non_negotiables:
  - Spec‑first; read‑only; atomic hot‑reload; deterministic TUI cadence
- refs:
  - docs/meta/AGENT_CHATGPT.md; docs/meta/INTENT.schema.md; docs/meta/SPEC.schema.md; docs/meta/RUNCARD.schema.md; docs/meta/AGENT_CODEX.md
- status: in-progress
