- title: YARN / Spark Job Health MVP v0.1
- slug: yarn-spark-job-health-v0-1
- type: feature
- context: crates/connectors/yarn; crates/tui; crates/store-duckdb; crates/rules; apps/agent; tests/integration/*
- why_now: After dataset freshness, L1/L2 needs visibility into job queues and Spark app statuses on YARN. This enables quick triage (waiting vs running vs failed), queue bottleneck detection, and failure streak awareness in a CLI/TUI.
- scope_in:
  - Add JobHealthSpec v1 (YAML) declaring YARN endpoints and monitored app selectors (e.g., appType=spark, queues, users)
  - Implement yarn_job sampler using ResourceManager REST (mock access mode for this slug)
  - Persist timeseries `yarn_apps` and snapshot `yarn_latest` in DuckDB
  - TUI “Jobs” panel with queue/appType filters, sort by worst state
  - CLI: `ops yarn jobs [--state <S>] [--queue <Q>] [--since <dur>] [--json]`
  - Threshold mapping (RulesSpec): queue wait time, failure streak, restart churn
  - Atomic hot‑reload of monitors without restart
- scope_out:
  - No Spark History Server integration in this slug; no Tier‑2/LLM; no Outbox/Checker; no PDP; no Informatica
- acceptance:
  1. JobHealthSpec loads; DuckDB tables for `yarn_apps` and `yarn_latest` exist
  2. Sampler ingests YARN job records (mock) and writes observations
  3. CLI lists jobs with filters (`--state`, `--queue`, `--since`, `--json`)
  4. TUI shows “Jobs” panel with queue/appType filters and sorts by worst state
  5. Status mapping via RulesSpec: jobs with wait_time>threshold flagged yellow/red; failure streaks flagged; `last_change_ts` only on transitions
  6. p95 sampler fetch+parse ≤ 800 ms under fixture load; hot read p50 ≤ 100 ms for panel query (last 60 min)
  7. Atomic hot‑reload applies monitor changes without restart; invalid pair rejected with warning
  8. Air‑gapped egress: outbound connections limited to TopologySpec YARN endpoints (mock mode yields ⊆ allow‑list)
  9. Backpressure: ring 10k/stream; on overflow drop oldest and increment `dropped_count_jobs`
  10. Resilience: API timeouts/backoffs do not crash process; reasons recorded
- constraints:
  - RSS ≤ 350 MB; default poll 30s (min 10s); ≤ 8 concurrent YARN queries; ci‑check ≤ 8m
- non_negotiables:
  - Spec‑first; atomic hot‑reload; deterministic TUI cadence; mechanical acceptance; no unapproved egress
- refs:
  - docs/meta/AGENT_CHATGPT.md; docs/meta/INTENT.schema.md; docs/meta/SPEC.schema.md; docs/meta/RUNCARD.schema.md; docs/meta/AGENT_CODEX.md; docs/meta/PROMPT_TEMPLATES.md
- status: in-progress