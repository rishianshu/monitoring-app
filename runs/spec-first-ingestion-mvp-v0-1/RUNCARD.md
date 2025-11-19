# Run Card — spec-first-ingestion-mvp-v0-1

ROLE: Developer Agent (follow docs/meta/AGENT_CODEX.md)

SLUG: spec-first-ingestion-mvp-v0-1

SCOPE: Implement a tiny Tier‑1 agent that runs from TopologySpec/RulesSpec, samples OS metrics and endpoint liveness, persists to DuckDB, renders TUI tiles, and flags basic anomalies. Implement only what’s required to satisfy `intents/spec-first-ingestion-mvp-v0-1/ACCEPTANCE.md`. No discovery, Tier‑2/LLM, Outbox, PDP, or dataset freshness.

INPUTS:
- intents/spec-first-ingestion-mvp-v0-1/INTENT.md
- intents/spec-first-ingestion-mvp-v0-1/SPEC.md
- intents/spec-first-ingestion-mvp-v0-1/ACCEPTANCE.md
- docs/meta/*
- runs/spec-first-ingestion-mvp-v0-1/{PLAN.md,LOG.md,QUESTIONS.md,DECISIONS.md,TODO.md}

OUTPUTS:
- runs/spec-first-ingestion-mvp-v0-1/PLAN.md
- runs/spec-first-ingestion-mvp-v0-1/LOG.md
- runs/spec-first-ingestion-mvp-v0-1/QUESTIONS.md
- runs/spec-first-ingestion-mvp-v0-1/DECISIONS.md
- runs/spec-first-ingestion-mvp-v0-1/TODO.md
- Code + tests to turn all acceptance checks green

LOOP:
- Plan → Implement → Test → Patch → Heartbeat (≤ ~150 LOC per commit, reference AC#)

HEARTBEAT:
- Append to LOG.md every 10–15 min: {timestamp, done, next, risks}; continue immediately with the recorded next step

STOP WHEN:
- All acceptance checks pass, or
- A blocking question is logged in QUESTIONS.md and STATE=blocked

POST-RUN:
- Update sync/STATE.md (Focus Feature + Last Run + Events)
- Append a line to stories/spec-first-ingestion-mvp-v0-1/STORY.md summarizing the outcome

GUARDRAILS:
- Do not modify *_custom.* files or // @custom blocks
- Keep `make ci-check` under 8 minutes; fail‑closed on ambiguity
- Keep commits ≤ ~150 LOC; reference acceptance ID in commits

TASKS FOR THIS RUN:
- Scaffold crates: `apps/agent`, `crates/{core,store-duckdb,tui,rules,connectors/{os-metrics,jdbc-ping}}`
- Implement config loader + atomic hot‑reload for TopologySpec/RulesSpec (YAML)
- Implement os_metrics sampler; write ring buffer + DuckDB
- Implement jdbc_ping sampler; timeouts/backoff; status thresholds and last_change_ts; write ring buffer + DuckDB
- Build TUI: overview tiles, endpoint list, diff‑since, help
- Implement anomaly engines (ewma_3sigma, zscore_3sigma, poisson) with specified knobs
- Implement backpressure/memory guardrails; expose dropped_count and health warnings
- Add perf harness for p50 ≤ 300 ms @ 1M rows; wire integration tests for AC1–AC10; add CI target

ENV / NOTES:
- POSIX shell and Rust stable
- No WAN needed beyond endpoints declared in TopologySpec

UI TESTING CONTRACT:
- Not applicable (terminal TUI only). If a web UI appears later, e2e‑ui tests become mandatory.