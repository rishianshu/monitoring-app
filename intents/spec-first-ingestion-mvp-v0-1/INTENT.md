- title: Spec‑First Ingestion MVP v0.1
- slug: spec-first-ingestion-mvp-v0-1
- type: feature
- context: apps/agent; crates/{core,store-duckdb,tui,rules,parsers,connectors/os-metrics,connectors/jdbc-ping}; configs/examples; tests/integration/*
- why_now: Deliver a minimal Tier‑1 agent that runs from explicit specs in air‑gapped sites, persists locally, renders health in a TUI, and flags basic anomalies. This unblocks later samplers (Hive/YARN/SingleStore), governance (Outbox/Checker), and policy (PDP/RLS).
- scope_in:
  - Rust agent scaffold with CLI/TUI runtime
  - Spec loader (TopologySpec v1, RulesSpec v1) with atomic hot‑reload
  - Samplers: os_metrics (CPU/MEM/IO/NET) and jdbc_ping (endpoint liveness/latency)
  - Store: DuckDB hot path + Parquet spill hooks (spill off by default)
  - Anomalies: ewma_3sigma, zscore_3sigma; poisson spikes on error counters
  - TUI: Overview tiles (G/Y/R), Endpoint Health list, “diff since” window
  - Status classification thresholds for jdbc_ping (up/degraded/down) — see SPEC
  - Backpressure & memory budgets — see SPEC
- scope_out:
  - No active discovery; no Tier‑2/LLM; no Outbox/Checker; no PDP enforcement; no dataset freshness yet
- acceptance:
  1. Agent boots with discovery disabled, loads specs, starts os_metrics + jdbc_ping; DuckDB tables exist
  2. TUI tiles refresh ≤ 3s after metric arrival; anomalies appear ≤ 10s
  3. jdbc_ping shows status/latency for all endpoints declared in TopologySpec
  4. DuckDB hot‑path p50 ≤ 300 ms @ 1M rows
  5. Atomic hot‑reload: both specs validate or change is rejected; last good remains; warning event logged
  6. Air‑gapped validation: no egress beyond TopologySpec endpoints
  7. Status thresholds respected: up/degraded/down transitions occur at defined latency/failure boundaries
  8. Anomaly knobs respected: ewma_3sigma (α=0.3, warmup N=20, min window 5) and poisson rule (rate×3 for ≥2 contiguous 60s buckets)
  9. Backpressure/memory guardrails: ring buffer target 10k/stream with dropped_count metric; soft RSS cap 250MB triggers sampler slowdown to 4s cadence and health warning
  10. Resilience: sampler timeouts/backoffs never crash the process; reasons recorded; startup spec validation failure exits non‑zero
- constraints:
  - RSS ≤ 250 MB on 2 vCPU; `make ci-check` ≤ 8 minutes; no WAN calls beyond declared endpoints; deterministic TUI update cadence
- non_negotiables:
  - Spec‑first ingestion (no implicit targets); read‑only probes; fail‑closed on spec errors; reproducible builds
- refs:
  - docs/meta/AGENT_CHATGPT.md; docs/meta/INTENT.schema.md; docs/meta/SPEC.schema.md; docs/meta/RUNCARD.schema.md; docs/meta/AGENT_CODEX.md; docs/meta/PROMPT_TEMPLATES.md
- status: in-progress