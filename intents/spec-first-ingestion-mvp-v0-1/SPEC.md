# SPEC — Spec‑First Ingestion MVP v0.1

## Problem
- We need a minimal Tier‑1 agent that runs from explicit specs, samples OS metrics and endpoint liveness, persists locally, renders a terminal UI, and flags basic anomalies — offline‑capable with zero hidden egress.

## Interfaces / Contracts
- CLI
  - `ops status`
    - Output: Overview tiles (counts G/Y/R), Endpoint Health list (service_id, status, latency_ms, last_change_ts)
    - Flags: `--since <dur>` diff window (e.g., `15m`), default 15m
  - `ops topo load <path>`
    - Behavior: validate TopologySpec v1; on valid, stage for atomic apply with RulesSpec v1; on invalid, reject and keep last good
  - `ops rules load <path>`
    - Behavior: validate RulesSpec v1; atomic apply with TopologySpec v1; on invalid, reject and keep last good
  - `ops explain --query <name>`
    - Output: effective anomaly/threshold config for <name>
- Spec files (YAML)
  - TopologySpec v1
    - Root: `v: 1`, `nodes[]`
    - Node: `id: string`, `labels: map{string,string}`, `services[]`
    - Service: `id: string`, `kind: enum{hive,impala,singlestore,oracle,postgres,other}`, `endpoint: string (URI)`, `tags: map`
  - RulesSpec v1
    - thresholds[]:
      - `name: string`, `match: map` (e.g., `{service: hive}`), `metric: string`, `window: duration`, `rule: expr (now()-value > 90m)`, `severity: enum{info,warning,critical}`
    - anomaly[]:
      - `name: string`, `source: enum{os,jdbc}`, `metric: string`, `window: duration`, `detector: enum{ewma_3sigma,zscore_3sigma,poisson}`
- Samplers
  - os_metrics
    - Metrics: `cpu.util_pct`, `mem.used_pct`, `disk.io_ps`, `net.rx_kbps`, `net.tx_kbps`
    - Cadence: default 2s (configurable)
    - Failure: on read error, emit `reason`, continue with backoff
  - jdbc_ping
    - Targets: all TopologySpec `services[]` with endpoint and kind ∈ {hive,impala,singlestore,postgres,oracle,other-jdbc}
    - Probe: open connection (or socket), measure `latency_ms`, emit `status`
    - Timeouts: connect 2.0s, ping 1.5s (configurable); 3 consecutive failures ⇒ `down`
    - TLS: respect JDBC URL params; no global trust-store changes
- Status classification (jdbc_ping)
  - `up`: connect+ping success and `latency_ms ≤ 500`
  - `degraded`: connect+ping success and `500 < latency_ms ≤ 2000` OR exactly 1 transient failure followed by success
  - `down`: 3 consecutive failures or connect timeout
  - Transitions: sticky for 1 sample (no immediate flip‑flop); last_change_ts set on transition
- Anomaly knobs
  - `ewma_3sigma`: α=0.3, warmup N=20 samples, min window 5, flag if |x - μ_ewma| ≥ 3σ_ewma
  - `zscore_3sigma`: sliding window per rule `window`, flag if |z| ≥ 3
  - `poisson`: error counts in 60s buckets; baseline = trailing 10 buckets; flag if bucket rate > baseline×3 for ≥2 contiguous buckets
  - Latency target: anomalies visible in TUI ≤ 10s after sustained deviation
- TUI
  - Layout: left — Overview tiles; right — Endpoint list sorted by `status` then `latency_ms`
  - Keybinds: `←/→` panels, `f` filter, `d` diff since, `r` refresh, `?` help
  - Update cadence: redraw ≤ 3s after new metric
- Store (DuckDB DDL)
  - `metric_points(ts TIMESTAMP, subject TEXT, metric TEXT, value DOUBLE, unit TEXT, tags MAP)`
  - `endpoint_health(ts TIMESTAMP, service_id TEXT, status TEXT, latency_ms DOUBLE, reason TEXT, tags MAP)`
  - Indexing: time‑ordered inserts; hot reads by `(metric, ts DESC)` and `(service_id, ts DESC)`
- Error model
  - E-SPEC-001: invalid YAML or missing keys → exit(1) on startup; on hot‑reload, reject change, keep last good; log parse path
  - E-SAMPLER-XXX: timeouts/backoff logged with `reason`; process must not crash
  - E-STORE-001: DuckDB write failure → retry with backoff; on persistent failure, degrade TUI with warning
- Egress policy
  - Outbound connections are restricted to TopologySpec endpoints; no DNS or WAN calls beyond those; enforced by allow‑list in tests

## Data & State
- Ingestion loops
  - os_metrics: producer emits at fixed cadence; writes ring buffer and store
  - jdbc_ping: per‑endpoint loop with backoff; writes ring buffer and store
- Hot‑reload
  - Watch both TopologySpec and RulesSpec; apply only if both validate; operation is atomic; on reject, emit `health_state` warning with `reason="reload_rejected"`
- Idempotency & dedupe
  - Insert keys: `(ts,subject,metric)` for metric_points; `(ts,service_id)` for endpoint_health
- Backpressure & memory
  - Ring buffer target 10k points per stream; on overflow, drop oldest and increment `dropped_count` metric
  - Soft RSS cap 250MB; on breach, slow all samplers to 4s cadence and emit `health_state` warning; memory must stabilize below cap
- Profiles
  - `tiny`: os_metrics + jdbc_ping; spill off; TUI on; no discovery; no Tier‑2

## Constraints
- TUI refresh latency ≤ 3s after metric arrival
- Anomaly detection latency ≤ 10s after sustained deviation
- DuckDB hot‑path p50 ≤ 300 ms @ 1M rows
- Memory cap ≤ 250 MB RSS
- Egress restricted to spec endpoints

## Acceptance Mapping
- AC1 → integration: `tests/integration/boot_spec_only.rs` starts with `--no-discovery`; asserts os_metrics + jdbc_ping loops active; DuckDB has `metric_points`, `endpoint_health`
- AC2 → integration: `tests/integration/tui_refresh.rs` injects synthetic series; asserts tile redraw ≤ 3s and anomaly badge ≤ 10s
- AC3 → integration: `tests/integration/jdbc_ping.rs` configures multiple endpoints; asserts each service_id appears with `status ∈ {up,degraded,down}` and `latency_ms ≥ 0`
- AC4 → integration: `tests/integration/store_perf.rs` loads 1M rows; measures p50 query on hot path ≤ 300 ms
- AC5 → integration: `tests/integration/hot_reload_atomic.rs` edits both YAMLs; invalid pair rejected with `health_state` warning; valid pair applies without restart
- AC6 → integration: `tests/integration/airgap.rs` hooks socket opens; destinations ⊆ allow‑list derived from TopologySpec
- AC7 → integration: `tests/integration/jdbc_ping_thresholds.rs` simulates latencies/failures; asserts threshold transitions up/degraded/down and last_change_ts behavior
- AC8 → integration: `tests/integration/anomaly_knobs.rs` feeds synthetic series; hits 3σ and poisson contiguous bucket conditions; asserts anomaly flags within ≤ 10s
- AC9 → integration: `tests/integration/backpressure.rs` floods metrics; asserts `dropped_count>0`, sampler slowdown to 4s cadence, RSS below cap with health warning
- AC10 → integration: `tests/integration/resilience.rs` forces timeouts/backoffs and startup spec error; asserts process stays up for sampler errors and exits non‑zero on invalid startup spec

## Risks / Open Questions
- R1: JDBC client footprint and TLS specifics vary by environment; may influence timeouts and binary size
- Q1: Prefer native DB clients where available vs. JDBC? Decide per environment policy; record via ADR if changed