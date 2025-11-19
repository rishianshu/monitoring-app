# Acceptance Criteria

1) Spec‑only boot with samplers and DuckDB DDL
- Type: integration
- Evidence: `tests/integration/boot_spec_only.rs` starts agent with `--no-discovery`; asserts os_metrics + jdbc_ping loops active; DuckDB has tables `metric_points` and `endpoint_health`

2) TUI refresh ≤ 3s; anomalies ≤ 10s
- Type: integration
- Evidence: `tests/integration/tui_refresh.rs` injects synthetic series; asserts tile redraw within 3s and anomaly badge within 10s

3) jdbc_ping shows status/latency for all declared endpoints
- Type: integration
- Evidence: `tests/integration/jdbc_ping.rs` configures multiple endpoints; asserts each `service_id` appears with `status ∈ {up,degraded,down}` and `latency_ms ≥ 0`

4) DuckDB hot‑path p50 ≤ 300 ms @ 1M rows
- Type: integration
- Evidence: `tests/integration/store_perf.rs` loads fixture; measures query time on `(metric, ts DESC)` and `(service_id, ts DESC)` scans

5) Atomic hot‑reload; invalid pair rejected; warning emitted
- Type: integration
- Evidence: `tests/integration/hot_reload_atomic.rs` edits both TopologySpec and RulesSpec; invalid change rejected with `health_state{reason="reload_rejected"}`; valid pair applies without restart

6) Air‑gapped egress enforcement
- Type: integration
- Evidence: `tests/integration/airgap.rs` intercepts outbound sockets; assert all destinations ⊆ allow‑list derived from TopologySpec endpoints

7) Status thresholds enforced for jdbc_ping
- Type: integration
- Evidence: `tests/integration/jdbc_ping_thresholds.rs` simulates latencies/failures; asserts transitions: `up (≤500ms)`, `degraded (500–2000ms or 1 transient failure)`, `down (≥3 consecutive failures)`; `last_change_ts` updates only on transitions

8) Anomaly detector knobs enforced
- Type: integration
- Evidence: `tests/integration/anomaly_knobs.rs` feeds series to trigger `ewma_3sigma (α=0.3, warmup N=20, min window 5)` and `poisson (rate×3 for ≥2 contiguous 60s buckets)`; anomalies visible ≤ 10s

9) Backpressure and memory guardrails enforced
- Type: integration
- Evidence: `tests/integration/backpressure.rs` floods metrics to overflow ring (10k/stream) and exceed soft 250MB RSS; asserts `dropped_count>0`, sampler cadence slows to 4s, `health_state` warning emitted, RSS stabilizes < cap

10) Resilience: sampler errors non‑fatal; startup spec error fatal
- Type: integration
- Evidence: `tests/integration/resilience.rs` forces sampler timeouts/backoffs → process continues with `reason` fields; invalid startup spec → exit code non‑zero