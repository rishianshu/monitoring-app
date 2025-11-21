# Acceptance Criteria

1) Provider mode switch to native-mysql works; default remains mock
- Type: integration
- Evidence: `tests/integration/s2_mode_switch.rs` toggles mode via config; hot-reload applies; default is mock

2) Correctness parity with recordings
- Type: integration
- Evidence: `tests/integration/s2_correctness.rs` runs native using replay fixtures; `max_ts` and `rowcount` match

3) Performance budget (query)
- Type: integration
- Evidence: `tests/integration/s2_perf.rs` p95 per-dataset query ≤ 1.5s with ≥ 100 datasets (fixtures)

4) Air-gapped egress
- Type: integration
- Evidence: `tests/integration/s2_airgap.rs` intercepts sockets; destinations ⊆ TopologySpec endpoints

5) Credentials chain & redaction
- Type: integration
- Evidence: `tests/integration/s2_creds_chain.rs` env/file/exec plugin resolution; secrets not printed; missing creds fail-closed

6) TLS posture verified
- Type: integration
- Evidence: `tests/integration/s2_tls.rs` CA success; invalid CA failure; `insecure_skip_verify=true` connects only when set

7) Failure taxonomy non-fatal
- Type: integration
- Evidence: `tests/integration/s2_failures.rs` simulates timeout/auth/sql_error; `status="unknown"` + `reason`; process continues

8) Backpressure and memory guardrails
- Type: integration
- Evidence: `tests/integration/s2_backpressure.rs` floods stream; `dropped_count_freshness>0`; RSS ≤ 350MB

9) Store hot-read budget
- Type: integration
- Evidence: `tests/integration/s2_store_read.rs` dashboard read (last 60m) p50 ≤ 100ms

10) Governance artifacts present
- Type: integration
- Evidence: `tests/integration/s2_governance.rs` verifies ADR exists and `sync/STATE.md` shows status=success
