# Run Card — native-singlestore-connector-v0-1

ROLE: Developer Agent (follow docs/meta/AGENT_CODEX.md)

SLUG: native-singlestore-connector-v0-1

SCOPE: Implement a native, read-only SingleStore connector for dataset freshness behind a feature flag, with record/replay correctness, performance, air-gap, TLS, credentials chain, and resilience budgets. Implement only what’s required to satisfy `intents/native-singlestore-connector-v0-1/ACCEPTANCE.md`. Do not change public contracts (Specs/CLI/TUI/DDL).

INPUTS:
- intents/native-singlestore-connector-v0-1/INTENT.md
- intents/native-singlestore-connector-v0-1/SPEC.md
- intents/native-singlestore-connector-v0-1/ACCEPTANCE.md
- docs/meta/*
- runs/native-singlestore-connector-v0-1/{PLAN.md,LOG.md,QUESTIONS.md,DECISIONS.md,TODO.md}

OUTPUTS:
- runs/native-singlestore-connector-v0-1/PLAN.md
- runs/native-singlestore-connector-v0-1/LOG.md
- runs/native-singlestore-connector-v0-1/QUESTIONS.md
- runs/native-singlestore-connector-v0-1/DECISIONS.md
- runs/native-singlestore-connector-v0-1/TODO.md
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
- Append a line to stories/native-singlestore-connector-v0-1/STORY.md

GUARDRAILS:
- Do not modify *_custom.* files or // @custom blocks
- Keep `make ci-check` ≤ 8 minutes; fail‑closed on ambiguity
- Keep commits ≤ ~150 LOC; reference acceptance ID

TASKS FOR THIS RUN:
- Add ADR-0004 (driver/auth/TLS posture)
- Implement provider `mode=native-mysql` with pool, timeouts, backoff; keep `mock` default
- Implement credential provider chain and redaction
- Implement TLS config/validation and `insecure_skip_verify`
- Add Record/Replay fixture harness and provider shim for CI
- Wire into freshness sampler; preserve DDL and CLI/TUI behaviors
- Add integration tests for AC1–AC10; ensure perf and air-gap budgets

ENV / NOTES:
- No WAN egress beyond TopologySpec endpoints
- Store access mode remains DuckDB CLI (per ADR-0002)

