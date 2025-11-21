## `runs/yarn-spark-job-health-v0-1/RUNCARD.md`

```markdown
# Run Card — yarn-spark-job-health-v0-1

ROLE: Developer Agent (follow docs/meta/AGENT_CODEX.md)

SLUG: yarn-spark-job-health-v0-1

SCOPE: Implement YARN job health (incl. Spark apps) with spec-first monitors, mock ResourceManager access, DuckDB persistence, TUI panel, CLI command, RulesSpec thresholds, atomic hot-reload, and air-gapped enforcement. Implement only what’s required to satisfy `intents/yarn-spark-job-health-v0-1/ACCEPTANCE.md`. No Spark History Server, no Tier‑2/LLM, no Outbox/Checker, no PDP.

INPUTS:
- intents/yarn-spark-job-health-v0-1/INTENT.md
- intents/yarn-spark-job-health-v0-1/SPEC.md
- intents/yarn-spark-job-health-v0-1/ACCEPTANCE.md
- docs/meta/*
- runs/yarn-spark-job-health-v0-1/{PLAN.md,LOG.md,QUESTIONS.md,DECISIONS.md,TODO.md}

OUTPUTS:
- runs/yarn-spark-job-health-v0-1/PLAN.md
- runs/yarn-spark-job-health-v0-1/LOG.md
- runs/yarn-spark-job-health-v0-1/QUESTIONS.md
- runs/yarn-spark-job-health-v0-1/DECISIONS.md
- runs/yarn-spark-job-health-v0-1/TODO.md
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
- Append a line to stories/yarn-spark-job-health-v0-1/STORY.md

GUARDRAILS:
- Do not modify *_custom.* files or // @custom blocks
- Keep `make ci-check` ≤ 8 minutes; fail‑closed on ambiguity
- Keep commits ≤ ~150 LOC; reference acceptance ID

TASKS FOR THIS RUN:
- Extend config loader to parse JobHealthSpec v1
- Implement mock RM connector and fixtures; sampler computes wait_s/duration_s; write DuckDB rows
- Implement TUI Jobs panel (filters + worst-first ordering)
- Add CLI `ops yarn jobs` with `--state`, `--queue`, `--since`, `--json`
- Wire RulesSpec to status mapping and `last_change_ts`
- Implement atomic hot‑reload reconcile for monitors
- Add integration tests AC1–AC10; ensure air‑gap and perf budgets

ENV / NOTES:
- No WAN egress beyond TopologySpec endpoints
- Reuse DuckDB access mode from earlier slug (CLI or FFI)
```
