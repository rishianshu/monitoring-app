## `runs/jdbc-dataset-freshness-hive-singlestore-v0-1/RUNCARD.md`

```markdown
# Run Card — jdbc-dataset-freshness-hive-singlestore-v0-1

ROLE: Developer Agent (follow docs/meta/AGENT_CODEX.md)

SLUG: jdbc-dataset-freshness-hive-singlestore-v0-1

SCOPE: Implement JDBC-driven dataset freshness for Hive/SingleStore with spec-first declarations, DuckDB persistence, TUI Freshness panel, CLI command, thresholds, atomic hot-reload, and air-gapped enforcement. Implement only what’s required to satisfy `intents/jdbc-dataset-freshness-hive-singlestore-v0-1/ACCEPTANCE.md`. No YARN/Informatica/Tier‑2/Outbox/PDP.

INPUTS:
- intents/jdbc-dataset-freshness-hive-singlestore-v0-1/INTENT.md
- intents/jdbc-dataset-freshness-hive-singlestore-v0-1/SPEC.md
- intents/jdbc-dataset-freshness-hive-singlestore-v0-1/ACCEPTANCE.md
- docs/meta/*
- runs/jdbc-dataset-freshness-hive-singlestore-v0-1/{PLAN.md,LOG.md,QUESTIONS.md,DECISIONS.md,TODO.md}

OUTPUTS:
- runs/jdbc-dataset-freshness-hive-singlestore-v0-1/PLAN.md
- runs/jdbc-dataset-freshness-hive-singlestore-v0-1/LOG.md
- runs/jdbc-dataset-freshness-hive-singlestore-v0-1/QUESTIONS.md
- runs/jdbc-dataset-freshness-hive-singlestore-v0-1/DECISIONS.md
- runs/jdbc-dataset-freshness-hive-singlestore-v0-1/TODO.md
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
- Append a line to stories/jdbc-dataset-freshness-hive-singlestore-v0-1/STORY.md

GUARDRAILS:
- Do not modify *_custom.* files or // @custom blocks
- Keep `make ci-check` ≤ 8 minutes; fail-closed on ambiguity
- Keep commits ≤ ~150 LOC; reference acceptance ID

TASKS FOR THIS RUN:
- Extend config loader to parse FreshnessSpec v1
- Implement `connectors/jdbc-hive` and `connectors/jdbc-singlestore` freshness samplers
- For this slug, expose mock freshness providers driven by fixtures; leave native HS2/MySQL feature flags stubbed.
- Add DuckDB DDL for `dataset_freshness` and `dataset_latest`; write observations and upserts
- Implement TUI Freshness panel (sorting + diff-since)
- Add CLI `ops freshness` with `--dataset`, `--since`, `--json`
- Wire RulesSpec thresholds to status mapping; manage `last_change_ts`
- Implement atomic hot‑reload reconcile for dataset monitors
- Add integration tests AC1–AC10; ensure air‑gap and perf budgets

ENV / NOTES:
- No WAN egress beyond TopologySpec endpoints
- Reuse existing DuckDB access mode from previous slug (CLI or FFI)
```
