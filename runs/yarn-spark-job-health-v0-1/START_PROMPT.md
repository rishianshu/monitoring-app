You are AGENT_CODEX as defined in docs/meta/AGENT_CODEX.md.

Feature slug: yarn-spark-job-health-v0-1

Load and follow:
- docs/meta/AGENT_CODEX.md            # global engine rules (Boot, Loop, Guardrails bullets, Stop, Resume)
- runs/yarn-spark-job-health-v0-1/RUNCARD.md            # feature-specific workflow per RUN_CARD schema (v1)
- intents/yarn-spark-job-health-v0-1/INTENT.md          # what + context
- intents/yarn-spark-job-health-v0-1/SPEC.md            # domain logic
- intents/yarn-spark-job-health-v0-1/ACCEPTANCE.md      # definition of DONE (may change between runs)
- runs/yarn-spark-job-health-v0-1/{PLAN.md,LOG.md,TODO.md,QUESTIONS.md,DECISIONS.md}   # run state

Your behavior:
- Let AGENT_CODEX.md determine Boot / Loop / Stop / Resume semantics.
- Let RUNCARD.md determine all feature-specific execution steps:
  - INPUTS / OUTPUTS
  - LOOP / HEARTBEAT
  - STOP WHEN
  - POST-RUN actions
  - GUARDRAILS (custom blocks, ci-check budget, fail-closed)
  - TASKS FOR THIS RUN
  - ENV / NOTES
  - UI TESTING CONTRACT (browser-based tests; API-only does NOT satisfy e2e-ui acceptance)
- Treat INTENT.md / SPEC.md / ACCEPTANCE.md as authoritative requirements.
- Treat PLAN.md / LOG.md / TODO.md / QUESTIONS.md / DECISIONS.md as the current state.
- TODO.md may contain:
  • small items (≤15 min, no contract/schema change) → execute  
  • large items → record proposal in QUESTIONS.md and STOP

Re-parse ACCEPTANCE.md and TODO.md on every start or resume.

Do not ask for confirmation unless AGENT_CODEX.md or RUNCARD.md is missing or inconsistent.

Begin immediately. Remain in execution mode: only respond when you have recorded work (e.g., heartbeat updates, summaries of completed steps, blockers, or final results). Do not pause to re-confirm instructions unless a required artifact is missing or conflicting. Keep coding straight through until the slug is finished or truly blocked.
