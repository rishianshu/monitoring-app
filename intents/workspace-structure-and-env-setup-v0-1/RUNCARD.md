## `runs/workspace-structure-and-env-setup-v0-1/RUNCARD.md`

```markdown
# Run Card — workspace-structure-and-env-setup-v0-1

ROLE: Developer Agent (follow docs/meta/AGENT_CODEX.md)

SLUG: workspace-structure-and-env-setup-v0-1

SCOPE: Add a product-first README for the Monitoring App, a fast `ci-check`, and minimal env scripts/configs so engineers can build and run locally without touching governance docs. Implement only what’s required to satisfy `intents/workspace-structure-and-env-setup-v0-1/ACCEPTANCE.md`. No extra features.

INPUTS:
- intents/workspace-structure-and-env-setup-v0-1/INTENT.md
- intents/workspace-structure-and-env-setup-v0-1/SPEC.md
- intents/workspace-structure-and-env-setup-v0-1/ACCEPTANCE.md
- docs/meta/*    # schemas & contracts (read-only)
- runs/workspace-structure-and-env-setup-v0-1/{PLAN.md,LOG.md,QUESTIONS.md,DECISIONS.md,TODO.md}

OUTPUTS:
- README.md (root) with required product sections
- Makefile (target: ci-check)
- tools/schema_lint.sh (POSIX sh)
- scripts/env_check.sh (POSIX sh)
- configs/topology.yaml and configs/rules.yaml (examples)
- All acceptance checks green

LOOP:
Plan → Implement → Test → Patch → Heartbeat (≤ ~150 LOC per commit, reference AC#).

HEARTBEAT:
Append to LOG.md every 10–15 min: {timestamp, done, next, risks}.

STOP WHEN:
- All acceptance checks pass, OR
- A blocking question is logged in QUESTIONS.md and STATE=blocked.

POST-RUN:
Update sync/STATE.md Last Run; add a line to stories/workspace-structure-and-env-setup-v0-1/STORY.md.

GUARDRAILS:
- Do not modify docs/meta/* files.
- Keep `ci-check` runtime < 120s.
- POSIX sh only (no `[[ ]]`, no arrays).
- Fail-closed on ambiguity (nonzero exit from linter if uncertain).

TASKS FOR THIS RUN:
1) Create/replace root README.md with the Monitoring App product sections (exact markers in SPEC).
2) Add tools/schema_lint.sh to check markers + slug artifacts; ensure POSIX sh and nonzero exit on failure.
3) Add Makefile with `ci-check` target that invokes the linter.
4) Add scripts/env_check.sh to print OS + tool versions (“missing” if not found).
5) Add minimal configs/topology.yaml and configs/rules.yaml (YAML); ensure files are non-empty.
6) Run `make ci-check`; verify success; remove one marker; verify failure; restore and commit.

ENV / NOTES:
- macOS/Linux (POSIX sh). No network calls needed. Keep changes small and testable.
```

