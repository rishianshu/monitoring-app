## `intents/workspace-structure-and-env-setup-v0-1/ACCEPTANCE.md`

```markdown
# Acceptance Criteria

1) Product-first README markers present
   - Type: unit
   - Evidence: `tools/schema_lint.sh` finds all:
     - "What it does (today)", "Architecture & modes", "Prerequisites",
       "Quickstart", "Configuration", "Project layout",
       "Build, test, run", "Troubleshooting", "Roadmap"

2) `ci-check` under 2 minutes and fails on missing markers
   - Type: unit
   - Evidence: `time make ci-check` < 120s; removing one marker causes nonzero exit

3) Linter is POSIX sh and returns nonzero on failure
   - Type: unit
   - Evidence: running `sh tools/schema_lint.sh` with a missing file exits with code 1

4) `scripts/env_check.sh` prints versions or “missing”
   - Type: unit
   - Evidence: `./scripts/env_check.sh` prints OS line and at least make/rustc detection

5) Example configs exist and are valid YAML (non-empty)
   - Type: unit
   - Evidence: `test -s configs/topology.yaml && test -s configs/rules.yaml`
```

---

