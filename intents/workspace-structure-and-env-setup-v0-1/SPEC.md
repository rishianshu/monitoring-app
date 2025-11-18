## `intents/workspace-structure-and-env-setup-v0-1/SPEC.md`

```markdown
# SPEC — Workspace Structure & Env Setup v0.1

## Problem
Engineers need a single, product‑centric entry point to the Monitoring App: what it is, how to install dependencies, how the code is organized, and how to build/run quickly—without reading governance docs.

## Interfaces / Contracts
- Files created:
  - `README.md` (root) with mandatory product sections:
    - "What it does (today)"
    - "Architecture & modes"
    - "Prerequisites"
    - "Quickstart"
    - "Configuration"
    - "Project layout"
    - "Build, test, run"
    - "Troubleshooting"
    - "Roadmap"
  - `tools/schema_lint.sh` — POSIX sh; returns nonzero if any required README marker or slug artifact is missing.
  - `scripts/env_check.sh` — POSIX sh; prints versions of common tools (rustc, make, node, duckdb, jq, yq).
  - `Makefile` — exposes `ci-check` that runs the schema linter.
  - `configs/topology.yaml`, `configs/rules.yaml` — minimal examples (YAML).
- Exit codes:
  - `tools/schema_lint.sh`: 0 = all checks pass; 1 = at least one missing marker/artifact.
  - `make ci-check`: mirrors the linter exit code.
- Error model:
  - Missing files/markers → stderr lines naming the missing marker/file; nonzero exit.

## Data & State
- No runtime state; this slug only adds docs and scripts.
- Example config files are static samples for local runs.

## Constraints
- `make ci-check` must finish < 120s on a clean machine.
- Scripts must be POSIX sh compatible (no bash‑isms).

## Acceptance Mapping
- AC1 → unit: linter greps for required README markers.
- AC2 → unit: `time make ci-check` wall‑clock < 120s; nonzero on failures.
- AC3 → unit: `shellcheck` is optional; we require POSIX compliance (no arrays, no `[[ ]]`).
- AC4 → unit: `scripts/env_check.sh` prints at least OS and `make`/`rustc` (or “missing”).
- AC5 → unit: `yamllint` optional; we at least ensure the example files exist and are non‑empty.

## Risks / Open Questions
- R1: Developer environments vary (macOS/Linux). Mitigation: plain POSIX sh and minimal tool usage.
- Q1: Should we pin Rust/Node versions now? (Defer; print detected versions only.)
```

---

