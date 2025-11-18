- title: Workspace Structure & Env Setup v0.1
- slug: workspace-structure-and-env-setup-v0-1
- type: feature
- context: repo root; README.md; Makefile; tools/schema_lint.sh; scripts/env_check.sh; configs/
- why_now: Ensure a consistent, product-first workspace for the Monitoring App so future slugs run repeatably with clear prerequisites and fast checks.
- scope_in:
  - Create a product-first root README.md for the Monitoring App (no governance in README).
  - Add a Makefile target `ci-check` that lints the README for required product sections and verifies slug files exist.
  - Add `tools/schema_lint.sh` (POSIX sh) to check README markers and presence of this slug’s artifacts.
  - Add optional `scripts/env_check.sh` to print toolchain versions and common path issues.
  - Provide two example config files under `configs/` (TopologySpec, RulesSpec) for quick local runs.
- scope_out:
  - No agent/runtime code; no connectors; no UI.
  - Do not modify `docs/meta/*` schemas or execution contracts.
- acceptance:
  1. README contains the Monitoring App sections required below (markers present).
  2. `make ci-check` completes in < 2 minutes and fails on missing markers/artifacts.
  3. `tools/schema_lint.sh` is POSIX sh, exits nonzero on failures.
  4. `scripts/env_check.sh` runs and prints versions if available.
  5. Example `configs/topology.yaml` and `configs/rules.yaml` exist and validate YAML syntax.
- constraints:
  - Docs/scripts only; no network calls; keep `ci-check` under 120s on a clean machine.
- non_negotiables:
  - README must be Monitoring‑App focused (setup, deps, code layout, run paths).
  - No governance/process content in README; meta remains in `docs/meta/*`.
- refs:
  - docs/meta/AGENT_CHATGPT.md
  - docs/meta/AGENT_CODEX.md
  - docs/meta/INTENT.schema.md, SPEC.schema.md, RUNCARD.schema.md
  - docs/meta/PROMPT_TEMPLATES.md
- status: in-progress

