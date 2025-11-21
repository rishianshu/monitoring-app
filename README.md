# Monitoring App

The Monitoring App is a CLI- and TUI-first companion for data platform operators. It ingests
metrics, logs, and workflow facts from bounded specs so engineers can see cluster health,
SLAs, and anomalies even in air-gapped environments.

## What it does (today)
- Executes spec-bound ingestion for Informatica, Cloudera (Hive/Impala, YARN), and SingleStore.
- Stores facts in local DuckDB with Parquet spill so queries stay fast and portable.
- Exposes a terminal UI with health tiles, freshness summaries, and anomaly callouts.
- Ships read-only probes so operators can inspect production estates without risking writes.

## Architecture & modes
- **Spec-first pipeline**: ingestion always follows a checked-in `TopologySpec` + `RulesSpec`.
- **Tier-1 agent**: Rust binary with parsers, probes, and DuckDB/Parquet storage.
- **Optional tier-2 enrichers**: proposal-only for RCA, summarization, and approvals.
- **Modes**: `tiny` (spec-only, air-gapped), `small` (adds anomaly detectors), `medium+`
  (future: outbox, PDP, reporters). The CLI defaults to TUI dashboards but can run headless.

## Prerequisites
- Rust toolchain via `rustup` (stable channel).
- `make` for invoking project tasks.
- `curl`, `jq`, and `yq` for scripting helpers.
- `duckdb` CLI (v1.4.x) for the storage backend; install via `brew install duckdb` on macOS.
- Optional: `node`, `duckdb` CLI, and OpenJDK 17+ if you plan to exercise JDBC connectors.
Run `./scripts/env_check.sh` to print what is installed vs missing on your machine.

## Quickstart
1. Install prerequisites (Rust, make, jq, yq).
2. Clone the repository and enter it.
3. Run `./scripts/env_check.sh` to confirm toolchain availability.
4. Create a working config folder and copy the samples (edit them for your estate):
   ```bash
   mkdir -p local-config
   cp configs/topology.yaml local-config/topology.yaml
   cp configs/rules.yaml local-config/rules.yaml
   cp configs/freshness.yaml local-config/freshness.yaml
   cp configs/jobs.yaml local-config/jobs.yaml
   ```
5. Build the agent with `cargo build -p ma-agent --release`.
6. Launch the agent with the sample specs + fixtures (press `q` to exit the TUI):
   ```bash
   ./target/release/ma-agent \
     --topology configs/examples/topology.yaml \
     --rules configs/examples/rules.yaml \
     --freshness configs/examples/freshness.yaml \
     --freshness-fixtures configs/examples/freshness.fixtures.yaml \
     --jobs configs/examples/jobs.yaml \
     --yarn-fixtures configs/examples/yarn.fixtures.yaml \
     --duckdb monitoring.duckdb
   ```
   Replace the `configs/examples/*.yaml` files with your own specs when pointing at
   non-mock environments.

## Configuration
- `configs/topology.yaml` describes monitored nodes, services, and connection endpoints.
- `configs/rules.yaml` captures freshness/anomaly logic per service or dataset.
- `configs/freshness.yaml` (FreshnessSpec) declares Hive/SingleStore dataset monitors.
- `configs/jobs.yaml` (JobHealthSpec) declares YARN job monitors (queues, app types, poll cadence).
- Optional fixture files (`configs/examples/freshness.fixtures.yaml`, `configs/examples/yarn.fixtures.yaml`)
  provide deterministic mock data for local testing; pass them via
  `--freshness-fixtures` and `--yarn-fixtures`.
- Specs are versioned text; you can run diffs in review tools before rollout.

### CLI utilities
- `ma-agent ops freshness [--dataset <id>] [--since 1h] [--json]` reads `dataset_latest`
  from DuckDB and prints freshness lag + status per dataset.
- `ma-agent ops yarn jobs [--state RUNNING] [--queue root.default] [--since 2h] [--json]`
  queries `yarn_latest` to summarize queue wait + state, matching AC3.

### TUI shortcuts
- `f` cycles queue filters for the Jobs panel, `t` cycles appType filters, `d` toggles
  the freshness diff window, and `q`/`Esc` exits the UI. The Jobs panel orders workloads
  worst-first (failures → yellow → unknown → green).

## Project layout
```
README.md              # Product overview + operator playbook
Makefile               # Fast ci-check that runs schema linting + cargo checks
Cargo.toml             # Rust workspace manifest (apps/agent + crates/*)
apps/agent             # Tier-1 binary crate (ma-agent)
crates/
  core/                # runtime + config primitives
  store-duckdb/        # DuckDB persistence glue
  tui/                 # Ratatui/terminal rendering helpers
  rules/               # Spec + anomaly evaluation helpers
  connectors/
    os-metrics/        # Local sampler for CPU/MEM/IO/NET
    jdbc-ping/         # Endpoint liveness/latency probes
scripts/
  env_check.sh         # Toolchain + OS probe
  *.sh                 # Run orchestration helpers (start_run, end_run, etc.)
tools/
  schema_lint.sh       # Ensures README markers + slug files exist
runs/<slug>/           # Plans, logs, and decisions per feature
intents/<slug>/        # Specs + acceptance owned by governance
tests/integration      # Acceptance suites (AC1–AC10 scaffolds)
```

## Build, test, run
- `make ci-check` runs the schema linter plus `cargo fmt --check` and `cargo test --workspace`.
- Use `cargo build` / `cargo test` on actual components once they land in the repo.
- For environment smoke tests, rerun `./scripts/env_check.sh` after changing machines.
- To simulate ingestion locally, pass your edited specs via `--config` when starting the agent.

## Troubleshooting
- **Missing tools:** run `./scripts/env_check.sh`; install anything reported as `missing`.
- **Linter failures:** check README section headers or ensure config files still exist.
- **Spec errors:** validate YAML with `yq`/`yamllint` and dry-run ingestion with `--check`.
- **Slow queries:** enable Parquet spill and confirm you're on a release build of DuckDB.

## Roadmap
- Expand connectors (Hive freshness, SingleStore replication lag, YARN queue depth).
- Add Tier-2 enrichers for RCA, forecast, and approvals.
- Introduce PDP/RBAC filters with label-based policies.
- Ship optional read-only web/desktop relays fed by the CLI agent.
