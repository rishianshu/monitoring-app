# Monitoring App

A **CLI‑first, air‑gap‑friendly monitoring companion** for Data & Analytics platforms.
It gathers facts (metrics/logs/status), highlights anomalies, and gives L1/L2 engineers
a fast, terminal‑native view of environment health — even when you have **no GUI**.

- **Targets (MVP):** Informatica (logs + repo DB), Cloudera (Hive/Impala, YARN), SingleStore.
- **Mode:** Spec‑first ingestion (no discovery required), optional discovery later.
- **Storage:** Local DuckDB (hot) + Parquet spill (warm) to keep queries fast and portable.
- **UX:** TUI dashboards + CLI commands; optional read‑only web/desktop/mobile viewers later.
- **Safety:** Read‑only probes; zero‑egress profile for air‑gapped sites.

---

## 1) Architecture (at a glance)

```

+--------------------+           +----------------------+
|  Tier-1 Agent      |           |   (Optional) Tier-2  |
|  - TUI/CLI         |  Outbox   |   Enrichers/Workspace|
|  - Parsers/Probes  +---------->+  (RCA, summaries)    |
|  - DuckDB/Parquet  |           |   Proposals only     |
+---------+----------+           +----------+-----------+
|                                 ^
| (Spec-bound)                    |
v                                 |
Targets: Hive/Impala, YARN, SingleStore, Informatica

```

**Spec‑first:** Metric ingestion runs purely from a `TopologySpec` + `RulesSpec`.  
**Discovery (optional):** Can draft a spec; ingestion always uses the spec as the contract.

---

## 2) What you can do today (MVP)

- **TUI Overview**: health tiles, freshness for key tables, YARN queue health, SingleStore replication lag.
- **Spec‑only ingestion**: start the agent with a spec and get real‑time status with zero discovery.
- **Parsers**: transform Informatica workflow/session logs into structured events.
- **Anomalies**: EWMA/z‑score bands, Poisson spikes for error bursts.
- **Spill/Replay**: survive restarts and bursts; keep queries fast.

---

## 3) Repo Layout (code organization)

```

apps/
agent/                 # Tier-1 Rust binary (CLI/TUI + runtime)
crates/
core/                  # scheduling, config, hot-reload, profiles
store-duckdb/          # DuckDB access + Parquet spill/replay
tui/                   # Ratatui UI components + keybinds
rules/                 # RulesSpec evaluation, thresholds, anomalies
parsers/               # Regex/spec engines; Informatica adapters
connectors/
os-metrics/          # CPU/MEM/IO samplers
jdbc-hive/           # freshness via HiveServer2
jdbc-singlestore/    # replication lag + row deltas
yarn/                # YARN queue/app status
outbox-fs/             # (later) bundle writer (FS)
pdp-facade/            # (later) RBAC/RLS filter injection
configs/
examples/              # sample TopologySpec/RulesSpec
scripts/
doctor.sh              # quick env & target checks (optional)
Makefile                 # build/test run targets

````

> If some crates don’t exist yet, they are **planned** in this shape so you can browse the code by concern:
> runtime (apps/agent) → domain (crates/*) → connectors (crates/connectors/*).

---

## 4) Prerequisites

**Required for the agent**
- **Rust** (stable) via `rustup`
- **Make** (or run Cargo directly)
- **curl**, **jq** (for scripts/doctor & quick checks)

**Recommended for connectors**
- **OpenJDK 17+** if you plan to use JDBC drivers that require a JVM (some Hive/Impala setups)
- **SingleStore/MySQL client libs** (optional; native driver route)
- **Network access** to your targets (Hive HS2, YARN RM, SingleStore, Informatica repo DB)

> Strategy note: connectors can be native (e.g., MySQL) or via JDBC/JNI where appropriate. Start with what your environment supports.

---

## 5) Quick Start

```bash
# 0) Check tools
rustc --version
make --version

# 1) Clone and build the agent
make build-agent          # or: cargo build -p agent --release

# 2) Prepare config
cp -r configs/examples ./local-config

# 3) Run (spec-only mode)
./target/release/agent \
  --config ./local-config \
  --profile tiny

# 4) Open the TUI
# The agent starts in TUI mode by default; press (?) for keybinds.
````

**Profiles**

* `tiny`: spec-only ingestion, EWMA anomalies, no discovery, no Outbox
* `small`: + change-point detectors, discovery draft (opt-in), diff view
* `medium+`: adds outbox, PDP, reporting, etc. (future slugs)

---

## 6) Configuration (Specs)

**TopologySpec — minimal example**

```yaml
v: 1
nodes:
  - id: hs2-01
    labels: { env: prod, team: finops }
    services:
      - id: svc-hive
        kind: hive
        endpoint: jdbc:hive2://hs2-01:10000/default
  - id: mem-agg-01
    labels: { env: prod, team: finops }
    services:
      - id: svc-memsql
        kind: singlestore
        endpoint: jdbc:mysql://mem-agg-01:3306
```

**RulesSpec — minimal example**

```yaml
thresholds:
  - name: hive_partition_freshness
    match: { service: hive, dataset: sales_daily }
    metric: partition.max_ts
    window: 1d
    rule: now() - value > 90m
    severity: critical
anomaly:
  - name: yarn_queue_latency
    source: yarn
    metric: queue.latency_ms
    window: 30m
    detector: ewma_3sigma
```

Point the agent at these files with `--config /path/to/dir`.

---

## 7) Common CLI/TUI actions

```bash
# status / dashboards
ops status
ops freshness --table sales_daily
ops yarn --queue analytics
ops memsql --replication

# load or swap specs on the fly (hot-reload)
ops topo load ./local-config/topology.yaml
ops rules load ./local-config/rules.yaml

# debug / explain
ops explain --query freshness
```

> In TUI: use `←/→` to switch panels, `f` to filter, `d` to see “what changed”, `?` for help.

---

## 8) Build, Test, Lint

```bash
# build the agent
make build-agent     # cargo build -p agent --release

# unit & integration tests
make test            # cargo test --workspace

# format & lint
make fmt             # cargo fmt --all
make lint            # cargo clippy --workspace -D warnings

# quick environment/targets check (if provided)
make doctor          # scripts/doctor.sh (env & endpoint reachability)
```

**Testing approach**

* **Unit** tests for rules/parsers/connectors.
* **Integration** tests for ingestion → store → TUI data path.
* **Golden logs** for Informatica parser stability.

---

## 9) Environments & Profiles

* **Air‑gapped**: run with `--profile tiny`; disable discovery; no network egress other than target endpoints.
* **Dev**: enable extra logs `RUST_LOG=info` and run with `--trace` for sampler timings.
* **Scale**: add more agents per domain (ETL/YARN/DB) and enable Parquet spill.

---

## 10) Security notes (short)

* The agent is **read‑only**; it does not issue writes to targets.
* Zero‑egress profile available (no outbound other than your endpoints).
* RBAC/row‑level security is part of later slugs; for now, a **dev‑only** mode is used.

---

## 11) Troubleshooting

* **Spec won’t load** → run `ops topo validate` and `ops rules validate` to see field errors.
* **No metrics** → confirm network to HS2/YARN/MemSQL and credentials.
* **Slow queries** → ensure Parquet spill is on; confirm DuckDB is using the release build.

---

## 12) Roadmap (high level)

* Add Hive/SingleStore freshness samplers, YARN health (MVP slugs)
* FS Outbox + Checker approvals (governance)
* Tier‑2 enrichers (RCA/forecasting/summaries) — proposals only
* PDP/RBAC with label‑based row/column filtering
* Optional read‑only web/desktop/mobile relays

> For engineering governance (schemas, agent roles, run cards), see the internal meta docs.

