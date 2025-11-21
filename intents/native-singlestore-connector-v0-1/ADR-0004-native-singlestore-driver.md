# ADR-0004 — Native SingleStore Connector, Auth, and TLS Posture

## Context
The SingleStore datasets currently reuse the mock freshness provider that feeds Hive/Spark tests.
That satisfied the freshness MVP, but production environments now need a real, read-only client that
can execute `MAX(ts)` queries with bounded latency, enforce air-gapped egress, and respect their
credential/TLS policies. We must add this native capability without breaking existing specs, CLI/TUI
contracts, or DuckDB store assumptions. CI still runs in fixture-only mode, so the design must
support deterministic record/replay to avoid networking in tests.

## Options
1. Keep the mock provider indefinitely and rely on offline exports for SingleStore parity.
2. Embed a generic JDBC/ODBC bridge and shell out to an external driver process.
3. Implement a native async MySQL-compatible connector (rustls + mysql_async) behind a
   `connectors.singlestore.mode` flag, with a credential chain, TLS configuration, bounded pool,
   and record/replay shim for CI.

## Decision
Adopt option 3.

- Add a new `configs/connectors.yaml` (loaded by `ma-agent --connectors`) with schema:
  - `v: 1`
  - `singlestore.mode ∈ {mock, native-mysql}` (default `mock`)
  - `singlestore.native.pool` (max connections, connect/query timeouts, jitter)
  - `singlestore.native.credentials` chain: env (`S2_DSN` or `S2_USER`/`S2_PASS`), file (YAML/JSON),
    exec plugin (command stdout JSON). Resolution order env → file → exec; failure redacts secrets.
  - `singlestore.native.tls` (`ca_file`, `insecure_skip_verify` default `false`)
  - `singlestore.native.record_replay` with `mode ∈ {off, replay}` and `fixtures_path` (CI loads
    JSON/YAML recordings so the native layer returns deterministic rows without sockets).
- Introduce `crates/connectors/jdbc-singlestore-native`:
  - Uses `mysql_async` with `rustls` for TLS, plus a fair `Pool`.
  - Executes the read-only freshness query (`SELECT MAX(ts), COUNT(*) FROM ... WHERE ...`) using the
    dataset’s `database/table/ts_expr` plus `FreshnessSpec.where`.
  - Applies jittered poll scheduling, 3-strikes backoff to 4× poll interval (cap 10m), and exposes a
    typed error taxonomy (`timeout`, `auth`, `sql_error`, `tls`).
  - When `record_replay.mode=replay`, serves rows from fixtures (shared format with the existing mock
    YAML) so CI never opens sockets; production can omit `replay` to hit real endpoints.
- Extend the runtime:
  - Load `connectors.yaml` into `SpecBundle`, watch it for hot-reload, and expose a
    `FreshnessSources` registry that holds both the legacy `MockFreshnessProvider` and the optional
    `SinglestoreNativeProvider`.
  - Update `DatasetSupervisor` to resolve each dataset’s service endpoint once, then route to native
    vs. mock based on `dataset.kind` + `connectors.singlestore.mode`. Hot-reload swaps providers
    atomically without restarting loops.
  - Wire new CLI flag `--connectors` (default `configs/connectors.yaml`) and propagate to
    `RuntimeOptions`.

## Consequences
- Default behavior (mock fixtures) stays untouched; operators opt into native mode by editing
  `connectors.yaml`.
- Native mode enforces the credential chain, TLS posture, and record/replay semantics required by
  acceptance criteria without altering FreshnessSpec/CLI/TUI schemas.
- CI gains deterministic AC suites that exercise both the mode switch and the error taxonomy while
  keeping air-gap guarantees.
- The runtime now watches a fifth config file (`connectors.yaml`); changes trigger atomic reloads
  alongside the existing specs.
