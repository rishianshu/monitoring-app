# TODO

- [x] Fix `mysql_async` build/runtime issues in `ma-connector-jdbc-singlestore-native` (timeouts, TLS, credential chain wiring).
- [x] Wire `connectors.yaml` + `FreshnessSources` so runtimes can select native vs mock providers per dataset (with hot reload + jitter/backoff).
- [x] Implement record/replay fixtures and ensure CLI/runtime accept `--freshness-fixtures`/`--connectors` simultaneously.
- [x] Add integration suites for AC1–AC10 (bootstrap, correctness, CLI/TUI, perf, air-gap, creds, TLS, resilience, governance) and keep `make ci-check` ≤8m.
