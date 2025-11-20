# Plan

1. Extend specs/runtime/store to handle FreshnessSpec datasets, JDBC samplers (hive + singlestore), and duckdb persistence + in-memory cache for TUI/CLI.
2. Enhance TUI + CLI to surface dataset freshness (panel, diff, `ops freshness` command).
3. Build acceptance-focused integration tests for spec loading, samplers, CLI, thresholds, hot-reload, airgap, perf, and store reads.
