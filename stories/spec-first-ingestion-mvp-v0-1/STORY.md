# STORY — spec-first-ingestion-mvp-v0-1

## 2025-11-18T22:08 local
- Run blocked awaiting guidance on whether to bootstrap a brand-new Rust workspace vs. import existing Tier-1 agent sources; repo currently only has governance docs + shell scripts.

## 2025-11-18T22:23 local
- Bootstrap plan approved; recorded ADR-0001 defining the repo-level Rust workspace + ci-check wiring.
- Created Cargo workspace with apps/agent, core/store-duckdb/tui/rules crates, connector crates, and integration test harness skeleton for AC1–AC10.
- Updated README + Makefile so `make ci-check` runs schema lint + cargo fmt/test successfully.

## 2025-11-18T23:22 local
- Added runtime/spec/loading/storage/TUI scaffolding plus connectors and ci wiring, but `duckdb` crate fails to compile (arrow `quarter()` ambiguity). Filed QUESTION #2 requesting guidance on patching or alternative storage so we can proceed with AC1/AC4 implementation.

## 2025-11-18T23:46 local
- Recorded ADR-0002 to fallback on DuckDB CLI (pinned v1.4.2) and added a store access-mode abstraction.
- Implemented CLI-backed store session with persistent process, updated runtime/README/decisions, and verified `make ci-check` succeeds again.
