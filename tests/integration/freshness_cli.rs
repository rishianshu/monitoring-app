use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use ma_core::DatasetFreshnessRecord;
use ma_integration_tests::FreshnessEnv;
use serde_json::Value;
use std::process::Command;

#[tokio::test]
async fn ops_freshness_outputs_table_and_json() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-cli
    service_id: svc-hive
    kind: hive
    database: ops
    table: cli_table
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    env.write_fixtures(
        r#"v: 1
datasets:
  - id: ds-cli
    sequence:
      - max_ts: "2024-11-19T12:00:00Z"
        rowcount: 10
"#,
    );
    seed_duckdb(env.duckdb_path(), sample_record())?;
    let table = env.run_cli_freshness(&["--dataset", "ds-cli", "--since", "4h"])?;
    assert!(table.contains("ds-cli"));
    assert!(table.contains("status"));

    let json = env.run_cli_freshness(&["--json", "--since", "4h"])?;
    let parsed: Vec<Value> = serde_json::from_str(&json)?;
    assert!(!parsed.is_empty());
    assert_eq!(parsed[0]["dataset_id"], "ds-cli");
    Ok(())
}

fn sample_record() -> DatasetFreshnessRecord {
    let ts = Utc::now();
    DatasetFreshnessRecord {
        ts,
        dataset_id: "ds-cli".into(),
        service_id: "svc-hive".into(),
        kind: "hive".into(),
        max_ts: ts,
        lag_s: 60,
        rowcount: 10,
        status: "green".into(),
        reason: None,
        last_change_ts: ts,
        tags: Default::default(),
    }
}

fn seed_duckdb(path: &std::path::Path, record: DatasetFreshnessRecord) -> Result<()> {
    let ddl = r#"
CREATE TABLE IF NOT EXISTS dataset_freshness (
    ts TIMESTAMP,
    dataset_id TEXT,
    service_id TEXT,
    kind TEXT,
    max_ts TIMESTAMP,
    lag_s BIGINT,
    rowcount BIGINT,
    status TEXT,
    reason TEXT,
    last_change_ts TIMESTAMP,
    tags JSON
);
CREATE TABLE IF NOT EXISTS dataset_latest (
    dataset_id TEXT PRIMARY KEY,
    service_id TEXT,
    kind TEXT,
    max_ts TIMESTAMP,
    lag_s BIGINT,
    rowcount BIGINT,
    status TEXT,
    reason TEXT,
    last_change_ts TIMESTAMP,
    updated_ts TIMESTAMP,
    tags JSON
);
"#;
    let insert = format!(
        "INSERT INTO dataset_freshness (ts, dataset_id, service_id, kind, max_ts, lag_s, rowcount, status, reason, last_change_ts, tags) VALUES ('{ts}', '{dataset}', '{service}', '{kind}', '{max_ts}', {lag}, {rows}, '{status}', NULL, '{last_change}', '{{}}');
INSERT INTO dataset_latest (dataset_id, service_id, kind, max_ts, lag_s, rowcount, status, reason, last_change_ts, updated_ts, tags) VALUES ('{dataset}', '{service}', '{kind}', '{max_ts}', {lag}, {rows}, '{status}', NULL, '{last_change}', '{ts}', '{{}}');",
        ts = record.ts.to_rfc3339(),
        dataset = record.dataset_id,
        service = record.service_id,
        kind = record.kind,
        max_ts = record.max_ts.to_rfc3339(),
        lag = record.lag_s,
        rows = record.rowcount,
        status = record.status,
        last_change = record.last_change_ts.to_rfc3339(),
    );
    let sql = format!("BEGIN;{ddl}{insert}COMMIT;");
    let output = Command::new("duckdb")
        .arg(path)
        .arg("--batch")
        .arg("-c")
        .arg(&sql)
        .output()
        .context("duckdb CLI missing for CLI test")?;
    if !output.status.success() {
        return Err(anyhow!(
            "duckdb seed failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(())
}
