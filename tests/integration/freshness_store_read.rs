use anyhow::{Context, Result};
use chrono::{Duration as ChronoDuration, Utc};
use ma_core::{DatasetFreshnessRecord, Storage};
use ma_integration_tests::FreshnessEnv;
use ma_store_duckdb::{DuckDbStore, StoreMode};
use std::collections::BTreeMap;
use std::io::Write;
use std::process::{Command, Stdio};

#[tokio::test]
async fn duckdb_hot_path_reads_are_fast() -> Result<()> {
    let env = FreshnessEnv::new();
    let store = DuckDbStore::new(StoreMode::Cli, env.duckdb_path())?;
    store.init().await?;
    let now = Utc::now();
    for i in 0..5_000 {
        let ts = now - ChronoDuration::seconds(i as i64);
        let record = DatasetFreshnessRecord {
            ts,
            dataset_id: format!("ds-hist-{}", i % 10),
            service_id: "svc-hive".into(),
            kind: "hive".into(),
            max_ts: ts,
            lag_s: 60 + i as i64,
            rowcount: 100 + i as i64,
            status: "green".into(),
            reason: None,
            last_change_ts: ts,
            tags: BTreeMap::new(),
        };
        store.insert_dataset_freshness(&record).await?;
        store.upsert_dataset_latest(&record).await?;
    }
    drop(store);
    let cutoff = (now - ChronoDuration::minutes(60)).to_rfc3339();
    let statement = format!(
        ".timer on\nSELECT count(*) AS c FROM dataset_freshness WHERE ts >= TIMESTAMP '{}';",
        cutoff
    );
    let mut child = Command::new("duckdb")
        .arg(env.duckdb_path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    {
        let stdin = child.stdin.as_mut().context("duckdb stdin unavailable")?;
        stdin.write_all(b".timer on\n")?;
        stdin.write_all(statement.as_bytes())?;
        stdin.write_all(b"\n.exit\n")?;
    }
    let output = child.wait_with_output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "duckdb query failed: {stderr}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let timing_line = stdout
        .lines()
        .find(|line| line.contains("Run Time (s):"))
        .unwrap_or("");
    let mut runtime_s = 1.0;
    let tokens: Vec<_> = timing_line.split_whitespace().collect();
    if let Some(idx) = tokens.iter().position(|token| *token == "real") {
        runtime_s = tokens
            .get(idx + 1)
            .and_then(|val| val.parse().ok())
            .unwrap_or(1.0);
    }
    assert!(
        runtime_s < 0.3,
        "duckdb query runtime {}s exceeded target",
        runtime_s
    );
    Ok(())
}
