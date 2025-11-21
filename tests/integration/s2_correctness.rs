use anyhow::Result;
use chrono::{DateTime, Utc};
use ma_integration_tests::{native_connectors_with_replay, wait_for_dataset_event, FreshnessEnv};
use std::fs;
use tokio::time::Duration;

#[tokio::test]
async fn native_replay_matches_recordings() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-fresh
    service_id: svc-singlestore
    kind: singlestore
    database: ops
    table: event_log
    ts_expr: ingested_at
    poll_every: 15s
"#,
    );
    env.write_fixtures("v: 1\ndatasets: []\n");
    let replay_path = env.tmp_path().join("s2-correctness.yaml");
    fs::write(
        &replay_path,
        r#"v: 1
datasets:
  - id: ds-fresh
    sequence:
      - max_ts: "2025-11-21T02:34:56Z"
        rowcount: 54321
"#,
    )?;
    env.write_connectors(&native_connectors_with_replay(&replay_path));
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    let record = wait_for_dataset_event(&handle, "ds-fresh", Duration::from_secs(5)).await?;
    let expected_ts = DateTime::parse_from_rfc3339("2025-11-21T02:34:56Z")?
        .with_timezone(&Utc);
    assert_eq!(record.rowcount, 54_321);
    assert_eq!(record.max_ts, expected_ts);
    Ok(())
}
