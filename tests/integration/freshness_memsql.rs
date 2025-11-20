use anyhow::Result;
use ma_integration_tests::{wait_for_dataset_event, FreshnessEnv};
use tokio::time::Duration;

#[tokio::test]
async fn singlestore_datasets_emit_records() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-memsql
    service_id: svc-singlestore
    kind: singlestore
    database: realtime
    table: orders_stream
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    env.write_fixtures(
        r#"v: 1
datasets:
  - id: ds-memsql
    sequence:
      - max_ts: "2024-11-19T10:30:00Z"
        rowcount: 42000
"#,
    );
    let runtime = env.start_runtime().await?;
    let record =
        wait_for_dataset_event(&runtime.handle(), "ds-memsql", Duration::from_secs(5)).await?;
    assert_eq!(record.dataset_id, "ds-memsql");
    assert_eq!(record.service_id, "svc-singlestore");
    assert_eq!(record.kind, "singlestore");
    assert_eq!(record.rowcount, 42000);
    Ok(())
}
