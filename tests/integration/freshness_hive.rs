use anyhow::Result;
use ma_integration_tests::{wait_for_dataset_event, FreshnessEnv};
use tokio::time::Duration;

#[tokio::test]
async fn hive_datasets_emit_freshness_records() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-hive
    service_id: svc-hive
    kind: hive
    database: ops
    table: fact_orders
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    env.write_fixtures(
        r#"v: 1
datasets:
  - id: ds-hive
    sequence:
      - max_ts: "2024-11-19T10:00:00Z"
        rowcount: 1000
"#,
    );
    let runtime = env.start_runtime().await?;
    let record =
        wait_for_dataset_event(&runtime.handle(), "ds-hive", Duration::from_secs(5)).await?;
    assert_eq!(record.dataset_id, "ds-hive");
    assert_eq!(record.service_id, "svc-hive");
    assert_eq!(record.kind, "hive");
    assert_eq!(record.rowcount, 1000);
    Ok(())
}
