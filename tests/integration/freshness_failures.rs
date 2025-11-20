use anyhow::Result;
use ma_integration_tests::{wait_for_dataset_event, FreshnessEnv};
use tokio::time::Duration;

#[tokio::test]
async fn sampler_failures_mark_unknown_status() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-fail
    service_id: svc-hive
    kind: hive
    database: ops
    table: ds_fail
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    env.write_fixtures("v: 1\ndatasets: []\n");
    let runtime = env.start_runtime().await?;
    let record =
        wait_for_dataset_event(&runtime.handle(), "ds-fail", Duration::from_secs(5)).await?;
    assert_eq!(record.dataset_id, "ds-fail");
    assert_eq!(record.status, "unknown");
    assert!(record.reason.unwrap().contains("dataset not found"));
    Ok(())
}
