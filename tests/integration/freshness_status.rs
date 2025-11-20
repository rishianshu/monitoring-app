use anyhow::Result;
use chrono::Duration;
use ma_integration_tests::{wait_for_dataset_event, FreshnessEnv};
use tokio::time::Duration as TokioDuration;

#[tokio::test]
async fn threshold_rules_map_to_status_and_last_change() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_rules(
        r#"thresholds:
  - name: lag_critical
    match: { dataset_id: ds-status }
    metric: lag_s
    window: 0s
    rule: value > 120
    severity: critical
  - name: lag_warning
    match: { dataset_id: ds-status }
    metric: lag_s
    window: 0s
    rule: value > 60
    severity: warning
anomaly: []
"#,
    );
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-status
    service_id: svc-hive
    kind: hive
    database: ops
    table: status
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    env.write_fixtures(
        r#"v: 1
datasets:
  - id: ds-status
    sequence:
      - max_ts: "2024-01-01T00:00:00Z"
        rowcount: 1
"#,
    );
    let runtime = env.start_runtime().await?;
    let record =
        wait_for_dataset_event(&runtime.handle(), "ds-status", TokioDuration::from_secs(5)).await?;
    assert_eq!(record.status, "red");
    let delta = record.ts - record.last_change_ts;
    assert!(delta < Duration::seconds(1));
    Ok(())
}
