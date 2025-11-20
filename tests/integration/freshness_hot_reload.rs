use anyhow::{anyhow, Result};
use ma_core::RuntimeEvent;
use ma_integration_tests::{wait_for_dataset_event, FreshnessEnv};
use tokio::time::{timeout, Duration};

#[tokio::test]
async fn dataset_set_reconciles_on_reload() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-old
    service_id: svc-hive
    kind: hive
    database: ops
    table: ds_old
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    env.write_fixtures(
        r#"v: 1
datasets:
  - id: ds-old
    sequence:
      - max_ts: "2024-11-19T10:00:00Z"
        rowcount: 10
  - id: ds-new
    sequence:
      - max_ts: "2024-11-19T10:05:00Z"
        rowcount: 11
"#,
    );
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    wait_for_dataset_event(&handle, "ds-old", Duration::from_secs(5)).await?;

    let mut new_rx = handle.subscribe_events();
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-new
    service_id: svc-hive
    kind: hive
    database: ops
    table: ds_new
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    handle.request_reload();
    let new_record = timeout(Duration::from_secs(5), async move {
        loop {
            if let Ok(RuntimeEvent::DatasetFreshness(record)) = new_rx.recv().await {
                if record.dataset_id == "ds-new" {
                    return record;
                }
            }
        }
    })
    .await
    .map_err(|_| anyhow!("dataset ds-new not observed"))?;
    assert_eq!(new_record.dataset_id, "ds-new");

    let mut rx = handle.subscribe_events();
    let old_seen = timeout(Duration::from_secs(2), async move {
        loop {
            if let Ok(RuntimeEvent::DatasetFreshness(record)) = rx.recv().await {
                if record.dataset_id == "ds-old" {
                    return Some(());
                }
            }
        }
    })
    .await;
    assert!(old_seen.is_err(), "ds-old emitted after removal");
    Ok(())
}
