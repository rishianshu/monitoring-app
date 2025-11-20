use anyhow::{anyhow, Result};
use ma_core::RuntimeEvent;
use ma_integration_tests::{wait_for_dataset_event, FreshnessEnv};
use tokio::time::{sleep, timeout, Duration};

#[tokio::test]
async fn freshness_spec_validates_and_hot_reloads() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-alpha
    service_id: svc-hive
    kind: hive
    database: ops
    table: ds_alpha
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    env.write_fixtures(
        r#"v: 1
datasets:
  - id: ds-alpha
    sequence:
      - max_ts: "2024-11-19T10:00:00Z"
        rowcount: 50
  - id: ds-beta
    sequence:
      - max_ts: "2024-11-19T11:00:00Z"
        rowcount: 60
"#,
    );
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    let record = wait_for_dataset_event(&handle, "ds-alpha", Duration::from_secs(5)).await?;
    assert_eq!(record.dataset_id, "ds-alpha");

    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-beta
    service_id: svc-hive
    kind: hive
    database: ops
    table: ds_beta
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    handle.request_reload();
    timeout(Duration::from_secs(5), async {
        loop {
            let specs = handle.specs();
            if specs
                .freshness
                .datasets
                .iter()
                .any(|dataset| dataset.id == "ds-beta")
            {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| anyhow!("spec reload did not include ds-beta"))?;

    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-bad
    service_id: svc-missing
    kind: hive
    database: ops
    table: missing
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    handle.request_reload();
    let mut rx = handle.subscribe_events();
    let rejection = timeout(Duration::from_secs(5), async move {
        loop {
            if let Ok(RuntimeEvent::ReloadRejected(reason)) = rx.recv().await {
                return reason;
            }
        }
    })
    .await
    .map_err(|_| anyhow!("reload rejection did not arrive"))?;
    assert!(rejection.contains("unknown service"));
    Ok(())
}
