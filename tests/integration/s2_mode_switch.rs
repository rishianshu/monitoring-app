use anyhow::Result;
use ma_connector_jdbc_singlestore_native::config::SinglestoreMode;
use ma_integration_tests::{native_connectors_with_replay, wait_for_dataset_event, FreshnessEnv};
use std::fs;
use tokio::time::Duration;

#[tokio::test]
async fn provider_switches_between_mock_and_native_modes() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-orders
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
  - id: ds-orders
    sequence:
      - max_ts: "2025-11-20T00:00:00Z"
        rowcount: 111
"#,
    );
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    let first = wait_for_dataset_event(&handle, "ds-orders", Duration::from_secs(5)).await?;
    assert_eq!(first.rowcount, 111);

    let replay_path = env.tmp_path().join("s2-mode-fixtures.yaml");
    fs::write(
        &replay_path,
        r#"v: 1
datasets:
  - id: ds-orders
    sequence:
      - max_ts: "2025-11-21T01:00:00Z"
        rowcount: 777
"#,
    )?;
    env.write_connectors(&native_connectors_with_replay(&replay_path));
    handle.request_reload();

    let second = wait_for_dataset_event(&handle, "ds-orders", Duration::from_secs(5)).await?;
    assert_eq!(second.rowcount, 777);
    assert!(second.max_ts > first.max_ts);

    let specs = handle.specs();
    assert_eq!(specs.connectors.singlestore.mode, SinglestoreMode::NativeMysql);
    Ok(())
}
