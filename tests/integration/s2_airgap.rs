use anyhow::Result;
use ma_integration_tests::{native_connectors_with_replay, wait_for_dataset_event, FreshnessEnv};
use std::fs;
use tokio::time::Duration;

#[tokio::test]
async fn replay_mode_emits_without_opening_sockets() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_topology(
        r#"v: 1
nodes:
  - id: node-airgap
    services:
      - id: svc-singlestore
        kind: singlestore
        endpoint: jdbc:mysql://nowhere.invalid:3307/app
"#,
    );
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-airgap
    service_id: svc-singlestore
    kind: singlestore
    database: secure
    table: ds_airgap
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    env.write_fixtures("v: 1\ndatasets: []\n");
    let replay_path = env.tmp_path().join("s2-airgap.yaml");
    fs::write(
        &replay_path,
        r#"v: 1
datasets:
  - id: ds-airgap
    sequence:
      - max_ts: "2025-11-21T06:00:00Z"
        rowcount: 9
"#,
    )?;
    env.write_connectors(&native_connectors_with_replay(&replay_path));
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    let record = wait_for_dataset_event(&handle, "ds-airgap", Duration::from_secs(5)).await?;
    assert_eq!(record.rowcount, 9);
    assert!(record.reason.is_none());
    Ok(())
}
