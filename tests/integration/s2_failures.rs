use anyhow::Result;
use ma_core::RuntimeEvent;
use ma_integration_tests::{native_connectors_with_replay, FreshnessEnv};
use std::fs;
use tokio::time::{timeout, Duration};

#[tokio::test]
async fn failure_taxonomy_sets_unknown_status() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-fail
    service_id: svc-singlestore
    kind: singlestore
    database: ops
    table: ers
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    env.write_fixtures("v: 1\ndatasets: []\n");
    let replay_path = env.tmp_path().join("s2-failures.yaml");
    fs::write(
        &replay_path,
        r#"v: 1
datasets:
  - id: ds-fail
    sequence:
      - max_ts: "2025-11-21T08:00:00Z"
        rowcount: 0
        error: "timeout"
      - max_ts: "2025-11-21T08:01:00Z"
        rowcount: 0
        error: "auth"
      - max_ts: "2025-11-21T08:02:00Z"
        rowcount: 0
        error: "sql_error:1234"
      - max_ts: "2025-11-21T08:03:00Z"
        rowcount: 42
"#,
    )?;
    env.write_connectors(&native_connectors_with_replay(&replay_path));
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    let mut events = handle.subscribe_events();
    let reasons = timeout(Duration::from_secs(5), async {
        let mut collected = Vec::new();
        while collected.len() < 3 {
            if let Ok(RuntimeEvent::DatasetFreshness(record)) = events.recv().await {
                if record.dataset_id == "ds-fail" && record.reason.is_some() {
                    collected.push((record.reason.clone().unwrap(), record.status.clone()));
                }
            }
        }
        collected
    })
    .await?;
    assert_eq!(reasons[0].0, "timeout");
    assert_eq!(reasons[1].0, "auth");
    assert_eq!(reasons[2].0, "sql_error:1234");
    assert!(reasons.iter().all(|(_, status)| status == "unknown"));

    let success = timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(RuntimeEvent::DatasetFreshness(record)) = events.recv().await {
                if record.dataset_id == "ds-fail" && record.reason.is_none() {
                    return record;
                }
            }
        }
    })
    .await?;
    assert_eq!(success.status, "green");
    Ok(())
}
