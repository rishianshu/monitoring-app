use anyhow::Result;
use ma_core::{Runtime, RuntimeOptions};
use ma_integration_tests::{wait_for_yarn_event, MockStorage};
use std::fs;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::time::Duration;

#[tokio::test]
async fn sampler_writes_yarn_app_rows() -> Result<()> {
    let tmp = TempDir::new()?;
    let topology = tmp.path().join("topology.yaml");
    let rules = tmp.path().join("rules.yaml");
    let freshness = tmp.path().join("freshness.yaml");
    let jobs = tmp.path().join("jobs.yaml");
    let fixtures = tmp.path().join("freshness.fixtures.yaml");
    let yarn_fixtures = tmp.path().join("yarn.fixtures.yaml");
    fs::write(
        &topology,
        r#"v: 1
nodes:
  - id: node-a
    services:
      - id: svc-hive
        kind: hive
        endpoint: jdbc:hive2://mock-hive:10000/warehouse
      - id: svc-yarn
        kind: yarn
        endpoint: http://rm-01:8088/ws/v1
"#,
    )?;
    fs::write(&rules, "thresholds: []\nanomaly: []\n")?;
    fs::write(&freshness, "v: 1\ndatasets: []\n")?;
    fs::write(&fixtures, "v: 1\ndatasets: []\n")?;
    fs::write(
        &jobs,
        r#"v: 1
monitors:
  - service_id: svc-yarn
    selectors:
      queue: root.default
      appType: spark
    poll_every: 10s
"#,
    )?;
    fs::write(
        &yarn_fixtures,
        r#"v: 1
monitors:
  - service_id: svc-yarn
    selectors:
      queue: root.default
      appType: spark
    sequence:
      - apps:
          - id: application_1
            name: spark-etl
            user: etl
            queue: root.default
            applicationType: spark
            state: RUNNING
            finalStatus: UNDEFINED
            submittedTime: "2025-11-20T06:50:00Z"
            startedTime: "2025-11-20T06:55:00Z"
            finishedTime: null
"#,
    )?;
    let storage = Arc::new(MockStorage::default());
    let runtime = Runtime::start(
        RuntimeOptions {
            topology_path: topology.clone(),
            rules_path: rules.clone(),
            freshness_path: freshness.clone(),
            freshness_fixtures: Some(fixtures.clone()),
            jobs_path: jobs.clone(),
            yarn_fixtures: Some(yarn_fixtures.clone()),
            duckdb_path: tmp.path().join("jobs.duckdb"),
            profile: "tiny".into(),
            rss_limit_mb: 512,
        },
        storage.clone(),
    )
    .await?;
    let handle = runtime.handle();
    let record = wait_for_yarn_event(&handle, "application_1", Duration::from_secs(5)).await?;
    assert_eq!(record.wait_s, 5 * 60);
    drop(runtime);
    assert!(storage.jobs_len() >= 1);
    Ok(())
}
