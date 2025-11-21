use anyhow::{anyhow, Result};
use ma_core::RuntimeEvent;
use ma_integration_tests::FreshnessEnv;
use tokio::time::{timeout, Duration};

#[tokio::test]
async fn job_sampler_emits_unknown_status_on_errors() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_topology(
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
    );
    env.write_jobs(
        r#"v: 1
monitors:
  - service_id: svc-yarn
    selectors:
      queue: root.default
      appType: spark
    poll_every: 10s
"#,
    );
    env.write_yarn_fixtures(
        r#"v: 1
monitors:
  - service_id: svc-yarn
    selectors:
      queue: root.default
      appType: spark
    sequence:
      - apps:
          - id: application_ok
            name: ok
            user: etl
            queue: root.default
            applicationType: spark
            state: RUNNING
            finalStatus: UNDEFINED
            submittedTime: "2025-11-20T06:45:00Z"
            startedTime: "2025-11-20T06:50:00Z"
            finishedTime: null
      - error: "fixture_timeout"
"#,
    );
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    let mut events = handle.subscribe_events();
    let record = timeout(Duration::from_secs(20), async {
        loop {
            match events.recv().await {
                Ok(RuntimeEvent::YarnApp(record)) if record.status == "unknown" => {
                    break Ok(record)
                }
                Ok(_) => continue,
                Err(err) => break Err(anyhow!("event channel closed: {err}")),
            }
        }
    })
    .await??;
    assert_eq!(record.reason.as_deref(), Some("fixture_timeout"));
    drop(runtime);
    Ok(())
}
