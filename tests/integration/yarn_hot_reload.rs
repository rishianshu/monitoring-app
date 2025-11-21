use anyhow::{anyhow, Result};
use ma_core::{RuntimeEvent, YarnAppRecord};
use ma_integration_tests::FreshnessEnv;
use tokio::time::{timeout, Duration};

#[tokio::test]
async fn yarn_monitors_hot_reload_atomically() -> Result<()> {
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
          - id: application_default
            name: default-etl
            user: etl
            queue: root.default
            applicationType: spark
            state: RUNNING
            finalStatus: UNDEFINED
            submittedTime: "2025-11-20T06:45:00Z"
            startedTime: "2025-11-20T06:50:00Z"
            finishedTime: null
  - service_id: svc-yarn
    selectors:
      queue: root.analytics
      appType: spark
    sequence:
      - apps:
          - id: application_analytics
            name: analytics-etl
            user: etl
            queue: root.analytics
            applicationType: spark
            state: RUNNING
            finalStatus: UNDEFINED
            submittedTime: "2025-11-20T06:46:00Z"
            startedTime: "2025-11-20T06:51:00Z"
            finishedTime: null
"#,
    );
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    let mut events = handle.subscribe_events();
    wait_for_app(&mut events, "application_default", Duration::from_secs(5)).await?;

    env.write_jobs(
        r#"v: 1
monitors:
  - service_id: svc-yarn
    selectors:
      queue: root.analytics
      appType: spark
    poll_every: 10s
"#,
    );
    handle.request_reload();
    let analytics =
        wait_for_app(&mut events, "application_analytics", Duration::from_secs(5)).await?;
    assert_eq!(analytics.queue, "root.analytics");

    let no_old: Result<Result<(), anyhow::Error>, tokio::time::error::Elapsed> =
        timeout(Duration::from_secs(2), async {
            loop {
                match events.recv().await {
                    Ok(RuntimeEvent::YarnApp(record)) if record.app_id == "application_default" => {
                        anyhow::bail!("old monitor still emitting events");
                    }
                    Ok(_) => continue,
                    Err(err) => anyhow::bail!("event channel closed: {err}"),
                }
            }
        })
        .await;
    match no_old {
        Err(_) => {} // timeout -> success
        Ok(Err(err)) => anyhow::bail!("default queue events observed after reload: {err}"),
        Ok(Ok(_)) => anyhow::bail!("unexpected completion waiting for queue drain"),
    }

    env.write_jobs(
        r#"v: 1
monitors:
  - service_id: svc-missing
    selectors:
      queue: root.default
"#,
    );
    handle.request_reload();
    let mut rejects = handle.subscribe_events();
    let reject_msg = timeout(Duration::from_secs(3), async {
        loop {
            match rejects.recv().await {
                Ok(RuntimeEvent::ReloadRejected(msg)) => break msg,
                Ok(_) => continue,
                Err(err) => break format!("channel closed: {err}"),
            }
        }
    })
    .await
    .map_err(|_| anyhow!("timed out waiting for reload rejection"))?;
    assert!(
        reject_msg.contains("unknown service"),
        "unexpected rejection message: {reject_msg}"
    );
    drop(runtime);
    Ok(())
}

async fn wait_for_app(
    rx: &mut tokio::sync::broadcast::Receiver<RuntimeEvent>,
    app_id: &str,
    window: Duration,
) -> Result<YarnAppRecord> {
    let record = timeout(window, async {
        loop {
            match rx.recv().await {
                Ok(RuntimeEvent::YarnApp(record)) if record.app_id == app_id => break Ok(record),
                Ok(_) => continue,
                Err(err) => break Err(anyhow!("event channel closed: {err}")),
            }
        }
    })
    .await??;
    Ok(record)
}
