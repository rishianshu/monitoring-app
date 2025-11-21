use anyhow::Result;
use ma_integration_tests::{collect_yarn_events, FreshnessEnv};
use tokio::time::Duration;

#[tokio::test]
async fn job_thresholds_drive_status_and_last_change() -> Result<()> {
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
    env.write_rules(
        r#"thresholds:
  - name: wait_warn
    match: { queue: root.default }
    metric: wait_s
    window: 60s
    rule: value > 300
    severity: warning
  - name: failure_red
    match: { appType: spark }
    metric: failure_streak
    window: 60s
    rule: value > 0
    severity: critical
anomaly: []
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
          - id: application_rules
            name: spark-etl
            user: etl
            queue: root.default
            applicationType: spark
            state: RUNNING
            finalStatus: UNDEFINED
            submittedTime: "2025-11-20T06:50:00Z"
            startedTime: "2025-11-20T06:52:00Z"
            finishedTime: null
      - apps:
          - id: application_rules
            name: spark-etl
            user: etl
            queue: root.default
            applicationType: spark
            state: RUNNING
            finalStatus: UNDEFINED
            submittedTime: "2025-11-20T06:45:00Z"
            startedTime: "2025-11-20T06:55:00Z"
            finishedTime: null
      - apps:
          - id: application_rules
            name: spark-etl
            user: etl
            queue: root.default
            applicationType: spark
            state: FAILED
            finalStatus: FAILED
            submittedTime: "2025-11-20T06:40:00Z"
            startedTime: "2025-11-20T06:50:00Z"
            finishedTime: "2025-11-20T06:56:00Z"
"#,
    );
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    let records =
        collect_yarn_events(&handle, "application_rules", 3, Duration::from_secs(45)).await?;
    assert_eq!(records[0].status, "green");
    assert!(records[1].last_change_ts > records[0].last_change_ts);
    assert_eq!(records[1].status, "yellow");
    assert_eq!(records[1].reason.as_deref(), Some("wait_s>300"));
    assert!(records[2].last_change_ts > records[1].last_change_ts);
    assert_eq!(records[2].status, "red");
    assert_eq!(records[2].reason.as_deref(), Some("failure_streak>0"));
    Ok(())
}
