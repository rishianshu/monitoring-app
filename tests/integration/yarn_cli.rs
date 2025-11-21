use anyhow::Result;
use ma_integration_tests::FreshnessEnv;
use serde_json::Value;
use std::path::PathBuf;
use std::process::Command;

#[tokio::test]
async fn ops_yarn_jobs_filters_and_json() -> Result<()> {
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
    );
    let db_path = env.tmp_path().join("cli.duckdb");
    create_yarn_tables(&db_path);
    let table =
        env.run_cli_yarn_with_path(&db_path, &["--queue", "root.default", "--since", "12h"])?;
    println!("CLI table output: {}", table);
    assert!(table.contains("application_1"));
    let json = env.run_cli_yarn_with_path(&db_path, &["--json", "--since", "12h"])?;
    println!("CLI json output: {}", json);
    let parsed: Vec<Value> = serde_json::from_str(&json)?;
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0]["app_id"], "application_1");
    Ok(())
}

fn create_yarn_tables(path: &PathBuf) {
    let stmt = r#"
BEGIN;
CREATE TABLE IF NOT EXISTS yarn_apps (
    ts TIMESTAMP,
    app_id TEXT,
    name TEXT,
    user TEXT,
    queue TEXT,
    appType TEXT,
    state TEXT,
    finalStatus TEXT,
    started_ts TIMESTAMP,
    finished_ts TIMESTAMP,
    duration_s BIGINT,
    wait_s BIGINT,
    status TEXT,
    reason TEXT,
    last_change_ts TIMESTAMP,
    tags JSON
);
CREATE TABLE IF NOT EXISTS yarn_latest (
    app_id TEXT PRIMARY KEY,
    name TEXT,
    user TEXT,
    queue TEXT,
    appType TEXT,
    state TEXT,
    finalStatus TEXT,
    started_ts TIMESTAMP,
    finished_ts TIMESTAMP,
    duration_s BIGINT,
    wait_s BIGINT,
    status TEXT,
    reason TEXT,
    last_change_ts TIMESTAMP,
    updated_ts TIMESTAMP,
    tags JSON
);
INSERT INTO yarn_apps VALUES ('2025-11-20T07:00:00Z','application_1','spark-etl','etl','root.default','spark','RUNNING','UNDEFINED','2025-11-20T06:55:00Z',NULL,600,300,'green',NULL,'2025-11-20T07:00:00Z','{}');
INSERT INTO yarn_latest VALUES ('application_1','spark-etl','etl','root.default','spark','RUNNING','UNDEFINED','2025-11-20T06:55:00Z',NULL,600,300,'green',NULL,'2025-11-20T07:00:00Z','2025-11-20T07:00:00Z','{}');
COMMIT;
"#;
    let output = Command::new("duckdb")
        .arg(path)
        .arg("--batch")
        .arg("-c")
        .arg(stmt)
        .output()
        .expect("duckdb");
    assert!(
        output.status.success(),
        "duckdb schema failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
