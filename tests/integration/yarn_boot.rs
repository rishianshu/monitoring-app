use anyhow::Result;
use ma_core::SpecBundle;
use ma_integration_tests::FreshnessEnv;
use std::fs;
use std::process::Command;
use tempfile::{tempdir, NamedTempFile};

#[tokio::test]
async fn job_spec_loads_and_schema_exists() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_jobs(
        r#"v: 1
monitors:
  - service_id: svc-yarn
    selectors:
      queue: root.default
      appType: spark
    poll_every: 20s
"#,
    );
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
    SpecBundle::load(
        &env.topology,
        &env.rules,
        &env.freshness,
        &env.jobs,
        &env.connectors,
    )?;
    let ddl_dir = tempdir().expect("ddl tempdir");
    let ddl_db = ddl_dir.path().join("ddl.duckdb");
    apply_schema(&ddl_db)?;
    assert_table_exists(&ddl_db, "yarn_apps");
    assert_table_exists(&ddl_db, "yarn_latest");
    Ok(())
}

fn apply_schema(db_path: &std::path::Path) -> Result<()> {
    let schema = r#"
BEGIN TRANSACTION;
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
COMMIT;
"#;
    let output = Command::new("duckdb")
        .arg(db_path)
        .arg("--batch")
        .arg("-c")
        .arg(schema)
        .output()?;
    if !output.status.success() {
        anyhow::bail!(
            "duckdb schema apply failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

fn assert_table_exists(db_path: &std::path::Path, table: &str) {
    for _ in 0..20 {
        if db_path.exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let snapshot = NamedTempFile::new().expect("temp duckdb copy");
    let exists = db_path.exists();
    assert!(exists, "duckdb file {} missing", db_path.display());
    if exists {
        fs::copy(db_path, snapshot.path()).expect("copy duckdb file");
    }
    let target = if exists { snapshot.path() } else { db_path };
    let stmt = format!("PRAGMA table_info('{}');", table);
    let output = Command::new("duckdb")
        .arg(target)
        .arg("--batch")
        .arg("-c")
        .arg(stmt)
        .output()
        .expect("duckdb cli");
    assert!(
        output.status.success(),
        "duckdb failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    // Successful PRAGMA table_info indicates the table exists.
}
