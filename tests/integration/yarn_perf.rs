use anyhow::{anyhow, Result};
use ma_core::RuntimeEvent;
use ma_integration_tests::FreshnessEnv;
use std::collections::HashMap;
use std::path::Path;
use std::process::Command;
use std::time::Instant;
use tempfile::tempdir;
use tokio::time::{timeout, Duration};

const MONITOR_COUNT: usize = 30;

#[tokio::test]
async fn yarn_sampler_and_hot_reads_within_budget() -> Result<()> {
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
    env.write_jobs(&build_job_spec(MONITOR_COUNT));
    env.write_yarn_fixtures(&build_fixture_spec(MONITOR_COUNT));
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    let mut events = handle.subscribe_events();
    let start = Instant::now();
    let timings = timeout(Duration::from_secs(8), async {
        let mut arrivals: HashMap<String, u128> = HashMap::new();
        while arrivals.len() < MONITOR_COUNT {
            if let Ok(RuntimeEvent::YarnApp(record)) = events.recv().await {
                if record.app_id.starts_with("app-perf-") {
                    arrivals
                        .entry(record.app_id.clone())
                        .or_insert_with(|| start.elapsed().as_millis());
                }
            }
        }
        arrivals
    })
    .await
    .map_err(|_| anyhow!("timed out collecting perf data"))?;
    let mut durations: Vec<_> = timings.values().cloned().collect();
    durations.sort_unstable();
    let idx = ((durations.len() as f64 * 0.95).ceil() as usize).saturating_sub(1);
    let p95 = durations[idx];
    assert!(
        p95 <= 800,
        "sampler p95 over budget: {} ms (durations {:?})",
        p95,
        durations
    );

    drop(runtime);
    let hot_dir = tempdir()?;
    let hot_db = hot_dir.path().join("hot.duckdb");
    seed_hot_read_db(&hot_db, 200)?;
    let mut reads = Vec::new();
    for _ in 0..5 {
        let before = Instant::now();
        run_hot_read(&hot_db)?;
        reads.push(before.elapsed().as_millis());
    }
    reads.sort_unstable();
    let median = reads[reads.len() / 2];
    assert!(
        median <= 100,
        "hot-read median {} ms exceeds 100ms budget (samples {:?})",
        median,
        reads
    );
    Ok(())
}

fn build_job_spec(count: usize) -> String {
    let mut spec = String::from("v: 1\nmonitors:\n");
    for idx in 0..count {
        spec.push_str(&format!(
            "  - service_id: svc-yarn\n    selectors:\n      queue: root.perf{}\n      appType: spark\n    poll_every: 10s\n",
            idx
        ));
    }
    spec
}

fn build_fixture_spec(count: usize) -> String {
    let mut spec = String::from("v: 1\nmonitors:\n");
    for idx in 0..count {
        spec.push_str(&format!(
            "  - service_id: svc-yarn\n    selectors:\n      queue: root.perf{idx}\n      appType: spark\n    sequence:\n      - apps:\n          - id: app-perf-{idx}\n            name: spark-perf-{idx}\n            user: perf\n            queue: root.perf{idx}\n            applicationType: spark\n            state: RUNNING\n            finalStatus: UNDEFINED\n            submittedTime: \"2025-11-20T06:{:02}:00Z\"\n            startedTime: \"2025-11-20T06:{:02}:30Z\"\n            finishedTime: null\n",
            idx % 60,
            (idx % 60 + 1) % 60
        ));
    }
    spec
}

fn run_hot_read(path: &Path) -> Result<()> {
    let stmt = "COPY (SELECT app_id, queue FROM yarn_latest WHERE updated_ts >= NOW() - INTERVAL 60 MINUTE) TO '/dev/null';";
    let output = Command::new("duckdb")
        .arg(path)
        .arg("--batch")
        .arg("-c")
        .arg(stmt)
        .output()?;
    if !output.status.success() {
        anyhow::bail!(
            "duckdb hot-read failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

fn seed_hot_read_db(path: &Path, rows: usize) -> Result<()> {
    let mut stmt = String::from(
        "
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
",
    );
    for idx in 0..rows {
        stmt.push_str(&format!(
            "INSERT INTO yarn_latest VALUES ('app-hot-{idx}', 'spark-hot-{idx}', 'etl', 'root.hot', 'spark', 'RUNNING', 'UNDEFINED', '2025-11-20T06:50:00Z', NULL, 600, 120, 'green', NULL, '2025-11-20T06:50:00Z', '2025-11-20T06:50:00Z', '{{}}');\n"
        ));
    }
    stmt.push_str("COMMIT;");
    let output = Command::new("duckdb")
        .arg(path)
        .arg("--batch")
        .arg("-c")
        .arg(&stmt)
        .output()?;
    if !output.status.success() {
        anyhow::bail!(
            "failed to seed hot-read db: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}
