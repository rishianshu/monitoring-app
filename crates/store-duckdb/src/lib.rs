use anyhow::{anyhow, Context};
use chrono::{DateTime, Utc};
use ma_core::{DatasetFreshnessRecord, EndpointHealthRecord, MetricPoint, Storage, YarnAppRecord};
use parking_lot::Mutex;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::Arc;
use tokio::task;
use tracing::info;

#[derive(Clone)]
pub enum StoreMode {
    Cli,
}

#[derive(Clone)]
pub struct DuckDbStore {
    cli: Arc<CliSession>,
    mode: StoreMode,
}

impl DuckDbStore {
    pub fn new<P: AsRef<Path>>(mode: StoreMode, path: P) -> anyhow::Result<Self> {
        let path_buf = path.as_ref().to_path_buf();
        if let Some(parent) = path_buf.parent() {
            fs::create_dir_all(parent)?;
        }
        match mode {
            StoreMode::Cli => {
                let cli = CliSession::spawn(path_buf)?;
                Ok(Self {
                    cli: Arc::new(cli),
                    mode: StoreMode::Cli,
                })
            }
        }
    }

    async fn exec_sql(&self, sql: String) -> anyhow::Result<()> {
        match self.mode {
            StoreMode::Cli => {
                let session = self.cli.clone();
                task::spawn_blocking(move || session.exec(&sql)).await??;
                Ok(())
            }
        }
    }
}

#[async_trait::async_trait]
impl Storage for DuckDbStore {
    async fn init(&self) -> anyhow::Result<()> {
        let schema = r#"
BEGIN TRANSACTION;
CREATE TABLE IF NOT EXISTS metric_points (
    ts TIMESTAMP,
    subject TEXT,
    metric TEXT,
    value DOUBLE,
    unit TEXT,
    tags JSON
);
CREATE TABLE IF NOT EXISTS endpoint_health (
    ts TIMESTAMP,
    service_id TEXT,
    status TEXT,
    latency_ms DOUBLE,
    last_change_ts TIMESTAMP,
    reason TEXT,
    tags JSON
);
CREATE TABLE IF NOT EXISTS dataset_freshness (
    ts TIMESTAMP,
    dataset_id TEXT,
    service_id TEXT,
    kind TEXT,
    max_ts TIMESTAMP,
    lag_s BIGINT,
    rowcount BIGINT,
    status TEXT,
    reason TEXT,
    last_change_ts TIMESTAMP,
    tags JSON
);
CREATE TABLE IF NOT EXISTS dataset_latest (
    dataset_id TEXT PRIMARY KEY,
    service_id TEXT,
    kind TEXT,
    max_ts TIMESTAMP,
    lag_s BIGINT,
    rowcount BIGINT,
    status TEXT,
    reason TEXT,
    last_change_ts TIMESTAMP,
    updated_ts TIMESTAMP,
    tags JSON
);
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
        self.exec_sql(schema.to_string()).await
    }

    async fn insert_metric_points(&self, points: &[MetricPoint]) -> anyhow::Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        for point in points {
            sql.push_str(&format!(
                "INSERT INTO metric_points (ts, subject, metric, value, unit, tags) VALUES ('{}', '{}', '{}', {}, '{}', '{}');\n",
                fmt_ts(point.ts),
                escape(&point.subject),
                escape(&point.metric),
                point.value,
                escape(&point.unit),
                escape(&serde_json::to_string(&point.tags)?),
            ));
        }
        sql.push_str("COMMIT;\n");
        self.exec_sql(sql).await
    }

    async fn insert_endpoint_health(&self, record: &EndpointHealthRecord) -> anyhow::Result<()> {
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        sql.push_str(&format!(
            "INSERT INTO endpoint_health (ts, service_id, status, latency_ms, last_change_ts, reason, tags) VALUES ('{}', '{}', '{}', {}, '{}', {}, '{}');\n",
            fmt_ts(record.ts),
            escape(&record.service_id),
            escape(record.status.as_str()),
            record.latency_ms,
            fmt_ts(record.last_change_ts),
            record
                .reason
                .as_ref()
                .map(|r| format!("'{}'", escape(r)))
                .unwrap_or_else(|| "NULL".to_string()),
            escape(&serde_json::to_string(&record.tags)?),
        ));
        sql.push_str("COMMIT;\n");
        self.exec_sql(sql).await
    }

    async fn insert_dataset_freshness(
        &self,
        record: &DatasetFreshnessRecord,
    ) -> anyhow::Result<()> {
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        sql.push_str(&format!(
            "INSERT INTO dataset_freshness (ts, dataset_id, service_id, kind, max_ts, lag_s, rowcount, status, reason, last_change_ts, tags) VALUES ('{}', '{}', '{}', '{}', '{}', {}, {}, '{}', {}, '{}', '{}');\n",
            fmt_ts(record.ts),
            escape(&record.dataset_id),
            escape(&record.service_id),
            escape(&record.kind),
            fmt_ts(record.max_ts),
            record.lag_s,
            record.rowcount,
            escape(&record.status),
            record
                .reason
                .as_ref()
                .map(|r| format!("'{}'", escape(r)))
                .unwrap_or_else(|| "NULL".to_string()),
            fmt_ts(record.last_change_ts),
            escape(&serde_json::to_string(&record.tags)?),
        ));
        sql.push_str("COMMIT;\n");
        self.exec_sql(sql).await
    }

    async fn upsert_dataset_latest(&self, record: &DatasetFreshnessRecord) -> anyhow::Result<()> {
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        sql.push_str(&format!(
            "INSERT INTO dataset_latest (dataset_id, service_id, kind, max_ts, lag_s, rowcount, status, reason, last_change_ts, updated_ts, tags) VALUES ('{}', '{}', '{}', '{}', {}, {}, '{}', {}, '{}', '{}', '{}') ON CONFLICT(dataset_id) DO UPDATE SET service_id=excluded.service_id, kind=excluded.kind, max_ts=excluded.max_ts, lag_s=excluded.lag_s, rowcount=excluded.rowcount, status=excluded.status, reason=excluded.reason, last_change_ts=excluded.last_change_ts, updated_ts=excluded.updated_ts, tags=excluded.tags;\n",
            escape(&record.dataset_id),
            escape(&record.service_id),
            escape(&record.kind),
            fmt_ts(record.max_ts),
            record.lag_s,
            record.rowcount,
            escape(&record.status),
            record
                .reason
                .as_ref()
                .map(|r| format!("'{}'", escape(r)))
                .unwrap_or_else(|| "NULL".to_string()),
            fmt_ts(record.last_change_ts),
            fmt_ts(record.ts),
            escape(&serde_json::to_string(&record.tags)?),
        ));
        sql.push_str("COMMIT;\n");
        self.exec_sql(sql).await
    }

    async fn insert_yarn_apps(&self, records: &[YarnAppRecord]) -> anyhow::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        for record in records {
            sql.push_str(&format!(
                "INSERT INTO yarn_apps (ts, app_id, name, user, queue, appType, state, finalStatus, started_ts, finished_ts, duration_s, wait_s, status, reason, last_change_ts, tags) VALUES ('{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', {}, {}, {}, {}, '{}', {}, '{}', '{}');\n",
                fmt_ts(record.ts),
                escape(&record.app_id),
                escape(&record.name),
                escape(&record.user),
                escape(&record.queue),
                escape(&record.app_type),
                escape(&record.state),
                escape(&record.final_status),
                fmt_opt_ts(record.started_ts),
                fmt_opt_ts(record.finished_ts),
                record.duration_s,
                record.wait_s,
                escape(&record.status),
                record
                    .reason
                    .as_ref()
                    .map(|r| format!("'{}'", escape(r)))
                    .unwrap_or_else(|| "NULL".to_string()),
                fmt_ts(record.last_change_ts),
                escape(&serde_json::to_string(&record.tags)?),
            ));
        }
        sql.push_str("COMMIT;\n");
        self.exec_sql(sql).await
    }

    async fn upsert_yarn_latest(&self, record: &YarnAppRecord) -> anyhow::Result<()> {
        let mut sql = String::from("BEGIN TRANSACTION;\n");
        sql.push_str(&format!(
            "INSERT INTO yarn_latest (app_id, name, user, queue, appType, state, finalStatus, started_ts, finished_ts, duration_s, wait_s, status, reason, last_change_ts, updated_ts, tags) VALUES ('{}', '{}', '{}', '{}', '{}', '{}', '{}', {}, {}, {}, {}, '{}', {}, '{}', '{}', '{}') ON CONFLICT(app_id) DO UPDATE SET name=excluded.name, user=excluded.user, queue=excluded.queue, appType=excluded.appType, state=excluded.state, finalStatus=excluded.finalStatus, started_ts=excluded.started_ts, finished_ts=excluded.finished_ts, duration_s=excluded.duration_s, wait_s=excluded.wait_s, status=excluded.status, reason=excluded.reason, last_change_ts=excluded.last_change_ts, updated_ts=excluded.updated_ts, tags=excluded.tags;\n",
            escape(&record.app_id),
            escape(&record.name),
            escape(&record.user),
            escape(&record.queue),
            escape(&record.app_type),
            escape(&record.state),
            escape(&record.final_status),
            fmt_opt_ts(record.started_ts),
            fmt_opt_ts(record.finished_ts),
            record.duration_s,
            record.wait_s,
            escape(&record.status),
            record
                .reason
                .as_ref()
                .map(|r| format!("'{}'", escape(r)))
                .unwrap_or_else(|| "NULL".to_string()),
            fmt_ts(record.last_change_ts),
            fmt_ts(record.ts),
            escape(&serde_json::to_string(&record.tags)?),
        ));
        sql.push_str("COMMIT;\n");
        self.exec_sql(sql).await
    }
}

struct CliSession {
    _child: Mutex<Child>,
    stdin: Mutex<ChildStdin>,
}

impl CliSession {
    fn spawn(db_path: PathBuf) -> anyhow::Result<Self> {
        ensure_cli_available()?;
        let mut child = Command::new("duckdb")
            .arg(&db_path)
            .arg("--batch")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .with_context(|| "duckdb CLI not found in PATH. Install via `brew install duckdb` or download from duckdb.org")?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("duckdb stdin unavailable"))?;
        info!(db = %db_path.display(), "duckdb CLI session started");
        Ok(Self {
            _child: Mutex::new(child),
            stdin: Mutex::new(stdin),
        })
    }

    fn exec(&self, sql: &str) -> anyhow::Result<()> {
        let mut stdin = self.stdin.lock();
        stdin.write_all(sql.as_bytes())?;
        if !sql.ends_with("\n") {
            stdin.write_all(b"\n")?;
        }
        stdin.flush()?;
        Ok(())
    }
}

impl Drop for CliSession {
    fn drop(&mut self) {
        if let Some(mut child) = self._child.try_lock() {
            let _ = child.kill();
        }
    }
}

fn escape(val: &str) -> String {
    val.replace('\'', "''")
}

fn fmt_ts(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339()
}

fn fmt_opt_ts(ts: Option<DateTime<Utc>>) -> String {
    ts.map(|val| format!("'{}'", fmt_ts(val)))
        .unwrap_or_else(|| "NULL".to_string())
}

fn ensure_cli_available() -> anyhow::Result<()> {
    let output = Command::new("duckdb")
        .arg("--version")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
        .with_context(|| "duckdb CLI missing; install via `brew install duckdb`")?;
    let version = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !version.starts_with("v1.4.") {
        tracing::warn!(%version, "duckdb CLI version differs from pinned v1.4.x");
    }
    Ok(())
}
