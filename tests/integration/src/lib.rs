use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use ma_core::{
    DatasetFreshnessRecord, EndpointHealthRecord, EndpointStatus, MetricPoint, Runtime,
    RuntimeEvent, RuntimeHandle, RuntimeOptions, Storage, YarnAppRecord,
};
use ma_store_duckdb::{DuckDbStore, StoreMode};
use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tokio::time::{timeout, Duration as TokioDuration};

pub struct RuntimeFixture {
    runtime: Runtime,
    pub storage: Arc<MockStorage>,
    spec: SpecFixture,
}

impl RuntimeFixture {
    pub fn handle(&self) -> RuntimeHandle {
        self.runtime.handle()
    }

    pub async fn start_yarn_fixture() -> Result<Self> {
        let storage = Arc::new(MockStorage::default());
        let spec = SpecFixture::with_yarn();
        let runtime = Runtime::start(
            RuntimeOptions {
                topology_path: spec.topology.clone(),
                rules_path: spec.rules.clone(),
                freshness_path: spec.freshness.clone(),
                freshness_fixtures: Some(spec.fixtures.clone()),
                jobs_path: spec.jobs.clone(),
                yarn_fixtures: Some(spec.yarn_fixtures.clone()),
                connectors_path: spec.connectors.clone(),
                duckdb_path: spec.db_path(),
                profile: "tiny".into(),
                rss_limit_mb: 512,
            },
            storage.clone(),
        )
        .await?;
        Ok(Self {
            runtime,
            storage,
            spec,
        })
    }

    pub fn topology_path(&self) -> &Path {
        &self.spec.topology
    }

    pub fn rules_path(&self) -> &Path {
        &self.spec.rules
    }

    pub fn freshness_path(&self) -> &Path {
        &self.spec.freshness
    }

    pub fn jobs_path(&self) -> &Path {
        &self.spec.jobs
    }
}

pub async fn start_runtime_with_mock() -> RuntimeFixture {
    let storage = Arc::new(MockStorage::default());
    let spec = SpecFixture::new();
    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root");
    let fixtures_path = workspace_root.join("configs/examples/freshness.fixtures.yaml");
    let runtime = Runtime::start(
        RuntimeOptions {
            topology_path: spec.topology.clone(),
            rules_path: spec.rules.clone(),
            freshness_path: spec.freshness.clone(),
            freshness_fixtures: Some(fixtures_path),
            jobs_path: spec.jobs.clone(),
            yarn_fixtures: Some(spec.yarn_fixtures.clone()),
            connectors_path: spec.connectors.clone(),
            duckdb_path: spec.db_path(),
            profile: "tiny".to_string(),
            rss_limit_mb: u64::MAX,
        },
        storage.clone(),
    )
    .await
    .expect("runtime start");
    RuntimeFixture {
        runtime,
        storage,
        spec,
    }
}

struct SpecFixture {
    tmp: TempDir,
    topology: PathBuf,
    rules: PathBuf,
    freshness: PathBuf,
    fixtures: PathBuf,
    jobs: PathBuf,
    yarn_fixtures: PathBuf,
    connectors: PathBuf,
}

impl SpecFixture {
    fn new() -> Self {
        let tmp = tempfile::tempdir().expect("tmp");
        let topology = tmp.path().join("topology.yaml");
        let rules = tmp.path().join("rules.yaml");
        let freshness = tmp.path().join("freshness.yaml");
        let fixtures = tmp.path().join("freshness.fixtures.yaml");
        let jobs = tmp.path().join("jobs.yaml");
        let yarn_fixtures = tmp.path().join("yarn.fixtures.yaml");
        let connectors = tmp.path().join("connectors.yaml");
        fs::write(
            &topology,
            r#"v: 1
nodes:
  - id: node-1
    labels: { env: test }
    services:
      - id: svc-jdbc
        kind: postgres
        endpoint: jdbc:postgresql://localhost:5432/app
"#,
        )
        .unwrap();
        fs::write(
            &rules,
            r#"thresholds:
  - name: cpu_warn
    match: { subject: system }
    metric: cpu.util_pct
    window: 60s
    rule: value > 90
    severity: warning
anomaly:
  - name: cpu_zscore
    source: os
    metric: cpu.util_pct
    window: 60s
    detector: zscore3sigma
"#,
        )
        .unwrap();
        fs::write(
            &freshness,
            r#"v: 1
datasets:
  - id: ds-test
    service_id: svc-jdbc
    kind: hive
    database: analytics
    table: sales
    ts_expr: updated_at
    poll_every: 60s
"#,
        )
        .unwrap();
        fs::write(&fixtures, "v: 1\ndatasets: []\n").unwrap();
        fs::write(&jobs, "v: 1\nmonitors: []\n").unwrap();
        fs::write(&yarn_fixtures, "v: 1\nmonitors: []\n").unwrap();
        fs::write(&connectors, default_connectors()).unwrap();
        Self {
            tmp,
            topology,
            rules,
            freshness,
            fixtures,
            jobs,
            yarn_fixtures,
            connectors,
        }
    }

    fn with_yarn() -> Self {
        let fixture = Self::new();
        fs::write(
            &fixture.topology,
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
        )
        .unwrap();
        fs::write(
            &fixture.jobs,
            r#"v: 1
monitors:
  - service_id: svc-yarn
    selectors:
      queue: root.default
      appType: spark
    poll_every: 10s
"#,
        )
        .unwrap();
        fs::write(
            &fixture.yarn_fixtures,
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
        )
        .unwrap();
        fs::write(
            &fixture.freshness,
            r#"v: 1
datasets:
  - id: ds-yarn
    service_id: svc-hive
    kind: hive
    database: analytics
    table: ds
    ts_expr: updated_at
    poll_every: 30s
"#,
        )
        .unwrap();
        fixture
    }

    fn db_path(&self) -> PathBuf {
        self.tmp.path().join("runtime.duckdb")
    }

    #[allow(dead_code)]
    fn yarn_fixtures_path(&self) -> &Path {
        &self.yarn_fixtures
    }

    #[allow(dead_code)]
    fn connectors_path(&self) -> &Path {
        &self.connectors
    }
}

pub struct MockStorage {
    init_called: AtomicBool,
    metrics: Mutex<Vec<MetricPoint>>,
    endpoints: Mutex<Vec<EndpointHealthRecord>>,
    datasets: Mutex<Vec<ma_core::DatasetFreshnessRecord>>,
    jobs: Mutex<Vec<YarnAppRecord>>,
}

impl Default for MockStorage {
    fn default() -> Self {
        Self {
            init_called: AtomicBool::new(false),
            metrics: Mutex::new(Vec::new()),
            endpoints: Mutex::new(Vec::new()),
            datasets: Mutex::new(Vec::new()),
            jobs: Mutex::new(Vec::new()),
        }
    }
}

impl MockStorage {
    pub fn init_called(&self) -> bool {
        self.init_called.load(Ordering::Relaxed)
    }

    pub fn metrics_len(&self) -> usize {
        self.metrics.lock().unwrap().len()
    }

    pub fn endpoints_len(&self) -> usize {
        self.endpoints.lock().unwrap().len()
    }

    pub fn jobs_len(&self) -> usize {
        self.jobs.lock().unwrap().len()
    }
}

#[async_trait]
impl Storage for MockStorage {
    async fn init(&self) -> anyhow::Result<()> {
        self.init_called.store(true, Ordering::Relaxed);
        Ok(())
    }

    async fn insert_metric_points(&self, points: &[MetricPoint]) -> anyhow::Result<()> {
        self.metrics.lock().unwrap().extend_from_slice(points);
        Ok(())
    }

    async fn insert_endpoint_health(&self, record: &EndpointHealthRecord) -> anyhow::Result<()> {
        self.endpoints.lock().unwrap().push(record.clone());
        Ok(())
    }

    async fn insert_dataset_freshness(
        &self,
        record: &ma_core::DatasetFreshnessRecord,
    ) -> anyhow::Result<()> {
        self.datasets.lock().unwrap().push(record.clone());
        Ok(())
    }

    async fn upsert_dataset_latest(
        &self,
        _record: &ma_core::DatasetFreshnessRecord,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    async fn insert_yarn_apps(&self, records: &[YarnAppRecord]) -> anyhow::Result<()> {
        self.jobs.lock().unwrap().extend_from_slice(records);
        Ok(())
    }

    async fn upsert_yarn_latest(&self, _record: &YarnAppRecord) -> anyhow::Result<()> {
        Ok(())
    }
}

pub fn sample_metric(value: f64) -> MetricPoint {
    MetricPoint {
        ts: Utc::now(),
        subject: "system".into(),
        metric: "cpu.util_pct".into(),
        value,
        unit: "%".into(),
        tags: BTreeMap::new(),
    }
}

pub fn sample_endpoint(status: EndpointStatus) -> EndpointHealthRecord {
    EndpointHealthRecord {
        ts: Utc::now(),
        service_id: "svc-jdbc".into(),
        status,
        latency_ms: 42.0,
        reason: None,
        last_change_ts: Utc::now(),
        tags: BTreeMap::new(),
    }
}

pub fn pending(feature: &str) {
    eprintln!("integration pending: {feature}");
}

pub async fn wait_for_dataset_event(
    handle: &RuntimeHandle,
    dataset_id: &str,
    window: TokioDuration,
) -> Result<DatasetFreshnessRecord> {
    let mut events = handle.subscribe_events();
    let target = dataset_id.to_string();
    let record = timeout(window, async move {
        loop {
            match events.recv().await {
                Ok(RuntimeEvent::DatasetFreshness(record)) if record.dataset_id == target => {
                    return Ok(record);
                }
                Ok(_) => continue,
                Err(err) => bail!("event channel closed: {err}"),
            }
        }
    })
    .await
    .map_err(|_| anyhow!("timed out waiting for dataset {dataset_id}"))??;
    Ok(record)
}

pub async fn wait_for_yarn_event(
    handle: &RuntimeHandle,
    app_id: &str,
    window: TokioDuration,
) -> Result<YarnAppRecord> {
    let mut events = handle.subscribe_events();
    let target = app_id.to_string();
    let record = timeout(window, async move {
        loop {
            match events.recv().await {
                Ok(RuntimeEvent::YarnApp(record)) if record.app_id == target => return Ok(record),
                Ok(_) => continue,
                Err(err) => bail!("event channel closed: {err}"),
            }
        }
    })
    .await
    .map_err(|_| anyhow!("timed out waiting for yarn app {app_id}"))??;
    Ok(record)
}

pub async fn collect_yarn_events(
    handle: &RuntimeHandle,
    app_id: &str,
    count: usize,
    window: TokioDuration,
) -> Result<Vec<YarnAppRecord>> {
    let mut events = handle.subscribe_events();
    let target = app_id.to_string();
    let records = timeout(window, async move {
        let mut collected = Vec::new();
        while collected.len() < count {
            match events.recv().await {
                Ok(RuntimeEvent::YarnApp(record)) if record.app_id == target => {
                    collected.push(record);
                }
                Ok(_) => continue,
                Err(err) => bail!("event channel closed: {err}"),
            }
        }
        Ok(collected)
    })
    .await
    .map_err(|_| anyhow!("timed out collecting yarn app {app_id}"))??;
    Ok(records)
}

pub struct FreshnessEnv {
    _tmp: TempDir,
    pub topology: PathBuf,
    pub rules: PathBuf,
    pub freshness: PathBuf,
    pub fixtures: PathBuf,
    pub jobs: PathBuf,
    pub yarn_fixtures: PathBuf,
    pub connectors: PathBuf,
    pub duckdb: PathBuf,
}

impl FreshnessEnv {
    pub fn new() -> Self {
        let tmp = tempfile::tempdir().expect("tmp");
        let env = Self {
            topology: tmp.path().join("topology.yaml"),
            rules: tmp.path().join("rules.yaml"),
            freshness: tmp.path().join("freshness.yaml"),
            fixtures: tmp.path().join("freshness.fixtures.yaml"),
            jobs: tmp.path().join("jobs.yaml"),
            yarn_fixtures: tmp.path().join("yarn.fixtures.yaml"),
            connectors: tmp.path().join("connectors.yaml"),
            duckdb: tmp.path().join("freshness.duckdb"),
            _tmp: tmp,
        };
        env.write_topology(default_topology());
        env.write_rules(default_rules());
        env.write_freshness(default_freshness());
        env.write_fixtures(default_fixtures());
        env.write_jobs("v: 1\nmonitors: []\n");
        fs::write(&env.yarn_fixtures, "v: 1\nmonitors: []\n").expect("yarn fixtures write");
        env.write_connectors(default_connectors());
        env
    }

    pub fn write_topology(&self, contents: &str) {
        fs::write(&self.topology, contents).expect("topology write");
    }

    pub fn write_rules(&self, contents: &str) {
        fs::write(&self.rules, contents).expect("rules write");
    }

    pub fn write_freshness(&self, contents: &str) {
        fs::write(&self.freshness, contents).expect("freshness write");
    }

    pub fn write_fixtures(&self, contents: &str) {
        fs::write(&self.fixtures, contents).expect("fixtures write");
    }

    pub fn write_jobs(&self, contents: &str) {
        fs::write(&self.jobs, contents).expect("jobs write");
    }

    pub fn write_yarn_fixtures(&self, contents: &str) {
        fs::write(&self.yarn_fixtures, contents).expect("yarn fixtures write");
    }

    pub fn write_connectors(&self, contents: &str) {
        fs::write(&self.connectors, contents).expect("connectors write");
    }

    pub async fn start_runtime(&self) -> Result<FreshnessRuntime> {
        let store = Arc::new(DuckDbStore::new(StoreMode::Cli, &self.duckdb)?);
        store.init().await?;
        let runtime = Runtime::start(
            RuntimeOptions {
                topology_path: self.topology.clone(),
                rules_path: self.rules.clone(),
                freshness_path: self.freshness.clone(),
                freshness_fixtures: Some(self.fixtures.clone()),
                jobs_path: self.jobs.clone(),
                yarn_fixtures: Some(self.yarn_fixtures.clone()),
                connectors_path: self.connectors.clone(),
                duckdb_path: self.duckdb.clone(),
                profile: "tiny".to_string(),
                rss_limit_mb: 500,
            },
            store.clone(),
        )
        .await?;
        Ok(FreshnessRuntime {
            runtime,
            _store: store,
        })
    }

    pub fn duckdb_path(&self) -> &Path {
        &self.duckdb
    }

    pub fn tmp_path(&self) -> &Path {
        self._tmp.path()
    }

    pub fn run_cli_freshness(&self, extra: &[&str]) -> Result<String> {
        let bin_path = env::var("CARGO_BIN_EXE_ma-agent").ok();
        let mut cmd = if let Some(bin) = bin_path {
            Command::new(bin)
        } else {
            let mut cargo = Command::new("cargo");
            let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .and_then(|p| p.parent())
                .context("workspace root not found")?;
            cargo.current_dir(workspace);
            cargo
                .arg("run")
                .arg("-p")
                .arg("ma-agent")
                .arg("--quiet")
                .arg("--");
            cargo
        };
        let temp_db = tempfile::NamedTempFile::new().context("temp duckdb copy")?;
        if self.duckdb.exists() {
            std::fs::copy(&self.duckdb, temp_db.path())?;
        }
        cmd.arg("--topology")
            .arg(&self.topology)
            .arg("--rules")
            .arg(&self.rules)
            .arg("--freshness")
            .arg(&self.freshness)
            .arg("--freshness-fixtures")
            .arg(&self.fixtures)
            .arg("--jobs")
            .arg(&self.jobs)
            .arg("--yarn-fixtures")
            .arg(&self.yarn_fixtures)
            .arg("--connectors")
            .arg(&self.connectors)
            .arg("--duckdb")
            .arg(temp_db.path())
            .arg("ops")
            .arg("freshness");
        for arg in extra {
            cmd.arg(arg);
        }
        let output = cmd.output().context("ma-agent ops freshness failed")?;
        if !output.status.success() {
            anyhow::bail!(
                "ops freshness failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        Ok(String::from_utf8(output.stdout)?)
    }

    pub fn run_cli_yarn(&self, extra: &[&str]) -> Result<String> {
        let bin_path = env::var("CARGO_BIN_EXE_ma-agent").ok();
        let mut cmd = if let Some(bin) = bin_path {
            Command::new(bin)
        } else {
            let mut cargo = Command::new("cargo");
            let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .and_then(|p| p.parent())
                .context("workspace root not found")?;
            cargo.current_dir(workspace);
            cargo
                .arg("run")
                .arg("-p")
                .arg("ma-agent")
                .arg("--quiet")
                .arg("--");
            cargo
        };
        let temp_db = tempfile::NamedTempFile::new().context("temp duckdb copy")?;
        if self.duckdb.exists() {
            std::fs::copy(&self.duckdb, temp_db.path())?;
        }
        cmd.arg("--topology")
            .arg(&self.topology)
            .arg("--rules")
            .arg(&self.rules)
            .arg("--freshness")
            .arg(&self.freshness)
            .arg("--freshness-fixtures")
            .arg(&self.fixtures)
            .arg("--jobs")
            .arg(&self.jobs)
            .arg("--yarn-fixtures")
            .arg(&self.yarn_fixtures)
            .arg("--connectors")
            .arg(&self.connectors)
            .arg("--duckdb")
            .arg(temp_db.path())
            .arg("ops")
            .arg("yarn")
            .arg("jobs");
        for arg in extra {
            cmd.arg(arg);
        }
        let output = cmd.output().context("ma-agent ops yarn jobs failed")?;
        if !output.status.success() {
            anyhow::bail!(
                "ops yarn jobs failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        Ok(String::from_utf8(output.stdout)?)
    }

    pub fn run_cli_yarn_with_path(&self, duckdb_path: &Path, extra: &[&str]) -> Result<String> {
        let bin_path = env::var("CARGO_BIN_EXE_ma-agent").ok();
        let mut cmd = if let Some(bin) = bin_path {
            Command::new(bin)
        } else {
            let mut cargo = Command::new("cargo");
            let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .and_then(|p| p.parent())
                .context("workspace root not found")?;
            cargo.current_dir(workspace);
            cargo
                .arg("run")
                .arg("-p")
                .arg("ma-agent")
                .arg("--quiet")
                .arg("--");
            cargo
        };
        cmd.arg("--topology")
            .arg(&self.topology)
            .arg("--rules")
            .arg(&self.rules)
            .arg("--freshness")
            .arg(&self.freshness)
            .arg("--freshness-fixtures")
            .arg(&self.fixtures)
            .arg("--jobs")
            .arg(&self.jobs)
            .arg("--yarn-fixtures")
            .arg(&self.yarn_fixtures)
            .arg("--connectors")
            .arg(&self.connectors)
            .arg("--duckdb")
            .arg(duckdb_path)
            .arg("ops")
            .arg("yarn")
            .arg("jobs");
        for arg in extra {
            cmd.arg(arg);
        }
        let output = cmd.output().context("ma-agent ops yarn jobs failed")?;
        if !output.status.success() {
            anyhow::bail!(
                "ops yarn jobs failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        Ok(String::from_utf8(output.stdout)?)
    }
}

pub struct FreshnessRuntime {
    runtime: Runtime,
    _store: Arc<DuckDbStore>,
}

impl FreshnessRuntime {
    pub fn handle(&self) -> RuntimeHandle {
        self.runtime.handle()
    }
}

fn default_topology() -> &'static str {
    r#"v: 1
nodes:
  - id: node-a
    services:
      - id: svc-hive
        kind: hive
        endpoint: jdbc:hive2://mock-hive:10000/warehouse
      - id: svc-singlestore
        kind: singlestore
        endpoint: jdbc:mysql://mock-memsql:3306/app
"#
}

fn default_rules() -> &'static str {
    "thresholds: []\nanomaly: []\n"
}

fn default_freshness() -> &'static str {
    r#"v: 1
datasets:
  - id: ds-hive
    service_id: svc-hive
    kind: hive
    database: analytics
    table: sales_daily
    ts_expr: updated_at
    poll_every: 15s
"#
}

fn default_fixtures() -> &'static str {
    r#"v: 1
datasets:
  - id: ds-hive
    sequence:
      - max_ts: "2025-01-01T00:00:00Z"
        rowcount: 100
"#
}

fn default_connectors() -> &'static str {
    r#"v: 1
singlestore:
  mode: mock
  native:
    pool:
      max_connections: 4
      connect_timeout: 2s
      query_timeout: 1500ms
      jitter_pct: 10
    credentials:
      env:
        dsn_var: S2_DSN
        user_var: S2_USER
        password_var: S2_PASSWORD
      file:
        path: null
      exec:
        program: null
        args: []
        timeout: 5s
    tls:
      ca_file: null
      insecure_skip_verify: false
    record_replay:
      mode: off
      fixtures_path: null
"#
}

pub fn native_connectors_with_replay(path: &Path) -> String {
    format!(
        "v: 1
singlestore:
  mode: native-mysql
  native:
    pool:
      max_connections: 4
      connect_timeout: 2s
      query_timeout: 1500ms
      jitter_pct: 10
    credentials:
      env:
        dsn_var: S2_DSN
        user_var: S2_USER
        password_var: S2_PASSWORD
      file:
        path: null
      exec:
        program: null
        args: []
        timeout: 5s
    tls:
      ca_file: null
      insecure_skip_verify: false
    record_replay:
      mode: replay
      fixtures_path: \"{}\"
",
        path.display()
    )
}
