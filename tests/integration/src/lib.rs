use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use ma_core::{
    DatasetFreshnessRecord, EndpointHealthRecord, EndpointStatus, MetricPoint, Runtime,
    RuntimeEvent, RuntimeHandle, RuntimeOptions, Storage,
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

    pub fn topology_path(&self) -> &Path {
        &self.spec.topology
    }

    pub fn rules_path(&self) -> &Path {
        &self.spec.rules
    }

    pub fn freshness_path(&self) -> &Path {
        &self.spec.freshness
    }
}

pub async fn start_runtime_with_mock() -> RuntimeFixture {
    let storage = Arc::new(MockStorage::default());
    let spec = SpecFixture::new();
    let runtime = Runtime::start(
        RuntimeOptions {
            topology_path: spec.topology.clone(),
            rules_path: spec.rules.clone(),
            freshness_path: spec.freshness.clone(),
            freshness_fixtures: Some(
                PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("../configs/examples/freshness.fixtures.yaml"),
            ),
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
}

impl SpecFixture {
    fn new() -> Self {
        let tmp = tempfile::tempdir().expect("tmp");
        let topology = tmp.path().join("topology.yaml");
        let rules = tmp.path().join("rules.yaml");
        let freshness = tmp.path().join("freshness.yaml");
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
        Self {
            tmp,
            topology,
            rules,
            freshness,
        }
    }

    fn db_path(&self) -> PathBuf {
        self.tmp.path().join("runtime.duckdb")
    }
}

#[derive(Default)]
pub struct MockStorage {
    init_called: AtomicBool,
    metrics: Mutex<Vec<MetricPoint>>,
    endpoints: Mutex<Vec<EndpointHealthRecord>>,
    datasets: Mutex<Vec<ma_core::DatasetFreshnessRecord>>,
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

pub struct FreshnessEnv {
    _tmp: TempDir,
    pub topology: PathBuf,
    pub rules: PathBuf,
    pub freshness: PathBuf,
    pub fixtures: PathBuf,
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
            duckdb: tmp.path().join("freshness.duckdb"),
            _tmp: tmp,
        };
        env.write_topology(default_topology());
        env.write_rules(default_rules());
        env.write_freshness(default_freshness());
        env.write_fixtures(default_fixtures());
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

    pub async fn start_runtime(&self) -> Result<FreshnessRuntime> {
        let store = Arc::new(DuckDbStore::new(StoreMode::Cli, &self.duckdb)?);
        store.init().await?;
        let runtime = Runtime::start(
            RuntimeOptions {
                topology_path: self.topology.clone(),
                rules_path: self.rules.clone(),
                freshness_path: self.freshness.clone(),
                freshness_fixtures: Some(self.fixtures.clone()),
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
        cmd.arg("--topology")
            .arg(&self.topology)
            .arg("--rules")
            .arg(&self.rules)
            .arg("--freshness")
            .arg(&self.freshness)
            .arg("--freshness-fixtures")
            .arg(&self.fixtures)
            .arg("--duckdb")
            .arg(&self.duckdb)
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
