use async_trait::async_trait;
use chrono::Utc;
use ma_core::{
    EndpointHealthRecord, EndpointStatus, MetricPoint, Runtime, RuntimeHandle, RuntimeOptions,
    Storage,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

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
}

pub async fn start_runtime_with_mock() -> RuntimeFixture {
    let storage = Arc::new(MockStorage::default());
    let spec = SpecFixture::new();
    let runtime = Runtime::start(
        RuntimeOptions {
            topology_path: spec.topology.clone(),
            rules_path: spec.rules.clone(),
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
}

impl SpecFixture {
    fn new() -> Self {
        let tmp = tempfile::tempdir().expect("tmp");
        let topology = tmp.path().join("topology.yaml");
        let rules = tmp.path().join("rules.yaml");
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
        Self {
            tmp,
            topology,
            rules,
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
