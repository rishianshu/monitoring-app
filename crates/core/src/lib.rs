use async_trait::async_trait;
use chrono::{DateTime, Utc};
use ma_connector_jdbc_singlestore_native::{
    config::{ConnectorsConfig, SinglestoreMode},
    DatasetQuery, SinglestoreNativeProvider,
};
use ma_connector_yarn::{MockYarnProvider as MockYarnConnector, YarnProvider};
use ma_freshness_provider::{FreshnessObservation, FreshnessProvider, MockFreshnessProvider};
use notify::{RecommendedWatcher, RecursiveMode, Watcher};
use parking_lot::{Mutex, RwLock};
use rand::{rngs::SmallRng, Rng, SeedableRng};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::{sleep, Duration as TokioDuration};
use tracing::{debug, warn};
use uuid::Uuid;

use sysinfo::{get_current_pid, System};

use anomaly::{AnomalyEngine, AnomalyEvent, AnomalyRuleConfig};

use specs::Severity;
pub use specs::{
    FreshnessDataset, FreshnessKind, FreshnessSpec, JobHealthSpec, JobMonitor, RulesSpec,
    ServiceKind, ServiceSpec, TopologySpec,
};
pub use RuntimeEvent::*;

mod specs {
    use super::*;
    use humantime::parse_duration;

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct TopologySpec {
        pub v: u32,
        pub nodes: Vec<TopologyNode>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct TopologyNode {
        pub id: String,
        #[serde(default)]
        pub labels: BTreeMap<String, String>,
        #[serde(default)]
        pub services: Vec<ServiceSpec>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct ServiceSpec {
        pub id: String,
        pub kind: ServiceKind,
        pub endpoint: String,
        #[serde(default)]
        pub tags: BTreeMap<String, String>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(rename_all = "lowercase")]
    pub enum ServiceKind {
        Hive,
        Impala,
        Singlestore,
        Oracle,
        Postgres,
        Yarn,
        Other,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct RulesSpec {
        #[serde(default)]
        pub thresholds: Vec<ThresholdRule>,
        #[serde(default, rename = "anomaly")]
        pub anomalies: Vec<AnomalyRule>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct FreshnessSpec {
        pub v: u32,
        #[serde(default)]
        pub datasets: Vec<FreshnessDataset>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct JobHealthSpec {
        pub v: u32,
        #[serde(default)]
        pub monitors: Vec<JobMonitor>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(rename_all = "lowercase")]
    pub enum FreshnessKind {
        Hive,
        Singlestore,
    }

    impl FreshnessKind {
        pub fn as_str(&self) -> &'static str {
            match self {
                FreshnessKind::Hive => "hive",
                FreshnessKind::Singlestore => "singlestore",
            }
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct FreshnessDataset {
        pub id: String,
        pub service_id: String,
        pub kind: FreshnessKind,
        pub database: String,
        pub table: String,
        #[serde(rename = "ts_expr")]
        pub ts_expr: String,
        #[serde(default)]
        pub r#where: Option<String>,
        #[serde(default = "default_poll_every")]
        pub poll_every: String,
    }

    fn default_poll_every() -> String {
        "60s".to_string()
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct JobMonitor {
        pub service_id: String,
        #[serde(default)]
        pub selectors: BTreeMap<String, String>,
        #[serde(default = "default_job_poll_every")]
        pub poll_every: String,
    }

    fn default_job_poll_every() -> String {
        "30s".to_string()
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct ThresholdRule {
        pub name: String,
        #[serde(rename = "match")]
        pub match_: BTreeMap<String, String>,
        pub metric: String,
        pub window: String,
        pub rule: String,
        pub severity: Severity,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct AnomalyRule {
        pub name: String,
        pub source: String,
        pub metric: String,
        pub window: String,
        pub detector: DetectorKind,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(rename_all = "lowercase")]
    pub enum DetectorKind {
        Ewma3Sigma,
        Zscore3Sigma,
        Poisson,
    }

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
    #[serde(rename_all = "lowercase")]
    pub enum Severity {
        Info,
        Warning,
        Critical,
    }

    impl TopologySpec {
        pub fn validate(&self) -> anyhow::Result<()> {
            anyhow::ensure!(self.v == 1, "unsupported topology version: {}", self.v);
            anyhow::ensure!(!self.nodes.is_empty(), "topology must contain nodes");
            for node in &self.nodes {
                anyhow::ensure!(!node.id.trim().is_empty(), "node id missing");
                for svc in &node.services {
                    anyhow::ensure!(!svc.id.trim().is_empty(), "service id missing");
                    anyhow::ensure!(
                        !svc.endpoint.trim().is_empty(),
                        "endpoint missing for {}",
                        svc.id
                    );
                }
            }
            Ok(())
        }

        pub fn jdbc_services(&self) -> Vec<ServiceSpec> {
            self.nodes
                .iter()
                .flat_map(|node| node.services.clone())
                .filter(|svc| {
                    matches!(
                        svc.kind,
                        ServiceKind::Hive
                            | ServiceKind::Impala
                            | ServiceKind::Singlestore
                            | ServiceKind::Oracle
                            | ServiceKind::Postgres
                            | ServiceKind::Other
                    )
                })
                .collect()
        }

        pub fn service(&self, service_id: &str) -> Option<ServiceSpec> {
            self.nodes
                .iter()
                .flat_map(|node| node.services.iter())
                .find(|svc| svc.id == service_id)
                .cloned()
        }
    }

    impl RulesSpec {
        pub fn validate(&self) -> anyhow::Result<()> {
            for rule in &self.thresholds {
                anyhow::ensure!(!rule.name.trim().is_empty(), "threshold rule missing name");
                anyhow::ensure!(
                    !rule.metric.trim().is_empty(),
                    "threshold {} missing metric",
                    rule.name
                );
            }
            for anomaly in &self.anomalies {
                anyhow::ensure!(!anomaly.name.trim().is_empty(), "anomaly rule missing name");
            }
            Ok(())
        }
    }

    impl FreshnessSpec {
        pub fn validate(&self, topology: &TopologySpec) -> anyhow::Result<()> {
            anyhow::ensure!(self.v == 1, "unsupported freshness spec version {}", self.v);
            for dataset in &self.datasets {
                dataset.validate(topology)?;
            }
            Ok(())
        }
    }

    impl JobHealthSpec {
        pub fn validate(&self, topology: &TopologySpec) -> anyhow::Result<()> {
            anyhow::ensure!(self.v == 1, "unsupported job spec version {}", self.v);
            for monitor in &self.monitors {
                monitor.validate(topology)?;
            }
            Ok(())
        }
    }

    impl FreshnessDataset {
        fn validate(&self, topology: &TopologySpec) -> anyhow::Result<()> {
            anyhow::ensure!(!self.id.trim().is_empty(), "dataset id missing");
            anyhow::ensure!(
                topology
                    .nodes
                    .iter()
                    .flat_map(|n| n.services.iter())
                    .any(|svc| svc.id == self.service_id),
                "dataset {} references unknown service {}",
                self.id,
                self.service_id
            );
            anyhow::ensure!(
                !self.database.trim().is_empty(),
                "database missing for {}",
                self.id
            );
            anyhow::ensure!(
                !self.table.trim().is_empty(),
                "table missing for {}",
                self.id
            );
            anyhow::ensure!(
                parse_duration(&self.poll_every)? >= Duration::from_secs(15),
                "poll interval must be >=15s"
            );
            Ok(())
        }

        pub fn poll_interval(&self) -> Duration {
            parse_duration(&self.poll_every).unwrap_or_else(|_| Duration::from_secs(60))
        }
    }

    impl JobMonitor {
        fn validate(&self, topology: &TopologySpec) -> anyhow::Result<()> {
            anyhow::ensure!(
                topology
                    .nodes
                    .iter()
                    .flat_map(|n| n.services.iter())
                    .any(|svc| svc.id == self.service_id),
                "job monitor references unknown service {}",
                self.service_id
            );
            anyhow::ensure!(
                parse_duration(&self.poll_every)? >= Duration::from_secs(10),
                "job monitor poll interval must be >=10s"
            );
            Ok(())
        }

        pub fn poll_interval(&self) -> Duration {
            parse_duration(&self.poll_every).unwrap_or_else(|_| Duration::from_secs(30))
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricPoint {
    pub ts: DateTime<Utc>,
    pub subject: String,
    pub metric: String,
    pub value: f64,
    pub unit: String,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatasetFreshnessRecord {
    pub ts: DateTime<Utc>,
    pub dataset_id: String,
    pub service_id: String,
    pub kind: String,
    pub max_ts: DateTime<Utc>,
    pub lag_s: i64,
    pub rowcount: i64,
    pub status: String,
    pub reason: Option<String>,
    pub last_change_ts: DateTime<Utc>,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YarnAppRecord {
    pub ts: DateTime<Utc>,
    pub app_id: String,
    pub name: String,
    pub user: String,
    pub queue: String,
    pub app_type: String,
    pub state: String,
    pub final_status: String,
    pub started_ts: Option<DateTime<Utc>>,
    pub finished_ts: Option<DateTime<Utc>>,
    pub duration_s: i64,
    pub wait_s: i64,
    pub status: String,
    pub reason: Option<String>,
    pub last_change_ts: DateTime<Utc>,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndpointHealthRecord {
    pub ts: DateTime<Utc>,
    pub service_id: String,
    pub status: EndpointStatus,
    pub latency_ms: f64,
    pub reason: Option<String>,
    pub last_change_ts: DateTime<Utc>,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub enum EndpointStatus {
    Up,
    Degraded,
    Down,
}

impl EndpointStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            EndpointStatus::Up => "up",
            EndpointStatus::Degraded => "degraded",
            EndpointStatus::Down => "down",
        }
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeOptions {
    pub topology_path: PathBuf,
    pub rules_path: PathBuf,
    pub freshness_path: PathBuf,
    pub freshness_fixtures: Option<PathBuf>,
    pub jobs_path: PathBuf,
    pub yarn_fixtures: Option<PathBuf>,
    pub connectors_path: PathBuf,
    pub duckdb_path: PathBuf,
    pub profile: String,
    pub rss_limit_mb: u64,
}

#[async_trait]
pub trait Storage: Send + Sync + 'static {
    async fn init(&self) -> anyhow::Result<()>;
    async fn insert_metric_points(&self, points: &[MetricPoint]) -> anyhow::Result<()>;
    async fn insert_endpoint_health(&self, record: &EndpointHealthRecord) -> anyhow::Result<()>;
    async fn insert_dataset_freshness(&self, record: &DatasetFreshnessRecord)
        -> anyhow::Result<()>;
    async fn upsert_dataset_latest(&self, record: &DatasetFreshnessRecord) -> anyhow::Result<()>;
    async fn insert_yarn_apps(&self, records: &[YarnAppRecord]) -> anyhow::Result<()>;
    async fn upsert_yarn_latest(&self, record: &YarnAppRecord) -> anyhow::Result<()>;
}

#[derive(Debug, Clone)]
pub struct SpecBundle {
    pub topology: TopologySpec,
    pub rules: RulesSpec,
    pub freshness: specs::FreshnessSpec,
    pub jobs: specs::JobHealthSpec,
    pub connectors: ConnectorsConfig,
    pub version_id: Uuid,
    pub loaded_at: DateTime<Utc>,
}

impl SpecBundle {
    pub fn load(
        topo_path: &Path,
        rules_path: &Path,
        freshness_path: &Path,
        jobs_path: &Path,
        connectors_path: &Path,
    ) -> anyhow::Result<Self> {
        let topo_data = fs::read_to_string(topo_path)?;
        let rules_data = fs::read_to_string(rules_path)?;
        let freshness_data = fs::read_to_string(freshness_path)?;
        let jobs_data = fs::read_to_string(jobs_path)?;
        let topology: TopologySpec = serde_yaml::from_str(&topo_data)?;
        topology.validate()?;
        let rules: RulesSpec = serde_yaml::from_str(&rules_data)?;
        rules.validate()?;
        let freshness: specs::FreshnessSpec = serde_yaml::from_str(&freshness_data)?;
        freshness.validate(&topology)?;
        let jobs: specs::JobHealthSpec = serde_yaml::from_str(&jobs_data)?;
        jobs.validate(&topology)?;
        let connectors = load_connectors_config(connectors_path)?;
        Ok(Self {
            topology,
            rules,
            freshness,
            jobs,
            connectors,
            version_id: Uuid::new_v4(),
            loaded_at: Utc::now(),
        })
    }
}

fn load_connectors_config(path: &Path) -> anyhow::Result<ConnectorsConfig> {
    match fs::read_to_string(path) {
        Ok(data) => {
            if data.trim().is_empty() {
                Ok(ConnectorsConfig::default())
            } else {
                let parsed: ConnectorsConfig = serde_yaml::from_str(&data)?;
                Ok(parsed)
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(ConnectorsConfig::default()),
        Err(err) => Err(err.into()),
    }
}

#[derive(Clone)]
pub struct RuntimeHandle {
    inner: Arc<RuntimeInner>,
    reload_tx: mpsc::Sender<()>,
}

impl RuntimeHandle {
    pub fn record_metric(&self, point: MetricPoint) {
        self.inner.record_metric(point);
    }

    pub fn record_endpoint(&self, record: EndpointHealthRecord) {
        self.inner.record_endpoint(record);
    }

    pub fn record_dataset(&self, record: DatasetFreshnessRecord) {
        self.inner.record_dataset(record);
    }

    pub fn record_yarn(&self, record: YarnAppRecord) {
        self.inner.record_yarn(record);
    }

    pub fn specs(&self) -> SpecBundle {
        self.inner.specs.read().clone()
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<RuntimeEvent> {
        self.inner.event_tx.subscribe()
    }

    pub fn dropped_count(&self) -> usize {
        self.inner.dropped_count.load(Ordering::Relaxed)
    }

    pub fn dropped_jobs(&self) -> usize {
        self.inner.dropped_jobs.load(Ordering::Relaxed)
    }

    pub fn dropped_freshness(&self) -> usize {
        self.inner.dropped_freshness.load(Ordering::Relaxed)
    }

    pub fn request_reload(&self) {
        let _ = self.reload_tx.try_send(());
    }
}

#[derive(Debug, Clone)]
pub enum RuntimeEvent {
    SpecsApplied(SpecBundle),
    ReloadRejected(String),
    EndpointUpdate(EndpointHealthRecord),
    MetricArrived(MetricPoint),
    AnomalyTriggered(AnomalyEvent),
    DatasetFreshness(DatasetFreshnessRecord),
    YarnApp(YarnAppRecord),
}

struct RuntimeInner {
    storage: Arc<dyn Storage>,
    specs: RwLock<SpecBundle>,
    metrics: Mutex<HashMap<String, VecDeque<MetricPoint>>>,
    endpoints: Mutex<HashMap<String, EndpointHealthRecord>>,
    dropped_count: Arc<AtomicUsize>,
    dropped_freshness: Arc<AtomicUsize>,
    job_events: Mutex<HashMap<String, VecDeque<YarnAppRecord>>>,
    dropped_jobs: Arc<AtomicUsize>,
    event_tx: broadcast::Sender<RuntimeEvent>,
    anomaly_engine: Mutex<AnomalyEngine>,
    rss_limit_mb: u64,
}

impl RuntimeInner {
    fn record_metric(&self, point: MetricPoint) {
        if let Err(err) = self
            .event_tx
            .send(RuntimeEvent::MetricArrived(point.clone()))
        {
            debug!(error = %err, "metric broadcast failed");
        }
        let events = {
            let mut engine = self.anomaly_engine.lock();
            engine.ingest(&point.metric, point.ts, point.value)
        };
        for event in events {
            let _ = self.event_tx.send(RuntimeEvent::AnomalyTriggered(event));
        }
        {
            let mut guard = self.metrics.lock();
            let buf = guard
                .entry(point.metric.clone())
                .or_insert_with(VecDeque::new);
            buf.push_back(point.clone());
            const LIMIT: usize = 10_000;
            while buf.len() > LIMIT {
                buf.pop_front();
                self.dropped_count.fetch_add(1, Ordering::Relaxed);
            }
        }
        if self.over_rss_cap() {
            warn!("rss cap exceeded; samplers should slow down");
        } else {
            let storage = Arc::clone(&self.storage);
            tokio::spawn(async move {
                if let Err(err) = storage.insert_metric_points(&[point]).await {
                    warn!(error = %err, "failed to persist metric");
                }
            });
        }
    }

    fn record_endpoint(&self, record: EndpointHealthRecord) {
        if let Err(err) = self
            .event_tx
            .send(RuntimeEvent::EndpointUpdate(record.clone()))
        {
            debug!(error = %err, "endpoint broadcast failed");
        }
        {
            let mut guard = self.endpoints.lock();
            guard.insert(record.service_id.clone(), record.clone());
        }
        let storage = Arc::clone(&self.storage);
        tokio::spawn(async move {
            if let Err(err) = storage.insert_endpoint_health(&record).await {
                warn!(error = %err, "failed to persist endpoint");
            }
        });
    }

    fn record_dataset(&self, record: DatasetFreshnessRecord) {
        if let Err(err) = self
            .event_tx
            .send(RuntimeEvent::DatasetFreshness(record.clone()))
        {
            debug!(error = %err, "dataset broadcast failed");
            self.dropped_freshness.fetch_add(1, Ordering::Relaxed);
        }
        let storage = Arc::clone(&self.storage);
        tokio::spawn(async move {
            if let Err(err) = storage.insert_dataset_freshness(&record).await {
                warn!(error = %err, "failed to persist dataset freshness");
            }
            if let Err(err) = storage.upsert_dataset_latest(&record).await {
                warn!(error = %err, "failed to upsert dataset latest");
            }
        });
    }

    fn record_yarn(&self, record: YarnAppRecord) {
        if let Err(err) = self.event_tx.send(RuntimeEvent::YarnApp(record.clone())) {
            debug!(error = %err, "yarn app broadcast failed");
        }
        {
            let mut guard = self.job_events.lock();
            let buf = guard
                .entry(record.queue.clone())
                .or_insert_with(VecDeque::new);
            buf.push_back(record.clone());
            const LIMIT: usize = 10_000;
            while buf.len() > LIMIT {
                buf.pop_front();
                self.dropped_jobs.fetch_add(1, Ordering::Relaxed);
            }
        }
        let storage = Arc::clone(&self.storage);
        tokio::spawn(async move {
            if let Err(err) = storage
                .insert_yarn_apps(std::slice::from_ref(&record))
                .await
            {
                warn!(error = %err, "failed to persist yarn apps");
            }
            if let Err(err) = storage.upsert_yarn_latest(&record).await {
                warn!(error = %err, "failed to upsert yarn latest");
            }
        });
    }

    fn set_anomaly_rules(&self, configs: Vec<AnomalyRuleConfig>) {
        *self.anomaly_engine.lock() = AnomalyEngine::new(&configs);
    }

    fn over_rss_cap(&self) -> bool {
        if let Ok(pid) = get_current_pid() {
            let mut sys = System::new();
            sys.refresh_process(pid);
            if let Some(proc_info) = sys.process(pid) {
                let rss_mb = proc_info.memory() / 1024;
                return rss_mb > self.rss_limit_mb;
            }
        }
        false
    }
}

pub struct Runtime {
    handle: RuntimeHandle,
    _watcher: RecommendedWatcher,
    _reload_tx: mpsc::Sender<()>,
    _tasks: Vec<JoinHandle<()>>,
    _dataset_supervisor: Arc<DatasetSupervisor>,
    _job_supervisor: Arc<JobSupervisor>,
}

impl Runtime {
    pub async fn start(opts: RuntimeOptions, storage: Arc<dyn Storage>) -> anyhow::Result<Self> {
        storage.init().await?;
        let specs = SpecBundle::load(
            &opts.topology_path,
            &opts.rules_path,
            &opts.freshness_path,
            &opts.jobs_path,
            &opts.connectors_path,
        )?;
        let anomaly_configs = AnomalyRuleConfig::from_specs(&specs.rules.anomalies)?;
        let (event_tx, _) = broadcast::channel(1024);
        let inner = RuntimeInner {
            storage: Arc::clone(&storage),
            specs: RwLock::new(specs.clone()),
            metrics: Mutex::new(HashMap::new()),
            endpoints: Mutex::new(HashMap::new()),
            dropped_count: Arc::new(AtomicUsize::new(0)),
            dropped_freshness: Arc::new(AtomicUsize::new(0)),
            job_events: Mutex::new(HashMap::new()),
            dropped_jobs: Arc::new(AtomicUsize::new(0)),
            event_tx,
            anomaly_engine: Mutex::new(AnomalyEngine::new(&anomaly_configs)),
            rss_limit_mb: opts.rss_limit_mb,
        };
        let (reload_tx, mut reload_rx) = mpsc::channel::<()>(8);
        let handle = RuntimeHandle {
            inner: Arc::new(inner),
            reload_tx: reload_tx.clone(),
        };
        let watcher_opts = opts.clone();
        let watcher_tx = reload_tx.clone();
        let mut watcher = notify::recommended_watcher(move |_| {
            let _ = watcher_tx.try_send(());
        })?;
        watcher.watch(&opts.topology_path, RecursiveMode::NonRecursive)?;
        watcher.watch(&opts.rules_path, RecursiveMode::NonRecursive)?;
        watcher.watch(&opts.freshness_path, RecursiveMode::NonRecursive)?;
        watcher.watch(&opts.jobs_path, RecursiveMode::NonRecursive)?;
        watcher.watch(&opts.connectors_path, RecursiveMode::NonRecursive)?;

        let fixture_path = opts
            .freshness_fixtures
            .clone()
            .unwrap_or_else(|| PathBuf::from("configs/examples/freshness.fixtures.yaml"));
        let freshness_sources = Arc::new(FreshnessSources::new(&fixture_path, &specs.connectors)?);
        let dataset_supervisor = Arc::new(DatasetSupervisor::new(
            handle.clone(),
            freshness_sources.clone(),
        ));
        dataset_supervisor.apply(
            specs.freshness.datasets.clone(),
            build_threshold_map(&specs.rules.thresholds),
        );
        let yarn_fixture_path = opts
            .yarn_fixtures
            .clone()
            .unwrap_or_else(|| PathBuf::from("configs/examples/yarn.fixtures.yaml"));
        let yarn_provider: Arc<dyn YarnProvider> =
            Arc::new(MockYarnConnector::from_path(&yarn_fixture_path)?);
        let job_supervisor = Arc::new(JobSupervisor::new(handle.clone(), yarn_provider));
        job_supervisor.apply(
            specs.jobs.monitors.clone(),
            build_job_thresholds(&specs.rules.thresholds),
        );

        let runtime_handle = handle.clone();
        let storage_clone = Arc::clone(&storage);
        let dataset_for_reload = dataset_supervisor.clone();
        let jobs_for_reload = job_supervisor.clone();
        let fixture_path_for_reload = fixture_path.clone();
        let reload_task = tokio::spawn(async move {
            while let Some(_) = reload_rx.recv().await {
                match SpecBundle::load(
                    &watcher_opts.topology_path,
                    &watcher_opts.rules_path,
                    &watcher_opts.freshness_path,
                    &watcher_opts.jobs_path,
                    &watcher_opts.connectors_path,
                ) {
                    Ok(bundle) => {
                        match FreshnessSources::new(&fixture_path_for_reload, &bundle.connectors) {
                            Ok(new_sources) => {
                                dataset_for_reload.set_sources(Arc::new(new_sources));
                            }
                            Err(err) => {
                                warn!(error = %err, "failed to rebuild freshness sources");
                                continue;
                            }
                        }
                        match AnomalyRuleConfig::from_specs(&bundle.rules.anomalies) {
                            Ok(configs) => runtime_handle.inner.set_anomaly_rules(configs),
                            Err(err) => warn!(error = %err, "failed to rebuild anomaly rules"),
                        }
                        dataset_for_reload.apply(
                            bundle.freshness.datasets.clone(),
                            build_threshold_map(&bundle.rules.thresholds),
                        );
                        jobs_for_reload.apply(
                            bundle.jobs.monitors.clone(),
                            build_job_thresholds(&bundle.rules.thresholds),
                        );
                        *runtime_handle.inner.specs.write() = bundle.clone();
                        let _ = runtime_handle
                            .inner
                            .event_tx
                            .send(RuntimeEvent::SpecsApplied(bundle));
                    }
                    Err(err) => {
                        let _ = runtime_handle
                            .inner
                            .event_tx
                            .send(RuntimeEvent::ReloadRejected(err.to_string()));
                        warn!(error = %err, "spec reload rejected");
                    }
                }
            }
            drop(storage_clone);
        });
        let tasks = vec![reload_task];

        Ok(Self {
            handle,
            _watcher: watcher,
            _reload_tx: reload_tx,
            _tasks: tasks,
            _dataset_supervisor: dataset_supervisor,
            _job_supervisor: job_supervisor,
        })
    }

    pub fn handle(&self) -> RuntimeHandle {
        self.handle.clone()
    }
}

struct DatasetSupervisor {
    handle: RuntimeHandle,
    providers: Arc<RwLock<Arc<FreshnessSources>>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    states: Arc<Mutex<HashMap<String, DatasetLoopState>>>,
}

#[derive(Clone)]
struct DatasetLoopState {
    last_status: String,
    last_change: DateTime<Utc>,
}

impl DatasetSupervisor {
    fn new(handle: RuntimeHandle, providers: Arc<FreshnessSources>) -> Self {
        Self {
            handle,
            providers: Arc::new(RwLock::new(providers)),
            tasks: Mutex::new(Vec::new()),
            states: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn apply(
        &self,
        datasets: Vec<FreshnessDataset>,
        thresholds: HashMap<String, Vec<ThresholdRuleConfig>>,
    ) {
        self.stop_all();
        let desired: HashSet<String> = datasets.iter().map(|d| d.id.clone()).collect();
        {
            let mut states = self.states.lock();
            states.retain(|dataset_id, _| desired.contains(dataset_id));
        }
        for dataset in datasets {
            let dataset_thresholds = thresholds.get(&dataset.id).cloned().unwrap_or_default();
            self.spawn_dataset(dataset, dataset_thresholds);
        }
    }

    fn set_sources(&self, sources: Arc<FreshnessSources>) {
        *self.providers.write() = sources;
    }

    fn spawn_dataset(
        &self,
        dataset: FreshnessDataset,
        dataset_thresholds: Vec<ThresholdRuleConfig>,
    ) {
        let handle = self.handle.clone();
        let providers = Arc::clone(&self.providers);
        let states = Arc::clone(&self.states);
        let dataset_id = dataset.id.clone();
        let initial_state =
            states
                .lock()
                .get(&dataset_id)
                .cloned()
                .unwrap_or_else(|| DatasetLoopState {
                    last_status: "green".into(),
                    last_change: Utc::now(),
                });
        let service = match handle.specs().topology.service(&dataset.service_id) {
            Some(svc) => svc,
            None => {
                warn!(
                    dataset = %dataset.id,
                    service_id = %dataset.service_id,
                    "dataset references unknown service"
                );
                return;
            }
        };
        let task = tokio::spawn(async move {
            let poll = dataset.poll_interval();
            let base_sleep = TokioDuration::from_secs(std::cmp::max(1, poll.as_secs()));
            let mut last_status = initial_state.last_status;
            let mut last_change = initial_state.last_change;
            let mut rng = SmallRng::from_entropy();
            loop {
                let mut next_sleep = base_sleep;
                let now = Utc::now();
                let sources = { providers.read().clone() };
                let observation = sources.next_observation(&dataset, &service).await;
                let (max_ts, rowcount, lag_s, status, reason) = match observation {
                    Ok(obs) => {
                        let lag = (now - obs.max_ts).num_seconds().max(0);
                        let status = evaluate_status(lag, &dataset_thresholds);
                        (obs.max_ts, obs.rowcount, lag, status, None)
                    }
                    Err(err) => {
                        next_sleep =
                            std::cmp::min(base_sleep.mul_f64(4.0), TokioDuration::from_secs(600));
                        (now, 0, 0, "unknown".into(), Some(err.to_string()))
                    }
                };
                if status != last_status {
                    last_status = status.clone();
                    last_change = now;
                }
                let record = DatasetFreshnessRecord {
                    ts: now,
                    dataset_id: dataset.id.clone(),
                    service_id: dataset.service_id.clone(),
                    kind: dataset.kind.as_str().to_string(),
                    max_ts,
                    lag_s,
                    rowcount,
                    status: status.clone(),
                    reason,
                    last_change_ts: last_change,
                    tags: BTreeMap::new(),
                };
                handle.record_dataset(record);
                {
                    let mut state_guard = states.lock();
                    state_guard.insert(
                        dataset_id.clone(),
                        DatasetLoopState {
                            last_status: last_status.clone(),
                            last_change,
                        },
                    );
                }
                let next_sleep = sources.jitter_sleep(&dataset, next_sleep, &mut rng);
                sleep(next_sleep).await;
            }
        });
        self.tasks.lock().push(task);
    }

    fn stop_all(&self) {
        let mut tasks = self.tasks.lock();
        for handle in tasks.drain(..) {
            handle.abort();
        }
    }
}

impl Drop for DatasetSupervisor {
    fn drop(&mut self) {
        self.stop_all();
    }
}

struct JobSupervisor {
    handle: RuntimeHandle,
    provider: Arc<dyn YarnProvider>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    states: Arc<Mutex<HashMap<String, JobLoopCache>>>,
    semaphore: Arc<Semaphore>,
}

impl JobSupervisor {
    fn new(handle: RuntimeHandle, provider: Arc<dyn YarnProvider>) -> Self {
        Self {
            handle,
            provider,
            tasks: Mutex::new(Vec::new()),
            states: Arc::new(Mutex::new(HashMap::new())),
            semaphore: Arc::new(Semaphore::new(8)),
        }
    }

    fn apply(&self, monitors: Vec<JobMonitor>, thresholds: Vec<JobThresholdConfig>) {
        self.stop_all();
        let active: HashSet<String> = monitors.iter().map(job_monitor_key).collect();
        {
            let mut guard = self.states.lock();
            guard.retain(|key, _| active.contains(key));
        }
        let mut handles = Vec::new();
        for monitor in monitors {
            let key = job_monitor_key(&monitor);
            let initial_state = {
                let guard = self.states.lock();
                guard.get(&key).cloned().unwrap_or_default()
            };
            let handle = self.handle.clone();
            let provider = self.provider.clone();
            let states = self.states.clone();
            let semaphore = self.semaphore.clone();
            let thresholds_clone = thresholds.clone();
            handles.push(tokio::spawn(async move {
                run_job_loop(
                    key,
                    monitor,
                    initial_state,
                    handle,
                    provider,
                    states,
                    semaphore,
                    thresholds_clone,
                )
                .await;
            }));
        }
        *self.tasks.lock() = handles;
    }

    fn stop_all(&self) {
        let mut guard = self.tasks.lock();
        for task in guard.drain(..) {
            task.abort();
        }
    }
}

#[derive(Clone, Default)]
struct JobLoopCache {
    statuses: HashMap<String, JobStatusTracker>,
    streaks: HashMap<String, i64>,
}

#[derive(Clone)]
struct JobStatusTracker {
    last_status: String,
    last_change: DateTime<Utc>,
}

fn job_monitor_key(monitor: &JobMonitor) -> String {
    let mut parts: Vec<String> = monitor
        .selectors
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect();
    parts.sort();
    format!("{}::{}", monitor.service_id, parts.join(","))
}

struct FreshnessSources {
    fixtures: Arc<MockFreshnessProvider>,
    singlestore_mode: SinglestoreMode,
    singlestore_native: Option<Arc<SinglestoreNativeProvider>>,
    singlestore_jitter_pct: u8,
}

impl FreshnessSources {
    fn new(fixtures_path: &Path, connectors: &ConnectorsConfig) -> anyhow::Result<Self> {
        let fixtures = Arc::new(MockFreshnessProvider::from_path(fixtures_path)?);
        let singlestore_native = if connectors.singlestore.mode == SinglestoreMode::NativeMysql {
            Some(Arc::new(SinglestoreNativeProvider::new(
                connectors.singlestore.native.clone(),
            )?))
        } else {
            None
        };
        Ok(Self {
            fixtures,
            singlestore_mode: connectors.singlestore.mode.clone(),
            singlestore_native,
            singlestore_jitter_pct: connectors.singlestore.native.pool.jitter_pct,
        })
    }

    async fn next_observation(
        &self,
        dataset: &FreshnessDataset,
        service: &ServiceSpec,
    ) -> anyhow::Result<FreshnessObservation> {
        if matches!(dataset.kind, FreshnessKind::Singlestore)
            && matches!(self.singlestore_mode, SinglestoreMode::NativeMysql)
        {
            if let Some(native) = &self.singlestore_native {
                let query = build_dataset_query(dataset, service);
                return native.next_observation(&query).await;
            }
        }
        self.fixtures
            .next_observation(&dataset.id, dataset.kind.as_str())
            .map_err(|err| err.into())
    }

    fn jitter_sleep(
        &self,
        dataset: &FreshnessDataset,
        base: TokioDuration,
        rng: &mut SmallRng,
    ) -> TokioDuration {
        if matches!(dataset.kind, FreshnessKind::Singlestore)
            && matches!(self.singlestore_mode, SinglestoreMode::NativeMysql)
            && self.singlestore_jitter_pct > 0
        {
            let pct = self.singlestore_jitter_pct as f64 / 100.0;
            let delta = rng.gen_range(-pct..pct);
            let millis = base.as_millis() as f64 * (1.0 + delta);
            TokioDuration::from_millis(millis.max(1.0) as u64)
        } else {
            base
        }
    }
}

fn build_dataset_query(dataset: &FreshnessDataset, service: &ServiceSpec) -> DatasetQuery {
    DatasetQuery::new(
        &dataset.id,
        &dataset.database,
        &dataset.table,
        &dataset.ts_expr,
        dataset.r#where.clone(),
        &service.endpoint,
    )
}

async fn run_job_loop(
    key: String,
    monitor: JobMonitor,
    mut cache: JobLoopCache,
    handle: RuntimeHandle,
    provider: Arc<dyn YarnProvider>,
    states: Arc<Mutex<HashMap<String, JobLoopCache>>>,
    semaphore: Arc<Semaphore>,
    thresholds: Vec<JobThresholdConfig>,
) {
    let poll_interval = monitor.poll_interval();
    let base_sleep = TokioDuration::from_secs(std::cmp::max(1, poll_interval.as_secs()));
    let mut next_sleep = base_sleep;
    let mut consecutive_failures = 0usize;
    loop {
        let now = Utc::now();
        let fetch_result = {
            let permit = semaphore
                .clone()
                .acquire_owned()
                .await
                .expect("semaphore closed");
            let result = provider.fetch_apps(&monitor.service_id, &monitor.selectors);
            drop(permit);
            result
        };
        match fetch_result {
            Ok(apps) => {
                consecutive_failures = 0;
                next_sleep = base_sleep;
                let mut records = Vec::new();
                for app in apps {
                    let mut record = build_yarn_record(now, &monitor, &app);
                    let streak_key = format!("{}::{}", record.name, record.user);
                    let streak_entry = cache.streaks.entry(streak_key).or_insert(0);
                    if is_failure_state(&record) {
                        *streak_entry += 1;
                    } else if record.final_status.eq_ignore_ascii_case("SUCCEEDED") {
                        *streak_entry = 0;
                    }
                    let failure_streak = *streak_entry;
                    let (base_status, base_reason) = default_job_status(&record);
                    let (status, reason) = evaluate_job_status(
                        &record,
                        base_status,
                        base_reason,
                        failure_streak,
                        &thresholds,
                    );
                    let tracker =
                        cache
                            .statuses
                            .entry(record.app_id.clone())
                            .or_insert(JobStatusTracker {
                                last_status: "green".into(),
                                last_change: now,
                            });
                    if status != tracker.last_status {
                        tracker.last_status = status.clone();
                        tracker.last_change = now;
                    }
                    record.status = status;
                    record.reason = reason;
                    record.last_change_ts = tracker.last_change;
                    records.push(record);
                }
                for record in records {
                    handle.record_yarn(record);
                }
            }
            Err(err) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                let record = YarnAppRecord {
                    ts: now,
                    app_id: format!("{}::error", key),
                    name: "monitor".into(),
                    user: "".into(),
                    queue: monitor
                        .selectors
                        .get("queue")
                        .cloned()
                        .unwrap_or_else(|| "default".into()),
                    app_type: monitor
                        .selectors
                        .get("appType")
                        .cloned()
                        .unwrap_or_else(|| "spark".into()),
                    state: "UNKNOWN".into(),
                    final_status: "UNKNOWN".into(),
                    started_ts: None,
                    finished_ts: None,
                    duration_s: 0,
                    wait_s: 0,
                    status: "unknown".into(),
                    reason: Some(err.to_string()),
                    last_change_ts: now,
                    tags: monitor.selectors.clone(),
                };
                if let Some(tracker) = cache.statuses.get_mut(&record.app_id) {
                    tracker.last_status = "unknown".into();
                    tracker.last_change = now;
                } else {
                    cache.statuses.insert(
                        record.app_id.clone(),
                        JobStatusTracker {
                            last_status: "unknown".into(),
                            last_change: now,
                        },
                    );
                }
                handle.record_yarn(record);
                if consecutive_failures >= 3 {
                    let scaled = base_sleep.mul_f64(4.0);
                    let cap = TokioDuration::from_secs(600);
                    next_sleep = std::cmp::min(cap, scaled);
                }
            }
        }
        {
            let mut guard = states.lock();
            guard.insert(key.clone(), cache.clone());
        }
        sleep(next_sleep).await;
    }
}

fn build_yarn_record(
    now: DateTime<Utc>,
    monitor: &JobMonitor,
    app: &ma_connector_yarn::YarnApp,
) -> YarnAppRecord {
    let duration_s = compute_duration(app.started_ts, app.finished_ts, now);
    let wait_s = compute_wait(app.submitted_ts, app.started_ts);
    YarnAppRecord {
        ts: now,
        app_id: app.app_id.clone(),
        name: app.name.clone(),
        user: app.user.clone(),
        queue: app.queue.clone(),
        app_type: app.application_type.clone(),
        state: app.state.clone(),
        final_status: app.final_status.clone(),
        started_ts: app.started_ts,
        finished_ts: app.finished_ts,
        duration_s,
        wait_s,
        status: "green".into(),
        reason: None,
        last_change_ts: now,
        tags: monitor.selectors.clone(),
    }
}

fn compute_duration(
    started: Option<DateTime<Utc>>,
    finished: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> i64 {
    match started {
        Some(start) => {
            let end = finished.unwrap_or(now);
            (end - start).num_seconds().max(0)
        }
        None => 0,
    }
}

fn compute_wait(submitted: Option<DateTime<Utc>>, started: Option<DateTime<Utc>>) -> i64 {
    match (submitted, started) {
        (Some(sub), Some(start)) => (start - sub).num_seconds().max(0),
        _ => 0,
    }
}

fn is_failure_state(record: &YarnAppRecord) -> bool {
    record.final_status.eq_ignore_ascii_case("FAILED")
        || record.state.eq_ignore_ascii_case("FAILED")
}

fn default_job_status(record: &YarnAppRecord) -> (String, Option<String>) {
    if is_failure_state(record) {
        ("red".into(), Some("job_failed".into()))
    } else {
        ("green".into(), None)
    }
}

fn evaluate_job_status(
    record: &YarnAppRecord,
    base_status: String,
    base_reason: Option<String>,
    failure_streak: i64,
    configs: &[JobThresholdConfig],
) -> (String, Option<String>) {
    let mut status = base_status;
    let mut reason = base_reason;
    for sev in [Severity::Critical, Severity::Warning, Severity::Info] {
        if let Some(cfg) = configs
            .iter()
            .find(|cfg| cfg.severity == sev && threshold_matches(record, cfg))
        {
            let value = match cfg.metric {
                JobThresholdMetric::WaitSeconds => record.wait_s,
                JobThresholdMetric::FailureStreak => failure_streak,
            };
            if value > cfg.limit {
                status = match sev {
                    Severity::Critical => "red".into(),
                    _ => "yellow".into(),
                };
                reason = Some(match cfg.metric {
                    JobThresholdMetric::WaitSeconds => format!("wait_s>{}", cfg.limit),
                    JobThresholdMetric::FailureStreak => format!("failure_streak>{}", cfg.limit),
                });
                break;
            }
        }
    }
    (status, reason)
}

fn threshold_matches(record: &YarnAppRecord, cfg: &JobThresholdConfig) -> bool {
    cfg.matchers.iter().all(|(k, v)| match k.as_str() {
        "queue" => &record.queue == v,
        "appType" => &record.app_type == v,
        "user" => &record.user == v,
        "state" => &record.state == v,
        "finalStatus" => &record.final_status == v,
        _ => true,
    })
}

#[derive(Clone)]
struct ThresholdRuleConfig {
    severity: Severity,
    limit: i64,
}

fn build_threshold_map(
    rules: &[specs::ThresholdRule],
) -> HashMap<String, Vec<ThresholdRuleConfig>> {
    let mut map: HashMap<String, Vec<ThresholdRuleConfig>> = HashMap::new();
    for rule in rules {
        if let Some(dataset_id) = rule.match_.get("dataset_id") {
            if let Some(limit) = parse_rule_limit(&rule.rule) {
                map.entry(dataset_id.clone())
                    .or_default()
                    .push(ThresholdRuleConfig {
                        severity: rule.severity.clone(),
                        limit,
                    });
            }
        }
    }
    map
}

fn parse_rule_limit(rule: &str) -> Option<i64> {
    let parts: Vec<_> = rule.split_whitespace().collect();
    if parts.len() == 3 && parts[0] == "value" && (parts[1] == ">" || parts[1] == ">=") {
        return parts[2].parse().ok();
    }
    None
}

fn evaluate_status(lag_s: i64, configs: &[ThresholdRuleConfig]) -> String {
    for sev in [Severity::Critical, Severity::Warning, Severity::Info] {
        if configs
            .iter()
            .any(|cfg| cfg.severity == sev && lag_s > cfg.limit)
        {
            return match sev {
                Severity::Critical => "red".to_string(),
                _ => "yellow".to_string(),
            };
        }
    }
    "green".into()
}

#[derive(Clone)]
struct JobThresholdConfig {
    severity: Severity,
    limit: i64,
    metric: JobThresholdMetric,
    matchers: BTreeMap<String, String>,
}

#[derive(Clone)]
enum JobThresholdMetric {
    WaitSeconds,
    FailureStreak,
}

fn build_job_thresholds(rules: &[specs::ThresholdRule]) -> Vec<JobThresholdConfig> {
    rules
        .iter()
        .filter_map(|rule| {
            let metric = match rule.metric.as_str() {
                "wait_s" => JobThresholdMetric::WaitSeconds,
                "failure_streak" => JobThresholdMetric::FailureStreak,
                _ => return None,
            };
            let limit = parse_rule_limit(&rule.rule)?;
            Some(JobThresholdConfig {
                severity: rule.severity.clone(),
                limit,
                metric,
                matchers: rule.match_.clone(),
            })
        })
        .collect()
}

mod anomaly {
    use super::specs;
    use anyhow::Context;
    use chrono::{DateTime, Duration as ChronoDuration, Utc};
    use humantime::parse_duration;
    use std::collections::{HashMap, VecDeque};
    use std::convert::TryFrom;

    #[derive(Debug, Clone)]
    pub struct AnomalyEvent {
        pub rule_name: String,
        pub metric: String,
        pub ts: DateTime<Utc>,
        pub value: f64,
        pub message: String,
    }

    #[derive(Debug, Clone)]
    pub struct AnomalyRuleConfig {
        pub name: String,
        pub metric: String,
        pub detector: specs::DetectorKind,
        pub window: ChronoDuration,
    }

    impl AnomalyRuleConfig {
        pub fn from_specs(rules: &[specs::AnomalyRule]) -> anyhow::Result<Vec<Self>> {
            rules.iter().map(Self::try_from).collect()
        }
    }

    impl TryFrom<&specs::AnomalyRule> for AnomalyRuleConfig {
        type Error = anyhow::Error;

        fn try_from(rule: &specs::AnomalyRule) -> anyhow::Result<Self> {
            let window_std = parse_duration(&rule.window)
                .with_context(|| format!("invalid window '{}'", rule.window))?;
            let window = ChronoDuration::from_std(window_std)
                .with_context(|| format!("unsupported window '{}'", rule.window))?;
            Ok(Self {
                name: rule.name.clone(),
                metric: rule.metric.clone(),
                detector: rule.detector.clone(),
                window,
            })
        }
    }

    pub struct AnomalyEngine {
        detectors: HashMap<String, DetectorState>,
        metric_index: HashMap<String, Vec<String>>,
    }

    impl AnomalyEngine {
        pub fn new(configs: &[AnomalyRuleConfig]) -> Self {
            let mut detectors = HashMap::new();
            let mut metric_index: HashMap<String, Vec<String>> = HashMap::new();
            for config in configs {
                detectors.insert(config.name.clone(), DetectorState::new(config.clone()));
                metric_index
                    .entry(config.metric.clone())
                    .or_default()
                    .push(config.name.clone());
            }
            Self {
                detectors,
                metric_index,
            }
        }

        pub fn ingest(&mut self, metric: &str, ts: DateTime<Utc>, value: f64) -> Vec<AnomalyEvent> {
            let mut events = Vec::new();
            if let Some(rule_names) = self.metric_index.get(metric) {
                for name in rule_names {
                    if let Some(detector) = self.detectors.get_mut(name) {
                        if let Some(event) = detector.ingest(ts, value) {
                            events.push(event);
                        }
                    }
                }
            }
            events
        }
    }

    struct DetectorState {
        rule: AnomalyRuleConfig,
        variant: DetectorVariant,
    }

    impl DetectorState {
        fn new(rule: AnomalyRuleConfig) -> Self {
            let variant = match rule.detector {
                specs::DetectorKind::Ewma3Sigma => DetectorVariant::Ewma(EwmaState::default()),
                specs::DetectorKind::Zscore3Sigma => {
                    DetectorVariant::Zscore(ZscoreState::new(rule.window))
                }
                specs::DetectorKind::Poisson => DetectorVariant::Poisson(PoissonState::default()),
            };
            Self { rule, variant }
        }

        fn ingest(&mut self, ts: DateTime<Utc>, value: f64) -> Option<AnomalyEvent> {
            let triggered = match &mut self.variant {
                DetectorVariant::Ewma(state) => state.ingest(value),
                DetectorVariant::Zscore(state) => state.ingest(ts, value),
                DetectorVariant::Poisson(state) => state.ingest(ts, value),
            };
            if triggered {
                Some(AnomalyEvent {
                    rule_name: self.rule.name.clone(),
                    metric: self.rule.metric.clone(),
                    ts,
                    value,
                    message: format!(
                        "{} triggered for {}",
                        self.rule.detector_name(),
                        self.rule.metric
                    ),
                })
            } else {
                None
            }
        }
    }

    enum DetectorVariant {
        Ewma(EwmaState),
        Zscore(ZscoreState),
        Poisson(PoissonState),
    }

    impl AnomalyRuleConfig {
        fn detector_name(&self) -> &'static str {
            match self.detector {
                specs::DetectorKind::Ewma3Sigma => "ewma_3sigma",
                specs::DetectorKind::Zscore3Sigma => "zscore_3sigma",
                specs::DetectorKind::Poisson => "poisson",
            }
        }
    }

    #[derive(Default)]
    struct EwmaState {
        mean: f64,
        variance: f64,
        initialized: bool,
        count: usize,
        warmup: usize,
        alpha: f64,
        min_window: usize,
    }

    impl EwmaState {
        fn ingest(&mut self, value: f64) -> bool {
            if !self.initialized {
                self.mean = value;
                self.variance = 0.0;
                self.initialized = true;
                self.count = 1;
                self.warmup = 20;
                self.alpha = 0.3;
                self.min_window = 5;
                return false;
            }
            let diff = value - self.mean;
            self.mean += self.alpha * diff;
            self.variance = (1.0 - self.alpha) * (self.variance + self.alpha * diff * diff);
            self.count += 1;
            if self.count < self.warmup || self.count < self.min_window {
                return false;
            }
            let std = self.variance.sqrt();
            std > 0.0 && diff.abs() >= 3.0 * std
        }
    }

    struct ZscoreState {
        window: ChronoDuration,
        samples: VecDeque<(DateTime<Utc>, f64)>,
    }

    impl ZscoreState {
        fn new(window: ChronoDuration) -> Self {
            Self {
                window,
                samples: VecDeque::new(),
            }
        }

        fn ingest(&mut self, ts: DateTime<Utc>, value: f64) -> bool {
            self.samples.push_back((ts, value));
            while let Some((front_ts, _)) = self.samples.front() {
                if ts - *front_ts > self.window {
                    self.samples.pop_front();
                } else {
                    break;
                }
            }
            if self.samples.len() < 5 {
                return false;
            }
            let (sum, sum_sq) = self
                .samples
                .iter()
                .fold((0.0, 0.0), |(s, sq), (_, v)| (s + v, sq + v * v));
            let n = self.samples.len() as f64;
            let mean = sum / n;
            let variance = (sum_sq / n) - mean * mean;
            if variance <= 0.0 {
                return false;
            }
            let std = variance.sqrt();
            (value - mean).abs() >= 3.0 * std
        }
    }

    #[derive(Default)]
    struct PoissonState {
        buckets: VecDeque<(i64, f64)>,
        streak: usize,
    }

    impl PoissonState {
        fn ingest(&mut self, ts: DateTime<Utc>, value: f64) -> bool {
            let bucket = ts.timestamp() / 60;
            if let Some((last_bucket, count)) = self.buckets.back_mut() {
                if *last_bucket == bucket {
                    *count += value.max(0.0);
                } else {
                    self.buckets.push_back((bucket, value.max(0.0)));
                }
            } else {
                self.buckets.push_back((bucket, value.max(0.0)));
            }
            while self.buckets.len() > 12 {
                self.buckets.pop_front();
            }
            if self.buckets.len() < 3 {
                self.streak = 0;
                return false;
            }
            let current = self.buckets.back().map(|(_, c)| *c).unwrap_or(0.0);
            let baseline_values: Vec<f64> = self
                .buckets
                .iter()
                .rev()
                .skip(1)
                .take(10)
                .map(|(_, c)| *c)
                .collect();
            let baseline_avg = if baseline_values.is_empty() {
                0.0
            } else {
                baseline_values.iter().sum::<f64>() / baseline_values.len() as f64
            };
            if baseline_avg <= 0.0 {
                self.streak = 0;
                return false;
            }
            let triggered = current > baseline_avg * 3.0;
            if triggered {
                self.streak += 1;
            } else {
                self.streak = 0;
            }
            triggered && self.streak >= 2
        }
    }
}
