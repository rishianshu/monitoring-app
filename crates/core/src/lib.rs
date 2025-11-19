use async_trait::async_trait;
use chrono::{DateTime, Utc};
use notify::{RecommendedWatcher, RecursiveMode, Watcher};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, warn};
use uuid::Uuid;

use sysinfo::{get_current_pid, System};

use anomaly::{AnomalyEngine, AnomalyEvent, AnomalyRuleConfig};

pub use specs::{RulesSpec, ServiceKind, ServiceSpec, TopologySpec};
pub use RuntimeEvent::*;

mod specs {
    use super::*;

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

    #[derive(Debug, Clone, Serialize, Deserialize)]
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
    pub duckdb_path: PathBuf,
    pub profile: String,
    pub rss_limit_mb: u64,
}

#[async_trait]
pub trait Storage: Send + Sync + 'static {
    async fn init(&self) -> anyhow::Result<()>;
    async fn insert_metric_points(&self, points: &[MetricPoint]) -> anyhow::Result<()>;
    async fn insert_endpoint_health(&self, record: &EndpointHealthRecord) -> anyhow::Result<()>;
}

#[derive(Debug, Clone)]
pub struct SpecBundle {
    pub topology: TopologySpec,
    pub rules: RulesSpec,
    pub version_id: Uuid,
    pub loaded_at: DateTime<Utc>,
}

impl SpecBundle {
    pub fn load(topo_path: &Path, rules_path: &Path) -> anyhow::Result<Self> {
        let topo_data = fs::read_to_string(topo_path)?;
        let rules_data = fs::read_to_string(rules_path)?;
        let topology: TopologySpec = serde_yaml::from_str(&topo_data)?;
        topology.validate()?;
        let rules: RulesSpec = serde_yaml::from_str(&rules_data)?;
        rules.validate()?;
        Ok(Self {
            topology,
            rules,
            version_id: Uuid::new_v4(),
            loaded_at: Utc::now(),
        })
    }
}

#[derive(Clone)]
pub struct RuntimeHandle {
    inner: Arc<RuntimeInner>,
}

impl RuntimeHandle {
    pub fn record_metric(&self, point: MetricPoint) {
        self.inner.record_metric(point);
    }

    pub fn record_endpoint(&self, record: EndpointHealthRecord) {
        self.inner.record_endpoint(record);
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
}

#[derive(Debug, Clone)]
pub enum RuntimeEvent {
    SpecsApplied(SpecBundle),
    ReloadRejected(String),
    EndpointUpdate(EndpointHealthRecord),
    MetricArrived(MetricPoint),
    AnomalyTriggered(AnomalyEvent),
}

struct RuntimeInner {
    storage: Arc<dyn Storage>,
    specs: RwLock<SpecBundle>,
    metrics: Mutex<HashMap<String, VecDeque<MetricPoint>>>,
    endpoints: Mutex<HashMap<String, EndpointHealthRecord>>,
    dropped_count: Arc<AtomicUsize>,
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
}

impl Runtime {
    pub async fn start(opts: RuntimeOptions, storage: Arc<dyn Storage>) -> anyhow::Result<Self> {
        storage.init().await?;
        let specs = SpecBundle::load(&opts.topology_path, &opts.rules_path)?;
        let anomaly_configs = AnomalyRuleConfig::from_specs(&specs.rules.anomalies)?;
        let (event_tx, _) = broadcast::channel(1024);
        let inner = RuntimeInner {
            storage: Arc::clone(&storage),
            specs: RwLock::new(specs.clone()),
            metrics: Mutex::new(HashMap::new()),
            endpoints: Mutex::new(HashMap::new()),
            dropped_count: Arc::new(AtomicUsize::new(0)),
            event_tx,
            anomaly_engine: Mutex::new(AnomalyEngine::new(&anomaly_configs)),
            rss_limit_mb: opts.rss_limit_mb,
        };
        let handle = RuntimeHandle {
            inner: Arc::new(inner),
        };
        let (reload_tx, mut reload_rx) = mpsc::channel::<()>(8);
        let watcher_opts = opts.clone();
        let watcher_tx = reload_tx.clone();
        let mut watcher = notify::recommended_watcher(move |_| {
            let _ = watcher_tx.try_send(());
        })?;
        watcher.watch(&opts.topology_path, RecursiveMode::NonRecursive)?;
        watcher.watch(&opts.rules_path, RecursiveMode::NonRecursive)?;

        let runtime_handle = handle.clone();
        let storage_clone = Arc::clone(&storage);
        let reload_task = tokio::spawn(async move {
            while let Some(_) = reload_rx.recv().await {
                match SpecBundle::load(&watcher_opts.topology_path, &watcher_opts.rules_path) {
                    Ok(bundle) => {
                        match AnomalyRuleConfig::from_specs(&bundle.rules.anomalies) {
                            Ok(configs) => runtime_handle.inner.set_anomaly_rules(configs),
                            Err(err) => warn!(error = %err, "failed to rebuild anomaly rules"),
                        }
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

        Ok(Self {
            handle,
            _watcher: watcher,
            _reload_tx: reload_tx,
            _tasks: vec![reload_task],
        })
    }

    pub fn handle(&self) -> RuntimeHandle {
        self.handle.clone()
    }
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
