use anyhow::{anyhow, ensure, Context, Result};
use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde::{Deserialize, Deserializer};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;

#[derive(Debug, Clone)]
pub struct YarnApp {
    pub app_id: String,
    pub name: String,
    pub user: String,
    pub queue: String,
    pub application_type: String,
    pub state: String,
    pub final_status: String,
    pub submitted_ts: Option<DateTime<Utc>>,
    pub started_ts: Option<DateTime<Utc>>,
    pub finished_ts: Option<DateTime<Utc>>,
}

pub trait YarnProvider: Send + Sync {
    fn fetch_apps(
        &self,
        service_id: &str,
        selectors: &BTreeMap<String, String>,
    ) -> Result<Vec<YarnApp>>;
}

pub struct MockYarnProvider {
    monitors: Mutex<HashMap<String, FixtureCursor>>,
}

impl MockYarnProvider {
    pub fn from_path(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path)?;
        let data: FixtureFile = serde_yaml::from_str(&text)?;
        ensure!(data.v == 1, "unsupported yarn fixture version {}", data.v);
        let monitors_data = data.monitors;
        let mut monitors = HashMap::new();
        for monitor in monitors_data {
            let key = selectors_key(&monitor.service_id, &monitor.selectors);
            monitors.insert(key, FixtureCursor::new(monitor));
        }
        Ok(Self {
            monitors: Mutex::new(monitors),
        })
    }
}

impl YarnProvider for MockYarnProvider {
    fn fetch_apps(
        &self,
        service_id: &str,
        selectors: &BTreeMap<String, String>,
    ) -> Result<Vec<YarnApp>> {
        let key = selectors_key(service_id, selectors);
        let mut guard = self.monitors.lock();
        let cursor = guard
            .get_mut(&key)
            .with_context(|| format!("monitor not found for {}", key))?;
        match cursor.next_snapshot() {
            FixtureSnapshot::Apps { apps } => Ok(apps
                .into_iter()
                .map(|app| YarnApp {
                    app_id: app.id,
                    name: app.name,
                    user: app.user,
                    queue: app.queue,
                    application_type: app.application_type,
                    state: app.state,
                    final_status: app.final_status,
                    submitted_ts: app.submitted_time,
                    started_ts: app.started_time,
                    finished_ts: app.finished_time,
                })
                .collect()),
            FixtureSnapshot::Error { error } => Err(anyhow!(error)),
        }
    }
}

#[derive(Debug, Deserialize)]
struct FixtureFile {
    v: u32,
    monitors: Vec<FixtureMonitor>,
}

#[derive(Debug, Deserialize)]
struct FixtureMonitor {
    service_id: String,
    #[serde(default)]
    selectors: BTreeMap<String, String>,
    sequence: Vec<FixtureSnapshot>,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(untagged)]
enum FixtureSnapshot {
    Apps { apps: Vec<FixtureApp> },
    Error { error: String },
}

#[derive(Debug, Deserialize, Clone)]
struct FixtureApp {
    id: String,
    name: String,
    user: String,
    queue: String,
    #[serde(rename = "applicationType")]
    application_type: String,
    state: String,
    #[serde(rename = "finalStatus")]
    final_status: String,
    #[serde(rename = "submittedTime", deserialize_with = "deserialize_optional_ts")]
    submitted_time: Option<DateTime<Utc>>,
    #[serde(rename = "startedTime", deserialize_with = "deserialize_optional_ts")]
    started_time: Option<DateTime<Utc>>,
    #[serde(rename = "finishedTime", deserialize_with = "deserialize_optional_ts")]
    finished_time: Option<DateTime<Utc>>,
}

struct FixtureCursor {
    monitor: FixtureMonitor,
    index: usize,
}

impl FixtureCursor {
    fn new(monitor: FixtureMonitor) -> Self {
        Self { monitor, index: 0 }
    }

    fn next_snapshot(&mut self) -> FixtureSnapshot {
        let snapshot = self
            .monitor
            .sequence
            .get(self.index)
            .cloned()
            .unwrap_or_else(|| {
                self.monitor
                    .sequence
                    .last()
                    .cloned()
                    .expect("fixture empty")
            });
        if self.index + 1 < self.monitor.sequence.len() {
            self.index += 1;
        }
        snapshot
    }
}

fn selectors_key(service_id: &str, selectors: &BTreeMap<String, String>) -> String {
    let mut parts: Vec<String> = selectors
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect();
    parts.sort();
    format!("{}::{}", service_id, parts.join(","))
}

fn deserialize_optional_ts<'de, D>(deserializer: D) -> Result<Option<DateTime<Utc>>, D::Error>
where
    D: Deserializer<'de>,
{
    let opt = Option::<String>::deserialize(deserializer)?;
    match opt {
        Some(val) => DateTime::parse_from_rfc3339(&val)
            .map(|dt| Some(dt.with_timezone(&Utc)))
            .map_err(serde::de::Error::custom),
        None => Ok(None),
    }
}
