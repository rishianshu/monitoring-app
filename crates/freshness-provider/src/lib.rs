use anyhow::Context;
use chrono::{DateTime, Utc};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_yaml;
use std::collections::HashMap;
use std::fs;
use std::path::Path;

#[derive(Debug, Clone)]
pub struct FreshnessObservation {
    pub max_ts: DateTime<Utc>,
    pub rowcount: i64,
}

pub trait FreshnessProvider: Send + Sync {
    fn next_observation(
        &self,
        dataset_id: &str,
        dataset_kind: &str,
    ) -> anyhow::Result<FreshnessObservation>;
}

pub struct MockFreshnessProvider {
    fixtures: Mutex<HashMap<String, FixtureCursor>>,
}

impl MockFreshnessProvider {
    pub fn from_path(path: &Path) -> anyhow::Result<Self> {
        let text = fs::read_to_string(path)?;
        let data: FixtureFile = serde_yaml::from_str(&text)?;
        let mut fixtures = HashMap::new();
        for entry in data.datasets {
            fixtures.insert(entry.id.clone(), FixtureCursor::new(entry));
        }
        Ok(Self {
            fixtures: Mutex::new(fixtures),
        })
    }
}

impl FreshnessProvider for MockFreshnessProvider {
    fn next_observation(
        &self,
        dataset_id: &str,
        _dataset_kind: &str,
    ) -> anyhow::Result<FreshnessObservation> {
        let mut guard = self.fixtures.lock();
        let cursor = guard
            .get_mut(dataset_id)
            .context("dataset not found in fixtures")?;
        let obs = cursor.next_obs();
        if let Some(err) = obs.error {
            anyhow::bail!(err);
        }
        Ok(FreshnessObservation {
            max_ts: obs.max_ts,
            rowcount: obs.rowcount,
        })
    }
}

#[derive(Debug, Deserialize)]
struct FixtureFile {
    #[allow(dead_code)]
    v: u32,
    datasets: Vec<FixtureDataset>,
}

#[derive(Debug, Deserialize, Clone)]
struct FixtureDataset {
    id: String,
    sequence: Vec<FixtureObservation>,
}

#[derive(Debug, Deserialize, Clone)]
struct FixtureObservation {
    #[serde(deserialize_with = "deserialize_rfc3339")]
    max_ts: DateTime<Utc>,
    rowcount: i64,
    #[serde(default)]
    error: Option<String>,
}

struct FixtureCursor {
    dataset: FixtureDataset,
    index: usize,
}

impl FixtureCursor {
    fn new(dataset: FixtureDataset) -> Self {
        Self { dataset, index: 0 }
    }

    fn next_obs(&mut self) -> FixtureObservation {
        let obs = self
            .dataset
            .sequence
            .get(self.index)
            .cloned()
            .unwrap_or_else(|| {
                self.dataset
                    .sequence
                    .last()
                    .cloned()
                    .expect("fixture empty")
            });
        if self.index + 1 < self.dataset.sequence.len() {
            self.index += 1;
        }
        obs
    }
}

fn deserialize_rfc3339<'de, D>(deserializer: D) -> Result<DateTime<Utc>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    DateTime::parse_from_rfc3339(&s)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(serde::de::Error::custom)
}
