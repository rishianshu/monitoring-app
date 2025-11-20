use ma_core::FreshnessDataset;
use ma_freshness_provider::{FreshnessObservation, FreshnessProvider, MockFreshnessProvider};
use std::path::Path;

pub struct HiveFreshnessConnector {
    provider: Box<dyn FreshnessProvider>,
}

impl HiveFreshnessConnector {
    pub fn from_mock_fixture(path: &Path) -> anyhow::Result<Self> {
        let provider = MockFreshnessProvider::from_path(path)?;
        Ok(Self {
            provider: Box::new(provider),
        })
    }

    pub fn next_observation(
        &self,
        dataset: &FreshnessDataset,
    ) -> anyhow::Result<FreshnessObservation> {
        self.provider.next_observation(&dataset.id, "hive")
    }
}
