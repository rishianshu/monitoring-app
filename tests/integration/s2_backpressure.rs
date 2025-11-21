use anyhow::Result;
use chrono::Utc;
use ma_core::DatasetFreshnessRecord;
use ma_integration_tests::start_runtime_with_mock;
use std::collections::BTreeMap;

#[tokio::test]
async fn dropped_freshness_increments_when_channel_overflows() -> Result<()> {
    let fixture = start_runtime_with_mock().await;
    let handle = fixture.handle();
    for idx in 0..5_000 {
        handle.record_dataset(DatasetFreshnessRecord {
            ts: Utc::now(),
            dataset_id: format!("synthetic-{idx}"),
            service_id: "svc-jdbc".into(),
            kind: "singlestore".into(),
            max_ts: Utc::now(),
            lag_s: 0,
            rowcount: idx as i64,
            status: "green".into(),
            reason: None,
            last_change_ts: Utc::now(),
            tags: BTreeMap::new(),
        });
    }
    assert!(handle.dropped_freshness() > 0);
    Ok(())
}
