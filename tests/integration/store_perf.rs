use ma_core::Storage;
use ma_integration_tests::sample_metric;
use ma_store_duckdb::{DuckDbStore, StoreMode};
use std::time::{Duration, Instant};
use tempfile;

#[tokio::test]
async fn cli_store_persists_metrics() {
    let tmp = tempfile::tempdir().expect("tmp");
    let db_path = tmp.path().join("store.duckdb");
    let store = DuckDbStore::new(StoreMode::Cli, &db_path).expect("store");
    store.init().await.expect("init");
    let points: Vec<_> = (0..500)
        .map(|i| {
            let mut p = sample_metric(i as f64);
            p.subject = format!("subject-{i}");
            p
        })
        .collect();
    let start = Instant::now();
    store.insert_metric_points(&points).await.expect("insert");
    assert!(start.elapsed() < Duration::from_millis(300));
}
