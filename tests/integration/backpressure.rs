use ma_integration_tests::{sample_metric, start_runtime_with_mock};

#[tokio::test]
async fn dropped_count_increments_when_ring_overflows() {
    let fixture = start_runtime_with_mock().await;
    let handle = fixture.handle();
    for _ in 0..10_500 {
        handle.record_metric(sample_metric(1.0));
    }
    assert!(handle.dropped_count() > 0);
}
