use ma_integration_tests::{sample_metric, start_runtime_with_mock};

#[tokio::test]
async fn sampler_errors_do_not_crash() {
    let fixture = start_runtime_with_mock().await;
    let handle = fixture.handle();
    for _ in 0..5 {
        handle.record_metric(sample_metric(0.0));
    }
    assert_eq!(fixture.storage.metrics_len(), 0);
}
