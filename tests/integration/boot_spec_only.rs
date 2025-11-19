use ma_core::EndpointStatus;
use ma_integration_tests::{sample_endpoint, sample_metric, start_runtime_with_mock};
use tokio::time::{sleep, Duration};

#[tokio::test]
async fn boot_spec_only_records_samples() {
    let fixture = start_runtime_with_mock().await;
    let handle = fixture.handle();
    assert!(fixture.storage.init_called());
    handle.record_metric(sample_metric(10.0));
    handle.record_endpoint(sample_endpoint(EndpointStatus::Up));
    sleep(Duration::from_millis(100)).await;
    assert_eq!(fixture.storage.metrics_len(), 1);
    assert_eq!(fixture.storage.endpoints_len(), 1);
    assert_eq!(handle.specs().topology.nodes.len(), 1);
}
