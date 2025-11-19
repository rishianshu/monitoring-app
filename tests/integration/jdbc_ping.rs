use ma_core::EndpointStatus;
use ma_integration_tests::{sample_endpoint, start_runtime_with_mock};
use tokio::time::{sleep, Duration};

#[tokio::test]
async fn records_endpoint_status_variants() {
    let fixture = start_runtime_with_mock().await;
    let handle = fixture.handle();
    handle.record_endpoint(sample_endpoint(EndpointStatus::Up));
    handle.record_endpoint(sample_endpoint(EndpointStatus::Degraded));
    handle.record_endpoint(sample_endpoint(EndpointStatus::Down));
    sleep(Duration::from_millis(50)).await;
    assert_eq!(fixture.storage.endpoints_len(), 3);
}
