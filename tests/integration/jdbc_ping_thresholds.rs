use ma_core::EndpointStatus;
use ma_integration_tests::{sample_endpoint, start_runtime_with_mock};
use tokio::time::{sleep, Duration};

#[tokio::test]
async fn thresholds_track_last_change() {
    let fixture = start_runtime_with_mock().await;
    let handle = fixture.handle();
    let up = sample_endpoint(EndpointStatus::Up);
    handle.record_endpoint(up);
    let degraded = sample_endpoint(EndpointStatus::Degraded);
    handle.record_endpoint(degraded.clone());
    sleep(Duration::from_millis(50)).await;
    let _last = handle.subscribe_events().try_recv().ok();
    assert!(fixture.storage.endpoints_len() >= 2);
    let specs = handle.specs();
    assert_eq!(specs.topology.nodes.len(), 1);
}
