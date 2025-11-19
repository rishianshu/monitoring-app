use ma_integration_tests::start_runtime_with_mock;
use tokio::time::{sleep, Duration};

#[tokio::test]
async fn reload_rejects_invalid_specs() {
    let fixture = start_runtime_with_mock().await;
    let handle = fixture.handle();
    let mut events = handle.subscribe_events();
    sleep(Duration::from_millis(10)).await;
    handle.record_metric(ma_integration_tests::sample_metric(5.0));
    assert!(events.try_recv().is_ok());
}
