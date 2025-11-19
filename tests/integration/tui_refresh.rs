use ma_core::RuntimeEvent;
use ma_integration_tests::{sample_metric, start_runtime_with_mock};
use tokio::time::{timeout, Duration};

#[tokio::test]
async fn metric_events_arrive_within_refresh_window() {
    let fixture = start_runtime_with_mock().await;
    let handle = fixture.handle();
    let mut events = handle.subscribe_events();
    handle.record_metric(sample_metric(42.0));
    timeout(Duration::from_secs(3), async move {
        loop {
            if let Ok(RuntimeEvent::MetricArrived(_)) = events.recv().await {
                break;
            }
        }
    })
    .await
    .expect("metric event before 3s");
}
