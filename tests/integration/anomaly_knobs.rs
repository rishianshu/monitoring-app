use ma_core::RuntimeEvent;
use ma_integration_tests::{sample_metric, start_runtime_with_mock};
use tokio::time::{timeout, Duration};

#[tokio::test]
async fn anomaly_triggers_on_outlier() {
    let fixture = start_runtime_with_mock().await;
    let handle = fixture.handle();
    let mut events = handle.subscribe_events();
    for i in 0..25 {
        handle.record_metric(sample_metric(10.0 + (i % 2) as f64));
    }
    handle.record_metric(sample_metric(200.0));
    let event = timeout(Duration::from_secs(1), async move {
        loop {
            if let Ok(RuntimeEvent::AnomalyTriggered(event)) = events.recv().await {
                break event;
            }
        }
    })
    .await
    .expect("anomaly event");
    assert_eq!(event.metric, "cpu.util_pct");
}
