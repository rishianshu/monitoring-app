use chrono::Utc;
use ma_core::{MetricPoint, RuntimeHandle};
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tokio::time::sleep;

pub fn spawn(handle: RuntimeHandle, cadence: Duration) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut rng = StdRng::from_entropy();
        loop {
            let start = Instant::now();
            let ts = Utc::now();
            emit(&handle, ts, "cpu.util_pct", rng.gen_range(10.0..80.0), "%");
            emit(&handle, ts, "mem.used_pct", rng.gen_range(20.0..90.0), "%");
            emit(
                &handle,
                ts,
                "net.rx_kbps",
                rng.gen_range(100.0..10_000.0),
                "KB/s",
            );
            emit(
                &handle,
                ts,
                "net.tx_kbps",
                rng.gen_range(100.0..10_000.0),
                "KB/s",
            );

            let elapsed = start.elapsed();
            if elapsed < cadence {
                sleep(cadence - elapsed).await;
            }
        }
    })
}

fn emit(handle: &RuntimeHandle, ts: chrono::DateTime<Utc>, metric: &str, value: f64, unit: &str) {
    handle.record_metric(MetricPoint {
        ts,
        subject: "system".to_string(),
        metric: metric.to_string(),
        value,
        unit: unit.to_string(),
        tags: BTreeMap::new(),
    });
}
