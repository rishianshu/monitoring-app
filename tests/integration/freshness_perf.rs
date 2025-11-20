use anyhow::{anyhow, Result};
use ma_core::RuntimeEvent;
use ma_integration_tests::FreshnessEnv;
use std::collections::HashMap;
use std::time::Instant;
use tokio::time::{timeout, Duration};

#[tokio::test]
async fn sampler_p50_with_hundred_datasets_under_budget() -> Result<()> {
    const COUNT: usize = 120;
    let env = FreshnessEnv::new();
    env.write_freshness(&build_dataset_spec(COUNT));
    env.write_fixtures(&build_fixture_spec(COUNT));
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    let mut events = handle.subscribe_events();
    let start = Instant::now();
    let timings = timeout(Duration::from_secs(5), async {
        let mut seen: HashMap<String, u128> = HashMap::new();
        while seen.len() < COUNT {
            if let Ok(RuntimeEvent::DatasetFreshness(record)) = events.recv().await {
                if record.dataset_id.starts_with("ds-perf") {
                    seen.entry(record.dataset_id.clone())
                        .or_insert_with(|| start.elapsed().as_millis());
                }
            }
        }
        seen
    })
    .await
    .map_err(|_| anyhow!("timed out collecting sampler data"))?;
    let mut durations: Vec<u128> = timings.values().cloned().collect();
    durations.sort_unstable();
    let median = durations[durations.len() / 2];
    assert!(median <= 1_200, "median sampler duration {} ms", median);
    Ok(())
}

fn build_dataset_spec(count: usize) -> String {
    let mut spec = String::from("v: 1\ndatasets:\n");
    for idx in 0..count {
        spec.push_str(&format!(
            "  - id: ds-perf-{idx}\n    service_id: svc-hive\n    kind: hive\n    database: perf\n    table: ds_perffeed_{idx}\n    ts_expr: updated_at\n    poll_every: 15s\n"
        ));
    }
    spec
}

fn build_fixture_spec(count: usize) -> String {
    let mut spec = String::from("v: 1\ndatasets:\n");
    for idx in 0..count {
        spec.push_str(&format!(
            "  - id: ds-perf-{idx}\n    sequence:\n      - max_ts: \"2024-11-19T12:{:02}:00Z\"\n        rowcount: {}\n",
            idx % 60,
            100 + idx
        ));
    }
    spec
}
