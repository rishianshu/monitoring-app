use anyhow::{anyhow, Result};
use ma_core::RuntimeEvent;
use ma_integration_tests::{native_connectors_with_replay, FreshnessEnv};
use std::collections::HashMap;
use std::fs;
use std::time::Instant;
use tokio::time::{timeout, Duration};

#[tokio::test]
async fn native_sampler_p95_under_one_point_five_seconds() -> Result<()> {
    const COUNT: usize = 120;
    let env = FreshnessEnv::new();
    env.write_freshness(&build_dataset_spec(COUNT));
    env.write_fixtures("v: 1\ndatasets: []\n");
    let replay_path = env.tmp_path().join("s2-perf.yaml");
    fs::write(&replay_path, build_fixture_spec(COUNT))?;
    env.write_connectors(&native_connectors_with_replay(&replay_path));
    let runtime = env.start_runtime().await?;
    let handle = runtime.handle();
    let mut events = handle.subscribe_events();
    let start = Instant::now();
    let timings = timeout(Duration::from_secs(5), async {
        let mut seen: HashMap<String, u128> = HashMap::new();
        while seen.len() < COUNT {
            if let Ok(RuntimeEvent::DatasetFreshness(record)) = events.recv().await {
                if record.dataset_id.starts_with("ds-s2-perf") {
                    seen.entry(record.dataset_id.clone())
                        .or_insert_with(|| start.elapsed().as_millis());
                }
            }
        }
        seen
    })
    .await
    .map_err(|_| anyhow!("timed out collecting native sampler data"))?;
    let mut durations: Vec<u128> = timings.values().cloned().collect();
    durations.sort_unstable();
    let idx = ((durations.len() as f64) * 0.95).ceil() as usize - 1;
    let p95 = durations[idx.min(durations.len() - 1)];
    assert!(p95 <= 1_500, "p95 sampler latency {} ms", p95);
    Ok(())
}

fn build_dataset_spec(count: usize) -> String {
    let mut spec = String::from("v: 1\ndatasets:\n");
    for idx in 0..count {
        spec.push_str(&format!(
            "  - id: ds-s2-perf-{idx}\n    service_id: svc-singlestore\n    kind: singlestore\n    database: perf\n    table: ds_perf_{idx}\n    ts_expr: updated_at\n    poll_every: 15s\n"
        ));
    }
    spec
}

fn build_fixture_spec(count: usize) -> String {
    let mut spec = String::from("v: 1\ndatasets:\n");
    for idx in 0..count {
        spec.push_str(&format!(
            "  - id: ds-s2-perf-{idx}\n    sequence:\n      - max_ts: \"2025-11-21T05:{:02}:00Z\"\n        rowcount: {}\n",
            idx % 60,
            10_000 + idx
        ));
    }
    spec
}
