use ma_core::SpecBundle;
use std::fs;
use tempfile;

#[test]
fn invalid_specs_rejected_valid_applied() {
    let tmp = tempfile::tempdir().expect("tmp");
    let topo = tmp.path().join("topology.yaml");
    let rules = tmp.path().join("rules.yaml");
    let freshness = tmp.path().join("freshness.yaml");
    let jobs = tmp.path().join("jobs.yaml");
    let connectors = tmp.path().join("connectors.yaml");
    fs::write(
        &topo,
        r#"v: 1
nodes:
  - id: node-1
    labels: {}
    services:
      - id: svc
        kind: postgres
        endpoint: jdbc:postgresql://localhost:5432/app
"#,
    )
    .unwrap();
    fs::write(
        &rules,
        r#"thresholds: []
anomaly: []
"#,
    )
    .unwrap();
    fs::write(
        &freshness,
        r#"v: 1
datasets: []
"#,
    )
    .unwrap();
    fs::write(&jobs, "v: 1\nmonitors: []\n").unwrap();
    fs::write(
        &connectors,
        r#"v: 1
singlestore:
  mode: mock
  native:
    pool:
      max_connections: 4
      connect_timeout: 2s
      query_timeout: 1500ms
      jitter_pct: 10
    credentials:
      env: {}
      file: null
      exec: null
    tls:
      ca_file: null
      insecure_skip_verify: false
    record_replay:
      mode: off
      fixtures_path: null
"#,
    )
    .unwrap();
    SpecBundle::load(&topo, &rules, &freshness, &jobs, &connectors).expect("valid load");
    fs::write(&topo, "v: 1\nnodes: []\n").unwrap();
    assert!(SpecBundle::load(&topo, &rules, &freshness, &jobs, &connectors).is_err());
}
