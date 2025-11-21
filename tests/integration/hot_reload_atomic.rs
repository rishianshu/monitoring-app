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
    SpecBundle::load(&topo, &rules, &freshness, &jobs).expect("valid load");
    fs::write(&topo, "v: 1\nnodes: []\n").unwrap();
    assert!(SpecBundle::load(&topo, &rules, &freshness, &jobs).is_err());
}
