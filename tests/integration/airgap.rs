use ma_core::TopologySpec;
use serde_yaml;

#[test]
fn allowlist_matches_spec_endpoints() {
    let spec: TopologySpec = serde_yaml::from_str(
        r#"v: 1
nodes:
  - id: node-allow
    labels: { env: test }
    services:
      - id: svc-1
        kind: postgres
        endpoint: jdbc:postgresql://db1:5432/app
      - id: svc-2
        kind: singlestore
        endpoint: jdbc:mysql://db2:3306
"#,
    )
    .expect("parse topo");
    let services = spec.jdbc_services();
    assert_eq!(services.len(), 2);
    assert!(services.iter().any(|s| s.endpoint.contains("db1")));
    assert!(services.iter().any(|s| s.endpoint.contains("db2")));
}
