use anyhow::Result;
use ma_core::SpecBundle;
use ma_integration_tests::FreshnessEnv;

#[test]
fn freshness_spec_rejects_unknown_services() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_topology(
        r#"v: 1
nodes:
  - id: node-only
    services:
      - id: svc-hive
        kind: hive
        endpoint: jdbc:hive2://mock:10000/warehouse
"#,
    );
    env.write_freshness(
        r#"v: 1
datasets:
  - id: ds-airgap
    service_id: svc-external
    kind: hive
    database: ops
    table: ds_airgap
    ts_expr: updated_at
    poll_every: 15s
"#,
    );
    let err = SpecBundle::load(
        &env.topology,
        &env.rules,
        &env.freshness,
        &env.jobs,
        &env.connectors,
    )
    .expect_err("spec");
    assert!(err.to_string().contains("unknown service"));
    Ok(())
}
