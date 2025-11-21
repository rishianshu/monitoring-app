use anyhow::Result;
use ma_core::SpecBundle;
use ma_integration_tests::FreshnessEnv;

#[test]
fn job_spec_rejects_unknown_service() -> Result<()> {
    let env = FreshnessEnv::new();
    env.write_topology(
        r#"v: 1
nodes:
  - id: node-only
    services:
      - id: svc-yarn
        kind: yarn
        endpoint: http://rm-01:8088/ws/v1
"#,
    );
    env.write_jobs(
        r#"v: 1
monitors:
  - service_id: svc-external
    selectors:
      queue: root.default
"#,
    );
    let err = SpecBundle::load(
        &env.topology,
        &env.rules,
        &env.freshness,
        &env.jobs,
        &env.connectors,
    )
    .expect_err("spec should fail");
    assert!(
        err.to_string().contains("unknown service"),
        "unexpected error {err}"
    );
    Ok(())
}
