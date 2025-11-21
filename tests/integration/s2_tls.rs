use anyhow::Result;
use ma_integration_tests::{wait_for_dataset_event, FreshnessEnv};
use std::fs;
use std::path::Path;
use tokio::time::Duration;

#[tokio::test]
async fn tls_requires_valid_ca_unless_insecure_skip_verify() -> Result<()> {
    // valid CA file succeeds
    let env_valid = FreshnessEnv::new();
    env_valid.write_freshness(default_singlestore_dataset());
    env_valid.write_fixtures("v: 1\ndatasets: []\n");
    let replay_valid = env_valid.tmp_path().join("s2-tls-valid.yaml");
    fs::write(
        &replay_valid,
        r#"v: 1
datasets:
  - id: ds-tls
    sequence:
      - max_ts: "2025-11-21T07:00:00Z"
        rowcount: 12
"#,
    )?;
    let ca_path = env_valid.tmp_path().join("ca.pem");
    fs::write(&ca_path, "dummy-ca")?;
    env_valid.write_connectors(&tls_connectors(Some(&ca_path), false, &replay_valid));
    let runtime = env_valid.start_runtime().await?;
    let handle = runtime.handle();
    let record = wait_for_dataset_event(&handle, "ds-tls", Duration::from_secs(5)).await?;
    assert_eq!(record.rowcount, 12);

    // invalid CA rejects when insecure_skip_verify = false
    let env_fail = FreshnessEnv::new();
    env_fail.write_freshness(default_singlestore_dataset());
    env_fail.write_fixtures("v: 1\ndatasets: []\n");
    let replay_fail = env_fail.tmp_path().join("s2-tls-invalid.yaml");
    fs::write(
        &replay_fail,
        r#"v: 1
datasets:
  - id: ds-tls
    sequence:
      - max_ts: "2025-11-21T07:05:00Z"
        rowcount: 13
"#,
    )?;
    let missing = env_fail.tmp_path().join("missing-ca.pem");
    env_fail.write_connectors(&tls_connectors(Some(&missing), false, &replay_fail));
    let err = env_fail.start_runtime().await.expect_err("invalid CA must fail");
    assert!(err.to_string().contains("tls"));

    // insecure skip verify allows missing CA
    let env_skip = FreshnessEnv::new();
    env_skip.write_freshness(default_singlestore_dataset());
    env_skip.write_fixtures("v: 1\ndatasets: []\n");
    let replay_skip = env_skip.tmp_path().join("s2-tls-skip.yaml");
    fs::write(
        &replay_skip,
        r#"v: 1
datasets:
  - id: ds-tls
    sequence:
      - max_ts: "2025-11-21T07:10:00Z"
        rowcount: 14
"#,
    )?;
    let absent = env_skip.tmp_path().join("absent-ca.pem");
    env_skip.write_connectors(&tls_connectors(Some(&absent), true, &replay_skip));
    let runtime_skip = env_skip.start_runtime().await?;
    let handle_skip = runtime_skip.handle();
    let record_skip =
        wait_for_dataset_event(&handle_skip, "ds-tls", Duration::from_secs(5)).await?;
    assert_eq!(record_skip.rowcount, 14);
    Ok(())
}

fn default_singlestore_dataset() -> &'static str {
    r#"v: 1
datasets:
  - id: ds-tls
    service_id: svc-singlestore
    kind: singlestore
    database: analytics
    table: tls_table
    ts_expr: updated_at
    poll_every: 15s
"#
}

fn tls_connectors(ca: Option<&Path>, insecure: bool, replay: &Path) -> String {
    let ca_value = ca
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| "".into());
    format!(
        "v: 1\nsinglestore:\n  mode: native-mysql\n  native:\n    pool:\n      max_connections: 4\n      connect_timeout: 2s\n      query_timeout: 1500ms\n      jitter_pct: 10\n    credentials:\n      env:\n        dsn_var: null\n        user_var: null\n        password_var: null\n      file:\n        path: null\n      exec:\n        program: null\n        args: []\n        timeout: 5s\n    tls:\n      ca_file: {}\n      insecure_skip_verify: {}\n    record_replay:\n      mode: replay\n      fixtures_path: \"{}\"\n",
        if ca.is_some() {
            format!("\"{}\"", ca_value)
        } else {
            "null".into()
        },
        if insecure { "true" } else { "false" },
        replay.display()
    )
}
