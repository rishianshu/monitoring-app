use anyhow::Result;
use ma_connector_jdbc_singlestore_native::config::{
    CredentialChainConfig, EnvCredentialSource, ExecCredentialSource, FileCredentialSource,
};
use std::{env, fs, time::Duration};
use tempfile::NamedTempFile;

#[tokio::test]
async fn credential_chain_walks_env_file_and_exec() -> Result<()> {
    env::set_var("S2_CHAIN_DSN", "mysql://env-host/db");
    env::set_var("S2_CHAIN_USER", "env-user");
    env::set_var("S2_CHAIN_PASS", "env-pass");
    let cfg_env = CredentialChainConfig {
        env: Some(EnvCredentialSource {
            dsn_var: Some("S2_CHAIN_DSN".into()),
            user_var: Some("S2_CHAIN_USER".into()),
            password_var: Some("S2_CHAIN_PASS".into()),
        }),
        file: None,
        exec: None,
    };
    let env_creds = cfg_env.resolve().await?;
    assert_eq!(env_creds.dsn(), Some("mysql://env-host/db"));
    assert_eq!(env_creds.user(), Some("env-user"));
    let debug = format!("{:?}", env_creds);
    assert!(debug.contains("env-user"));
    assert!(debug.contains("***"));
    env::remove_var("S2_CHAIN_DSN");
    env::remove_var("S2_CHAIN_USER");
    env::remove_var("S2_CHAIN_PASS");

    let file = NamedTempFile::new()?;
    fs::write(
        file.path(),
        "dsn: mysql://file-host/db\nuser: file-user\npassword: file-pass\n",
    )?;
    let cfg_file = CredentialChainConfig {
        env: None,
        file: Some(FileCredentialSource {
            path: Some(file.path().to_path_buf()),
        }),
        exec: None,
    };
    let file_creds = cfg_file.resolve().await?;
    assert_eq!(file_creds.user(), Some("file-user"));
    assert_eq!(file_creds.password(), Some("file-pass"));

    let cfg_exec = CredentialChainConfig {
        env: None,
        file: None,
        exec: Some(ExecCredentialSource {
            program: Some("/bin/sh".into()),
            args: vec![
                "-c".into(),
                "printf '{\\"user\\":\\"exec-user\\",\\"password\\":\\"exec-pass\\"}'".into(),
            ],
            timeout: Duration::from_secs(5),
        }),
    };
    let exec_creds = cfg_exec.resolve().await?;
    assert_eq!(exec_creds.user(), Some("exec-user"));
    assert_eq!(exec_creds.password(), Some("exec-pass"));

    let err_cfg = CredentialChainConfig::default();
    let err = err_cfg.resolve().await.expect_err("missing credentials");
    assert!(err
        .to_string()
        .contains("credentials chain exhausted"));
    Ok(())
}
