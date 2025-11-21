use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::{env, fmt, fs, path::PathBuf, time::Duration};
use tokio::{process::Command, time::timeout};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorsConfig {
    pub v: u32,
    #[serde(default)]
    pub singlestore: SinglestoreConnectorConfig,
}

impl Default for ConnectorsConfig {
    fn default() -> Self {
        Self {
            v: 1,
            singlestore: SinglestoreConnectorConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinglestoreConnectorConfig {
    #[serde(default = "default_mode")]
    pub mode: SinglestoreMode,
    #[serde(default)]
    pub native: SinglestoreNativeConfig,
}

impl Default for SinglestoreConnectorConfig {
    fn default() -> Self {
        Self {
            mode: SinglestoreMode::Mock,
            native: SinglestoreNativeConfig::default(),
        }
    }
}

fn default_mode() -> SinglestoreMode {
    SinglestoreMode::Mock
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum SinglestoreMode {
    Mock,
    NativeMysql,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinglestoreNativeConfig {
    #[serde(default)]
    pub pool: PoolConfig,
    #[serde(default)]
    pub credentials: CredentialChainConfig,
    #[serde(default)]
    pub tls: TlsConfig,
    #[serde(default)]
    pub record_replay: RecordReplayConfig,
}

impl Default for SinglestoreNativeConfig {
    fn default() -> Self {
        Self {
            pool: PoolConfig::default(),
            credentials: CredentialChainConfig::default(),
            tls: TlsConfig::default(),
            record_replay: RecordReplayConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolConfig {
    #[serde(default = "PoolConfig::default_max_connections")]
    pub max_connections: usize,
    #[serde(
        default = "PoolConfig::default_connect_timeout",
        with = "humantime_serde"
    )]
    pub connect_timeout: Duration,
    #[serde(
        default = "PoolConfig::default_query_timeout",
        with = "humantime_serde"
    )]
    pub query_timeout: Duration,
    #[serde(default = "PoolConfig::default_jitter_pct")]
    pub jitter_pct: u8,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_connections: Self::default_max_connections(),
            connect_timeout: Self::default_connect_timeout(),
            query_timeout: Self::default_query_timeout(),
            jitter_pct: Self::default_jitter_pct(),
        }
    }
}

impl PoolConfig {
    const fn default_max_connections() -> usize {
        8
    }

    const fn default_jitter_pct() -> u8 {
        10
    }

    fn default_connect_timeout() -> Duration {
        Duration::from_secs(2)
    }

    fn default_query_timeout() -> Duration {
        Duration::from_millis(1500)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CredentialChainConfig {
    #[serde(default)]
    pub env: Option<EnvCredentialSource>,
    #[serde(default)]
    pub file: Option<FileCredentialSource>,
    #[serde(default)]
    pub exec: Option<ExecCredentialSource>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnvCredentialSource {
    pub dsn_var: Option<String>,
    pub user_var: Option<String>,
    pub password_var: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileCredentialSource {
    pub path: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecCredentialSource {
    pub program: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(
        default = "ExecCredentialSource::default_timeout",
        with = "humantime_serde"
    )]
    pub timeout: Duration,
}

impl ExecCredentialSource {
    fn default_timeout() -> Duration {
        Duration::from_secs(5)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsConfig {
    pub ca_file: Option<PathBuf>,
    #[serde(default)]
    pub insecure_skip_verify: bool,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            ca_file: None,
            insecure_skip_verify: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordReplayConfig {
    #[serde(default)]
    pub mode: RecordReplayMode,
    pub fixtures_path: Option<PathBuf>,
}

impl Default for RecordReplayConfig {
    fn default() -> Self {
        Self {
            mode: RecordReplayMode::Off,
            fixtures_path: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum RecordReplayMode {
    Off,
    Replay,
}

impl Default for RecordReplayMode {
    fn default() -> Self {
        RecordReplayMode::Off
    }
}

impl CredentialChainConfig {
    pub async fn resolve(&self) -> Result<CredentialMaterial> {
        let mut resolved = CredentialMaterial::default();
        if let Some(env_cfg) = &self.env {
            if let Some(creds) = read_env(env_cfg) {
                resolved.merge(creds);
            }
        }
        if !resolved.is_complete() {
            if let Some(file_cfg) = &self.file {
                if let Some(creds) = read_file(file_cfg)? {
                    resolved.merge(creds);
                }
            }
        }
        if !resolved.is_complete() {
            if let Some(exec_cfg) = &self.exec {
                if let Some(creds) = read_exec(exec_cfg).await? {
                    resolved.merge(creds);
                }
            }
        }
        if resolved.has_auth() {
            Ok(resolved)
        } else {
            Err(anyhow!(
                "singlestore credentials chain exhausted (no DSN or user/password)"
            ))
        }
    }
}

fn read_env(cfg: &EnvCredentialSource) -> Option<CredentialMaterial> {
    let mut creds = CredentialMaterial::default();
    if let Some(var) = &cfg.dsn_var {
        if let Ok(val) = env::var(var) {
            creds.dsn = Some(val);
        }
    }
    if let Some(var) = &cfg.user_var {
        if let Ok(val) = env::var(var) {
            creds.user = Some(val);
        }
    }
    if let Some(var) = &cfg.password_var {
        if let Ok(val) = env::var(var) {
            creds.password = Some(val);
        }
    }
    if creds.is_empty() {
        None
    } else {
        Some(creds)
    }
}

fn read_file(cfg: &FileCredentialSource) -> Result<Option<CredentialMaterial>> {
    let Some(path) = &cfg.path else {
        return Ok(None);
    };
    if !path.exists() {
        return Ok(None);
    }
    let text = fs::read_to_string(path)?;
    if text.trim().is_empty() {
        return Ok(None);
    }
    let payload: CredentialPayload = if path
        .extension()
        .map(|ext| ext == "json")
        .unwrap_or(false)
    {
        serde_json::from_str(&text)?
    } else {
        serde_yaml::from_str(&text)?
    };
    Ok(Some(payload.into()))
}

async fn read_exec(cfg: &ExecCredentialSource) -> Result<Option<CredentialMaterial>> {
    let Some(program) = &cfg.program else {
        return Ok(None);
    };
    if program.trim().is_empty() {
        return Ok(None);
    }
    let mut command = Command::new(program);
    command.args(&cfg.args);
    let output = timeout(cfg.timeout, command.output())
        .await
        .map_err(|_| anyhow!("credential exec timed out"))??;
    if !output.status.success() {
        return Err(anyhow!(
            "credential exec plugin failed with status {}",
            output.status
        ));
    }
    let payload: CredentialPayload = serde_json::from_slice(&output.stdout)?;
    Ok(Some(payload.into()))
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct CredentialMaterial {
    dsn: Option<String>,
    user: Option<String>,
    password: Option<String>,
}

impl CredentialMaterial {
    pub fn dsn(&self) -> Option<&str> {
        self.dsn.as_deref()
    }

    pub fn user(&self) -> Option<&str> {
        self.user.as_deref()
    }

    pub fn password(&self) -> Option<&str> {
        self.password.as_deref()
    }

    pub fn has_auth(&self) -> bool {
        self.is_complete()
    }

    pub fn is_empty(&self) -> bool {
        self.dsn.is_none() && self.user.is_none() && self.password.is_none()
    }

    fn merge(&mut self, other: CredentialMaterial) {
        if self.dsn.is_none() {
            self.dsn = other.dsn;
        }
        if self.user.is_none() {
            self.user = other.user;
        }
        if self.password.is_none() {
            self.password = other.password;
        }
    }

    fn is_complete(&self) -> bool {
        self.dsn.is_some() || (self.user.is_some() && self.password.is_some())
    }
}

impl fmt::Debug for CredentialMaterial {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CredentialMaterial")
            .field("dsn", &self.dsn.as_ref().map(|_| "***"))
            .field("user", &self.user.as_deref())
            .field("password", &self.password.as_ref().map(|_| "***"))
            .finish()
    }
}

#[derive(Deserialize)]
struct CredentialPayload {
    dsn: Option<String>,
    user: Option<String>,
    password: Option<String>,
}

impl From<CredentialPayload> for CredentialMaterial {
    fn from(value: CredentialPayload) -> Self {
        Self {
            dsn: value.dsn,
            user: value.user,
            password: value.password,
        }
    }
}

impl RecordReplayConfig {
    pub fn is_replay_enabled(&self) -> bool {
        self.mode == RecordReplayMode::Replay && self.fixtures_path.is_some()
    }
}
