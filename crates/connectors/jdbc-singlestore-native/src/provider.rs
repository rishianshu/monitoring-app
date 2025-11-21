use crate::config::{
    CredentialMaterial, RecordReplayConfig, RecordReplayMode, SinglestoreNativeConfig, TlsConfig,
};
use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, NaiveDateTime, Utc};
use dashmap::DashMap;
use ma_freshness_provider::{FreshnessObservation, FreshnessProvider, MockFreshnessProvider};
use mysql_async::prelude::*;
use mysql_async::{
    DriverError, IoError, Opts, OptsBuilder, Pool, PoolConstraints, PoolOpts, SslOpts,
};
use parking_lot::Mutex;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::time::timeout;
use url::Url;

#[derive(Debug, Clone)]
pub struct DatasetQuery {
    pub dataset_id: String,
    pub database: String,
    pub table: String,
    pub ts_expr: String,
    pub where_clause: Option<String>,
    pub service_endpoint: String,
}

impl DatasetQuery {
    pub fn new(
        dataset_id: impl Into<String>,
        database: impl Into<String>,
        table: impl Into<String>,
        ts_expr: impl Into<String>,
        where_clause: Option<String>,
        service_endpoint: impl Into<String>,
    ) -> Self {
        Self {
            dataset_id: dataset_id.into(),
            database: database.into(),
            table: table.into(),
            ts_expr: ts_expr.into(),
            where_clause,
            service_endpoint: service_endpoint.into(),
        }
    }
}

pub struct SinglestoreNativeProvider {
    config: SinglestoreNativeConfig,
    replay: Option<MockFreshnessProvider>,
    pools: DashMap<String, Pool>,
    semaphores: DashMap<String, Arc<Semaphore>>,
    credentials: Mutex<Option<CredentialMaterial>>,
}

impl SinglestoreNativeProvider {
    pub fn new(config: SinglestoreNativeConfig) -> Result<Self> {
        let replay = build_replay(&config.record_replay)?;
        validate_tls_config(&config.tls)?;
        Ok(Self {
            config,
            replay,
            pools: DashMap::new(),
            semaphores: DashMap::new(),
            credentials: Mutex::new(None),
        })
    }

    pub async fn next_observation(&self, dataset: &DatasetQuery) -> Result<FreshnessObservation> {
        if let Some(replay) = &self.replay {
            return replay
                .next_observation(&dataset.dataset_id, "singlestore")
                .context("replay fixture missing");
        }
        let creds = self.credentials().await?;
        let endpoint = normalize_endpoint(&dataset.service_endpoint)?;
        let pool_key = pool_key(&endpoint, &dataset.database, &creds);
        let pool = self.pool_for(&pool_key, &endpoint, &dataset.database, &creds)?;
        let semaphore = self.semaphore_for(&pool_key);
        let _permit = semaphore.acquire_owned().await?;

        let mut conn = timeout(self.config.pool.connect_timeout, pool.get_conn())
            .await
            .map_err(|_| anyhow!(ProviderError::Timeout))?
            .map_err(|err| anyhow!(map_mysql_error(err)))?;
        let query = build_query(dataset);
        let row_future = conn.exec_first(query, ());
        let row_result = timeout(self.config.pool.query_timeout, row_future)
            .await
            .map_err(|_| anyhow!(ProviderError::Timeout))?;
        let row: Option<(Option<NaiveDateTime>, Option<i64>)> =
            row_result.map_err(|err| anyhow!(map_mysql_error(err)))?;
        let (max_ts_raw, rowcount) = row.unwrap_or((None, Some(0)));
        let max_ts = max_ts_raw
            .map(|ts| DateTime::<Utc>::from_naive_utc_and_offset(ts, Utc))
            .unwrap_or_else(|| Utc::now());
        let rowcount = rowcount.unwrap_or(0);
        Ok(FreshnessObservation { max_ts, rowcount })
    }

    fn pool_for(
        &self,
        key: &str,
        endpoint: &Url,
        database: &str,
        creds: &CredentialMaterial,
    ) -> Result<Pool> {
        if let Some(existing) = self.pools.get(key) {
            return Ok(existing.clone());
        }
        let builder = build_opts(endpoint, database, creds, &self.config)?;
        let opts: Opts = builder.into();
        let pool = Pool::new(opts);
        self.pools.insert(key.to_string(), pool.clone());
        Ok(pool)
    }

    fn semaphore_for(&self, key: &str) -> Arc<Semaphore> {
        let max = self.config.pool.max_connections.max(1);
        self.semaphores
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(Semaphore::new(max)))
            .clone()
    }

    async fn credentials(&self) -> Result<CredentialMaterial> {
        if let Some(creds) = self.credentials.lock().clone() {
            return Ok(creds);
        }
        let resolved = self.config.credentials.resolve().await?;
        let mut guard = self.credentials.lock();
        *guard = Some(resolved.clone());
        Ok(resolved)
    }
}

fn build_replay(cfg: &RecordReplayConfig) -> Result<Option<MockFreshnessProvider>> {
    if cfg.mode == RecordReplayMode::Replay {
        let path = cfg
            .fixtures_path
            .as_ref()
            .context("record_replay.fixtures_path missing")?;
        let provider = MockFreshnessProvider::from_path(Path::new(path))?;
        Ok(Some(provider))
    } else {
        Ok(None)
    }
}

fn validate_tls_config(cfg: &TlsConfig) -> Result<()> {
    if let Some(path) = &cfg.ca_file {
        if !path.exists() && !cfg.insecure_skip_verify {
            return Err(anyhow!(ProviderError::Tls));
        }
    }
    Ok(())
}

fn build_query(dataset: &DatasetQuery) -> String {
    let table = format!(
        "`{}`.`{}`",
        escape_identifier(&dataset.database),
        escape_identifier(&dataset.table)
    );
    let mut query = format!(
        "SELECT MAX({expr}) AS max_ts, COUNT(*) AS rowcount FROM {table}",
        expr = dataset.ts_expr,
        table = table
    );
    if let Some(filter) = &dataset.where_clause {
        query.push_str(" WHERE ");
        query.push_str(filter);
    }
    query
}

fn escape_identifier(input: &str) -> String {
    input.replace('`', "``")
}

fn normalize_endpoint(raw: &str) -> Result<Url> {
    let trimmed = raw.trim();
    let normalized = trimmed.strip_prefix("jdbc:").unwrap_or(trimmed);
    Url::parse(normalized)
        .or_else(|_| Url::parse(&format!("mysql://{}", normalized)))
        .context("invalid SingleStore endpoint")
}

fn build_opts(
    endpoint: &Url,
    database: &str,
    creds: &CredentialMaterial,
    cfg: &SinglestoreNativeConfig,
) -> Result<OptsBuilder> {
    let mut builder = if let Some(dsn) = creds.dsn() {
        let opts = mysql_async::Opts::from_url(dsn).context("invalid DSN")?;
        OptsBuilder::from_opts(opts)
    } else {
        let mut builder = OptsBuilder::default();
        if let Some(host) = endpoint.host_str() {
            builder = builder.ip_or_hostname(host);
        } else {
            return Err(anyhow!("endpoint missing host"));
        }
        builder = builder.tcp_port(endpoint.port().unwrap_or(3306));
        builder = builder.db_name(Some(database));
        builder = builder.user(creds.user().map(|s| s.to_string()));
        builder = builder.pass(creds.password().map(|s| s.to_string()));
        builder
    };
    // Query + connect timeouts are enforced by surrounding `tokio::time::timeout`;
    // builder-level timeouts moved to pool wait timeout to encourage server-side cleanup.
    let wait_timeout_secs = std::cmp::max(1, cfg.pool.query_timeout.as_secs()) as usize;
    builder = builder.wait_timeout(Some(wait_timeout_secs));
    let max_conns = cfg.pool.max_connections.max(1);
    if let Some(constraints) = PoolConstraints::new(1, max_conns) {
        let pool_opts = PoolOpts::default().with_constraints(constraints);
        builder = builder.pool_opts(Some(pool_opts));
    }
    if cfg.tls.ca_file.is_some() || cfg.tls.insecure_skip_verify {
        let mut ssl = SslOpts::default();
        if let Some(path) = &cfg.tls.ca_file {
            if path.exists() {
                ssl = ssl.with_root_certs(vec![path.clone().into()]);
            }
        }
        if cfg.tls.insecure_skip_verify {
            ssl = ssl.with_danger_accept_invalid_certs(true);
            ssl = ssl.with_danger_skip_domain_validation(true);
        }
        builder = builder.ssl_opts(Some(ssl));
    }
    Ok(builder)
}


fn pool_key(endpoint: &Url, database: &str, creds: &CredentialMaterial) -> String {
    if let Some(dsn) = creds.dsn() {
        return dsn.to_string();
    }
    format!(
        "{}:{}:{}",
        endpoint.host_str().unwrap_or_default(),
        endpoint.port().unwrap_or(3306),
        database
    )
}

#[derive(thiserror::Error, Debug)]
enum ProviderError {
    #[error("timeout")]
    Timeout,
    #[error("auth")]
    Auth,
    #[error("sql_error:{0}")]
    Sql(u16),
    #[error("tls")]
    Tls,
    #[error("{0}")]
    Other(String),
}

fn map_mysql_error(err: mysql_async::Error) -> ProviderError {
    match err {
        mysql_async::Error::Server(ref server) if server.code == 1045 => ProviderError::Auth,
        mysql_async::Error::Server(server) => ProviderError::Sql(server.code),
        mysql_async::Error::Io(IoError::Tls(_)) => ProviderError::Tls,
        mysql_async::Error::Driver(DriverError::PoolDisconnected) => ProviderError::Timeout,
        mysql_async::Error::Driver(DriverError::ConnectionClosed) => ProviderError::Timeout,
        other => ProviderError::Other(other.to_string()),
    }
}
