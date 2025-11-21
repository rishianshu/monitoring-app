use anyhow::Context;
use chrono::{Duration as ChronoDuration, Utc};
use clap::{Args, Parser, Subcommand};
use humantime::parse_duration;
use ma_connector_jdbc_ping::{spawn_for_services, JdbcPingConfig};
use ma_connector_os_metrics::spawn as spawn_os_metrics;
use ma_core::{Runtime, RuntimeOptions, SpecBundle};
use ma_store_duckdb::{DuckDbStore, StoreMode};
use ma_tui::run_tui;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::process::Command as ProcessCommand;
use std::sync::Arc;
use std::time::Duration;
use tokio::{signal, task};
use tracing::Level;
use tracing_subscriber::FmtSubscriber;

#[derive(Parser, Debug)]
#[command(name = "ma-agent", version, about = "Monitoring App Tier-1 agent")]
struct Cli {
    #[arg(long, default_value = "configs/topology.yaml")]
    topology: PathBuf,
    #[arg(long, default_value = "configs/rules.yaml")]
    rules: PathBuf,
    #[arg(long, default_value = "configs/freshness.yaml")]
    freshness: PathBuf,
    #[arg(long)]
    freshness_fixtures: Option<PathBuf>,
    #[arg(long, default_value = "configs/jobs.yaml")]
    jobs: PathBuf,
    #[arg(long)]
    yarn_fixtures: Option<PathBuf>,
    #[arg(long, default_value = "configs/connectors.yaml")]
    connectors: PathBuf,
    #[arg(long, default_value = "monitoring.duckdb")]
    duckdb: PathBuf,
    #[arg(long, default_value = "tiny")]
    profile: String,
    #[command(subcommand)]
    command: Option<CliCommand>,
}

#[derive(Subcommand, Debug, Clone)]
enum CliCommand {
    /// Start runtime + TUI overview
    Status,
    /// Validate and stage a new topology file
    TopoLoad { path: PathBuf },
    /// Validate and stage a new rules file
    RulesLoad { path: PathBuf },
    /// Print the spec currently applied
    Explain { query: String },
    /// Operator utilities
    #[command(subcommand)]
    Ops(OpsCommand),
}

#[derive(Subcommand, Debug, Clone)]
enum OpsCommand {
    /// Show dataset freshness summary
    Freshness(FreshnessArgs),
    /// Inspect YARN jobs
    #[command(subcommand)]
    Yarn(YarnCommand),
}

#[derive(Args, Debug, Clone)]
struct FreshnessArgs {
    #[arg(long)]
    dataset: Option<String>,
    #[arg(long, default_value = "15m")]
    since: String,
    #[arg(long)]
    json: bool,
}

#[derive(Subcommand, Debug, Clone)]
enum YarnCommand {
    /// Show YARN job summary
    Jobs(YarnArgs),
}

#[derive(Args, Debug, Clone)]
struct YarnArgs {
    #[arg(long)]
    state: Option<String>,
    #[arg(long)]
    queue: Option<String>,
    #[arg(long, default_value = "15m")]
    since: String,
    #[arg(long)]
    json: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .with_target(false)
        .finish();
    let _ = tracing::subscriber::set_global_default(subscriber);

    match cli.command.clone().unwrap_or(CliCommand::Status) {
        CliCommand::Status => run_status(&cli).await,
        CliCommand::TopoLoad { path } => {
            SpecBundle::load(
                &path,
                &cli.rules,
                &cli.freshness,
                &cli.jobs,
                &cli.connectors,
            )?;
            println!("Topology validated ({}).", path.display());
            Ok(())
        }
        CliCommand::RulesLoad { path } => {
            SpecBundle::load(
                &cli.topology,
                &path,
                &cli.freshness,
                &cli.jobs,
                &cli.connectors,
            )?;
            println!("Rules validated ({}).", path.display());
            Ok(())
        }
        CliCommand::Explain { query } => {
            let bundle = SpecBundle::load(
                &cli.topology,
                &cli.rules,
                &cli.freshness,
                &cli.jobs,
                &cli.connectors,
            )?;
            println!(
                "Explain {}: version {} loaded {}",
                query, bundle.version_id, bundle.loaded_at
            );
            Ok(())
        }
        CliCommand::Ops(op) => match op {
            OpsCommand::Freshness(args) => run_ops_freshness(&cli, args).await,
            OpsCommand::Yarn(YarnCommand::Jobs(args)) => run_ops_yarn_jobs(&cli, args).await,
        },
    }
}

async fn run_status(cli: &Cli) -> anyhow::Result<()> {
    let store = Arc::new(DuckDbStore::new(StoreMode::Cli, &cli.duckdb)?);
    let runtime = Runtime::start(
        RuntimeOptions {
            topology_path: cli.topology.clone(),
            rules_path: cli.rules.clone(),
            freshness_path: cli.freshness.clone(),
            freshness_fixtures: cli.freshness_fixtures.clone(),
            jobs_path: cli.jobs.clone(),
            yarn_fixtures: cli.yarn_fixtures.clone(),
            connectors_path: cli.connectors.clone(),
            duckdb_path: cli.duckdb.clone(),
            profile: cli.profile.clone(),
            rss_limit_mb: 2500,
        },
        store,
    )
    .await?;
    let handle = runtime.handle();

    let mut tasks = Vec::new();
    tasks.push(spawn_os_metrics(handle.clone(), Duration::from_secs(2)));
    let services = handle.specs().topology.jdbc_services();
    tasks.extend(spawn_for_services(
        handle.clone(),
        services,
        JdbcPingConfig::default(),
    ));

    let tui_task = tokio::spawn(run_tui(handle.clone()));

    signal::ctrl_c().await?;

    for task in tasks {
        task.abort();
    }
    tui_task.abort();
    Ok(())
}

async fn run_ops_freshness(cli: &Cli, args: FreshnessArgs) -> anyhow::Result<()> {
    let window = parse_duration(&args.since)
        .with_context(|| format!("invalid --since duration '{}'", args.since))?;
    let rows = query_freshness_rows(cli.duckdb.clone(), args.dataset.clone(), window).await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&rows)?);
    } else {
        print_freshness_table(&rows);
    }
    Ok(())
}

async fn run_ops_yarn_jobs(cli: &Cli, args: YarnArgs) -> anyhow::Result<()> {
    let window = parse_duration(&args.since)
        .with_context(|| format!("invalid --since duration '{}'", args.since))?;
    let rows = query_yarn_rows(
        cli.duckdb.clone(),
        args.state.clone(),
        args.queue.clone(),
        window,
    )
    .await?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&rows)?);
    } else {
        print_yarn_table(&rows);
    }
    Ok(())
}

async fn query_freshness_rows(
    duckdb_path: PathBuf,
    dataset: Option<String>,
    window: Duration,
) -> anyhow::Result<Vec<FreshnessCliRow>> {
    let rows = task::spawn_blocking(move || {
        let sql = build_freshness_query(dataset.as_deref(), window)?;
        let raw = run_duckdb_query(&duckdb_path, &sql)?;
        parse_freshness_rows(&raw)
    })
    .await??;
    Ok(rows)
}

fn build_freshness_query(dataset: Option<&str>, window: Duration) -> anyhow::Result<String> {
    let chrono_window = ChronoDuration::from_std(window)
        .with_context(|| format!("window {}s exceeds chrono bounds", window.as_secs()))?;
    let cutoff = (Utc::now() - chrono_window).to_rfc3339();
    let mut query = format!(
        "SELECT dataset_id, service_id, strftime(max_ts, '%Y-%m-%dT%H:%M:%SZ') AS last_ts, lag_s, status, COALESCE(reason, '') AS reason, strftime(last_change_ts, '%Y-%m-%dT%H:%M:%SZ') AS last_change_ts FROM dataset_latest WHERE last_change_ts >= TIMESTAMP '{}'",
        cutoff
    );
    if let Some(ds) = dataset {
        query.push_str(&format!(" AND dataset_id = '{}'", escape_sql(ds)));
    }
    query.push_str(" ORDER BY lag_s DESC");
    Ok(query)
}

async fn query_yarn_rows(
    duckdb_path: PathBuf,
    state: Option<String>,
    queue: Option<String>,
    window: Duration,
) -> anyhow::Result<Vec<YarnCliRow>> {
    let rows = task::spawn_blocking(move || {
        let sql = build_yarn_query(state.as_deref(), queue.as_deref(), window)?;
        let raw = run_duckdb_query(&duckdb_path, &sql)?;
        parse_yarn_rows(&raw)
    })
    .await??;
    Ok(rows)
}

fn build_yarn_query(
    state: Option<&str>,
    queue: Option<&str>,
    window: Duration,
) -> anyhow::Result<String> {
    let chrono_window = ChronoDuration::from_std(window)
        .with_context(|| format!("window {}s exceeds chrono bounds", window.as_secs()))?;
    let cutoff = (Utc::now() - chrono_window).to_rfc3339();
    let mut query = format!(
        "SELECT app_id, name, user, queue, appType, state, finalStatus, duration_s, wait_s, status, COALESCE(reason, '') AS reason, COALESCE(strftime(started_ts, '%Y-%m-%dT%H:%M:%SZ'), '') AS started_ts, COALESCE(strftime(finished_ts, '%Y-%m-%dT%H:%M:%SZ'), '') AS finished_ts, COALESCE(strftime(last_change_ts, '%Y-%m-%dT%H:%M:%SZ'), '') AS last_change_ts FROM yarn_latest WHERE updated_ts >= TIMESTAMP '{}'",
        cutoff
    );
    if let Some(s) = state {
        query.push_str(&format!(" AND state = '{}'", escape_sql(s)));
    }
    if let Some(q) = queue {
        query.push_str(&format!(" AND queue = '{}'", escape_sql(q)));
    }
    query.push_str(" ORDER BY status DESC, wait_s DESC");
    Ok(query)
}

fn run_duckdb_query(db_path: &Path, sql: &str) -> anyhow::Result<String> {
    let stmt = format!("COPY ({}) TO '/dev/stdout' (FORMAT JSON);", sql);
    let output = ProcessCommand::new("duckdb")
        .arg(db_path)
        .arg("--batch")
        .arg("-c")
        .arg(stmt)
        .output()
        .with_context(|| "duckdb CLI not found; install via `brew install duckdb`")?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!("duckdb query failed: {stderr}");
    }
    Ok(String::from_utf8(output.stdout)?)
}

fn parse_freshness_rows(raw: &str) -> anyhow::Result<Vec<FreshnessCliRow>> {
    let mut rows = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed: FreshnessCliRowRaw = serde_json::from_str(trimmed)?;
        rows.push(parsed.into());
    }
    Ok(rows)
}

#[derive(Debug, Deserialize)]
struct FreshnessCliRowRaw {
    dataset_id: String,
    service_id: String,
    last_ts: String,
    lag_s: i64,
    status: String,
    reason: String,
    last_change_ts: String,
}

#[derive(Debug, Serialize)]
struct FreshnessCliRow {
    dataset_id: String,
    service_id: String,
    last_ts: String,
    lag_s: i64,
    status: String,
    reason: String,
    last_change_ts: String,
}

impl From<FreshnessCliRowRaw> for FreshnessCliRow {
    fn from(value: FreshnessCliRowRaw) -> Self {
        Self {
            dataset_id: value.dataset_id,
            service_id: value.service_id,
            last_ts: value.last_ts,
            lag_s: value.lag_s,
            status: value.status,
            reason: value.reason,
            last_change_ts: value.last_change_ts,
        }
    }
}

fn print_freshness_table(rows: &[FreshnessCliRow]) {
    println!(
        "{:<18} {:<14} {:<21} {:>8} {:<8} {:<21} {}",
        "dataset", "service", "last_ts", "lag_s", "status", "last_change", "reason"
    );
    if rows.is_empty() {
        println!("(no dataset freshness rows in window)");
        return;
    }
    for row in rows {
        println!(
            "{:<18} {:<14} {:<21} {:>8} {:<8} {:<21} {}",
            row.dataset_id,
            row.service_id,
            row.last_ts,
            row.lag_s,
            row.status.to_uppercase(),
            row.last_change_ts,
            row.reason
        );
    }
}

fn parse_yarn_rows(raw: &str) -> anyhow::Result<Vec<YarnCliRow>> {
    let mut rows = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed: YarnCliRowRaw = serde_json::from_str(trimmed)?;
        rows.push(parsed.into());
    }
    Ok(rows)
}

#[derive(Debug, Deserialize)]
struct YarnCliRowRaw {
    app_id: String,
    name: String,
    user: String,
    queue: String,
    #[serde(rename = "appType")]
    app_type: String,
    state: String,
    #[serde(rename = "finalStatus")]
    final_status: String,
    duration_s: i64,
    wait_s: i64,
    status: String,
    reason: String,
    started_ts: String,
    finished_ts: String,
    last_change_ts: String,
}

#[derive(Debug, Serialize)]
struct YarnCliRow {
    app_id: String,
    name: String,
    user: String,
    queue: String,
    app_type: String,
    state: String,
    final_status: String,
    duration_s: i64,
    wait_s: i64,
    status: String,
    reason: String,
    started_ts: String,
    finished_ts: String,
    last_change_ts: String,
}

impl From<YarnCliRowRaw> for YarnCliRow {
    fn from(value: YarnCliRowRaw) -> Self {
        Self {
            app_id: value.app_id,
            name: value.name,
            user: value.user,
            queue: value.queue,
            app_type: value.app_type,
            state: value.state,
            final_status: value.final_status,
            duration_s: value.duration_s,
            wait_s: value.wait_s,
            status: value.status,
            reason: value.reason,
            started_ts: value.started_ts,
            finished_ts: value.finished_ts,
            last_change_ts: value.last_change_ts,
        }
    }
}

fn print_yarn_table(rows: &[YarnCliRow]) {
    println!(
        "{:<18} {:<12} {:<10} {:<10} {:<10} {:<10} {:<8} {:>8} {:>8} {:<10} {}",
        "app_id",
        "queue",
        "user",
        "appType",
        "state",
        "final",
        "status",
        "dur_s",
        "wait_s",
        "started",
        "reason"
    );
    if rows.is_empty() {
        println!("(no yarn jobs in window)");
        return;
    }
    for row in rows {
        println!(
            "{:<18} {:<12} {:<10} {:<10} {:<10} {:<10} {:<8} {:>8} {:>8} {:<10} {}",
            row.app_id,
            row.queue,
            row.user,
            row.app_type,
            row.state,
            row.final_status,
            row.status.to_uppercase(),
            row.duration_s,
            row.wait_s,
            row.started_ts,
            row.reason
        );
    }
}

fn escape_sql(input: &str) -> String {
    input.replace('\'', "''")
}
