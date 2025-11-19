use clap::{Parser, Subcommand};
use ma_connector_jdbc_ping::{spawn_for_services, JdbcPingConfig};
use ma_connector_os_metrics::spawn as spawn_os_metrics;
use ma_core::{Runtime, RuntimeOptions, SpecBundle};
use ma_store_duckdb::{DuckDbStore, StoreMode};
use ma_tui::run_tui;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::signal;
use tracing::Level;
use tracing_subscriber::FmtSubscriber;

#[derive(Parser, Debug)]
#[command(name = "ma-agent", version, about = "Monitoring App Tier-1 agent")]
struct Cli {
    #[arg(long, default_value = "configs/topology.yaml")]
    topology: PathBuf,
    #[arg(long, default_value = "configs/rules.yaml")]
    rules: PathBuf,
    #[arg(long, default_value = "monitoring.duckdb")]
    duckdb: PathBuf,
    #[arg(long, default_value = "tiny")]
    profile: String,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand, Debug, Clone)]
enum Command {
    /// Start runtime + TUI overview
    Status,
    /// Validate and stage a new topology file
    TopoLoad { path: PathBuf },
    /// Validate and stage a new rules file
    RulesLoad { path: PathBuf },
    /// Print the spec currently applied
    Explain { query: String },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .with_target(false)
        .finish();
    let _ = tracing::subscriber::set_global_default(subscriber);

    match cli.command.clone().unwrap_or(Command::Status) {
        Command::Status => run_status(cli).await,
        Command::TopoLoad { path } => {
            SpecBundle::load(&path, &cli.rules)?;
            println!("Topology validated ({}).", path.display());
            Ok(())
        }
        Command::RulesLoad { path } => {
            SpecBundle::load(&cli.topology, &path)?;
            println!("Rules validated ({}).", path.display());
            Ok(())
        }
        Command::Explain { query } => {
            let bundle = SpecBundle::load(&cli.topology, &cli.rules)?;
            println!(
                "Explain {}: version {} loaded {}",
                query, bundle.version_id, bundle.loaded_at
            );
            Ok(())
        }
    }
}

async fn run_status(cli: Cli) -> anyhow::Result<()> {
    let store = Arc::new(DuckDbStore::new(StoreMode::Cli, &cli.duckdb)?);
    let runtime = Runtime::start(
        RuntimeOptions {
            topology_path: cli.topology.clone(),
            rules_path: cli.rules.clone(),
            duckdb_path: cli.duckdb.clone(),
            profile: cli.profile.clone(),
            rss_limit_mb: 250,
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
