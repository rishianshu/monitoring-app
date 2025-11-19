use chrono::Utc;
use ma_core::{EndpointHealthRecord, EndpointStatus, RuntimeHandle, ServiceSpec};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use url::Url;

#[derive(Clone, Debug)]
pub struct JdbcPingConfig {
    pub connect_timeout: Duration,
    pub cadence: Duration,
}

impl Default for JdbcPingConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_millis(2000),
            cadence: Duration::from_secs(2),
        }
    }
}

pub fn spawn_for_services(
    handle: RuntimeHandle,
    services: Vec<ServiceSpec>,
    cfg: JdbcPingConfig,
) -> Vec<JoinHandle<()>> {
    services
        .into_iter()
        .map(|svc| spawn_single(handle.clone(), svc, cfg.clone()))
        .collect()
}

fn spawn_single(handle: RuntimeHandle, svc: ServiceSpec, cfg: JdbcPingConfig) -> JoinHandle<()> {
    let svc = Arc::new(svc);
    tokio::spawn(async move {
        let mut failures = 0u32;
        let mut last_status = EndpointStatus::Down;
        let mut last_change = Utc::now();
        loop {
            let ts = Utc::now();
            let start = Instant::now();
            let result = ping_endpoint(&svc.endpoint, cfg.connect_timeout).await;
            let (status, latency_ms, reason) = match result {
                Ok(duration) => {
                    failures = 0;
                    let elapsed_ms = duration.as_millis() as f64;
                    let status = classify_latency(elapsed_ms);
                    (status, elapsed_ms, None)
                }
                Err(err) => {
                    failures += 1;
                    let status = if failures >= 3 {
                        EndpointStatus::Down
                    } else {
                        EndpointStatus::Degraded
                    };
                    (status, cfg.connect_timeout.as_millis() as f64, Some(err))
                }
            };

            if status != last_status {
                last_status = status.clone();
                last_change = ts;
            }

            handle.record_endpoint(EndpointHealthRecord {
                ts,
                service_id: svc.id.clone(),
                status: status.clone(),
                latency_ms,
                reason,
                last_change_ts: last_change,
                tags: svc.tags.clone(),
            });

            let elapsed = start.elapsed();
            if elapsed < cfg.cadence {
                sleep(cfg.cadence - elapsed).await;
            }
        }
    })
}

fn classify_latency(latency_ms: f64) -> EndpointStatus {
    if latency_ms <= 500.0 {
        EndpointStatus::Up
    } else if latency_ms <= 2000.0 {
        EndpointStatus::Degraded
    } else {
        EndpointStatus::Down
    }
}

async fn ping_endpoint(endpoint: &str, timeout_dur: Duration) -> Result<Duration, String> {
    let addr = endpoint_to_addr(endpoint).ok_or_else(|| "invalid_endpoint".to_string())?;
    let start = Instant::now();
    let res = timeout(timeout_dur, TcpStream::connect(&addr)).await;
    match res {
        Ok(Ok(stream)) => {
            drop(stream);
            Ok(start.elapsed())
        }
        Ok(Err(err)) => Err(err.to_string()),
        Err(_) => Err("connect_timeout".into()),
    }
}

fn endpoint_to_addr(endpoint: &str) -> Option<String> {
    if let Some(rest) = endpoint.strip_prefix("jdbc:") {
        if let Ok(url) = Url::parse(rest) {
            let host = url.host_str()?;
            let port = url.port().unwrap_or(5432);
            return Some(format!("{}:{}", host, port));
        }
    }
    None
}
