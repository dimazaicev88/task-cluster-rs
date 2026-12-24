use reqwest::StatusCode;
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use uuid::Uuid;
use worker_sdk::{ClientConfig, ClientError, TaskClient, TaskSubmission, WaitOptions};

type AnyError = Box<dyn std::error::Error + Send + Sync>;

/// Длительности операций в секундах, собранные одним worker benchmark.
#[derive(Default)]
struct Measurements {
    /// Длительности вызовов enqueue.
    enqueue: Vec<f64>,
    /// Длительности вызовов get.
    get: Vec<f64>,
}

/// Параметры gRPC/REST и `Watch` нагрузочного сценария.
struct Settings {
    /// Адрес gRPC API с указанием TLS-схемы при необходимости.
    grpc_addr: String,
    /// Базовый URL REST baseline и метрик.
    http_url: String,
    /// Общий bearer-токен API.
    token: String,
    /// Число enqueue+get на каждый транспорт.
    requests: usize,
    /// Число параллельных клиентских задач.
    concurrency: usize,
    /// Число одновременных `Watch`-streams в волне.
    watchers: usize,
    /// Число волн disconnect/reconnect.
    watch_waves: usize,
    /// Время до принудительного завершения каждого ожидания.
    watch_timeout: Duration,
    /// Допустимый рост RSS сервера после волн.
    max_rss_growth: u64,
    /// Очередь задач основного benchmark.
    queue: String,
    /// Тип задач основного benchmark.
    kind: String,
    /// Одинаковый payload всех создаваемых задач.
    payload: Value,
}

impl Settings {
    /// Читает параметры benchmark из `BENCH_*` и настроек API.
    fn from_env() -> Result<Self, AnyError> {
        Ok(Self {
            grpc_addr: env("SERVER_GRPC_ADDR", "http://127.0.0.1:50051"),
            http_url: env("SERVER_HTTP_URL", "http://127.0.0.1:8080"),
            token: std::env::var("SERVER_API_TOKEN").unwrap_or_default(),
            requests: env_usize("BENCH_REQUESTS", 10_000)?,
            concurrency: env_usize("BENCH_CONCURRENCY", 100)?,
            watchers: env_usize("BENCH_WATCHERS", 1_000)?,
            watch_waves: env_usize("BENCH_WATCH_WAVES", 3)?,
            watch_timeout: Duration::from_millis(env_u64("BENCH_WATCH_TIMEOUT_MS", 1_000)?),
            max_rss_growth: env_u64("BENCH_MAX_RSS_GROWTH_BYTES", 256 * 1024 * 1024)?,
            queue: env("BENCH_QUEUE", "load-benchmark"),
            kind: env("BENCH_KIND", "example.echo"),
            payload: std::env::var("BENCH_PAYLOAD_JSON")
                .unwrap_or_else(|_| "{}".into())
                .parse()?,
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), AnyError> {
    let settings = Arc::new(Settings::from_env()?);
    let client = Arc::new(TaskClient::new(ClientConfig {
        grpc_addr: settings.grpc_addr.clone(),
        api_token: settings.token.clone(),
        tls_ca_cert: std::env::var("SERVER_GRPC_TLS_CA_CERT").unwrap_or_default(),
        tls_domain: std::env::var("SERVER_GRPC_TLS_DOMAIN").unwrap_or_default(),
        ..Default::default()
    })?);
    let http = reqwest::Client::builder()
        .pool_max_idle_per_host(settings.concurrency)
        .build()?;

    let grpc = benchmark_grpc(settings.clone(), client.clone()).await?;
    let rest = benchmark_rest(settings.clone(), &http).await?;
    let watch = benchmark_watches(settings.clone(), client, &http).await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "requests_per_transport": settings.requests,
            "concurrency": settings.concurrency,
            "grpc": grpc,
            "rest": rest,
            "watch": watch,
        }))?
    );
    Ok(())
}

async fn benchmark_grpc(
    settings: Arc<Settings>,
    client: Arc<TaskClient>,
) -> Result<Value, AnyError> {
    let run_id = Uuid::now_v7();
    let started = Instant::now();
    let mut tasks = JoinSet::new();
    for worker in 0..settings.concurrency {
        let settings = settings.clone();
        let client = client.clone();
        tasks.spawn(async move {
            let inspector = client.inspector();
            let mut measurements = Measurements::default();
            for index in (worker..settings.requests).step_by(settings.concurrency) {
                let submission = TaskSubmission {
                    queue: settings.queue.clone(),
                    kind: settings.kind.clone(),
                    payload: settings.payload.clone(),
                    idempotency_key: Some(format!("grpc-{run_id}-{index}")),
                };
                let enqueue_started = Instant::now();
                let accepted = client.enqueue(submission).await?;
                measurements
                    .enqueue
                    .push(enqueue_started.elapsed().as_secs_f64());
                let get_started = Instant::now();
                inspector.get(&accepted.task_id).await?;
                measurements.get.push(get_started.elapsed().as_secs_f64());
            }
            Ok::<_, AnyError>(measurements)
        });
    }
    let measurements = join_measurements(&mut tasks).await?;
    Ok(stats(measurements, started.elapsed()))
}

async fn benchmark_rest(
    settings: Arc<Settings>,
    client: &reqwest::Client,
) -> Result<Value, AnyError> {
    let client = client.clone();
    let run_id = Uuid::now_v7();
    let started = Instant::now();
    let mut tasks = JoinSet::new();
    for worker in 0..settings.concurrency {
        let settings = settings.clone();
        let client = client.clone();
        tasks.spawn(async move {
            let mut measurements = Measurements::default();
            for index in (worker..settings.requests).step_by(settings.concurrency) {
                let enqueue_started = Instant::now();
                let response = client
                    .post(format!("{}/v1/tasks", settings.http_url))
                    .bearer_auth(&settings.token)
                    .header("Idempotency-Key", format!("rest-{run_id}-{index}"))
                    .json(&json!({
                        "queue": settings.queue,
                        "kind": settings.kind,
                        "payload": settings.payload,
                    }))
                    .send()
                    .await?;
                if response.status() != StatusCode::ACCEPTED {
                    return Err(format!("REST enqueue returned {}", response.status()).into());
                }
                let accepted: Value = response.json().await?;
                let task_id = accepted["task_id"]
                    .as_str()
                    .ok_or("REST response has no task_id")?
                    .to_string();
                measurements
                    .enqueue
                    .push(enqueue_started.elapsed().as_secs_f64());
                let get_started = Instant::now();
                let response = client
                    .get(format!("{}/v1/tasks/{task_id}", settings.http_url))
                    .bearer_auth(&settings.token)
                    .send()
                    .await?;
                if response.status() != StatusCode::OK {
                    return Err(format!("REST get returned {}", response.status()).into());
                }
                response.error_for_status()?;
                measurements.get.push(get_started.elapsed().as_secs_f64());
            }
            Ok::<_, AnyError>(measurements)
        });
    }
    let measurements = join_measurements(&mut tasks).await?;
    Ok(stats(measurements, started.elapsed()))
}

async fn benchmark_watches(
    settings: Arc<Settings>,
    client: Arc<TaskClient>,
    http: &reqwest::Client,
) -> Result<Value, AnyError> {
    let mut tasks = JoinSet::new();
    let enqueue_concurrency = settings.concurrency.min(settings.watchers).max(1);
    for worker in 0..enqueue_concurrency {
        let settings = settings.clone();
        let client = client.clone();
        tasks.spawn(async move {
            let mut ids = Vec::new();
            for index in (worker..settings.watchers).step_by(enqueue_concurrency) {
                let accepted = client
                    .enqueue(TaskSubmission {
                        queue: "load-watch-only".into(),
                        kind: "load.never".into(),
                        payload: json!({}),
                        idempotency_key: Some(format!("watch-{}-{index}", Uuid::now_v7())),
                    })
                    .await?;
                ids.push(accepted.task_id);
            }
            Ok::<_, AnyError>(ids)
        });
    }
    let mut ids = Vec::new();
    while let Some(result) = tasks.join_next().await {
        ids.extend(result??);
    }

    let rss_before = scrape_metric(http, &settings, "process_resident_memory_bytes").await?;
    let mut active_after_waves = Vec::new();
    for _wave in 0..settings.watch_waves {
        let mut watchers = JoinSet::new();
        for task_id in &ids {
            let client = client.clone();
            let task_id = task_id.clone();
            let timeout = settings.watch_timeout;
            watchers.spawn(async move {
                match client.wait(&task_id, WaitOptions { timeout }).await {
                    Err(ClientError::WaitTimeout) => Ok::<(), AnyError>(()),
                    Err(error) => Err(error.into()),
                    Ok(status) => {
                        Err(format!("watch-only task unexpectedly finished: {status:?}").into())
                    }
                }
            });
        }
        while let Some(result) = watchers.join_next().await {
            result??;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        let active = scrape_metric(http, &settings, "grpc_active_streams").await?;
        if active != 0 {
            return Err(format!("{active} gRPC streams remained after reconnect wave").into());
        }
        active_after_waves.push(active);
    }
    let rss_after = scrape_metric(http, &settings, "process_resident_memory_bytes").await?;
    let growth = rss_after.saturating_sub(rss_before);
    if growth > settings.max_rss_growth {
        return Err(format!(
            "server RSS grew by {growth} bytes, limit is {}",
            settings.max_rss_growth
        )
        .into());
    }
    Ok(json!({
        "streams_per_wave": settings.watchers,
        "waves": settings.watch_waves,
        "active_streams_after_waves": active_after_waves,
        "server_rss_before_bytes": rss_before,
        "server_rss_after_bytes": rss_after,
        "server_rss_growth_bytes": growth,
    }))
}

async fn join_measurements(
    tasks: &mut JoinSet<Result<Measurements, AnyError>>,
) -> Result<Measurements, AnyError> {
    let mut all = Measurements::default();
    while let Some(result) = tasks.join_next().await {
        let mut measurements = result??;
        all.enqueue.append(&mut measurements.enqueue);
        all.get.append(&mut measurements.get);
    }
    Ok(all)
}

fn stats(mut measurements: Measurements, elapsed: Duration) -> Value {
    let enqueue = latency_stats(&mut measurements.enqueue, elapsed);
    let get = latency_stats(&mut measurements.get, elapsed);
    json!({
        "elapsed_seconds": elapsed.as_secs_f64(),
        "enqueue": enqueue,
        "get": get,
    })
}

fn latency_stats(values: &mut [f64], elapsed: Duration) -> Value {
    values.sort_by(f64::total_cmp);
    json!({
        "count": values.len(),
        "throughput_per_second": values.len() as f64 / elapsed.as_secs_f64().max(f64::MIN_POSITIVE),
        "p50_ms": percentile(values, 0.50) * 1000.0,
        "p95_ms": percentile(values, 0.95) * 1000.0,
        "p99_ms": percentile(values, 0.99) * 1000.0,
        "max_ms": values.last().copied().unwrap_or_default() * 1000.0,
    })
}

fn percentile(sorted: &[f64], quantile: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((sorted.len() as f64 * quantile).ceil() as usize).clamp(1, sorted.len());
    sorted[rank - 1]
}

async fn scrape_metric(
    client: &reqwest::Client,
    settings: &Settings,
    name: &str,
) -> Result<u64, AnyError> {
    let body = client
        .get(format!("{}/metrics", settings.http_url))
        .bearer_auth(&settings.token)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    body.lines()
        .find_map(|line| {
            let (metric, value) = line.split_once(' ')?;
            (metric == name)
                .then(|| value.parse::<u64>().ok())
                .flatten()
        })
        .ok_or_else(|| format!("metric {name} is missing").into())
}

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

fn env_usize(name: &str, default: usize) -> Result<usize, AnyError> {
    let value = match std::env::var(name) {
        Ok(value) if !value.is_empty() => value.parse()?,
        _ => default,
    };
    if value == 0 {
        return Err(format!("{name} must be greater than zero").into());
    }
    Ok(value)
}

fn env_u64(name: &str, default: u64) -> Result<u64, AnyError> {
    Ok(match std::env::var(name) {
        Ok(value) if !value.is_empty() => value.parse()?,
        _ => default,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_uses_nearest_rank() {
        let values = [1.0, 2.0, 3.0, 4.0];
        assert_eq!(percentile(&values, 0.50), 2.0);
        assert_eq!(percentile(&values, 0.95), 4.0);
        assert_eq!(percentile(&[], 0.99), 0.0);
    }
}
