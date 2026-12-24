use contracts::protocol::{SCHEMA_VERSION, WorkerHeartbeat, WorkerLanguage, WorkerUpdate};
use futures_util::StreamExt;
use server::config::ServerConfig;
use server::{app, nats};
use std::time::Duration;
use tokio::task::JoinHandle;
use uuid::Uuid;
use worker_sdk::{CancellationToken, Task, TaskContext, Worker, WorkerConfig};

/// Отменяет сервер после завершения теста обновлений.
struct AbortOnDrop<T>(
    /// Handle фонового сервера.
    JoinHandle<T>,
);

impl<T> Drop for AbortOnDrop<T> {
    /// Отменяет фоновый сервер.
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires TEST_NATS_URL and TEST_DATABASE_URL"]
/// Проверяет targeted/broadcast updates, фильтры и повтор текущей версии.
async fn stage7_worker_updates_are_filtered_and_best_effort() {
    let nats_url = std::env::var("TEST_NATS_URL").unwrap();
    let database_url = std::env::var("TEST_DATABASE_URL").unwrap();
    let http_addr = "127.0.0.1:18480";
    let config = ServerConfig {
        http_addr: http_addr.into(),
        grpc_addr: "127.0.0.1:18481".into(),
        grpc_tls_cert: String::new(),
        grpc_tls_key: String::new(),
        grpc_max_decoding_message_size: 4 * 1024 * 1024,
        grpc_max_encoding_message_size: 4 * 1024 * 1024,
        grpc_max_concurrent_streams: 256,
        grpc_stream_timeout: "1h".parse().unwrap(),
        api_token: String::new(),
        centrifugo_url: String::new(),
        centrifugo_api_token: String::new(),
        nats_url: nats_url.clone(),
        database_url,
        nats_replicas: 1,
        nats_jobs_max_bytes: -1,
        nats_queues: String::new(),
        shutdown_timeout: "5s".parse().unwrap(),
        log_format: "json".into(),
    };
    nats::provision::connect_and_provision(&config)
        .await
        .unwrap();
    let server_config = config.clone();
    let _server = AbortOnDrop(tokio::spawn(async move { app::run(&server_config).await }));
    let nats_client = async_nats::connect(&nats_url).await.unwrap();
    let mut observed_updates = nats_client.subscribe("workers.update").await.unwrap();
    let http = reqwest::Client::new();
    let suffix = &Uuid::now_v7().simple().to_string()[..8];
    let queue_a = format!("updates-a-{suffix}");
    let queue_b = format!("updates-b-{suffix}");
    let worker_a = format!("updates-a-worker-{suffix}");
    let worker_b = format!("updates-b-worker-{suffix}");

    let (shutdown_a, handle_a) = spawn_worker(&nats_url, &queue_a, &worker_a, "1.0.0");
    let (shutdown_b, handle_b) = spawn_worker(&nats_url, &queue_b, &worker_b, "1.0.0");
    wait_for_worker(&http, http_addr, &worker_a).await;
    wait_for_worker(&http, http_addr, &worker_b).await;

    update_worker(&http, http_addr, Some(&worker_a), None, None, "2.0.0").await;
    tokio::time::timeout(Duration::from_secs(5), handle_a)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!handle_b.is_finished());

    let worker_a_second = format!("updates-a-second-{suffix}");
    let (shutdown_a_second, handle_a_second) =
        spawn_worker(&nats_url, &queue_a, &worker_a_second, "1.0.0");
    wait_for_worker(&http, http_addr, &worker_a_second).await;
    update_worker(
        &http,
        http_addr,
        None,
        Some(&queue_a),
        Some("rust"),
        "2.0.0",
    )
    .await;
    let observed = tokio::time::timeout(Duration::from_secs(2), observed_updates.next())
        .await
        .unwrap()
        .unwrap();
    let observed: WorkerUpdate = serde_json::from_slice(&observed.payload).unwrap();
    assert_eq!(observed.queue.as_deref(), Some(queue_a.as_str()));
    assert_eq!(observed.language, Some(WorkerLanguage::Rust));
    tokio::time::timeout(Duration::from_secs(5), handle_a_second)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!handle_b.is_finished());

    let worker_a_third = format!("updates-a-third-{suffix}");
    let (shutdown_a_third, handle_a_third) =
        spawn_worker(&nats_url, &queue_a, &worker_a_third, "1.0.0");
    wait_for_worker(&http, http_addr, &worker_a_third).await;
    update_worker(&http, http_addr, None, Some(&queue_a), Some("go"), "2.0.0").await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(!handle_a_third.is_finished());

    let offline_id = format!("offline-{suffix}");
    let offline = WorkerHeartbeat {
        schema_version: SCHEMA_VERSION,
        worker_id: offline_id.clone(),
        instance_id: Uuid::now_v7().to_string(),
        language: WorkerLanguage::Rust,
        queue: queue_a.clone(),
        capacity: 1,
        in_flight: 0,
        started_at: "2026-01-01T00:00:00Z".into(),
        timestamp: "2026-01-01T00:00:00Z".into(),
        version: "1.0.0".into(),
    };
    nats_client
        .publish(
            format!("workers.heartbeat.{offline_id}"),
            serde_json::to_vec(&offline).unwrap().into(),
        )
        .await
        .unwrap();
    wait_for_worker(&http, http_addr, &offline_id).await;
    update_worker(&http, http_addr, Some(&offline_id), None, None, "2.0.0").await;

    update_worker(&http, http_addr, Some(&worker_a_third), None, None, "1.0.0").await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(!handle_a_third.is_finished());

    shutdown_a.cancel();
    shutdown_a_second.cancel();
    shutdown_a_third.cancel();
    shutdown_b.cancel();
    tokio::time::timeout(Duration::from_secs(5), handle_a_third)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), handle_b)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// Запускает тестового воркера с указанными очередью, ID и версией.
fn spawn_worker(
    nats_url: &str,
    queue: &str,
    worker_id: &str,
    version: &str,
) -> (
    CancellationToken,
    JoinHandle<Result<(), worker_sdk::AnyError>>,
) {
    let mut config: WorkerConfig = toml::from_str(&format!(
        r#"
        nats_url = "{nats_url}"
        queue = "{queue}"
        worker_id = "{worker_id}"
        heartbeat_interval = "1s"
        shutdown_timeout = "1s"
        "#
    ))
    .unwrap();
    config.version = version.into();
    let shutdown = CancellationToken::new();
    let handle = tokio::spawn(
        Worker::new(config)
            .handler("update.noop", |_ctx: TaskContext, _task: Task| {
                Ok(serde_json::json!({}))
            })
            .run_until(shutdown.clone()),
    );
    (shutdown, handle)
}

/// Ждёт появления воркера в REST API после первого heartbeat.
async fn wait_for_worker(http: &reqwest::Client, address: &str, worker_id: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if http
                .get(format!("http://{address}/v1/workers/{worker_id}"))
                .send()
                .await
                .is_ok_and(|response| response.status() == 200)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
}

/// Отправляет тестовую команду обновления одному воркеру или группе.
async fn update_worker(
    http: &reqwest::Client,
    address: &str,
    worker_id: Option<&str>,
    queue: Option<&str>,
    language: Option<&str>,
    version: &str,
) {
    let url = match worker_id {
        Some(worker_id) => format!("http://{address}/v1/workers/{worker_id}/update"),
        None => format!("http://{address}/v1/workers/update"),
    };
    let response = http
        .post(url)
        .json(&serde_json::json!({
            "version": version,
            "artifact_url": "https://example.test/worker",
            "sha256": "a".repeat(64),
            "queue": queue,
            "language": language,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
}
