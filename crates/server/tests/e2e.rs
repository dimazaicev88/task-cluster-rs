use async_nats::HeaderMap;
use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, pull};
use async_nats::jetstream::{self, Context};
use contracts::protocol::{
    SCHEMA_VERSION, TaskEnvelope, TaskEvent, TaskEventType, WorkerHeartbeat, WorkerLanguage,
};
use contracts::task_cluster::v1::task_service_client::TaskServiceClient;
use contracts::task_cluster::v1::worker_service_client::WorkerServiceClient;
use contracts::task_cluster::v1::{
    EnqueueRequest, ListTasksRequest, WatchTaskRequest, watch_response,
};
use futures_util::StreamExt;
use serde_json::{Value, json};
use server::config::ServerConfig;

use server::{app, nats};

use std::time::Duration;
use tokio::task::JoinHandle;
use uuid::Uuid;

/// Отменяет фоновую задачу теста при выходе из области видимости.
struct AbortOnDrop<T>(
    /// Управляемая фоновая задача.
    JoinHandle<T>,
);

impl<T> Drop for AbortOnDrop<T> {
    /// Отменяет задачу, чтобы тест не оставлял работающий сервер.
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[tokio::test]
#[ignore = "requires TEST_NATS_URL and TEST_DATABASE_URL"]
/// Проверяет REST/gRPC API, outbox, projection, heartbeat, updates и метрики end-to-end.
async fn stage4_end_to_end() {
    let nats_url = std::env::var("TEST_NATS_URL").unwrap();
    let database_url = std::env::var("TEST_DATABASE_URL").unwrap();
    let http_addr =
        std::env::var("TEST_SERVER_HTTP_ADDR").unwrap_or_else(|_| "127.0.0.1:18080".into());
    let grpc_addr =
        std::env::var("TEST_SERVER_GRPC_ADDR").unwrap_or_else(|_| "127.0.0.1:18081".into());
    let centrifugo_url = std::env::var("TEST_CENTRIFUGO_URL").unwrap_or_default();
    let config = ServerConfig {
        http_addr: http_addr.clone(),
        grpc_addr: grpc_addr.clone(),
        grpc_tls_cert: String::new(),
        grpc_tls_key: String::new(),
        grpc_max_decoding_message_size: 4 * 1024 * 1024,
        grpc_max_encoding_message_size: 4 * 1024 * 1024,
        grpc_max_concurrent_streams: 256,
        grpc_stream_timeout: "1h".parse().unwrap(),
        api_token: String::new(),
        centrifugo_url: centrifugo_url.clone(),
        centrifugo_api_token: String::new(),
        nats_url: nats_url.clone(),
        database_url: database_url.clone(),
        nats_replicas: 1,
        nats_jobs_max_bytes: -1,
        nats_queues: String::new(),
        shutdown_timeout: common::duration::EnvDuration(Duration::from_secs(5)),
        log_format: "json".into(),
    };
    nats::provision::connect_and_provision(&config)
        .await
        .unwrap();
    let pool = server::db::connect(&database_url).await.unwrap();
    sqlx::query("TRUNCATE task_events, outbox, tasks CASCADE")
        .execute(&pool)
        .await
        .unwrap();
    let app_config = config.clone();
    let app_guard = AbortOnDrop(tokio::spawn(async move { app::run(&app_config).await }));
    tokio::time::sleep(Duration::from_millis(700)).await;

    let http = reqwest::Client::new();
    let base_url = format!("http://{http_addr}");
    let nats = async_nats::connect(&nats_url).await.unwrap();
    let js = jetstream::new(nats.clone());
    let mut grpc = TaskServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();
    let mut cancels = nats.subscribe("tasks.cancel").await.unwrap();

    let created = http
        .post(format!("{base_url}/v1/tasks"))
        .header("Idempotency-Key", "e2e-task-1")
        .json(
            &json!({"queue": "default", "kind": "example.blocking", "payload": {"duration_ms": 1}}),
        )
        .send()
        .await
        .unwrap();

    assert_eq!(created.status(), 202);
    let created: Value = created.json().await.unwrap();
    let task_id = created["task_id"].as_str().unwrap().to_string();

    let repeated = http
        .post(format!("{base_url}/v1/tasks"))
        .header("Idempotency-Key", "e2e-task-1")
        .json(
            &json!({"queue": "default", "kind": "example.blocking", "payload": {"duration_ms": 1}}),
        )
        .send()
        .await
        .unwrap();

    let repeated: Value = repeated.json().await.unwrap();
    assert_eq!(repeated["task_id"], task_id);

    let envelope = wait_job(&js).await;
    assert_eq!(envelope.id, task_id);

    let (centrifuge_client, mut publications) = if centrifugo_url.is_empty() {
        (None, None)
    } else {
        let client = centrifuge::Client::builder(&centrifugo_url)
            .build()
            .unwrap();
        client.connect().unwrap();
        client.ready(Some(Duration::from_secs(5))).await.unwrap();
        let subscription = client
            .new_subscription(format!("tasks.events.{task_id}"))
            .build()
            .unwrap();
        subscription.subscribe();
        subscription
            .ready(Some(Duration::from_secs(5)))
            .await
            .unwrap();
        let publications = Box::pin(subscription.publications());
        (Some(client), Some(publications))
    };

    let started = publish_event(&js, &envelope, TaskEventType::Started, json!({}), None).await;
    let succeeded = publish_event(
        &js,
        &envelope,
        TaskEventType::Succeeded,
        json!({"result": {"status": "ok"}, "duration_ms": 5}),
        None,
    )
    .await;

    wait_rest_status(&http, &base_url, &task_id, "succeeded").await;
    let duplicate_id = format!("{}-duplicate", succeeded.event_id);
    publish_event_with_id(&js, &succeeded, &duplicate_id).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let event_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM task_events WHERE task_id = $1")
            .bind(Uuid::parse_str(&task_id).unwrap())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(event_count, 2);

    let grpc_status = grpc
        .get(contracts::task_cluster::v1::GetTaskRequest {
            task_id: task_id.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        grpc_status.result_json.as_deref(),
        Some("{\"status\":\"ok\"}")
    );

    let mut watch = grpc
        .watch(WatchTaskRequest {
            task_id: task_id.clone(),
            resume_after_event_id: None,
        })
        .await
        .unwrap()
        .into_inner();
    let initial = watch.next().await.unwrap().unwrap();
    assert!(matches!(
        initial.message,
        Some(watch_response::Message::CurrentStatus(_))
    ));
    let mut watched_events = Vec::new();
    for _ in 0..2 {
        let item = tokio::time::timeout(Duration::from_secs(3), watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        watched_events.push(item);
    }
    assert_eq!(watched_events.len(), 2);

    let mut resumed = grpc
        .watch(WatchTaskRequest {
            task_id: task_id.clone(),
            resume_after_event_id: Some(started.event_id.clone()),
        })
        .await
        .unwrap()
        .into_inner();
    let _ = resumed.next().await.unwrap().unwrap();
    let resumed_event = resumed.next().await.unwrap().unwrap();
    match resumed_event.message {
        Some(watch_response::Message::Event(event)) => {
            assert_eq!(event.event_id, succeeded.event_id)
        }
        _ => panic!("expected succeeded event after resume"),
    }

    if let Some(publications) = &mut publications {
        let publication = tokio::time::timeout(Duration::from_secs(3), publications.next())
            .await
            .unwrap()
            .expect("Centrifugo publication");
        assert!(!publication.data.is_empty());
    }
    if let Some(client) = centrifuge_client {
        client.close().await;
    }

    let second = grpc
        .enqueue(EnqueueRequest {
            queue: "default".into(),
            kind: "example.echo".into(),
            payload_json: br#"{"text":"hello"}"#.to_vec(),
            idempotency_key: "e2e-task-2".into(),
        })
        .await
        .unwrap()
        .into_inner();
    let second_envelope = wait_job(&js).await;
    assert_eq!(second_envelope.id, second.task_id);
    let second_started = publish_event(
        &js,
        &second_envelope,
        TaskEventType::Started,
        json!({}),
        None,
    )
    .await;
    wait_rest_status(&http, &base_url, &second.task_id, "running").await;
    let cancel = grpc
        .cancel(contracts::task_cluster::v1::CancelTaskRequest {
            task_id: second.task_id.clone(),
        })
        .await
        .unwrap();
    assert!(cancel.into_inner().accepted);
    let cancel_message = tokio::time::timeout(Duration::from_secs(2), cancels.next())
        .await
        .unwrap()
        .unwrap();
    let cancel_payload: Value = serde_json::from_slice(&cancel_message.payload).unwrap();
    assert_eq!(cancel_payload["task_id"], second.task_id);
    assert!(!second_started.event_id.is_empty());

    let first_page = grpc
        .list(ListTasksRequest {
            queue: "default".into(),
            status: None,
            kind: String::new(),
            cursor: String::new(),
            limit: 1,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first_page.tasks.len(), 1);
    assert!(first_page.next_cursor.is_some());
    let second_page = grpc
        .list(ListTasksRequest {
            queue: "default".into(),
            status: None,
            kind: String::new(),
            cursor: first_page.next_cursor.unwrap(),
            limit: 1,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(second_page.tasks.len(), 1);
    assert_ne!(first_page.tasks[0].task_id, second_page.tasks[0].task_id);

    let heartbeat = WorkerHeartbeat {
        schema_version: SCHEMA_VERSION,
        worker_id: "rust-e2e".into(),
        instance_id: Uuid::now_v7().to_string(),
        language: WorkerLanguage::Rust,
        queue: "default".into(),
        capacity: 2,
        in_flight: 1,
        started_at: now(),
        timestamp: now(),
        version: "0.1.0".into(),
    };
    nats.publish(
        "workers.heartbeat.rust-e2e",
        serde_json::to_vec(&heartbeat).unwrap().into(),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let workers = http
        .get(format!("{base_url}/v1/workers"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(workers["workers"][0]["worker_id"], "rust-e2e");

    let mut updates = nats.subscribe("workers.update.rust-e2e").await.unwrap();
    let update = http
        .post(format!("{base_url}/v1/workers/rust-e2e/update"))
        .json(&json!({
            "version": "1.2.3",
            "artifact_url": "https://artifacts.example.com/worker-1.2.3",
            "sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(update.status(), 202);
    let command = tokio::time::timeout(Duration::from_secs(2), updates.next())
        .await
        .unwrap()
        .unwrap();
    let command: Value = serde_json::from_slice(&command.payload).unwrap();
    assert_eq!(command["version"], "1.2.3");

    let mut worker_grpc = WorkerServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();
    let grpc_worker = worker_grpc
        .get_worker(contracts::task_cluster::v1::GetWorkerRequest {
            worker_id: "rust-e2e".into(),
        })
        .await
        .unwrap();
    assert_eq!(grpc_worker.into_inner().version, "0.1.0");
    let grpc_update = worker_grpc
        .update_workers(contracts::task_cluster::v1::UpdateWorkersRequest {
            worker_id: Some("rust-e2e".into()),
            version: "1.2.3".into(),
            artifact_url: "https://artifacts.example.com/worker-1.2.3".into(),
            sha256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
            queue: String::new(),
            language: 0,
        })
        .await
        .unwrap();
    assert!(grpc_update.into_inner().results[0].accepted);

    let ready = http
        .get(format!("{base_url}/health/ready"))
        .send()
        .await
        .unwrap();
    assert_eq!(ready.status(), 200);
    let metrics = http
        .get(format!("{base_url}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics.contains("tasks_received_total"));
    assert!(metrics.contains("worker_in_flight"));
    assert!(metrics.contains("grpc_requests_total{method=\"Enqueue\",code=\"Ok\"}"));
    assert!(metrics.contains("grpc_request_duration_seconds_bucket{method=\"Get\""));
    assert!(metrics.contains("grpc_active_streams 0"));

    drop(app_guard);
    pool.close().await;
}

/// Получает задачу из тестового pull consumer, подтверждает её и возвращает envelope.
async fn wait_job(js: &Context) -> TaskEnvelope {
    let stream = js.get_stream("JOBS").await.unwrap();
    let consumer: PullConsumer = stream
        .get_or_create_consumer(
            "WORKERS_DEFAULT",
            pull::Config {
                durable_name: Some("WORKERS_DEFAULT".into()),
                filter_subject: "jobs.submit.default".into(),
                ack_policy: AckPolicy::Explicit,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut messages = consumer
        .stream()
        .max_messages_per_batch(1)
        .messages()
        .await
        .unwrap();
    let message = tokio::time::timeout(Duration::from_secs(5), messages.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let envelope = serde_json::from_slice(&message.payload).unwrap();
    message.ack().await.unwrap();
    envelope
}

/// Создаёт и публикует событие задачи, при необходимости повторяя предыдущее.
async fn publish_event(
    js: &Context,
    task: &TaskEnvelope,
    event_type: TaskEventType,
    payload: Value,
    duplicate_of: Option<&TaskEvent>,
) -> TaskEvent {
    let event = TaskEvent {
        schema_version: SCHEMA_VERSION,
        event_id: duplicate_of
            .map(|event| event.event_id.clone())
            .unwrap_or_else(|| Uuid::now_v7().to_string()),
        task_id: task.id.clone(),
        event_type,
        worker_id: "rust-e2e".into(),
        instance_id: Uuid::now_v7().to_string(),
        attempt: 1,
        occurred_at: now(),
        payload,
    };
    publish_event_with_id(js, &event, &event.event_id.clone()).await;
    event
}

/// Публикует событие с заданным `Nats-Msg-Id` и ожидает JetStream `PubAck`.
async fn publish_event_with_id(js: &Context, event: &TaskEvent, message_id: &str) {
    let mut headers = HeaderMap::new();
    headers.insert("Nats-Msg-Id", message_id);
    js.publish_with_headers(
        format!("tasks.events.{}", event.task_id),
        headers,
        serde_json::to_vec(event).unwrap().into(),
    )
    .await
    .unwrap()
    .await
    .unwrap();
}

/// Ожидает указанный статус задачи через REST с таймаутом.
async fn wait_rest_status(client: &reqwest::Client, base_url: &str, task_id: &str, expected: &str) {
    for _ in 0..50 {
        let task = client
            .get(format!("{base_url}/v1/tasks/{task_id}"))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        if task["status"] == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("task {task_id} did not reach {expected}");
}

/// Возвращает текущее время в RFC 3339 для тестовых событий.
fn now() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap()
}
