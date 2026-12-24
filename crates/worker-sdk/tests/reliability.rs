use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, pull};
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::{self, Context};
use contracts::protocol::{SCHEMA_VERSION, TaskEnvelope as Task, TaskEvent, TaskEventType};
use futures_util::{StreamExt, future::join_all};
use serde_json::{Value, json};
use server::config::ServerConfig;
use server::{app, nats};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use uuid::Uuid;
use worker_sdk::{
    CancellationToken, ClientConfig, TaskClient, TaskContext, TaskError, TaskState, TaskStatus,
    TaskSubmission, WaitOptions, Worker, WorkerConfig,
};

/// Управляет перезапускаемой фоновой задачей reliability-теста.
struct AbortOnDrop<T>(
    /// Текущий handle; `None` означает намеренно остановленный процесс.
    Option<JoinHandle<T>>,
);

impl<T> AbortOnDrop<T> {
    /// Сохраняет первый запущенный handle.
    fn new(handle: JoinHandle<T>) -> Self {
        Self(Some(handle))
    }
    /// Заменяет предыдущий handle новым после перезапуска сервиса.
    fn restart(&mut self, handle: JoinHandle<T>) {
        self.0.take();
        self.0 = Some(handle);
    }
}

impl<T> Drop for AbortOnDrop<T> {
    /// Отменяет оставшийся фоновый сервис при завершении теста.
    fn drop(&mut self) {
        if let Some(handle) = &self.0 {
            handle.abort();
        }
    }
}

/// Общее состояние сценария повторной доставки после side effect.
#[derive(Default)]
struct RecoveryState {
    /// Показывает, включён ли успешный режим после восстановления.
    fixed: AtomicBool,
    /// Число выполненных внешних side effects.
    side_effects: AtomicUsize,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires TEST_NATS_URL, TEST_DATABASE_URL and TEST_NATS_CONTAINER"]
/// Проверяет повторную доставку и отсутствие потерь при сбоях компонентов.
async fn stage7_reliability() {
    let nats_url = std::env::var("TEST_NATS_URL").unwrap();
    let database_url = std::env::var("TEST_DATABASE_URL").unwrap();
    let nats_container = std::env::var("TEST_NATS_CONTAINER").unwrap();
    let http_addr = "127.0.0.1:18380";
    let grpc_addr = "127.0.0.1:18381";
    let config = ServerConfig {
        http_addr: http_addr.into(),
        grpc_addr: grpc_addr.into(),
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
        database_url: database_url.clone(),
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
    let mut server = AbortOnDrop::new(tokio::spawn(async move { app::run(&server_config).await }));
    let client = TaskClient::new(ClientConfig {
        grpc_addr: grpc_addr.into(),
        request_timeout: Duration::from_secs(3),
        max_retries: 5,
        ..Default::default()
    })
    .unwrap();
    let inspector = client.inspector();
    let nats_client = async_nats::connect(&nats_url).await.unwrap();
    let jetstream = jetstream::new(nats_client.clone());

    let suffix = &Uuid::now_v7().simple().to_string()[..8];
    let queue = format!("reliability-{suffix}");
    let worker_id = format!("reliability-worker-{suffix}");
    let base_worker_config = worker_config(&nats_url, &queue, &worker_id);
    let state = Arc::new(RecoveryState::default());
    let crash_started = Arc::new(Notify::new());
    let reconnect_started = Arc::new(Notify::new());
    let shutdown = CancellationToken::new();
    let mut worker = tokio::spawn(
        recovery_worker(
            base_worker_config.clone(),
            state.clone(),
            crash_started.clone(),
            reconnect_started.clone(),
        )
        .run_until(shutdown.clone()),
    );

    let recover_task = enqueue(&client, &queue, "reliability.recover", json!({})).await;
    assert_eq!(
        client
            .wait(&recover_task, wait_options(10))
            .await
            .unwrap()
            .status,
        TaskState::Failed as i32
    );
    state.fixed.store(true, Ordering::SeqCst);
    let requeue_key = format!("requeue-{suffix}");
    let http = reqwest::Client::new();
    for _ in 0..2 {
        let response = http
            .post(format!(
                "http://{http_addr}/v1/tasks/{recover_task}/requeue"
            ))
            .header("Idempotency-Key", &requeue_key)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 202);
        let accepted: Value = response.json().await.unwrap();
        assert_eq!(accepted["task_id"], recover_task);
    }
    let recovered = client.wait(&recover_task, wait_options(10)).await.unwrap();
    assert_eq!(recovered.status, TaskState::Succeeded as i32);
    assert_eq!(recovered.attempts, 2);
    let pool = server::db::connect(&database_url).await.unwrap();
    let audit_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM task_events
         WHERE task_id = $1 AND event_type = 'task.requeued'
           AND payload ->> 'requeue_key' = $2",
    )
    .bind(Uuid::parse_str(&recover_task).unwrap())
    .bind(&requeue_key)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(audit_count, 1);
    let requeue_publications: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM outbox
         WHERE task_id = $1 AND headers ->> 'Nats-Msg-Id' LIKE 'requeue:%'",
    )
    .bind(Uuid::parse_str(&recover_task).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(requeue_publications, 1);

    let retry_task = enqueue(&client, &queue, "reliability.always_retry", json!({})).await;
    let retry_status = client.wait(&retry_task, wait_options(40)).await.unwrap();
    assert_eq!(retry_status.status, TaskState::Failed as i32);
    assert_eq!(retry_status.attempts, 5);

    let advisory_queue = format!("advisory-{suffix}");
    let advisory_task = enqueue(&client, &advisory_queue, "unhandled", json!({})).await;
    let stream = jetstream.get_stream("JOBS").await.unwrap();
    let consumer_name = format!("WORKERS_ADVISORY_{}", suffix.to_uppercase());
    let mut consumer: PullConsumer = stream
        .get_or_create_consumer(
            consumer_name.as_str(),
            pull::Config {
                durable_name: Some(consumer_name.clone()),
                filter_subject: format!("jobs.submit.{advisory_queue}"),
                ack_policy: AckPolicy::Explicit,
                ack_wait: Duration::from_millis(300),
                max_deliver: 5,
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
    let mut advisory_stream_seq = 0;
    for _ in 0..5 {
        let message = tokio::time::timeout(Duration::from_secs(5), messages.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        advisory_stream_seq = message.info().unwrap().stream_sequence;
        drop(message);
    }
    wait_for_state(&inspector, &advisory_task, TaskState::Failed).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if consumer.info().await.unwrap().num_ack_pending == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let raw = stream.get_raw_message(advisory_stream_seq).await;
    assert!(raw.is_err());

    let crash_task = enqueue(&client, &queue, "reliability.crash", json!({})).await;
    tokio::time::timeout(Duration::from_secs(5), crash_started.notified())
        .await
        .unwrap();
    worker.abort();
    let _ = worker.await;
    worker = tokio::spawn(
        recovery_worker(
            base_worker_config.clone(),
            state.clone(),
            crash_started.clone(),
            reconnect_started.clone(),
        )
        .run_until(shutdown.clone()),
    );
    let crashed = client.wait(&crash_task, wait_options(15)).await.unwrap();
    assert_eq!(crashed.status, TaskState::Succeeded as i32);
    assert!(state.side_effects.load(Ordering::SeqCst) >= 2);

    let reconnect_task = enqueue(&client, &queue, "reliability.reconnect", json!({})).await;
    tokio::time::timeout(Duration::from_secs(5), reconnect_started.notified())
        .await
        .unwrap();
    let docker_status = std::process::Command::new("docker")
        .args(["restart", nats_container.as_str()])
        .status()
        .unwrap();
    assert!(docker_status.success());
    let reconnected = client
        .wait(&reconnect_task, wait_options(25))
        .await
        .unwrap();
    assert_eq!(reconnected.status, TaskState::Succeeded as i32);
    let after_reconnect = enqueue(&client, &queue, "reliability.echo", json!({})).await;
    assert_eq!(
        client
            .wait(&after_reconnect, wait_options(15))
            .await
            .unwrap()
            .status,
        TaskState::Succeeded as i32
    );

    let replay_queue = format!("replay-{suffix}");
    let replay_task = enqueue(&client, &replay_queue, "manual", json!({})).await;
    let replay_consumer_name = format!("WORKERS_REPLAY_{}", suffix.to_uppercase());
    let replay_consumer: PullConsumer = stream
        .get_or_create_consumer(
            replay_consumer_name.as_str(),
            pull::Config {
                durable_name: Some(replay_consumer_name.clone()),
                filter_subject: format!("jobs.submit.{replay_queue}"),
                ack_policy: AckPolicy::Explicit,
                ack_wait: Duration::from_millis(500),
                max_deliver: 5,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut replay_messages = replay_consumer
        .stream()
        .max_messages_per_batch(1)
        .messages()
        .await
        .unwrap();
    let delivery = replay_messages.next().await.unwrap().unwrap();
    let task: Task = serde_json::from_slice(&delivery.payload).unwrap();
    let event_id = Uuid::now_v7();
    publish_event(&jetstream, &task, TaskEventType::Started, Uuid::now_v7()).await;
    publish_event(&jetstream, &task, TaskEventType::Succeeded, event_id).await;
    drop(delivery);
    wait_for_state(&inspector, &replay_task, TaskState::Succeeded).await;
    let redelivery = tokio::time::timeout(Duration::from_secs(5), replay_messages.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    publish_event(&jetstream, &task, TaskEventType::Succeeded, event_id).await;
    redelivery.ack().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let result_events: i64 =
        sqlx::query_scalar("SELECT count(*) FROM task_events WHERE task_id = $1 AND event_id = $2")
            .bind(Uuid::parse_str(&replay_task).unwrap())
            .bind(event_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(result_events, 1);

    let fleet_queue = format!("fleet-{suffix}");
    let mut fleet_shutdown = Vec::new();
    let mut fleet = Vec::new();
    for index in 0..10 {
        let token = CancellationToken::new();
        let config = worker_config(&nats_url, &fleet_queue, &format!("fleet-{suffix}-{index}"));
        fleet.push(tokio::spawn(
            Worker::new(config)
                .handler("reliability.echo", |_ctx: TaskContext, _task: Task| {
                    std::thread::sleep(Duration::from_millis(300));
                    Ok(json!({"done": true}))
                })
                .run_until(token.clone()),
        ));
        fleet_shutdown.push(token);
    }
    let mut fleet_tasks = Vec::new();
    for _ in 0..10 {
        fleet_tasks.push(enqueue(&client, &fleet_queue, "reliability.echo", json!({})).await);
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    fleet[0].abort();
    let statuses = join_all(
        fleet_tasks
            .iter()
            .map(|task_id| client.wait(task_id, wait_options(20))),
    )
    .await;
    for status in statuses {
        assert_eq!(status.unwrap().status, TaskState::Succeeded as i32);
    }
    for token in fleet_shutdown {
        token.cancel();
    }

    let race_task = enqueue(&client, &queue, "reliability.race", json!({})).await;
    wait_for_state(&inspector, &race_task, TaskState::Running).await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    let _ = inspector.cancel(&race_task).await;
    assert_eq!(
        client
            .wait(&race_task, wait_options(10))
            .await
            .unwrap()
            .status,
        TaskState::Succeeded as i32
    );

    if let Some(handle) = server.0.take() {
        handle.abort();
    }
    let accepted = server::db::tasks::create_task(
        &pool,
        server::domain::TaskSubmission {
            queue: queue.clone(),
            kind: "reliability.echo".into(),
            payload: json!({}),
            idempotency_key: Some(format!("outbox-restart-{suffix}")),
        },
    )
    .await
    .unwrap();
    let pending: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM outbox WHERE task_id = $1 AND published_at IS NULL",
    )
    .bind(Uuid::parse_str(&accepted.task_id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending, 1);
    let server_config = config.clone();
    server.restart(tokio::spawn(async move { app::run(&server_config).await }));
    assert_eq!(
        client
            .wait(&accepted.task_id, wait_options(20))
            .await
            .unwrap()
            .status,
        TaskState::Succeeded as i32
    );

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

/// Создаёт конфигурацию воркера с короткими тестовыми интервалами.
fn worker_config(nats_url: &str, queue: &str, worker_id: &str) -> WorkerConfig {
    toml::from_str(&format!(
        r#"
        nats_url = "{nats_url}"
        queue = "{queue}"
        worker_id = "{worker_id}"
        ack_wait = "1s"
        heartbeat_interval = "1s"
        shutdown_timeout = "2s"
        "#
    ))
    .unwrap()
}

/// Создаёт воркер, имитирующий side effect перед аварийным завершением.
fn recovery_worker(
    config: WorkerConfig,
    state: Arc<RecoveryState>,
    crash_started: Arc<Notify>,
    reconnect_started: Arc<Notify>,
) -> Worker {
    let recover_state = state.clone();
    let crash_state = state;
    Worker::new(config)
        .handler(
            "reliability.recover",
            move |_ctx: TaskContext, _task: Task| {
                if recover_state.fixed.load(Ordering::SeqCst) {
                    Ok(json!({"recovered": true}))
                } else {
                    Err(TaskError::Permanent("not fixed".into()))
                }
            },
        )
        .handler(
            "reliability.always_retry",
            |_ctx: TaskContext, _task: Task| Err(TaskError::Temporary("retry".into())),
        )
        .handler(
            "reliability.crash",
            move |_ctx: TaskContext, _task: Task| {
                crash_state.side_effects.fetch_add(1, Ordering::SeqCst);
                crash_started.notify_one();
                std::thread::sleep(Duration::from_millis(1500));
                Ok(json!({"done": true}))
            },
        )
        .handler(
            "reliability.reconnect",
            move |_ctx: TaskContext, _task: Task| {
                reconnect_started.notify_one();
                std::thread::sleep(Duration::from_millis(1500));
                Ok(json!({"reconnected": true}))
            },
        )
        .handler("reliability.echo", |_ctx: TaskContext, task: Task| {
            Ok(task.payload)
        })
        .handler("reliability.race", |_ctx: TaskContext, _task: Task| {
            std::thread::sleep(Duration::from_millis(300));
            Ok(json!({"done": true}))
        })
}

/// Публикует тестовое событие с возможностью повтора существующего `event_id`.
async fn publish_event(
    jetstream: &Context,
    task: &Task,
    event_type: TaskEventType,
    event_id: Uuid,
) {
    let payload = if event_type == TaskEventType::Succeeded {
        json!({"result": {"published": true}})
    } else {
        json!({})
    };
    let event = TaskEvent {
        schema_version: SCHEMA_VERSION,
        event_id: event_id.to_string(),
        task_id: task.id.clone(),
        event_type,
        worker_id: "reliability-test".into(),
        instance_id: Uuid::now_v7().to_string(),
        attempt: 1,
        occurred_at: time::OffsetDateTime::now_utc()
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap(),
        payload,
    };
    jetstream
        .send_publish(
            format!("tasks.events.{}", task.id),
            PublishMessage::build()
                .message_id(format!("{event_id}-{}", Uuid::now_v7()))
                .payload(serde_json::to_vec(&event).unwrap().into()),
        )
        .await
        .unwrap()
        .await
        .unwrap();
}

/// Создаёт задачу reliability-теста с уникальным idempotency key.
async fn enqueue(client: &TaskClient, queue: &str, kind: &str, payload: Value) -> String {
    client
        .enqueue(TaskSubmission {
            queue: queue.into(),
            kind: kind.into(),
            payload,
            idempotency_key: Some(Uuid::now_v7().to_string()),
        })
        .await
        .unwrap()
        .task_id
}

/// Создаёт параметры ожидания с таймаутом в секундах.
fn wait_options(seconds: u64) -> WaitOptions {
    WaitOptions {
        timeout: Duration::from_secs(seconds),
    }
}

/// Ожидает нужное состояние задачи с polling inspector и таймаутом.
async fn wait_for_state(
    inspector: &worker_sdk::TaskInspector,
    task_id: &str,
    expected: TaskState,
) -> TaskStatus {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let status = inspector.get(task_id).await.unwrap();
            if status.status == expected as i32 {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap()
}
