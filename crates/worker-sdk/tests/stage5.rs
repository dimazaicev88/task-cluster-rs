use contracts::protocol::{SCHEMA_VERSION, WorkerHeartbeat, WorkerLanguage, WorkerUpdate};
use futures_util::{StreamExt, future::join_all};
use serde_json::{Value, json};
use server::config::ServerConfig;
use server::{app, nats};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::task::JoinHandle;
use uuid::Uuid;
use worker_sdk::{
    ClientConfig, ClientError, ListTasksRequest, Task, TaskClient, TaskContext, TaskError,
    TaskState, TaskStatus, TaskSubmission, WaitOptions, Worker, WorkerConfig,
};

/// Отменяет сервер при завершении integration-теста.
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

/// Счётчики конкурентности и отмены, наблюдаемые integration-тестом.
#[derive(Default)]
struct ExecutionState {
    /// Текущее число задач очереди A.
    active_a: AtomicUsize,
    /// Текущее число задач очереди B.
    active_b: AtomicUsize,
    /// Максимум одновременных задач очереди A.
    max_a: AtomicUsize,
    /// Максимум одновременных задач очереди B.
    max_b: AtomicUsize,
    /// Показывает, что обработчик получил cooperative cancel.
    cancel_observed: AtomicBool,
}

/// Удерживает регистрацию активной задачи до выхода обработчика.
struct ActiveGuard {
    /// Счётчики, которые нужно обновить при завершении.
    state: Arc<ExecutionState>,
    /// Выбирает счётчик очереди A или B.
    queue_a: bool,
}

impl Drop for ActiveGuard {
    /// Уменьшает счётчик активных задач соответствующей очереди.
    fn drop(&mut self) {
        let active = if self.queue_a {
            &self.state.active_a
        } else {
            &self.state.active_b
        };
        active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Регистрирует активную задачу и обновляет максимум её очереди.
fn enter(state: &Arc<ExecutionState>, queue_a: bool) -> ActiveGuard {
    let (active, maximum) = if queue_a {
        (&state.active_a, &state.max_a)
    } else {
        (&state.active_b, &state.max_b)
    };
    let current = active.fetch_add(1, Ordering::SeqCst) + 1;
    maximum.fetch_max(current, Ordering::SeqCst);
    ActiveGuard {
        state: state.clone(),
        queue_a,
    }
}

/// Имитирует blocking-задачу с опциональной cooperative cancellation.
fn sleep_task(ctx: &TaskContext, duration_ms: u64, cooperative: bool) -> Result<(), TaskError> {
    let deadline = std::time::Instant::now() + Duration::from_millis(duration_ms);
    while std::time::Instant::now() < deadline {
        if cooperative && ctx.is_cancelled() {
            return Err(TaskError::Cancelled);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}

/// Извлекает длительность тестовой задачи из payload.
fn duration_ms(task: &worker_sdk::Task) -> u64 {
    task.payload
        .get("duration_ms")
        .and_then(Value::as_u64)
        .unwrap_or(300)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TEST_NATS_URL and TEST_DATABASE_URL"]
/// Проверяет Rust SDK end-to-end: retry, DLQ, progress, cancel и shutdown.
async fn stage5_rust_sdk_end_to_end() {
    let nats_url = std::env::var("TEST_NATS_URL").unwrap();
    let database_url = std::env::var("TEST_DATABASE_URL").unwrap();
    let http_addr =
        std::env::var("TEST_STAGE5_HTTP_ADDR").unwrap_or_else(|_| "127.0.0.1:18280".into());
    let grpc_addr =
        std::env::var("TEST_STAGE5_GRPC_ADDR").unwrap_or_else(|_| "127.0.0.1:18281".into());
    let api_token = "stage5-secret";
    let config = ServerConfig {
        http_addr,
        grpc_addr: grpc_addr.clone(),
        grpc_tls_cert: String::new(),
        grpc_tls_key: String::new(),
        grpc_max_decoding_message_size: 4 * 1024 * 1024,
        grpc_max_encoding_message_size: 4 * 1024 * 1024,
        grpc_max_concurrent_streams: 256,
        grpc_stream_timeout: "1h".parse().unwrap(),
        api_token: api_token.into(),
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

    let suffix = &Uuid::now_v7().simple().to_string()[..8];
    let queue_a = format!("rust-a-{suffix}");
    let queue_b = format!("rust-b-{suffix}");
    let worker_id = format!("rust-sdk-{suffix}");
    let worker_config: WorkerConfig = toml::from_str(&format!(
        r#"
        nats_url = "{nats_url}"
        worker_id = "{worker_id}"
        version = "1.0.0"
        ack_wait = "21s"
        heartbeat_interval = "1s"
        shutdown_timeout = "5s"

        [[queues]]
        queue = "{queue_a}"
        concurrency = 2

        [[queues]]
        queue = "{queue_b}"
        concurrency = 1
        "#
    ))
    .unwrap();

    let client = TaskClient::new(ClientConfig {
        grpc_addr,
        api_token: api_token.into(),
        request_timeout: Duration::from_secs(3),
        max_retries: 3,
        ..Default::default()
    })
    .unwrap();
    let inspector = client.inspector();
    let nats_client = async_nats::connect(&nats_url).await.unwrap();
    let mut heartbeats = nats_client
        .subscribe(format!("workers.heartbeat.{worker_id}"))
        .await
        .unwrap();
    let mut task_events = nats_client.subscribe("tasks.events.>").await.unwrap();
    let mut dlq = nats_client.subscribe("jobs.dlq.>").await.unwrap();

    let state = Arc::new(ExecutionState::default());
    let active_state = state.clone();
    let queue_a_for_handler = queue_a.clone();
    let cancel_state = state.clone();
    let worker = Worker::new(worker_config)
        .handler("stage5.blocking", move |ctx: TaskContext, task: Task| {
            let _guard = enter(&active_state, task.queue == queue_a_for_handler);
            sleep_task(&ctx, duration_ms(&task), true)?;
            Ok(json!({"queue": task.queue}))
        })
        .handler("stage5.wait", |ctx: TaskContext, task: Task| {
            sleep_task(&ctx, duration_ms(&task), true)?;
            Ok(json!({"waited": true}))
        })
        .handler("stage5.long", |ctx: TaskContext, task: Task| {
            sleep_task(&ctx, duration_ms(&task), false)?;
            Ok(json!({"progress": true}))
        })
        .handler("stage5.retry_once", |ctx: TaskContext, _task: Task| {
            if ctx.attempt == 1 {
                Err(TaskError::Temporary("retry requested".into()))
            } else {
                Ok(json!({"attempt": ctx.attempt}))
            }
        })
        .handler("stage5.permanent", |_ctx: TaskContext, _task: Task| {
            Err(TaskError::Permanent("invalid input".into()))
        })
        .handler("stage5.cancel", move |ctx: TaskContext, _task: Task| {
            if ctx.attempt > 1 {
                return Ok(json!({"cancelled_before": true}));
            }
            let deadline = std::time::Instant::now() + Duration::from_secs(4);
            while !ctx.is_cancelled() && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
            if ctx.is_cancelled() {
                cancel_state.cancel_observed.store(true, Ordering::SeqCst);
                Err(TaskError::Cancelled)
            } else {
                Err(TaskError::Temporary("cancellation not received".into()))
            }
        })
        .handler("stage5.shutdown", |_ctx: TaskContext, _task: Task| {
            std::thread::sleep(Duration::from_millis(800));
            Ok(json!({"shutdown": "drained"}))
        });
    let worker_handle = tokio::spawn(worker.run());

    let first_heartbeat = tokio::time::timeout(Duration::from_secs(5), heartbeats.next())
        .await
        .unwrap()
        .unwrap();
    let heartbeat: WorkerHeartbeat = serde_json::from_slice(&first_heartbeat.payload).unwrap();
    assert_eq!(heartbeat.worker_id, worker_id);
    assert_eq!(heartbeat.version, "1.0.0");
    assert_eq!(heartbeat.language, WorkerLanguage::Rust);
    assert!(heartbeat.capacity == 1 || heartbeat.capacity == 2);

    let wait_task = enqueue(
        &client,
        &queue_a,
        "stage5.wait",
        json!({"duration_ms": 1200}),
    )
    .await;
    assert!(matches!(
        client
            .wait(
                &wait_task,
                WaitOptions {
                    timeout: Duration::from_millis(50),
                }
            )
            .await,
        Err(ClientError::WaitTimeout)
    ));
    let wait_status = client
        .wait(
            &wait_task,
            WaitOptions {
                timeout: Duration::from_secs(10),
            },
        )
        .await
        .unwrap();
    assert_eq!(wait_status.status, TaskState::Succeeded as i32);

    let mut concurrent_ids = Vec::new();
    for _ in 0..4 {
        concurrent_ids.push(
            enqueue(
                &client,
                &queue_a,
                "stage5.blocking",
                json!({"duration_ms": 400}),
            )
            .await,
        );
    }
    for _ in 0..2 {
        concurrent_ids.push(
            enqueue(
                &client,
                &queue_b,
                "stage5.blocking",
                json!({"duration_ms": 400}),
            )
            .await,
        );
    }
    let statuses = join_all(concurrent_ids.iter().map(|task_id| {
        client.wait(
            task_id,
            WaitOptions {
                timeout: Duration::from_secs(15),
            },
        )
    }))
    .await;
    for status in statuses {
        assert_eq!(status.unwrap().status, TaskState::Succeeded as i32);
    }
    assert_eq!(state.max_a.load(Ordering::SeqCst), 2);
    assert_eq!(state.max_b.load(Ordering::SeqCst), 1);

    let long_task = enqueue(
        &client,
        &queue_a,
        "stage5.long",
        json!({"duration_ms": 23_000}),
    )
    .await;
    let long_wait = tokio::spawn({
        let client = client.clone();
        let task_id = long_task.clone();
        async move {
            client
                .wait(
                    &task_id,
                    WaitOptions {
                        timeout: Duration::from_secs(30),
                    },
                )
                .await
        }
    });
    let mut long_wait = Box::pin(long_wait);
    let mut heartbeat_count = 0usize;
    loop {
        tokio::select! {
            status = &mut long_wait => {
                let status = status.unwrap().unwrap();
                assert_eq!(status.attempts, 1);
                assert_eq!(status.status, TaskState::Succeeded as i32);
                break;
            }
            heartbeat = heartbeats.next() => {
                if heartbeat.is_some() {
                    heartbeat_count += 1;
                }
            }
        }
    }
    assert!(heartbeat_count >= 2, "blocking handler stopped heartbeats");

    let retry_task = enqueue(&client, &queue_a, "stage5.retry_once", json!({})).await;
    let retry_status = client
        .wait(
            &retry_task,
            WaitOptions {
                timeout: Duration::from_secs(20),
            },
        )
        .await
        .unwrap();
    assert_eq!(retry_status.status, TaskState::Succeeded as i32);
    assert_eq!(retry_status.attempts, 2);

    let permanent_task = enqueue(&client, &queue_a, "stage5.permanent", json!({})).await;
    let permanent_status = client
        .wait(
            &permanent_task,
            WaitOptions {
                timeout: Duration::from_secs(10),
            },
        )
        .await
        .unwrap();
    assert_eq!(permanent_status.status, TaskState::Failed as i32);
    let dlq_message = tokio::time::timeout(Duration::from_secs(3), dlq.next())
        .await
        .unwrap()
        .unwrap();
    let dlq_task: worker_sdk::Task = serde_json::from_slice(&dlq_message.payload).unwrap();
    assert_eq!(dlq_task.id, permanent_task);

    let cancel_task = enqueue(&client, &queue_a, "stage5.cancel", json!({})).await;
    wait_for_state(&inspector, &cancel_task, TaskState::Running).await;
    inspector.cancel(&cancel_task).await.unwrap();
    let cancel_status = client
        .wait(
            &cancel_task,
            WaitOptions {
                timeout: Duration::from_secs(20),
            },
        )
        .await
        .unwrap();
    assert_eq!(cancel_status.status, TaskState::Succeeded as i32);
    assert!(state.cancel_observed.load(Ordering::SeqCst));

    let mut saw_deduplicated_event = false;
    while let Ok(Some(message)) =
        tokio::time::timeout(Duration::from_millis(100), task_events.next()).await
    {
        let event: contracts::protocol::TaskEvent =
            serde_json::from_slice(&message.payload).unwrap();
        let message_id = message
            .headers
            .as_ref()
            .and_then(|headers| headers.get(async_nats::header::NATS_MESSAGE_ID))
            .map(|value| value.as_str());
        if message_id == Some(event.event_id.as_str()) {
            saw_deduplicated_event = true;
            break;
        }
    }
    assert!(saw_deduplicated_event, "event is missing Nats-Msg-Id");

    let drained_task = enqueue(&client, &queue_a, "stage5.shutdown", json!({})).await;
    wait_for_state(&inspector, &drained_task, TaskState::Running).await;
    let update = WorkerUpdate {
        schema_version: SCHEMA_VERSION,
        version: "2.0.0".into(),
        artifact_url: "https://example.test/rust-worker-2".into(),
        sha256: "0123456789abcdef".into(),
        queue: Some(queue_a.clone()),
        language: Some(WorkerLanguage::Rust),
    };
    nats_client
        .publish(
            format!("workers.update.{worker_id}"),
            serde_json::to_vec(&update).unwrap().into(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let not_pulled = enqueue(&client, &queue_b, "stage5.wait", json!({"duration_ms": 1})).await;
    let drained_status = client
        .wait(
            &drained_task,
            WaitOptions {
                timeout: Duration::from_secs(10),
            },
        )
        .await
        .unwrap();
    assert_eq!(drained_status.status, TaskState::Succeeded as i32);
    tokio::time::timeout(Duration::from_secs(10), worker_handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let not_pulled_status = inspector.get(&not_pulled).await.unwrap();
    assert_eq!(not_pulled_status.status, TaskState::Pending as i32);

    let page = inspector
        .list(ListTasksRequest {
            queue: queue_a,
            status: Some(TaskState::Succeeded as i32),
            kind: "stage5.long".into(),
            cursor: String::new(),
            limit: 10,
        })
        .await
        .unwrap();
    assert!(page.tasks.iter().any(|task| task.task_id == long_task));
}

/// Создаёт тестовую задачу с уникальным idempotency key.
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

/// Ожидает нужный статус задачи через inspector с ограничением по времени.
async fn wait_for_state(
    inspector: &worker_sdk::TaskInspector,
    task_id: &str,
    expected: TaskState,
) -> TaskStatus {
    tokio::time::timeout(Duration::from_secs(10), async {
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
