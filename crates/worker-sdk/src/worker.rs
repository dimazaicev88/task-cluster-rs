use crate::AnyError;
use crate::cancellation::CancellationRegistry;
use crate::config::{QueueConfig, WorkerConfig};
use crate::events::{EventMetadata, publish_event};
use crate::executor::{ExecutionEnvironment, MAX_DELIVER, process_message};
use crate::handler::{SharedHandler, TaskHandler};
use crate::heartbeat::{self, HeartbeatQueue};
use async_nats::Subscriber;
use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, pull};
use async_nats::jetstream::{self, Context};
use contracts::protocol::{
    CancelRequest, SCHEMA_VERSION, TaskEventType, WorkerLanguage, WorkerUpdate,
};
use futures_util::StreamExt;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Исполнитель задач с реестром доменных обработчиков.
pub struct Worker {
    /// Настройки NATS, очередей и graceful shutdown.
    config: WorkerConfig,
    /// Обработчики, индексированные доменным `kind`.
    handlers: HashMap<String, SharedHandler>,
}

impl Worker {
    /// Создаёт воркер с пустым реестром обработчиков.
    pub fn new(config: WorkerConfig) -> Self {
        Self {
            config,
            handlers: HashMap::new(),
        }
    }

    /// Регистрирует обработчик указанного `kind` и возвращает builder.
    pub fn handler(mut self, kind: impl Into<String>, handler: impl TaskHandler) -> Self {
        self.handlers.insert(kind.into(), Arc::new(handler));
        self
    }

    /// Создаёт Tokio runtime с нужным blocking pool и запускает воркер.
    pub fn run_with_runtime(self) -> Result<(), AnyError> {
        self.validate()?;
        let concurrency = self.config.total_concurrency()?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(if concurrency == 1 { 1 } else { 2 })
            .max_blocking_threads(concurrency)
            .enable_all()
            .build()?;
        runtime.block_on(self.run())
    }

    /// Запускает воркер до SIGTERM, SIGINT или внутренней остановки.
    pub async fn run(self) -> Result<(), AnyError> {
        self.run_internal(None).await
    }

    /// Запускает воркер с дополнительным внешним токеном graceful shutdown.
    pub async fn run_until(self, external_shutdown: CancellationToken) -> Result<(), AnyError> {
        self.run_internal(Some(external_shutdown)).await
    }

    /// Проверяет конфигурацию и наличие именованных обработчиков.
    fn validate(&self) -> Result<(), AnyError> {
        self.config.validate().map_err(AnyError::from)?;
        if self.handlers.is_empty() {
            return Err("at least one task handler is required".into());
        }
        if self.handlers.keys().any(|kind| kind.trim().is_empty()) {
            return Err("handler kind must not be empty".into());
        }
        Ok(())
    }

    /// Запускает pull loops, heartbeat, отмены и обновления, затем drains задачи.
    async fn run_internal(
        self,
        external_shutdown: Option<CancellationToken>,
    ) -> Result<(), AnyError> {
        self.validate()?;
        let client = common::nats::connect(self.config.nats_url.as_str()).await?;
        let jetstream = jetstream::new(client.clone());
        let instance_id = Uuid::now_v7();
        let shutdown = CancellationToken::new();
        let cancellations = CancellationRegistry::default();
        let metadata = EventMetadata {
            worker_id: self.config.worker_id.clone(),
            instance_id,
        };

        let cancel_subscription = client.subscribe("tasks.cancel").await?;
        let broadcast_updates = client.subscribe("workers.update").await?;
        let targeted_updates = client
            .subscribe(format!("workers.update.{}", self.config.worker_id))
            .await?;

        let handlers = Arc::new(self.handlers);
        let environment = ExecutionEnvironment {
            jetstream: jetstream.clone(),
            handlers,
            cancellations: cancellations.clone(),
            metadata: metadata.clone(),
        };
        let mut heartbeat_queues = Vec::new();
        let mut queue_tasks = JoinSet::new();
        for queue in self.config.resolved_queues() {
            let semaphore = Arc::new(Semaphore::new(queue.concurrency));
            heartbeat_queues.push(HeartbeatQueue {
                config: queue.clone(),
                semaphore: semaphore.clone(),
            });
            queue_tasks.spawn(run_queue(
                self.config.stream.clone(),
                self.config.ack_wait.0,
                queue,
                self.config.create_consumer,
                semaphore,
                jetstream.clone(),
                environment.clone(),
                shutdown.clone(),
                self.config.shutdown_timeout.0,
            ));
        }

        let heartbeat_task = tokio::spawn(heartbeat::run(
            client.clone(),
            self.config.clone(),
            instance_id,
            heartbeat_queues,
            shutdown.clone(),
        ));

        let cancel_task = tokio::spawn(run_cancellations(
            cancel_subscription,
            cancellations.clone(),
            jetstream.clone(),
            metadata,
        ));

        let update_task = tokio::spawn(run_updates(
            broadcast_updates,
            targeted_updates,
            self.config.clone(),
            shutdown.clone(),
        ));

        let mut result = Ok(());
        tokio::select! {
            _ = shutdown.cancelled() => {}
            _ = wait_for_shutdown_signal() => shutdown.cancel(),
            _ = wait_for_external_shutdown(external_shutdown) => shutdown.cancel(),
            completed = queue_tasks.join_next() => {
                shutdown.cancel();
                result = queue_completion_error(completed);
            }
        }

        cancellations.cancel_all();
        let drain = async {
            while let Some(completed) = queue_tasks.join_next().await {
                log_task_completion(Some(completed));
            }
        };

        if tokio::time::timeout(self.config.shutdown_timeout.0, drain)
            .await
            .is_err()
        {
            queue_tasks.abort_all();
            tracing::warn!("worker shutdown timeout elapsed");
        }

        shutdown.cancel();
        heartbeat_task.abort();
        cancel_task.abort();
        update_task.abort();
        result
    }
}

#[allow(clippy::too_many_arguments)]
/// Обслуживает одну очередь, ограничивает конкурентность и reconnects JetStream.
async fn run_queue(
    stream_name: String,
    ack_wait: std::time::Duration,
    queue: QueueConfig,
    create_consumer: bool,
    semaphore: Arc<Semaphore>,
    jetstream: Context,
    environment: ExecutionEnvironment,
    shutdown: CancellationToken,
    shutdown_timeout: std::time::Duration,
) -> Result<(), AnyError> {
    let consumer_limit = queue.consumer_limit().map_err(AnyError::from)?;
    let consumer_name = queue.consumer_name();
    let mut tasks = JoinSet::new();
    let mut reconnect_attempt = 0usize;

    loop {
        if shutdown.is_cancelled() {
            break;
        }
        let session: Result<_, AnyError> = async {
            let stream = jetstream.get_stream(&stream_name).await?;
            let consumer: PullConsumer = if create_consumer {
                stream
                    .get_or_create_consumer(
                        consumer_name.as_str(),
                        pull::Config {
                            durable_name: Some(consumer_name.clone()),
                            filter_subject: format!("jobs.submit.{}", queue.queue),
                            ack_policy: AckPolicy::Explicit,
                            ack_wait,
                            max_deliver: i64::from(MAX_DELIVER),
                            max_ack_pending: consumer_limit,
                            max_waiting: consumer_limit,
                            ..Default::default()
                        },
                    )
                    .await?
            } else {
                stream.get_consumer(consumer_name.as_str()).await?
            };
            Ok(consumer
                .stream()
                .max_messages_per_batch(1)
                .messages()
                .await?)
        }
        .await;
        let mut messages = match session {
            Ok(messages) => {
                reconnect_attempt = 0;
                messages
            }
            Err(error) => {
                tracing::warn!(queue = %queue.queue, error = %error, "failed to open JetStream consumer; retrying");
                if wait_for_reconnect(&shutdown, reconnect_attempt).await {
                    break;
                }
                reconnect_attempt = reconnect_attempt.saturating_add(1);
                continue;
            }
        };

        let reconnect = loop {
            tokio::select! {
                _ = shutdown.cancelled() => break false,
                completed = tasks.join_next(), if !tasks.is_empty() => {
                    log_task_completion(completed);
                }
                permit = semaphore.clone().acquire_owned() => {
                    let permit = permit?;
                    tokio::select! {
                        _ = shutdown.cancelled() => {
                            drop(permit);
                            break false;
                        }
                        message = messages.next() => {
                            match message {
                                Some(Ok(message)) => {
                                    let environment = environment.clone();
                                    tasks.spawn(async move {
                                        let _permit = permit;
                                        process_message(message, environment).await
                                    });
                                }
                                Some(Err(error)) => {
                                    tracing::warn!(queue = %queue.queue, error = %error, "JetStream message stream failed; reconnecting");
                                    break true;
                                }
                                None => break true,
                            }
                        }
                    }
                }
            }
        };
        if !reconnect {
            break;
        }
        if wait_for_reconnect(&shutdown, reconnect_attempt).await {
            break;
        }
        reconnect_attempt = reconnect_attempt.saturating_add(1);
    }

    let drain = async {
        while let Some(completed) = tasks.join_next().await {
            log_task_completion(Some(completed));
        }
    };
    if tokio::time::timeout(shutdown_timeout, drain).await.is_err() {
        tasks.abort_all();
        tracing::warn!(queue = %queue.queue, "queue task drain timed out; tasks left unacknowledged");
    }
    Ok(())
}

/// Ждёт backoff перед reconnect; возвращает `true` при начале shutdown.
async fn wait_for_reconnect(shutdown: &CancellationToken, attempt: usize) -> bool {
    let delay = common::backoff::exponential(
        attempt,
        std::time::Duration::from_millis(100),
        std::time::Duration::from_secs(5),
    );
    tokio::select! {
        _ = shutdown.cancelled() => true,
        _ = tokio::time::sleep(delay) => false,
    }
}

/// Записывает в журнал ошибку завершившейся задачи, игнорируя намеренную отмену.
fn log_task_completion(completed: Option<Result<Result<(), AnyError>, tokio::task::JoinError>>) {
    match completed {
        Some(Ok(Err(error))) => tracing::error!(error = %error, "task processing error"),
        Some(Err(error)) if !error.is_cancelled() => {
            tracing::error!(error = %error, "task processing task failed")
        }
        _ => {}
    }
}

/// Преобразует завершение pull loop в результат работы воркера.
fn queue_completion_error(
    completed: Option<Result<Result<(), AnyError>, tokio::task::JoinError>>,
) -> Result<(), AnyError> {
    match completed {
        Some(Ok(Ok(()))) => Ok(()),
        Some(Ok(Err(error))) => Err(error),
        Some(Err(error)) => Err(error.into()),
        None => Err(std::io::Error::other("all queue pull loops stopped").into()),
    }
}

/// Принимает Core NATS cancel requests и публикует подтверждения для локальных задач.
async fn run_cancellations(
    mut subscription: Subscriber,
    cancellations: CancellationRegistry,
    jetstream: Context,
    metadata: EventMetadata,
) {
    while let Some(message) = subscription.next().await {
        let request = match serde_json::from_slice::<CancelRequest>(&message.payload) {
            Ok(request) if request.schema_version == SCHEMA_VERSION => request,
            Ok(_) => {
                tracing::warn!("ignored cancellation with unsupported schema");
                continue;
            }
            Err(error) => {
                tracing::warn!(error = %error, "invalid cancellation request");
                continue;
            }
        };
        for execution in cancellations.cancel(&request.task_id) {
            if let Err(error) = publish_event(
                &jetstream,
                &metadata,
                &request.task_id,
                execution.attempt,
                TaskEventType::CancelSignalReceived,
                serde_json::json!({"execution_id": execution.execution_id.to_string()}),
            )
            .await
            {
                tracing::error!(task_id = %request.task_id, error = %error, "failed to publish cancellation event");
            }
        }
    }
}

/// Принимает broadcast/targeted updates и инициирует graceful update или shutdown.
async fn run_updates(
    broadcast: Subscriber,
    targeted: Subscriber,
    config: WorkerConfig,
    shutdown: CancellationToken,
) {
    let mut updates = futures_util::stream::select(broadcast, targeted);
    while let Some(message) = updates.next().await {
        let update = match serde_json::from_slice::<WorkerUpdate>(&message.payload) {
            Ok(update) => update,
            Err(error) => {
                tracing::warn!(error = %error, "invalid worker update");
                continue;
            }
        };
        if should_apply_update(&update, &config) {
            if config.update_request_path.is_empty() {
                tracing::info!(target_version = %update.version, "worker update accepted; starting graceful shutdown");
                shutdown.cancel();
                break;
            }
            match write_update_request(&config.update_request_path, &update) {
                Ok(()) => {
                    tracing::info!(target_version = %update.version, path = %config.update_request_path, "worker update request written; waiting for update service");
                    break;
                }
                Err(error) => {
                    tracing::error!(target_version = %update.version, error = %error, "failed to write worker update request");
                }
            }
        }
    }
}

/// Сериализует и атомарно сохраняет запрос обновления через temporary file и rename.
fn write_update_request(path: &str, update: &WorkerUpdate) -> Result<(), AnyError> {
    use std::io::Write;

    let path = std::path::Path::new(path);
    let parent = path
        .parent()
        .ok_or_else(|| std::io::Error::other("update request path has no parent"))?;
    std::fs::create_dir_all(parent)?;
    let temporary = path.with_extension(format!("tmp-{}", std::process::id()));
    let payload = serde_json::to_vec(update)?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    file.write_all(&payload)?;
    file.sync_all()?;
    std::fs::rename(&temporary, path)?;
    std::fs::File::open(parent)?.sync_all()?;
    Ok(())
}

/// Проверяет схему, артефакт, версию, язык и очередь команды обновления.
fn should_apply_update(update: &WorkerUpdate, config: &WorkerConfig) -> bool {
    update.schema_version == SCHEMA_VERSION
        && !update.version.trim().is_empty()
        && update.version != config.version
        && (update.artifact_url.starts_with("https://")
            || update.artifact_url.starts_with("http://"))
        && update.sha256.len() == 64
        && update.sha256.chars().all(|c| c.is_ascii_hexdigit())
        && update
            .language
            .is_none_or(|language| language == WorkerLanguage::Rust)
        && update.queue.as_ref().is_none_or(|target| {
            config
                .resolved_queues()
                .iter()
                .any(|queue| &queue.queue == target)
        })
}

/// Ожидает внешний токен остановки или остаётся pending при его отсутствии.
async fn wait_for_external_shutdown(shutdown: Option<CancellationToken>) {
    if let Some(shutdown) = shutdown {
        shutdown.cancelled().await;
    } else {
        std::future::pending::<()>().await;
    }
}

/// Ожидает SIGTERM или SIGINT на Unix-платформах.
#[cfg(unix)]
async fn wait_for_shutdown_signal() -> Result<(), AnyError> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
    Ok(())
}

/// Ожидает Ctrl+C на платформах без Unix-сигналов.
#[cfg(not(unix))]
async fn wait_for_shutdown_signal() -> Result<(), AnyError> {
    tokio::signal::ctrl_c().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    /// Проверяет фильтры queue/language и пропуск текущей версии.
    fn update_filters_and_current_version_are_applied() {
        let config = WorkerConfig {
            version: "1.0.0".into(),
            queues: vec![QueueConfig::new("default", 1)],
            ..Default::default()
        };
        let update = WorkerUpdate {
            schema_version: SCHEMA_VERSION,
            version: "2.0.0".into(),
            artifact_url: "https://example.test/worker".into(),
            sha256: "a".repeat(64),
            queue: Some("default".into()),
            language: Some(WorkerLanguage::Rust),
        };
        assert!(should_apply_update(&update, &config));

        let mut current = update.clone();
        current.version = config.version.clone();
        assert!(!should_apply_update(&current, &config));

        let mut other_language = update.clone();
        other_language.language = Some(WorkerLanguage::Go);
        assert!(!should_apply_update(&other_language, &config));

        let mut other_queue = update;
        other_queue.queue = Some("other".into());
        assert!(!should_apply_update(&other_queue, &config));
    }

    #[test]
    /// Проверяет содержимое update request и удаление temporary file.
    fn update_request_is_written_atomically() {
        let directory =
            std::env::temp_dir().join(format!("worker-update-request-{}", uuid::Uuid::now_v7()));
        let path = directory.join("update.json");
        let update = WorkerUpdate {
            schema_version: SCHEMA_VERSION,
            version: "2.0.0".into(),
            artifact_url: "https://example.test/worker".into(),
            sha256: "a".repeat(64),
            queue: None,
            language: None,
        };
        write_update_request(path.to_str().unwrap(), &update).unwrap();
        let stored: WorkerUpdate = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(stored, update);
        assert!(
            !directory
                .join(format!("update.tmp-{}", std::process::id()))
                .exists()
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
}
