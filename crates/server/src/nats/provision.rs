use crate::config::{QueueConfig, ServerConfig};
use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, pull};
use async_nats::jetstream::stream::{
    Config as StreamConfig, DiscardPolicy, RetentionPolicy, StorageType,
};
use async_nats::jetstream::{self, Context};
use std::error::Error;
use std::time::Duration;

const ACK_WAIT: Duration = Duration::from_secs(60);
const MAX_DELIVER: i64 = 5;
const EVENTS_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const DLQ_MAX_AGE: Duration = Duration::from_secs(30 * 24 * 60 * 60);
type AnyError = Box<dyn Error + Send + Sync>;

/// Подключается к NATS и создаёт (идемпотентно) все необходимые
/// ресурсы JetStream: стримы `JOBS`, `TASK_EVENTS`, `JOBS_DLQ`,
/// консьюмеры воркеров для каждой очереди из конфига и консьюмер
/// проектора событий.
pub async fn connect_and_provision(config: &ServerConfig) -> Result<Context, AnyError> {
    let queues = config.validate_for_provision()?;
    let client = async_nats::connect(&config.nats_url).await?;
    let js = jetstream::new(client);

    let jobs = js
        .get_or_create_stream(jobs_stream_config(
            config.nats_replicas,
            config.nats_jobs_max_bytes,
        ))
        .await?;

    js.get_or_create_stream(limits_stream_config(
        "TASK_EVENTS",
        "tasks.events.>",
        config.nats_replicas,
        EVENTS_MAX_AGE,
    ))
    .await?;

    js.get_or_create_stream(limits_stream_config(
        "JOBS_DLQ",
        "jobs.dlq.>",
        config.nats_replicas,
        DLQ_MAX_AGE,
    ))
    .await?;

    for queue in &queues {
        let consumer_name = worker_consumer_name(&queue.name);
        let consumer_config = worker_consumer_config(queue)?;
        let _: PullConsumer = jobs
            .get_or_create_consumer(&consumer_name, consumer_config)
            .await?;
    }

    let events = js.get_stream("TASK_EVENTS").await?;
    let _: PullConsumer = events
        .get_or_create_consumer("SERVER_EVENT_PROJECTOR", event_projector_consumer_config())
        .await?;

    Ok(js)
}

/// Конфигурация стрима `JOBS` — очередь задач с политикой WorkQueue
/// (сообщение удаляется после подтверждения обработки) и окном
/// дедупликации 120 с по `Nats-Msg-Id`.
fn jobs_stream_config(replicas: usize, max_bytes: i64) -> StreamConfig {
    StreamConfig {
        name: "JOBS".into(),
        subjects: vec!["jobs.submit.>".into()],
        retention: RetentionPolicy::WorkQueue,
        storage: StorageType::File,
        num_replicas: replicas,
        discard: DiscardPolicy::New,
        duplicate_window: Duration::from_secs(120),
        max_bytes,
        ..Default::default()
    }
}

/// Конфигурация стрима с лимитным хранением (по возрасту сообщений) —
/// используется для `TASK_EVENTS` и `JOBS_DLQ`.
fn limits_stream_config(
    name: &str,
    subject: &str,
    replicas: usize,
    max_age: Duration,
) -> StreamConfig {
    StreamConfig {
        name: name.into(),
        subjects: vec![subject.into()],
        retention: RetentionPolicy::Limits,
        storage: StorageType::File,
        num_replicas: replicas,
        max_age,
        ..Default::default()
    }
}

/// Имя durable-консьюмера воркеров для очереди (например, `WORKERS_DEFAULT`).
fn worker_consumer_name(queue: &str) -> String {
    format!("WORKERS_{}", queue.to_uppercase())
}

/// Конфигурация pull-консьюмера воркеров: явное подтверждение,
/// до 5 попыток доставки, лимиты по ёмкости очереди.
fn worker_consumer_config(queue: &QueueConfig) -> Result<pull::Config, String> {
    let limit = queue.consumer_limit()?;
    Ok(pull::Config {
        durable_name: Some(worker_consumer_name(&queue.name)),
        filter_subject: format!("jobs.submit.{}", queue.name),
        ack_policy: AckPolicy::Explicit,
        ack_wait: ACK_WAIT,
        max_deliver: MAX_DELIVER,
        max_ack_pending: limit,
        max_waiting: limit,
        ..Default::default()
    })
}

/// Конфигурация durable-консьюмера проектора событий:
/// безлимитные повторные доставки (`max_deliver = -1`), чтобы
/// события не терялись при временных ошибках БД.
pub fn event_projector_consumer_config() -> pull::Config {
    pull::Config {
        durable_name: Some("SERVER_EVENT_PROJECTOR".into()),
        filter_subject: "tasks.events.>".into(),
        ack_policy: AckPolicy::Explicit,
        ack_wait: ACK_WAIT,
        max_deliver: -1,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configures_jobs_stream() {
        let config = jobs_stream_config(3, 1_073_741_824);
        assert_eq!(config.name, "JOBS");
        assert_eq!(config.subjects, ["jobs.submit.>"]);
        assert_eq!(config.retention, RetentionPolicy::WorkQueue);
        assert_eq!(config.storage, StorageType::File);
        assert_eq!(config.discard, DiscardPolicy::New);
        assert_eq!(config.num_replicas, 3);
        assert_eq!(config.duplicate_window, Duration::from_secs(120));
        assert_eq!(config.max_bytes, 1_073_741_824);
    }

    #[test]
    fn configures_retention_streams() {
        let events = limits_stream_config("TASK_EVENTS", "tasks.events.>", 3, EVENTS_MAX_AGE);
        assert_eq!(events.retention, RetentionPolicy::Limits);
        assert_eq!(events.storage, StorageType::File);
        assert_eq!(events.max_age, Duration::from_secs(604_800));

        let dlq = limits_stream_config("JOBS_DLQ", "jobs.dlq.>", 1, DLQ_MAX_AGE);
        assert_eq!(dlq.max_age, Duration::from_secs(2_592_000));
        assert_eq!(dlq.num_replicas, 1);
    }

    #[test]
    fn configures_worker_consumer_from_queue_capacity() {
        let config = worker_consumer_config(&QueueConfig {
            name: "default".into(),
            total_capacity: 2000,
        })
        .unwrap();

        assert_eq!(config.durable_name.as_deref(), Some("WORKERS_DEFAULT"));
        assert_eq!(config.filter_subject, "jobs.submit.default");
        assert_eq!(config.ack_policy, AckPolicy::Explicit);
        assert_eq!(config.ack_wait, Duration::from_secs(60));
        assert_eq!(config.max_deliver, 5);
        assert_eq!(config.max_ack_pending, 3000);
        assert_eq!(config.max_waiting, 3000);
    }

    #[test]
    fn configures_shared_event_projector() {
        let config = event_projector_consumer_config();
        assert_eq!(
            config.durable_name.as_deref(),
            Some("SERVER_EVENT_PROJECTOR")
        );
        assert_eq!(config.filter_subject, "tasks.events.>");
        assert_eq!(config.ack_policy, AckPolicy::Explicit);
        assert_eq!(config.max_deliver, -1);
    }
}
