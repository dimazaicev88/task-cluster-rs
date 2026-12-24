use crate::config::ServerConfig;
use async_nats::jetstream::consumer::{AckPolicy, PullConsumer, pull};
use async_nats::jetstream::stream::{
    Config as StreamConfig, DiscardPolicy, RetentionPolicy, StorageType,
};
use async_nats::jetstream::{self, Context};
use std::error::Error;
use std::time::Duration;

const ACK_WAIT: Duration = Duration::from_secs(30);
const EVENTS_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const DLQ_MAX_AGE: Duration = Duration::from_secs(30 * 24 * 60 * 60);
type AnyError = Box<dyn Error + Send + Sync>;

/// Подключается к NATS и создаёт (идемпотентно) все необходимые
/// ресурсы JetStream: стримы `JOBS`, `TASK_EVENTS`, `JOBS_DLQ` и
/// консьюмер проектора событий. Консьюмеры очередей создают сами
/// воркеры при подключении, исходя из своего `config.toml`.
pub async fn connect_and_provision(config: &ServerConfig) -> Result<Context, AnyError> {
    config.validate_for_provision()?;
    let client = common::nats::connect(&config.nats_url).await?;
    let js = jetstream::new(client);

    let jobs = js
        .get_or_create_stream(jobs_stream_config(
            config.nats_replicas,
            config.nats_jobs_max_bytes,
        ))
        .await?;

    for queue in crate::config::parse_queue_capacities(&config.nats_queues)? {
        let limit = queue.consumer_limit()?;
        let consumer_name = queue.consumer_name();
        let existing: Result<PullConsumer, _> = jobs.get_consumer(&consumer_name).await;
        if existing.is_ok_and(|consumer| consumer.cached_info().config.max_waiting != limit) {
            jobs.delete_consumer(&consumer_name).await?;
        }
        let _: PullConsumer = jobs
            .create_consumer(pull::Config {
                durable_name: Some(consumer_name.clone()),
                filter_subject: format!("jobs.submit.{}", queue.queue),
                ack_policy: AckPolicy::Explicit,
                ack_wait: Duration::from_secs(60),
                max_deliver: 5,
                max_ack_pending: limit,
                max_waiting: limit,
                ..Default::default()
            })
            .await?;
        tracing::info!(queue = %queue.queue, consumer = %consumer_name, capacity = queue.capacity, max_ack_pending = limit, max_waiting = limit, "queue consumer provisioned");
    }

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
    /// Проверяет WorkQueue, storage, retention, replicas и лимиты `JOBS`.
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
    /// Проверяет retention и max age для `TASK_EVENTS` и `JOBS_DLQ`.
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
    /// Проверяет durable name, filter и неограниченные retries event projector.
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
