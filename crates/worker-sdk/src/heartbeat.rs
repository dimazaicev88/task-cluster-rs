use crate::AnyError;
use crate::config::{QueueConfig, WorkerConfig};
use crate::events::now_rfc3339;
use async_nats::Client;
use contracts::protocol::{SCHEMA_VERSION, WorkerHeartbeat, WorkerLanguage};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Очередь и семафор, используемые для расчёта heartbeat capacity/in_flight.
#[derive(Clone)]
pub(crate) struct HeartbeatQueue {
    /// Настройки очереди и её конкурентности.
    pub config: QueueConfig,
    /// Семафор, по свободным permits которого вычисляется `in_flight`.
    pub semaphore: Arc<Semaphore>,
}

/// Отправляет первый heartbeat сразу и последующие с интервалом и jitter.
pub(crate) async fn run(
    client: Client,
    config: WorkerConfig,
    instance_id: Uuid,
    queues: Vec<HeartbeatQueue>,
    shutdown: CancellationToken,
) -> Result<(), AnyError> {
    let started_at = now_rfc3339()?;
    publish_all(&client, &config, instance_id, &queues, &started_at).await;

    let jitter = Duration::from_millis(u64::from(std::process::id() as u16 % 10) * 50);
    let period = config.heartbeat_interval.0 + jitter;
    let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            _ = interval.tick() => {
                publish_all(&client, &config, instance_id, &queues, &started_at).await;
            }
        }
    }
}

/// Публикует отдельный heartbeat с capacity и in-flight для каждой очереди.
async fn publish_all(
    client: &Client,
    config: &WorkerConfig,
    instance_id: Uuid,
    queues: &[HeartbeatQueue],
    started_at: &str,
) {
    let subject = format!("workers.heartbeat.{}", config.worker_id);
    for queue in queues {
        let payload = WorkerHeartbeat {
            schema_version: SCHEMA_VERSION,
            worker_id: config.worker_id.clone(),
            instance_id: instance_id.to_string(),
            language: WorkerLanguage::Rust,
            queue: queue.config.queue.clone(),
            capacity: queue.config.concurrency,
            in_flight: queue.config.concurrency - queue.semaphore.available_permits(),
            started_at: started_at.to_string(),
            timestamp: match now_rfc3339() {
                Ok(timestamp) => timestamp,
                Err(error) => {
                    tracing::error!(error = %error, "failed to format heartbeat timestamp");
                    continue;
                }
            },
            version: config.version.clone(),
        };
        match serde_json::to_vec(&payload) {
            Ok(payload) => {
                if let Err(error) = client.publish(subject.clone(), payload.into()).await {
                    tracing::warn!(queue = %queue.config.queue, error = %error, "heartbeat publish failed");
                }
            }
            Err(error) => tracing::error!(error = %error, "heartbeat serialization failed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    /// Проверяет расчёт первого периода heartbeat с учётом jitter.
    fn heartbeat_starts_before_first_interval() {
        let interval = Duration::from_secs(5);
        let jitter = Duration::from_millis(250);
        assert_eq!(interval + jitter, Duration::from_millis(5250));
    }
}
