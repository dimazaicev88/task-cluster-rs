use crate::AnyError;
use crate::config::WorkerConfig;
use async_nats::Client;
use contracts::protocol::{SCHEMA_VERSION, WorkerHeartbeat, WorkerLanguage};
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::sync::Semaphore;
use uuid::Uuid;

/// Heartbeat по контракту plan.md (раздел 5.3) через Core NATS.
pub async fn run(
    client: Client,
    config: WorkerConfig,
    instance_id: Uuid,
    semaphore: Arc<Semaphore>,
) -> Result<(), AnyError> {
    let started_at = now_rfc3339()?;
    let subject = format!("workers.heartbeat.{}", config.worker_id);

    // Jitter по pid, чтобы воркеры не отправляли heartbeat одновременными всплесками.
    let jitter = Duration::from_millis(u64::from(std::process::id() as u16 % 10) * 100);
    tokio::time::sleep(jitter).await;

    let mut interval = tokio::time::interval(config.heartbeat_interval.0);

    // Первый tick срабатывает немедленно: heartbeat сразу после запуска.
    loop {
        interval.tick().await;

        let payload = WorkerHeartbeat {
            schema_version: SCHEMA_VERSION,
            worker_id: config.worker_id.clone(),
            instance_id: instance_id.to_string(),
            language: WorkerLanguage::Rust,
            queue: config.queue.clone(),
            capacity: config.concurrency,
            in_flight: config.concurrency - semaphore.available_permits(),
            started_at: started_at.clone(),
            timestamp: now_rfc3339()?,
            version: env!("CARGO_PKG_VERSION").into(),
        };

        client
            .publish(subject.clone(), serde_json::to_vec(&payload)?.into())
            .await?;
    }
}

/// Текущее время в UTC в формате RFC 3339.
fn now_rfc3339() -> Result<String, AnyError> {
    Ok(OffsetDateTime::now_utc().format(&Rfc3339)?)
}
