use crate::AnyError;
use async_nats::jetstream::Context;
use async_nats::jetstream::message::PublishMessage;
use contracts::protocol::{SCHEMA_VERSION, TaskEvent, TaskEventType};
use serde_json::Value;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use uuid::Uuid;

/// Идентификаторы воркера, общие для всех событий экземпляра.
#[derive(Debug, Clone)]
pub(crate) struct EventMetadata {
    /// Стабильный идентификатор воркера.
    pub worker_id: String,

    /// Уникальный идентификатор запущенного экземпляра.
    pub instance_id: Uuid,
}

/// Публикует событие задачи в JetStream с `Nats-Msg-Id` равным `event_id`.
pub(crate) async fn publish_event(
    jetstream: &Context,
    metadata: &EventMetadata,
    task_id: &str,
    attempt: u32,
    event_type: TaskEventType,
    payload: Value,
) -> Result<Uuid, AnyError> {
    let event_id = Uuid::now_v7();
    let event = TaskEvent {
        schema_version: SCHEMA_VERSION,
        event_id: event_id.to_string(),
        task_id: task_id.to_string(),
        event_type,
        worker_id: metadata.worker_id.clone(),
        instance_id: metadata.instance_id.to_string(),
        attempt,
        occurred_at: now_rfc3339()?,
        payload,
    };

    let subject = format!("tasks.events.{task_id}");
    jetstream
        .send_publish(
            subject,
            PublishMessage::build()
                .message_id(event_id.to_string())
                .payload(serde_json::to_vec(&event)?.into()),
        )
        .await?
        .await?;

    Ok(event_id)
}

/// Сохраняет исходную задачу и сведения об ошибке в `JOBS_DLQ`.
pub(crate) async fn publish_dlq(
    jetstream: &Context,
    queue: &str,
    task_id: Option<&str>,
    attempt: u32,
    payload: Vec<u8>,
) -> Result<(), AnyError> {
    let message_id = match task_id {
        Some(task_id) => format!("dlq:{task_id}:{attempt}"),
        None => format!("dlq:invalid:{}", Uuid::now_v7()),
    };

    let subject = format!("jobs.dlq.{queue}");
    jetstream
        .send_publish(
            subject,
            PublishMessage::build()
                .message_id(message_id)
                .payload(payload.into()),
        )
        .await?
        .await?;

    Ok(())
}

/// Возвращает текущее UTC-время в RFC 3339.
pub(crate) fn now_rfc3339() -> Result<String, AnyError> {
    Ok(OffsetDateTime::now_utc().format(&Rfc3339)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    /// Проверяет, что временные метки событий разбираются как RFC 3339.
    fn timestamps_are_rfc3339() {
        let timestamp = now_rfc3339().unwrap();
        OffsetDateTime::parse(&timestamp, &Rfc3339).unwrap();
    }
}
