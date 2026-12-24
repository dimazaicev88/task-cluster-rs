use crate::domain::{AppError, AppResult};
use crate::metrics::Metric;
use crate::state::AppState;
use async_nats::jetstream::Context;
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::stream::RawMessageErrorKind;
use contracts::protocol::{SCHEMA_VERSION, TaskEnvelope, TaskEvent, TaskEventType};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::json;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use uuid::Uuid;

pub const MAX_DELIVERIES_SUBJECT: &str = "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>";

/// Advisory JetStream об исчерпании `max_deliver`.
#[derive(Debug, Deserialize)]
struct MaxDeliveriesAdvisory {
    /// Имя stream, содержащего исходное сообщение.
    stream: String,
    /// Имя consumer, исчерпавшего число доставок.
    consumer: String,
    /// Последовательный номер сообщения в stream.
    stream_seq: u64,
    /// Число выполненных доставок.
    deliveries: u32,
}

/// Подписывается на JetStream advisories и обрабатывает исчерпание `max_deliver`.
pub async fn run(state: AppState) -> AppResult<()> {
    let mut advisories = state.nats.subscribe(MAX_DELIVERIES_SUBJECT).await?;
    tracing::info!(
        subject = MAX_DELIVERIES_SUBJECT,
        "DLQ advisory subscription started"
    );

    while let Some(message) = advisories.next().await {
        match serde_json::from_slice::<MaxDeliveriesAdvisory>(&message.payload) {
            Ok(advisory) => {
                if let Err(error) = handle_max_deliveries(&state, advisory).await {
                    tracing::error!(error = %error, "failed to archive exhausted task");
                }
            }
            Err(error) => {
                tracing::warn!(error = %error, payload = %String::from_utf8_lossy(&message.payload), "invalid max deliveries advisory");
            }
        }
    }
    Ok(())
}

/// Сохраняет сообщение в DLQ, публикует `task.failed` и только затем удаляет оригинал.
async fn handle_max_deliveries(state: &AppState, advisory: MaxDeliveriesAdvisory) -> AppResult<()> {
    let stream = state.jetstream.get_stream(&advisory.stream).await?;
    let raw = match stream.get_raw_message(advisory.stream_seq).await {
        Ok(raw) => raw,
        Err(error) if error.kind() == RawMessageErrorKind::NoMessageFound => return Ok(()),
        Err(error) => return Err(AppError::Internal(error.to_string())),
    };
    let task = serde_json::from_slice::<TaskEnvelope>(&raw.payload).ok();
    let offset = raw
        .headers
        .get("Task-Attempt-Offset")
        .and_then(|value| value.as_str().parse::<u32>().ok())
        .unwrap_or(0);
    let attempt = offset.saturating_add(advisory.deliveries).max(1);
    let queue = task
        .as_ref()
        .map(|task| task.queue.as_str())
        .unwrap_or("invalid");
    let message_id = task.as_ref().map_or_else(
        || format!("dlq:invalid:{}:{}", advisory.stream, advisory.stream_seq),
        |task| format!("dlq:{}:{attempt}", task.id),
    );
    publish_dlq(&state.jetstream, queue, message_id, raw.payload.to_vec()).await?;

    if let Some(task) = task {
        publish_failed_event(state, &advisory, &task, attempt).await?;
    }
    terminate_original(state, &advisory).await?;
    state.metrics.increment(Metric::DlqEvents);
    tracing::info!(
        stream = %advisory.stream,
        consumer = %advisory.consumer,
        stream_sequence = advisory.stream_seq,
        "exhausted task archived in DLQ"
    );
    Ok(())
}

/// Публикует исходный envelope и причину исчерпания доставок в `JOBS_DLQ`.
async fn publish_dlq(
    jetstream: &Context,
    queue: &str,
    message_id: String,
    payload: Vec<u8>,
) -> AppResult<()> {
    jetstream
        .send_publish(
            format!("jobs.dlq.{queue}"),
            PublishMessage::build()
                .message_id(message_id)
                .payload(payload.into()),
        )
        .await?
        .await?;
    Ok(())
}

/// Создаёт терминальное событие `task.failed` после успешного сохранения в DLQ.
async fn publish_failed_event(
    state: &AppState,
    advisory: &MaxDeliveriesAdvisory,
    task: &TaskEnvelope,
    attempt: u32,
) -> AppResult<()> {
    let event_id = Uuid::new_v5(
        &Uuid::NAMESPACE_OID,
        format!("max-deliver:{}:{}", advisory.stream, advisory.stream_seq).as_bytes(),
    );
    let event = TaskEvent {
        schema_version: SCHEMA_VERSION,
        event_id: event_id.to_string(),
        task_id: task.id.clone(),
        event_type: TaskEventType::Failed,
        worker_id: "dlq-manager".into(),
        instance_id: state.instance_id.to_string(),
        attempt,
        occurred_at: OffsetDateTime::now_utc()
            .format(&Rfc3339)
            .map_err(|error| AppError::Internal(error.to_string()))?,
        payload: json!({
            "error": "maximum delivery attempts exhausted",
            "error_type": "max_deliver",
            "deliveries": advisory.deliveries,
        }),
    };
    state
        .jetstream
        .send_publish(
            format!("tasks.events.{}", task.id),
            PublishMessage::build()
                .message_id(event_id.to_string())
                .payload(serde_json::to_vec(&event)?.into()),
        )
        .await?
        .await?;
    Ok(())
}

/// Удаляет исходное сообщение из `JOBS` после подтверждённой обработки advisory.
async fn terminate_original(state: &AppState, advisory: &MaxDeliveriesAdvisory) -> AppResult<()> {
    state
        .jetstream
        .get_stream(&advisory.stream)
        .await?
        .delete_message(advisory.stream_seq)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    /// Проверяет разбор advisory со stream, consumer, sequence и числом доставок.
    fn parses_max_deliveries_advisory() {
        let advisory: MaxDeliveriesAdvisory = serde_json::from_value(json!({
            "stream": "JOBS",
            "consumer": "WORKERS_DEFAULT",
            "stream_seq": 42,
            "deliveries": 5
        }))
        .unwrap();
        assert_eq!(advisory.stream_seq, 42);
        assert_eq!(advisory.deliveries, 5);
    }
}
