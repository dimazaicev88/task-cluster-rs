use crate::db::events::{self, ProjectOutcome};
use crate::domain::{AppError, AppResult};
use crate::metrics::Metric;
use crate::nats::provision::event_projector_consumer_config;
use crate::state::AppState;
use async_nats::jetstream::AckKind;
use async_nats::jetstream::consumer::PullConsumer;
use contracts::protocol::{SCHEMA_VERSION, TaskEvent, TaskEventType};
use futures_util::StreamExt;
use std::time::Duration;

/// Основной цикл проектора событий: читает `TaskEvent` из стрима
/// `TASK_EVENTS` и проецирует их на состояние задач в PostgreSQL.
///
/// Невалидные и неприменимые события терминируются (`Term`), временные
/// ошибки БД — отрицательным подтверждением (`Nak`) для повторной
/// доставки. Каждое применённое событие дублируется в Centrifugo
/// для realtime-подписчиков.
pub async fn run(state: AppState) -> AppResult<()> {
    let stream = state.jetstream.get_stream("TASK_EVENTS").await?;
    let consumer: PullConsumer = stream
        .get_or_create_consumer("SERVER_EVENT_PROJECTOR", event_projector_consumer_config())
        .await?;
    let mut messages = consumer
        .stream()
        .max_messages_per_batch(1)
        .messages()
        .await?;

    let mut failure_attempt = 0usize;
    while let Some(message) = messages.next().await {
        let message = message.map_err(|error| AppError::Internal(error.to_string()))?;
        let event = match serde_json::from_slice::<TaskEvent>(&message.payload) {
            Ok(event) if event.schema_version == SCHEMA_VERSION && event.attempt > 0 => event,
            Ok(_) => {
                message.ack_with(AckKind::Term).await?;
                continue;
            }
            Err(error) => {
                tracing::warn!(error = %error, "invalid task event");
                message.ack_with(AckKind::Term).await?;
                continue;
            }
        };

        match events::project_event(&state.pool, &event).await {
            Ok(outcome) => {
                failure_attempt = 0;
                if outcome != ProjectOutcome::Duplicate {
                    record_metrics(&state, &event);
                }
                let payload = serde_json::to_string(&event)?;
                if let Err(error) = state.centrifugo.publish(&event.task_id, &payload).await {
                    tracing::error!(error = %error, event_id = %event.event_id, "Centrifugo publish failed");
                }
                message.ack().await?;
            }
            Err(AppError::Invalid(error)) => {
                tracing::warn!(error = %error, event_id = %event.event_id, "invalid task event");
                message.ack_with(AckKind::Term).await?;
            }
            Err(error) => {
                tracing::error!(error = %error, event_id = %event.event_id, "event projection failed");
                let delay = common::backoff::exponential(
                    failure_attempt,
                    Duration::from_millis(100),
                    Duration::from_secs(5),
                );
                failure_attempt = failure_attempt.saturating_add(1);
                message.ack_with(AckKind::Nak(Some(delay))).await?;
            }
        }
    }
    Ok(())
}

/// Возвращает лаг проектора: число событий, ожидающих обработки
/// и подтверждения в консьюмере JetStream.
pub async fn lag(state: &AppState) -> AppResult<i64> {
    let stream = state.jetstream.get_stream("TASK_EVENTS").await?;
    let mut consumer: PullConsumer = stream.get_consumer("SERVER_EVENT_PROJECTOR").await?;
    let info = consumer.info().await?;
    Ok(info.num_pending as i64 + info.num_ack_pending as i64)
}

/// Обновляет метрики по типу события: успехи/ошибки/ретраи задач,
/// длительность выполнения и повторные попытки.
fn record_metrics(state: &AppState, event: &TaskEvent) {
    match event.event_type {
        TaskEventType::Succeeded => {
            state.metrics.increment(Metric::TasksSucceeded);
            if let Some(duration_ms) = event
                .payload
                .get("duration_ms")
                .and_then(serde_json::Value::as_u64)
            {
                state.metrics.add_duration(duration_ms / 1000);
            }
        }
        TaskEventType::Failed => state.metrics.increment(Metric::TasksFailed),
        TaskEventType::Retrying => state.metrics.increment(Metric::TasksRetried),
        TaskEventType::CancelSignalReceived => {
            state.metrics.increment(Metric::CancelSignalsReceived)
        }
        TaskEventType::Requeued => state.metrics.increment(Metric::DlqEvents),
        _ => {}
    }
    if event.attempt > 1 {
        state.metrics.increment(Metric::JetstreamRedeliveries);
    }
}
