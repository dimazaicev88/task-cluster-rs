use crate::cancellation::CancellationRegistry;
use crate::events::{EventMetadata, publish_dlq, publish_event};
use crate::handler::{SharedHandler, TaskContext, TaskError};
use crate::{AnyError, Task};
use async_nats::jetstream::message::Message as JsMessage;
use async_nats::jetstream::{AckKind, Context};
use contracts::protocol::{SCHEMA_VERSION, TaskEventType};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinError;

const PROGRESS_INTERVAL: Duration = Duration::from_secs(20);
pub(crate) const MAX_DELIVER: u32 = 5;

/// Вычисляет backoff перед `Nak` с учётом номера попытки.
fn retry_delay(attempt: u32) -> Duration {
    common::backoff::exponential(
        attempt.saturating_sub(1) as usize,
        Duration::from_secs(1),
        Duration::from_secs(30),
    )
}

/// Общие зависимости, необходимые для обработки одного JetStream-сообщения.
#[derive(Clone)]
pub(crate) struct ExecutionEnvironment {
    /// Контекст публикации событий и DLQ.
    pub jetstream: Context,
    /// Обработчики всех зарегистрированных `kind`.
    pub handlers: Arc<HashMap<String, SharedHandler>>,
    /// Реестр активных cooperative cancellation.
    pub cancellations: CancellationRegistry,
    /// Идентификаторы воркера для публикуемых событий.
    pub metadata: EventMetadata,
}

#[derive(Debug)]
enum ExecutionOutcome {
    Succeeded(Value),
    Retry {
        error: String,
        error_type: &'static str,
    },
    Permanent(String),
}

impl ExecutionOutcome {
    /// Преобразует результат или panic блокирующего обработчика во внутренний исход.
    fn from_result(result: Result<Result<Value, TaskError>, JoinError>) -> Self {
        match result {
            Ok(Ok(result)) => Self::Succeeded(result),
            Ok(Err(TaskError::Cancelled)) => Self::Retry {
                error: "task cancelled".into(),
                error_type: "cancelled",
            },
            Ok(Err(TaskError::Temporary(error))) => Self::Retry {
                error,
                error_type: "temporary",
            },
            Ok(Err(TaskError::Permanent(error))) => Self::Permanent(error),
            Err(error) => Self::Retry {
                error: format!("handler panicked or could not join: {error}"),
                error_type: "panic",
            },
        }
    }

    /// Возвращает стабильный тип исхода для метрик и журналов.
    fn error_type(&self) -> &'static str {
        match self {
            Self::Succeeded(_) => "success",
            Self::Retry { error_type, .. } => error_type,
            Self::Permanent(_) => "permanent",
        }
    }
}

/// Валидирует и выполняет сообщение, отправляя `Progress` и финальный Ack/Nak/Term.
pub(crate) async fn process_message(
    message: JsMessage,
    environment: ExecutionEnvironment,
) -> Result<(), AnyError> {
    let raw_payload = message.payload.to_vec();
    let attempt = message_attempt(&message);
    let task: Task = match serde_json::from_slice::<Task>(&raw_payload) {
        Ok(task) if task.schema_version == SCHEMA_VERSION => task,
        Ok(_) => {
            return terminate_invalid(message, "unsupported task schema", raw_payload).await;
        }
        Err(error) => {
            return terminate_invalid(message, error.to_string(), raw_payload).await;
        }
    };

    let handler = environment.handlers.get(&task.kind).cloned();
    let Some(handler) = handler else {
        let error = format!("no handler registered for kind {}", task.kind);
        return finish_failed(
            message,
            environment,
            task,
            attempt,
            raw_payload,
            error,
            "permanent",
        )
        .await;
    };

    let (execution_id, cancellation_token) = environment.cancellations.register(&task.id, attempt);
    if let Err(error) = publish_event(
        &environment.jetstream,
        &environment.metadata,
        &task.id,
        attempt,
        TaskEventType::Started,
        json!({"execution_id": execution_id.to_string()}),
    )
    .await
    {
        environment.cancellations.remove(&task.id, execution_id);
        message
            .ack_with(AckKind::Nak(Some(retry_delay(attempt))))
            .await?;
        return Err(error);
    }

    let context = TaskContext {
        cancellation_token,
        task_id: task.id.clone(),
        attempt,
        trace_id: task.trace_id.clone(),
    };
    let handler_task = task.clone();
    let started = Instant::now();
    let mut work = tokio::task::spawn_blocking(move || handler.execute(context, handler_task));
    let mut progress = tokio::time::interval(PROGRESS_INTERVAL);
    progress.tick().await;

    let result = loop {
        tokio::select! {
            result = &mut work => break result,
            _ = progress.tick() => {
                if let Err(error) = message.ack_with(AckKind::Progress).await {
                    tracing::warn!(task_id = %task.id, attempt, error = %error, "failed to extend task ack deadline");
                }
            }
        }
    };
    environment.cancellations.remove(&task.id, execution_id);
    let outcome = ExecutionOutcome::from_result(result);
    let duration_ms = started.elapsed().as_millis() as u64;

    tracing::info!(
        task_id = %task.id,
        queue = %task.queue,
        kind = %task.kind,
        worker_id = %environment.metadata.worker_id,
        instance_id = %environment.metadata.instance_id,
        attempt,
        trace_id = %task.trace_id,
        duration_ms,
        error_type = outcome.error_type(),
        "task handler finished"
    );

    match outcome {
        ExecutionOutcome::Succeeded(result) => {
            publish_event(
                &environment.jetstream,
                &environment.metadata,
                &task.id,
                attempt,
                TaskEventType::Succeeded,
                json!({"result": result, "duration_ms": duration_ms}),
            )
            .await?;
            message.ack().await?;
        }
        ExecutionOutcome::Retry { error, error_type } => {
            if attempt >= MAX_DELIVER {
                return finish_failed(
                    message,
                    environment,
                    task,
                    attempt,
                    raw_payload,
                    error,
                    "max_deliver",
                )
                .await;
            }
            let delay = retry_delay(attempt);
            if let Err(publish_error) = publish_event(
                &environment.jetstream,
                &environment.metadata,
                &task.id,
                attempt,
                TaskEventType::Retrying,
                json!({
                    "error": error,
                    "error_type": error_type,
                    "retry_delay_ms": delay.as_millis() as u64,
                }),
            )
            .await
            {
                message.ack_with(AckKind::Nak(Some(delay))).await?;
                return Err(publish_error);
            }
            message.ack_with(AckKind::Nak(Some(delay))).await?;
        }
        ExecutionOutcome::Permanent(error) => {
            return finish_failed(
                message,
                environment,
                task,
                attempt,
                raw_payload,
                error,
                "permanent",
            )
            .await;
        }
    }
    Ok(())
}

/// Публикует retry/failed исход и выполняет соответствующий JetStream-ответ.
async fn finish_failed(
    message: JsMessage,
    environment: ExecutionEnvironment,
    task: Task,
    attempt: u32,
    raw_payload: Vec<u8>,
    error: String,
    error_type: &str,
) -> Result<(), AnyError> {
    if let Err(publish_error) = publish_dlq(
        &environment.jetstream,
        &task.queue,
        Some(&task.id),
        attempt,
        raw_payload,
    )
    .await
    {
        message
            .ack_with(AckKind::Nak(Some(retry_delay(attempt))))
            .await?;
        return Err(publish_error);
    }
    if let Err(publish_error) = publish_event(
        &environment.jetstream,
        &environment.metadata,
        &task.id,
        attempt,
        TaskEventType::Failed,
        json!({"error": error, "error_type": error_type}),
    )
    .await
    {
        message
            .ack_with(AckKind::Nak(Some(retry_delay(attempt))))
            .await?;
        return Err(publish_error);
    }
    message.ack_with(AckKind::Term).await?;
    Ok(())
}

/// Сохраняет невалидную задачу в DLQ и завершает её через `Term`.
async fn terminate_invalid(
    message: JsMessage,
    error: impl std::fmt::Display,
    payload: Vec<u8>,
) -> Result<(), AnyError> {
    tracing::warn!(error = %error, "invalid task message");
    publish_dlq(&message.context, "invalid", None, 1, payload).await?;
    message.ack_with(AckKind::Term).await?;
    Ok(())
}

/// Получает номер попытки из delivery metadata JetStream.
fn message_attempt(message: &JsMessage) -> u32 {
    let offset = message
        .headers
        .as_ref()
        .and_then(|headers| headers.get("Task-Attempt-Offset"))
        .and_then(|value| value.as_str().parse::<u32>().ok())
        .unwrap_or(0);
    let delivery = message
        .info()
        .ok()
        .and_then(|info| u32::try_from(info.delivered).ok())
        .map(|attempt| attempt.max(1))
        .unwrap_or(1);
    offset.saturating_add(delivery)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Оборачивает ошибку обработчика в результат, ожидаемый `from_result`.
    fn task_error(error: TaskError) -> Result<Result<Value, TaskError>, JoinError> {
        Ok(Err(error))
    }

    #[test]
    /// Проверяет маппинг cancelled/temporary/permanent ошибок обработчика.
    fn maps_handler_errors_to_retry_or_dlq() {
        assert!(matches!(
            ExecutionOutcome::from_result(task_error(TaskError::Cancelled)),
            ExecutionOutcome::Retry {
                error_type: "cancelled",
                ..
            }
        ));
        assert!(matches!(
            ExecutionOutcome::from_result(task_error(TaskError::Temporary("later".into()))),
            ExecutionOutcome::Retry {
                error_type: "temporary",
                ..
            }
        ));
        assert!(matches!(
            ExecutionOutcome::from_result(task_error(TaskError::Permanent("bad".into()))),
            ExecutionOutcome::Permanent(_)
        ));
    }

    #[tokio::test]
    /// Проверяет преобразование panic в retry с типом `panic`.
    async fn maps_panic_to_temporary_error() {
        let result =
            tokio::task::spawn_blocking(|| -> Result<Value, TaskError> { panic!("test panic") })
                .await;
        assert!(matches!(
            ExecutionOutcome::from_result(result),
            ExecutionOutcome::Retry {
                error_type: "panic",
                ..
            }
        ));
    }
}
