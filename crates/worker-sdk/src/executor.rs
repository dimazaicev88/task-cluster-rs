use crate::AnyError;
use async_nats::jetstream::{AckKind, message::Message as JsMessage};
use serde::Deserialize;
use std::time::Duration;

/// Конверт задачи (plan.md, раздел 5.1).
/// Неизвестные поля игнорируются для обратной совместимости.
#[derive(Debug, Deserialize)]
pub struct Task {

    #[serde(default)]
    pub schema_version: u32,

    pub id: String,

    #[serde(default)]
    pub queue: String,

    pub kind: String,

    #[serde(default)]
    pub created_at: String,

    #[serde(default)]
    pub trace_id: String,

    #[serde(default)]
    pub payload: serde_json::Value,
}

pub async fn process_message(message: JsMessage, ack_wait: Duration) -> Result<(), AnyError> {
    let task: Task = match serde_json::from_slice(&message.payload) {
        Ok(task) => task,
        Err(error) => {
            tracing::error!(error = %error, "invalid task");

            // Перед production-версией здесь стоит сохранить сообщение в DLQ.
            message.ack_with(AckKind::Term).await?;
            return Ok(());
        }
    };

    let mut work = Box::pin(execute(&task));
    let mut progress = tokio::time::interval(ack_wait / 3);

    // Убираем немедленный первый tick.
    progress.tick().await;

    let result = loop {
        tokio::select! {
            result = &mut work => break result,

            _ = progress.tick() => {
                // Продлеваем AckWait именно для этой задачи.
                message.ack_with(AckKind::Progress).await?;
            }
        }
    };

    match result {
        Ok(()) => {
            // Ack только после сохранения результата/фиксации side effect.
            message.ack().await?;
        }
        Err(error) => {
            tracing::error!(task_id = %task.id, error = %error, "task failed");

            // Временная ошибка: повтор через 5 секунд.
            // Для постоянных ошибок нужен отдельный путь: DLQ + Term.
            message
                .ack_with(AckKind::Nak(Some(Duration::from_secs(5))))
                .await?;
        }
    }

    Ok(())
}

/// Пример обработчика. Реестр обработчиков и `spawn_blocking` — roadmap, Этап 5.
async fn execute(task: &Task) -> Result<(), AnyError> {
    match task.kind.as_str() {
        "example.blocking" => {
            let duration_ms = task
                .payload
                .get("duration_ms")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            tokio::time::sleep(Duration::from_millis(duration_ms)).await;
            Ok(())
        }
        other => Err(format!("unknown task kind: {other}").into()),
    }
}
