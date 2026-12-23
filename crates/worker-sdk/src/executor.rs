use crate::AnyError;
use async_nats::jetstream::{AckKind, message::Message as JsMessage};
use contracts::protocol::TaskEnvelope;
use std::time::Duration;

/// Обрабатывает одно сообщение из очереди задач.
///
/// Пока задача выполняется, каждые `ack_wait / 3` продлевает её
/// ack-дедлайн (`AckKind::Progress`). По завершении подтверждает
/// сообщение, при ошибке — отправляет `Nak` с задержкой 5 секунд
/// для повторной доставки. Невалидные сообщения терминируются (`Term`).
pub async fn process_message(message: JsMessage, ack_wait: Duration) -> Result<(), AnyError> {
    let task: TaskEnvelope = match serde_json::from_slice(&message.payload) {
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
async fn execute(task: &TaskEnvelope) -> Result<(), AnyError> {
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
