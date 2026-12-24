use crate::domain::{AppError, AppResult};
use crate::state::AppState;
use async_nats::jetstream::message::StreamMessage;
use async_nats::jetstream::stream::RawMessageErrorKind;
use contracts::protocol::TaskEnvelope;
use uuid::Uuid;

/// Находит исходный envelope задачи в `JOBS_DLQ` по очереди и `task_id`.
pub async fn find_task_message(state: &AppState, queue: &str, task_id: Uuid) -> AppResult<Vec<u8>> {
    let stream = state.jetstream.get_stream("JOBS_DLQ").await?;
    let subject = format!("jobs.dlq.{queue}");
    let mut sequence = 1u64;
    loop {
        match stream
            .get_first_raw_message_by_subject(&subject, sequence)
            .await
        {
            Ok(message) => {
                if message_matches(&message, task_id) {
                    return Ok(message.payload.to_vec());
                }
                sequence = message.sequence.saturating_add(1);
            }
            Err(error) if error.kind() == RawMessageErrorKind::NoMessageFound => {
                return Err(AppError::NotFound("task was not found in DLQ".into()));
            }
            Err(error) => return Err(AppError::Internal(error.to_string())),
        }
    }
}

/// Проверяет, что DLQ-сообщение содержит валидный envelope указанной задачи.
fn message_matches(message: &StreamMessage, task_id: Uuid) -> bool {
    serde_json::from_slice::<TaskEnvelope>(&message.payload)
        .ok()
        .and_then(|task| Uuid::parse_str(&task.id).ok())
        == Some(task_id)
}
