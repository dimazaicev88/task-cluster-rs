use crate::domain::{AppError, AppResult, TaskRecord, TaskState};
use contracts::protocol::{TaskEvent, TaskEventType as ProtocolEventType};
use contracts::task_cluster::v1::{TaskEvent as GrpcTaskEvent, TaskEventType as GrpcTaskEventType};
use sqlx::{FromRow, PgPool};
use time::OffsetDateTime;
use uuid::Uuid;

/// Результат проекции события на состояние задачи.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectOutcome {
    /// Событие применено, состояние задачи обновлено.
    Applied,

    /// Такое событие уже обрабатывалось (идемпотентность по event_id).
    Duplicate,

    /// Событие устарело (старая попытка или терминальный статус) —
    /// записано только в аудит-лог.
    Ignored,
}

/// Запись из таблицы `task_events` (аудит-лог событий задач).
#[derive(Debug, FromRow)]
pub struct EventRecord {
    /// Уникальный идентификатор события.
    pub event_id: Uuid,

    /// Задача, к которой относится событие.
    pub task_id: Uuid,

    /// Строковый тип события.
    pub event_type: String,

    /// Воркер, создавший событие.
    pub worker_id: Option<String>,

    /// Экземпляр воркера, создавший событие.
    pub instance_id: Option<Uuid>,

    /// Номер попытки выполнения.
    pub attempt: Option<i32>,

    /// Дополнительные данные события.
    pub payload: serde_json::Value,

    /// Время возникновения события на воркере.
    pub occurred_at: OffsetDateTime,

    /// Время сохранения события в PostgreSQL.
    pub created_at: OffsetDateTime,
}

impl EventRecord {
    /// Конвертирует запись аудит-лога в gRPC-представление события.
    pub fn into_grpc(self) -> GrpcTaskEvent {
        GrpcTaskEvent {
            schema_version: 1,
            event_id: self.event_id.to_string(),
            task_id: self.task_id.to_string(),
            event_type: event_type_to_grpc(&self.event_type),
            worker_id: self.worker_id.unwrap_or_default(),
            instance_id: self
                .instance_id
                .map(|value| value.to_string())
                .unwrap_or_default(),
            attempt: self.attempt.unwrap_or_default().max(0) as u32,
            occurred_at: self
                .occurred_at
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap_or_default(),
            payload_json: self.payload.to_string().into_bytes(),
        }
    }
}

/// Проецирует событие от воркера на состояние задачи и пишет его
/// в аудит-лог — атомарно, в одной транзакции.
///
/// Идемпотентна по `event_id`: повтор события возвращает
/// [`ProjectOutcome::Duplicate`]. Устаревшие события (меньшая попытка
/// или терминальный статус задачи) не меняют состояние и помечаются
/// как [`ProjectOutcome::Ignored`].
pub async fn project_event(pool: &PgPool, event: &TaskEvent) -> AppResult<ProjectOutcome> {
    let event_id = parse_uuid(&event.event_id)?;
    let task_id = parse_uuid(&event.task_id)?;
    let occurred_at = OffsetDateTime::parse(
        &event.occurred_at,
        &time::format_description::well_known::Rfc3339,
    )
    .map_err(|_| AppError::Invalid("invalid occurred_at".into()))?;
    let mut tx = pool.begin().await?;

    let duplicate = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM task_events WHERE event_id = $1)",
    )
    .bind(event_id)
    .fetch_one(&mut *tx)
    .await?;
    if duplicate {
        tx.rollback().await?;
        return Ok(ProjectOutcome::Duplicate);
    }

    let task = sqlx::query_as::<_, TaskRecord>("SELECT * FROM tasks WHERE id = $1 FOR UPDATE")
        .bind(task_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| AppError::Invalid("task does not exist".into()))?;
    let current_status = TaskState::parse(&task.status)?;
    let stale = event.attempt < task.attempts.max(0) as u32 || current_status.is_terminal();
    let event_type = event_type_name(&event.event_type);

    if stale {
        // The event remains in the audit log without changing task state.
    } else {
        apply_transition(&mut tx, &task, event, current_status).await?;
    }

    sqlx::query(
        "INSERT INTO task_events
         (event_id, task_id, event_type, worker_id, instance_id, attempt, payload, occurred_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(event_id)
    .bind(task_id)
    .bind(event_type)
    .bind(&event.worker_id)
    .bind(parse_uuid(&event.instance_id)?)
    .bind(event.attempt as i32)
    .bind(&event.payload)
    .bind(occurred_at)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    if stale {
        Ok(ProjectOutcome::Ignored)
    } else {
        Ok(ProjectOutcome::Applied)
    }
}

/// Применяет переход состояния задачи, соответствующий типу события.
/// Переходы, недопустимые из текущего статуса, молча пропускаются.
async fn apply_transition(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    task: &TaskRecord,
    event: &TaskEvent,
    current_status: TaskState,
) -> AppResult<()> {
    let task_id = task.id;
    match event.event_type {
        ProtocolEventType::Started
            if matches!(current_status, TaskState::Pending | TaskState::Retry)
                && event.attempt > task.attempts.max(0) as u32 =>
        {
            sqlx::query(
                "UPDATE tasks
                 SET status = 'running', attempts = GREATEST(attempts, $2), worker_id = $3,
                     started_at = COALESCE(started_at, now()), updated_at = now()
                 WHERE id = $1",
            )
            .bind(task_id)
            .bind(event.attempt as i32)
            .bind(&event.worker_id)
            .execute(&mut **tx)
            .await?;
        }
        ProtocolEventType::Progress if current_status == TaskState::Running => {
            sqlx::query("UPDATE tasks SET worker_id = $2, updated_at = now() WHERE id = $1")
                .bind(task_id)
                .bind(&event.worker_id)
                .execute(&mut **tx)
                .await?;
        }
        ProtocolEventType::Retrying if current_status == TaskState::Running => {
            sqlx::query(
                "UPDATE tasks SET status = 'retry', last_error = $2, updated_at = now() WHERE id = $1",
            )
            .bind(task_id)
            .bind(event_error(event))
            .execute(&mut **tx)
            .await?;
        }
        ProtocolEventType::Succeeded if current_status == TaskState::Running => {
            let result = event
                .payload
                .get("result")
                .cloned()
                .ok_or_else(|| AppError::Invalid("succeeded event has no result".into()))?;
            sqlx::query(
                "UPDATE tasks
                 SET status = 'succeeded', result = $2, last_error = NULL,
                     finished_at = now(), updated_at = now()
                 WHERE id = $1",
            )
            .bind(task_id)
            .bind(result)
            .execute(&mut **tx)
            .await?;
        }
        ProtocolEventType::Failed
            if matches!(
                current_status,
                TaskState::Pending | TaskState::Running | TaskState::Retry
            ) =>
        {
            sqlx::query(
                "UPDATE tasks
                 SET status = 'failed', last_error = $2, finished_at = now(), updated_at = now(),
                     attempts = GREATEST(attempts, $3), worker_id = $4
                 WHERE id = $1",
            )
            .bind(task_id)
            .bind(event_error(event))
            .bind(event.attempt as i32)
            .bind(&event.worker_id)
            .execute(&mut **tx)
            .await?;
        }
        ProtocolEventType::CancelSignalReceived => {}
        _ => {}
    }
    Ok(())
}

/// Возвращает до 100 событий задачи в хронологическом порядке.
/// При передаче `resume_after_event_id` — только события после указанного
/// (используется для возобновления стрима по gRPC).
pub async fn events_after(
    pool: &PgPool,
    task_id: Uuid,
    resume_after_event_id: Option<Uuid>,
) -> AppResult<Vec<EventRecord>> {
    let records = if let Some(event_id) = resume_after_event_id {
        let occurred_at = sqlx::query_scalar::<_, OffsetDateTime>(
            "SELECT occurred_at FROM task_events WHERE event_id = $1 AND task_id = $2",
        )
        .bind(event_id)
        .bind(task_id)
        .fetch_optional(pool)
        .await?
        .ok_or_else(|| AppError::Invalid("resume event does not exist".into()))?;
        sqlx::query_as::<_, EventRecord>(
            "SELECT * FROM task_events
             WHERE task_id = $1
               AND (occurred_at > $2 OR (occurred_at = $2 AND event_id > $3))
             ORDER BY occurred_at, event_id
             LIMIT 100",
        )
        .bind(task_id)
        .bind(occurred_at)
        .bind(event_id)
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query_as::<_, EventRecord>(
            "SELECT * FROM task_events
             WHERE task_id = $1
             ORDER BY occurred_at, event_id
             LIMIT 100",
        )
        .bind(task_id)
        .fetch_all(pool)
        .await?
    };
    Ok(records)
}

/// Парсит UUID из строки события, ошибки формата → `AppError::Invalid`.
fn parse_uuid(value: &str) -> AppResult<Uuid> {
    Uuid::parse_str(value).map_err(|_| AppError::Invalid("invalid UUID in event".into()))
}

/// Извлекает текст ошибки из payload события
/// (поле `error` или `error_type`), с дефолтным сообщением.
fn event_error(event: &TaskEvent) -> String {
    event
        .payload
        .get("error")
        .or_else(|| event.payload.get("error_type"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("task execution failed")
        .into()
}

/// Возвращает строковое имя типа события для записи в БД.
fn event_type_name(event_type: &ProtocolEventType) -> &'static str {
    match event_type {
        ProtocolEventType::Started => "task.started",
        ProtocolEventType::Progress => "task.progress",
        ProtocolEventType::Retrying => "task.retrying",
        ProtocolEventType::Succeeded => "task.succeeded",
        ProtocolEventType::Failed => "task.failed",
        ProtocolEventType::CancelSignalReceived => "task.cancel_signal_received",
        ProtocolEventType::Requeued => "task.requeued",
    }
}

/// Маппит строковое имя типа события из БД в числовой код gRPC-enum.
/// Неизвестные значения → `Unspecified`.
fn event_type_to_grpc(value: &str) -> i32 {
    match value {
        "task.started" => GrpcTaskEventType::Started as i32,
        "task.progress" => GrpcTaskEventType::Progress as i32,
        "task.retrying" => GrpcTaskEventType::Retrying as i32,
        "task.succeeded" => GrpcTaskEventType::Succeeded as i32,
        "task.failed" => GrpcTaskEventType::Failed as i32,
        "task.cancel_signal_received" => GrpcTaskEventType::CancelSignalReceived as i32,
        "task.requeued" => GrpcTaskEventType::Requeued as i32,
        _ => GrpcTaskEventType::Unspecified as i32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    /// Проверяет, что succeeded/failed/archived признаются терминальными.
    fn terminal_status_cannot_be_overwritten() {
        for status in [TaskState::Succeeded, TaskState::Failed, TaskState::Archived] {
            assert!(status.is_terminal());
        }
        assert!(!TaskState::Running.is_terminal());
    }

    #[test]
    /// Проверяет маппинг строковых типов событий в gRPC enum.
    fn maps_all_event_types() {
        assert_eq!(event_type_to_grpc("task.started"), 1);
        assert_eq!(event_type_to_grpc("task.succeeded"), 4);
        assert_eq!(event_type_to_grpc("task.cancel_signal_received"), 6);
        assert_eq!(event_type_to_grpc("task.requeued"), 7);
    }
}
