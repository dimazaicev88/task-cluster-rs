use crate::db::tasks;
use crate::domain::{
    AppError, AppResult, TaskAccepted, TaskFilter, TaskPage, TaskState, TaskStatus, TaskSubmission,
};
use crate::metrics::Metric;
use crate::state::AppState;
use contracts::protocol::{CancelRequest, SCHEMA_VERSION};

use uuid::Uuid;

/// Ставит задачу в очередь: пишет в БД и outbox, затем обновляет метрику.
pub async fn enqueue(state: &AppState, submission: TaskSubmission) -> AppResult<TaskAccepted> {
    let accepted = tasks::create_task(&state.pool, submission).await?;
    state.metrics.increment(Metric::TasksReceived);
    Ok(accepted)
}

/// Возвращает статус задачи по строковому идентификатору.
pub async fn get(state: &AppState, task_id: &str) -> AppResult<TaskStatus> {
    let task_id = parse_task_id(task_id)?;
    tasks::get_task(&state.pool, task_id).await
}

/// Возвращает страницу задач по фильтру.
pub async fn list(state: &AppState, filter: TaskFilter) -> AppResult<TaskPage> {
    tasks::list_tasks(&state.pool, filter).await
}

/// Запрашивает отмену выполняющейся задачи: публикует `CancelRequest`
/// в NATS-субжект `tasks.cancel`, который слушают воркеры.
///
/// Отмена возможна только для активных задач: терминальные, ещё
/// не взятые в работу (`pending`) и находящиеся в `retry` отклоняются
/// ошибкой `Conflict`.
pub async fn cancel(state: &AppState, task_id: &str) -> AppResult<TaskAccepted> {
    let task = get(state, task_id).await?;
    if task.status.is_terminal() {
        return Err(AppError::Conflict("task is already terminal".into()));
    }
    if task.status == TaskState::Pending {
        return Err(AppError::Conflict(
            "pending task cancellation is not supported".into(),
        ));
    }
    if task.status == TaskState::Retry {
        return Err(AppError::Conflict("task is not active".into()));
    }

    let request = CancelRequest {
        schema_version: SCHEMA_VERSION,
        task_id: task.task_id.clone(),
        requested_at: crate::domain::now_rfc3339()?,
    };
    state
        .nats
        .publish("tasks.cancel", serde_json::to_vec(&request)?.into())
        .await
        .map_err(|error| AppError::Internal(error.to_string()))?;
    state.metrics.increment(Metric::CancelSignalsSent);
    Ok(TaskAccepted {
        task_id: task.task_id,
        status: task.status,
    })
}

/// Находит задачу в DLQ и выполняет идемпотентный requeue через application service.
pub async fn requeue(
    state: &AppState,
    task_id: &str,
    requeue_key: &str,
) -> AppResult<TaskAccepted> {
    if requeue_key.trim().is_empty() {
        return Err(AppError::Invalid(
            "Idempotency-Key is required for requeue".into(),
        ));
    }
    let task_id = parse_task_id(task_id)?;
    if let Some(existing) = tasks::get_requeued_task(&state.pool, task_id, requeue_key).await? {
        return Ok(existing);
    }
    let record = tasks::get_task_record(&state.pool, task_id)
        .await?
        .ok_or_else(|| AppError::NotFound("task not found".into()))?;
    if !matches!(record.status.as_str(), "failed" | "archived") {
        return Err(AppError::Conflict(
            "only failed or archived tasks can be requeued".into(),
        ));
    }
    let payload = crate::services::dlq::find_task_message(state, &record.queue, task_id).await?;
    let accepted = tasks::requeue_task(&state.pool, task_id, requeue_key, payload).await?;
    state.metrics.increment(crate::metrics::Metric::DlqEvents);
    Ok(accepted)
}

/// Парсит строковый идентификатор задачи в UUID.
pub fn parse_task_id(task_id: &str) -> AppResult<Uuid> {
    Uuid::parse_str(task_id).map_err(|_| AppError::Invalid("invalid task id".into()))
}
