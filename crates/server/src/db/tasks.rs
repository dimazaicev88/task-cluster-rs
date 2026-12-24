use crate::domain::{
    AppError, AppResult, TaskAccepted, TaskFilter, TaskPage, TaskRecord, TaskState, TaskStatus,
    TaskSubmission, now_rfc3339, validate_submission,
};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use contracts::protocol::{SCHEMA_VERSION, TaskEnvelope};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{PgPool, Postgres, QueryBuilder};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use uuid::Uuid;

const MAX_PAGE_SIZE: u32 = 100;

/// Курсор пагинации в сериализованном виде (перед base64-кодированием).
#[derive(Debug, Serialize, Deserialize)]
struct Cursor {
    /// Метка создания последней записи текущей страницы в RFC 3339.
    created_at: String,

    /// Идентификатор последней записи текущей страницы.
    id: Uuid,
}

/// Распарсенный курсор с уже декодированной меткой времени.
#[derive(Debug)]
struct DecodedCursor {
    /// Декодированная метка создания записи.
    created_at: OffsetDateTime,

    /// Идентификатор записи, используемый для разрешения одинакового времени.
    id: Uuid,
}

/// Создаёт задачу и записывает событие её публикации в outbox
/// в одной транзакции (паттерн transactional outbox).
///
/// Если передан `idempotency_key` и задача с таким ключом уже существует,
/// возвращает существующую задачу, не создавая дубликат. То же самое
/// происходит при гонке на уникальном индексе: конфликт вставки
/// разрешается повторным чтением по ключу.
pub async fn create_task(pool: &PgPool, submission: TaskSubmission) -> AppResult<TaskAccepted> {
    validate_submission(&submission)?;
    if let Some(key) = &submission.idempotency_key
        && let Some(existing) = get_task_by_key(pool, key).await?
    {
        return Ok(TaskAccepted {
            task_id: existing.id.to_string(),
            status: TaskState::parse(&existing.status)?,
        });
    }

    let task_id = Uuid::now_v7();
    let created_at = now_rfc3339()?;
    let envelope = TaskEnvelope {
        schema_version: SCHEMA_VERSION,
        id: task_id.to_string(),
        queue: submission.queue.clone(),
        kind: submission.kind.clone(),
        created_at,
        trace_id: Uuid::now_v7().simple().to_string(),
        payload: submission.payload.clone(),
    };
    let payload = serde_json::to_vec(&envelope)?;
    let headers = json!({
        "Content-Type": "application/json",
        "Nats-Msg-Id": task_id.to_string(),
        "Task-Schema-Version": SCHEMA_VERSION.to_string(),
    });

    let mut tx = pool.begin().await?;
    let result = async {
        sqlx::query(
            "INSERT INTO tasks (id, idempotency_key, queue, kind, schema_version, payload, status)
             VALUES ($1, $2, $3, $4, $5, $6, 'pending')",
        )
        .bind(task_id)
        .bind(&submission.idempotency_key)
        .bind(&submission.queue)
        .bind(&submission.kind)
        .bind(SCHEMA_VERSION as i32)
        .bind(&submission.payload)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO outbox (id, task_id, subject, payload, headers)
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(Uuid::now_v7())
        .bind(task_id)
        .bind(format!("jobs.submit.{}", submission.queue))
        .bind(payload)
        .bind(headers)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok::<(), AppError>(())
    }
    .await;

    if let Err(error) = result {
        if let Some(key) = &submission.idempotency_key
            && let Some(existing) = get_task_by_key(pool, key).await?
        {
            return Ok(TaskAccepted {
                task_id: existing.id.to_string(),
                status: TaskState::parse(&existing.status)?,
            });
        }
        return Err(error);
    }

    Ok(TaskAccepted {
        task_id: task_id.to_string(),
        status: TaskState::Pending,
    })
}

/// Возвращает статус задачи по идентификатору.
/// Ошибка `NotFound`, если задачи нет.
pub async fn get_task(pool: &PgPool, task_id: Uuid) -> AppResult<TaskStatus> {
    let record = sqlx::query_as::<_, TaskRecord>("SELECT * FROM tasks WHERE id = $1")
        .bind(task_id)
        .fetch_optional(pool)
        .await?
        .ok_or_else(|| AppError::NotFound("task not found".into()))?;
    record.into_status()
}

/// Возвращает «сырую» запись задачи или `None`, если она не найдена.
pub async fn get_task_record(pool: &PgPool, task_id: Uuid) -> AppResult<Option<TaskRecord>> {
    Ok(
        sqlx::query_as::<_, TaskRecord>("SELECT * FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_optional(pool)
            .await?,
    )
}

/// Ищет задачу по ключу идемпотентности.
async fn get_task_by_key(pool: &PgPool, key: &str) -> AppResult<Option<TaskRecord>> {
    Ok(
        sqlx::query_as::<_, TaskRecord>("SELECT * FROM tasks WHERE idempotency_key = $1")
            .bind(key)
            .fetch_optional(pool)
            .await?,
    )
}

/// Возвращает страницу задач по фильтру с курсорной пагинацией
/// (сортировка по убыванию `created_at`, затем `id`).
///
/// Запрашивает на одну запись больше лимита, чтобы понять, есть ли
/// следующая страница, и тогда формирует `next_cursor`.
pub async fn list_tasks(pool: &PgPool, filter: TaskFilter) -> AppResult<TaskPage> {
    let limit = filter.limit.clamp(1, MAX_PAGE_SIZE);
    let cursor = filter.cursor.as_deref().map(decode_cursor).transpose()?;
    let mut query = QueryBuilder::<Postgres>::new("SELECT * FROM tasks WHERE TRUE");

    if let Some(queue) = filter.queue {
        query.push(" AND queue = ").push_bind(queue);
    }
    if let Some(status) = filter.status {
        query.push(" AND status = ").push_bind(status.as_str());
    }
    if let Some(kind) = filter.kind {
        query.push(" AND kind = ").push_bind(kind);
    }
    if let Some(cursor) = cursor {
        query
            .push(" AND (created_at < ")
            .push_bind(cursor.created_at)
            .push(" OR (created_at = ")
            .push_bind(cursor.created_at)
            .push(" AND id < ")
            .push_bind(cursor.id)
            .push("))");
    }
    query
        .push(" ORDER BY created_at DESC, id DESC LIMIT ")
        .push_bind(i64::from(limit + 1));

    let mut records = query.build_query_as::<TaskRecord>().fetch_all(pool).await?;
    let next_cursor = if records.len() > limit as usize {
        let last = records.get(limit as usize - 1).expect("page item exists");
        Some(encode_cursor(last)?)
    } else {
        None
    };
    records.truncate(limit as usize);
    let tasks = records
        .into_iter()
        .map(TaskRecord::into_status)
        .collect::<AppResult<Vec<_>>>()?;
    Ok(TaskPage { tasks, next_cursor })
}

/// Кодирует позицию последней записи страницы в непрозрачный курсор
/// (JSON в base64-url без padding).
fn encode_cursor(record: &TaskRecord) -> AppResult<String> {
    let cursor = Cursor {
        created_at: record.created_at.format(&Rfc3339)?,
        id: record.id,
    };
    Ok(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cursor)?))
}

/// Декодирует и валидирует курсор пагинации.
/// Любая ошибка формата превращается в `AppError::Invalid`.
fn decode_cursor(value: &str) -> AppResult<DecodedCursor> {
    let decoded = URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| AppError::Invalid("invalid cursor".into()))?;
    let cursor: Cursor =
        serde_json::from_slice(&decoded).map_err(|_| AppError::Invalid("invalid cursor".into()))?;
    let created_at = OffsetDateTime::parse(&cursor.created_at, &Rfc3339)
        .map_err(|_| AppError::Invalid("invalid cursor".into()))?;
    Ok(DecodedCursor {
        created_at,
        id: cursor.id,
    })
}

/// Ищет предыдущий requeue по ключу идемпотентности и возвращает текущий статус задачи.
pub async fn get_requeued_task(
    pool: &PgPool,
    task_id: Uuid,
    requeue_key: &str,
) -> AppResult<Option<TaskAccepted>> {
    let record = sqlx::query_as::<_, TaskRecord>(
        "SELECT t.* FROM tasks t
         JOIN task_events e ON e.task_id = t.id
         WHERE t.id = $1 AND e.event_type = 'task.requeued'
           AND e.payload ->> 'requeue_key' = $2",
    )
    .bind(task_id)
    .bind(requeue_key)
    .fetch_optional(pool)
    .await?;
    record
        .map(|record| {
            Ok(TaskAccepted {
                task_id: record.id.to_string(),
                status: TaskState::parse(&record.status)?,
            })
        })
        .transpose()
}

/// Атомарно восстанавливает задачу из DLQ, пишет audit-событие и создаёт outbox-запись.
pub async fn requeue_task(
    pool: &PgPool,
    task_id: Uuid,
    requeue_key: &str,
    payload: Vec<u8>,
) -> AppResult<TaskAccepted> {
    let result = async {
        let mut tx = pool.begin().await?;
        let record =
            sqlx::query_as::<_, TaskRecord>("SELECT * FROM tasks WHERE id = $1 FOR UPDATE")
                .bind(task_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| AppError::NotFound("task not found".into()))?;
        let status = TaskState::parse(&record.status)?;
        if !matches!(status, TaskState::Failed | TaskState::Archived) {
            return Err(AppError::Conflict(
                "only failed or archived tasks can be requeued".into(),
            ));
        }
        let envelope = serde_json::from_slice::<TaskEnvelope>(&payload)
            .map_err(|_| AppError::Invalid("DLQ message is not a valid task".into()))?;
        if envelope.id != task_id.to_string() {
            return Err(AppError::Invalid("DLQ message task_id mismatch".into()));
        }

        let event_id = Uuid::now_v7();
        let message_id = format!("requeue:{task_id}:{event_id}");
        let occurred_at = OffsetDateTime::now_utc();
        sqlx::query(
            "UPDATE tasks
             SET status = 'pending', result = NULL, last_error = NULL,
                 worker_id = NULL, started_at = NULL, finished_at = NULL, updated_at = now()
             WHERE id = $1",
        )
        .bind(task_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO task_events
             (event_id, task_id, event_type, worker_id, instance_id, attempt, payload, occurred_at)
             VALUES ($1, $2, 'task.requeued', 'server', NULL, $3, $4, $5)",
        )
        .bind(event_id)
        .bind(task_id)
        .bind(record.attempts.max(1))
        .bind(json!({
            "requeue_key": requeue_key,
            "dlq_subject": format!("jobs.dlq.{}", record.queue),
            "nats_msg_id": message_id,
        }))
        .bind(occurred_at)
        .execute(&mut *tx)
        .await?;

        let headers = json!({
            "Content-Type": "application/json",
            "Nats-Msg-Id": message_id,
            "Task-Schema-Version": SCHEMA_VERSION.to_string(),
            "Task-Attempt-Offset": record.attempts.max(0).to_string(),
        });
        sqlx::query(
            "INSERT INTO outbox (id, task_id, subject, payload, headers)
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(Uuid::now_v7())
        .bind(task_id)
        .bind(format!("jobs.submit.{}", record.queue))
        .bind(payload)
        .bind(headers)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(TaskAccepted {
            task_id: task_id.to_string(),
            status: TaskState::Pending,
        })
    }
    .await;

    if result.is_err()
        && let Some(existing) = get_requeued_task(pool, task_id, requeue_key).await?
    {
        return Ok(existing);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    /// Проверяет, что сериализованный курсор кодируется в непустой base64-url.
    fn cursor_is_not_predictable_json() {
        let cursor = Cursor {
            created_at: "2026-12-19T12:00:00Z".into(),
            id: Uuid::nil(),
        };
        let encoded = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cursor).unwrap());
        assert!(!encoded.is_empty());
    }

    #[test]
    /// Проверяет отклонение payload, который не является JSON-объектом.
    fn validates_payload_shape() {
        let submission = TaskSubmission {
            queue: "default".into(),
            kind: "example.echo".into(),
            payload: Value::Null,
            idempotency_key: None,
        };
        assert!(validate_submission(&submission).is_err());
    }
}
