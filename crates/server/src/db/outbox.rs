use crate::domain::AppResult;
use serde_json::Value;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

/// Запись из таблицы `outbox` — событие, ожидающее публикации в NATS
/// (паттерн transactional outbox).
#[derive(Debug, FromRow)]
pub struct OutboxRecord {
    /// Идентификатор записи outbox.
    pub id: Uuid,

    /// Задача, к которой относится публикация.
    pub task_id: Uuid,

    /// NATS subject назначения.
    pub subject: String,

    /// Сериализованный envelope задачи.
    pub payload: Vec<u8>,

    /// NATS headers в JSON-представлении.
    pub headers: Value,

    /// Число неудачных попыток публикации.
    pub publish_attempts: i32,

    /// Время создания записи.
    pub created_at: OffsetDateTime,

    /// Время успешного получения `PubAck`.
    pub published_at: Option<OffsetDateTime>,

    /// Текст последней ошибки публикации.
    pub last_error: Option<String>,
}

/// Берёт следующее неопубликованное событие с блокировкой строки
/// (`FOR UPDATE SKIP LOCKED`), чтобы параллельные публикаторы
/// не захватывали одну и ту же запись.
pub async fn lock_next(connection: &mut PgConnection) -> AppResult<Option<OutboxRecord>> {
    Ok(sqlx::query_as::<_, OutboxRecord>(
        "SELECT * FROM outbox
         WHERE published_at IS NULL
         ORDER BY created_at
         FOR UPDATE SKIP LOCKED
         LIMIT 1",
    )
    .fetch_optional(connection)
    .await?)
}

/// Помечает событие опубликованным и сбрасывает последнюю ошибку.
pub async fn mark_published(connection: &mut PgConnection, id: Uuid) -> AppResult<()> {
    sqlx::query("UPDATE outbox SET published_at = now(), last_error = NULL WHERE id = $1")
        .bind(id)
        .execute(connection)
        .await?;
    Ok(())
}

/// Фиксирует неудачную попытку публикации: инкрементирует счётчик
/// попыток и сохраняет текст ошибки.
pub async fn mark_failed(connection: &mut PgConnection, id: Uuid, error: &str) -> AppResult<()> {
    sqlx::query(
        "UPDATE outbox
         SET publish_attempts = publish_attempts + 1, last_error = $2
         WHERE id = $1",
    )
    .bind(id)
    .bind(error)
    .execute(connection)
    .await?;
    Ok(())
}

/// Вычисляет задержку перед повторной публикацией: экспоненциальный
/// backoff (100 мс × 2^n, не более 5 с) плюс случайный jitter до 200 мс.
pub fn retry_delay(attempts: i32) -> std::time::Duration {
    let exponent = attempts.clamp(0, 6) as u32;
    let base = 100_u64.saturating_mul(1_u64 << exponent);
    let jitter = (Uuid::now_v7().as_u128() % 201) as u64;
    std::time::Duration::from_millis(base.min(5_000) + jitter)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    /// Проверяет нижнюю и верхнюю границы backoff публикации outbox.
    fn retry_delay_is_bounded() {
        for attempts in 0..100 {
            let delay = retry_delay(attempts);
            assert!(delay >= std::time::Duration::from_millis(100));
            assert!(delay <= std::time::Duration::from_millis(5_200));
        }
    }
}
