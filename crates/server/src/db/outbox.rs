use crate::domain::AppResult;
use serde_json::Value;
use sqlx::{FromRow, PgConnection};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, FromRow)]
pub struct OutboxRecord {
    pub id: Uuid,
    pub task_id: Uuid,
    pub subject: String,
    pub payload: Vec<u8>,
    pub headers: Value,
    pub publish_attempts: i32,
    pub created_at: OffsetDateTime,
    pub published_at: Option<OffsetDateTime>,
    pub last_error: Option<String>,
}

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

pub async fn mark_published(connection: &mut PgConnection, id: Uuid) -> AppResult<()> {
    sqlx::query("UPDATE outbox SET published_at = now(), last_error = NULL WHERE id = $1")
        .bind(id)
        .execute(connection)
        .await?;
    Ok(())
}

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
    fn retry_delay_is_bounded() {
        for attempts in 0..100 {
            let delay = retry_delay(attempts);
            assert!(delay >= std::time::Duration::from_millis(100));
            assert!(delay <= std::time::Duration::from_millis(5_200));
        }
    }
}
