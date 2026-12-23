pub mod events;
pub mod outbox;
pub mod tasks;

use crate::domain::AppError;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

/// Подключается к PostgreSQL (пул до 20 соединений) и применяет миграции.
pub async fn connect(database_url: &str) -> Result<PgPool, AppError> {
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .connect(database_url)
        .await?;
    sqlx::migrate!("../../migrations").run(&pool).await?;
    Ok(pool)
}
