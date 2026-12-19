use crate::db::outbox::{self, OutboxRecord};
use crate::domain::AppResult;
use crate::metrics::Metric;
use crate::state::AppState;
use async_nats::HeaderMap;
use serde_json::Value;
use std::time::Duration;

enum PublishOutcome {
    Published,
    Empty,
    Failed(i32, String),
}

pub async fn run(state: AppState) -> AppResult<()> {
    loop {
        match publish_next(&state).await? {
            PublishOutcome::Published => {
                state.metrics.increment(Metric::TasksPublished);
            }
            PublishOutcome::Empty => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            PublishOutcome::Failed(attempts, error) => {
                state.metrics.increment(Metric::OutboxPublishErrors);
                tracing::error!(error = %error, "outbox publication failed");
                tokio::time::sleep(outbox::retry_delay(attempts)).await;
            }
        }
    }
}

async fn publish_next(state: &AppState) -> AppResult<PublishOutcome> {
    let mut tx = state.pool.begin().await?;
    let Some(record) = outbox::lock_next(&mut tx).await? else {
        tx.commit().await?;
        return Ok(PublishOutcome::Empty);
    };

    match publish_record(state, &record).await {
        Ok(()) => {
            outbox::mark_published(&mut tx, record.id).await?;
            tx.commit().await?;
            Ok(PublishOutcome::Published)
        }
        Err(error) => {
            outbox::mark_failed(&mut tx, record.id, &error).await?;
            tx.commit().await?;
            Ok(PublishOutcome::Failed(record.publish_attempts + 1, error))
        }
    }
}

async fn publish_record(state: &AppState, record: &OutboxRecord) -> Result<(), String> {
    let headers = nats_headers(&record.headers)?;
    let ack = state
        .jetstream
        .publish_with_headers(
            record.subject.clone(),
            headers,
            record.payload.clone().into(),
        )
        .await
        .map_err(|error| error.to_string())?
        .await
        .map_err(|error| error.to_string())?;
    tracing::debug!(stream = %ack.stream, sequence = ack.sequence, "outbox record published");
    Ok(())
}

fn nats_headers(value: &Value) -> Result<HeaderMap, String> {
    let object = value
        .as_object()
        .ok_or("outbox headers must be an object")?;
    let mut headers = HeaderMap::new();
    for (name, value) in object {
        let value = value.as_str().ok_or("outbox header must be a string")?;
        headers.insert(name.clone(), value);
    }
    Ok(headers)
}

pub async fn pending_count(pool: &sqlx::PgPool) -> AppResult<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM outbox WHERE published_at IS NULL")
            .fetch_one(pool)
            .await?,
    )
}
