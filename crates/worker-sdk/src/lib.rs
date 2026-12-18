pub mod config;
pub mod executor;
pub mod heartbeat;

use async_nats::jetstream::{
    self,
    consumer::{AckPolicy, PullConsumer, pull},
};
use futures_util::StreamExt;
use std::error::Error;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tracing_subscriber::EnvFilter;

pub use config::WorkerConfig;

pub type AnyError = Box<dyn Error + Send + Sync>;

const MAX_DELIVER: i64 = 5;

/// Инициализирует структурированное логирование (plan.md, раздел 15).
pub fn init_tracing(log_format: &str) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    if log_format == "json" {
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
}

/// Pull-цикл воркера.
pub async fn run(config: WorkerConfig) -> Result<(), AnyError> {
    config.validate().map_err(AnyError::from)?;

    let client = async_nats::connect(config.nats_url.as_str()).await?;
    let js = jetstream::new(client.clone());

    let semaphore = Arc::new(Semaphore::new(config.concurrency));

    let instance_id = uuid::Uuid::now_v7();
    let _heartbeat_task = tokio::spawn(heartbeat::run(
        client,
        config.clone(),
        instance_id,
        semaphore.clone(),
    ));

    let stream = js.get_stream(&config.stream).await?;

    let consumer: PullConsumer = stream
        .get_or_create_consumer(
            config.consumer.as_str(),
            pull::Config {
                durable_name: Some(config.consumer.clone()),
                filter_subject: format!("jobs.submit.{}", config.queue),
                ack_policy: AckPolicy::Explicit,
                ack_wait: config.ack_wait.0,
                max_deliver: MAX_DELIVER,

                // Значения должны покрывать общий параллелизм пула воркеров очереди.
                max_ack_pending: 5_000,
                max_waiting: 5_000,

                ..Default::default()
            },
        )
        .await?;

    // Batch 1: задачи могут быть долгими и блокирующими.
    let mut messages = consumer
        .stream()
        .max_messages_per_batch(1)
        .messages()
        .await?;

    loop {
        // Не получаем новую задачу, если все локальные слоты заняты.
        let permit = semaphore.clone().acquire_owned().await?;

        let Some(message) = messages.next().await else {
            break;
        };

        let message = message?;
        let ack_wait = config.ack_wait.0;

        tokio::spawn(async move {
            let _permit = permit;

            if let Err(error) = executor::process_message(message, ack_wait).await {
                tracing::error!(error = %error, "task processing error");
            }
        });
    }

    Ok(())
}
