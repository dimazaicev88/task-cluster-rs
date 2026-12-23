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

pub use config::WorkerConfig;
pub use contracts::protocol;

pub type AnyError = Box<dyn Error + Send + Sync>;

const MAX_DELIVER: i64 = 5;

/// Pull-цикл воркера.
///
/// Подключается к NATS JetStream, запускает фоновую отправку
/// heartbeat'ов и в цикле забирает задачи из очереди. Параллелизм
/// ограничен семафором: новое сообщение не запрашивается, пока
/// все локальные слоты заняты.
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

    // Лимиты консьюмера рассчитываются от concurrency воркера (plan.md, раздел 12).
    let consumer_limit = config.consumer_limit().map_err(AnyError::from)?;

    let consumer: PullConsumer = stream
        .get_or_create_consumer(
            config.consumer.as_str(),
            pull::Config {
                durable_name: Some(config.consumer.clone()),
                filter_subject: format!("jobs.submit.{}", config.queue),
                ack_policy: AckPolicy::Explicit,
                ack_wait: config.ack_wait.0,
                max_deliver: MAX_DELIVER,
                max_ack_pending: consumer_limit,
                max_waiting: consumer_limit,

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
