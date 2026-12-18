use envconfig::Envconfig;
use envro::load_dotenv_in_env_vars;
use std::env;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;
use async_nats::{
    jetstream::{
        self,
        consumer::{pull, AckPolicy, PullConsumer},
        message::Message as JsMessage,
        stream::{
            Config as StreamConfig, DiscardPolicy, RetentionPolicy, StorageType,
        },
        AckKind,
    },
    Client,
};
use futures_util::StreamExt;
use serde::Deserialize;
use tokio::sync::Semaphore;
use task_runner_rs::config::Config;

#[derive(Debug, Deserialize)]
struct Task {
    id: String,
    kind: String,
    payload: serde_json::Value,
}

type AnyError = Box<dyn Error + Send + Sync>;

const ACK_WAIT: Duration = Duration::from_secs(60);
const CONCURRENCY: usize = 20;

#[tokio::main]
async fn main() -> Result<(), AnyError> {
    let current_dir = env::current_dir().expect("Cannot get current directory");
    let env_file = current_dir.join(".env");

    if env_file.is_file() {
        load_dotenv_in_env_vars(&env_file, false).expect("Cannot load .env file");
    }

    let cfg = Config::init_from_env().expect("Could not load environment config");
    println!("{:?}", cfg);

    let client = async_nats::connect("").await?;
    let js = jetstream::new(client.clone());

    let worker_id = format!("{}-{}", hostname(), std::process::id());
    tokio::spawn(worker_heartbeat(
        client.clone(),
        worker_id.clone(),
        CONCURRENCY,
    ));

    let stream = js
        .get_or_create_stream(StreamConfig {
            name: "JOBS".into(),
            subjects: vec!["jobs.submit".into()],
            retention: RetentionPolicy::WorkQueue,
            storage: StorageType::File,

            // Для production-кластера из трёх NATS-нод.
            // Для локального одиночного сервера поставьте 1.
            num_replicas: 1,

            // При переполнении отклонять новые задачи,
            // а не молча удалять старые.
            discard: DiscardPolicy::New,

            ..Default::default()
        })
        .await?;

    let consumer: PullConsumer = stream
        .get_or_create_consumer(
            "WORKERS",
            pull::Config {
                durable_name: Some("WORKERS".into()),
                ack_policy: AckPolicy::Explicit,
                ack_wait: ACK_WAIT,
                max_deliver: 5,

                // Значения должны покрывать общий параллелизм пула.
                max_ack_pending: 5_000,
                max_waiting: 5_000,

                ..Default::default()
            },
        )
        .await?;


    let mut messages = consumer
        .stream()
        .max_messages_per_batch(32)
        .messages()
        .await?;

    let semaphore = Arc::new(Semaphore::new(CONCURRENCY));

    loop {
        // Не получаем новую задачу, если все локальные слоты заняты.
        let permit = semaphore.clone().acquire_owned().await?;

        let Some(message) = messages.next().await else {
            break;
        };

        let message = message?;

        tokio::spawn(async move {
            let _permit = permit;

            if let Err(error) = process_message(message).await {
                eprintln!("task processing error: {error}");
            }
        });
    }


    Ok(())
}

async fn process_message(message: JsMessage) -> Result<(), AnyError> {
    let task: Task = match serde_json::from_slice(&message.payload) {
        Ok(task) => task,
        Err(error) => {
            eprintln!("invalid task: {error}");

            // Перед production-версией здесь стоит сохранить сообщение в DLQ.
            message.ack_with(AckKind::Term).await?;
            return Ok(());
        }
    };

    let mut work = Box::pin(execute(&task));
    let mut progress = tokio::time::interval(ACK_WAIT / 3);

    // Убираем немедленный первый tick.
    progress.tick().await;

    let result = loop {
        tokio::select! {
            result = &mut work => break result,

            _ = progress.tick() => {
                // Продлеваем AckWait именно для этой задачи.
                message.ack_with(AckKind::Progress).await?;
            }
        }
    };

    match result {
        Ok(()) => {
            // Ack только после сохранения результата/фиксации side effect.
            message.ack().await?;
        }
        Err(error) => {
            eprintln!("task {} failed: {error}", task.id);

            // Временная ошибка: повтор через 5 секунд.
            // Для постоянных ошибок нужен отдельный путь: DLQ + Term.
            message
                .ack_with(AckKind::Nak(Some(Duration::from_secs(5))))
                .await?;
        }
    }

    Ok(())
}
