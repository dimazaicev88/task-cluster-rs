use common::observability;
use std::error::Error;
use worker_sdk::WorkerConfig;

/// Точка входа примера воркера: загружает конфиг из окружения,
/// настраивает логирование и запускает pull-цикл обработки задач.
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let config = WorkerConfig::load()?;
    observability::init_tracing(&config.log_format);
    worker_sdk::run(config).await
}
