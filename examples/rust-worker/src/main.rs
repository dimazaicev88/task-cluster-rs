use common::observability;
use std::error::Error;
use worker_sdk::WorkerConfig;

/// Точка входа примера воркера: загружает конфиг из TOML-файла
/// (путь — первый аргумент, по умолчанию `config.toml`),
/// настраивает логирование и запускает pull-цикл обработки задач.
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let config_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "config.toml".into());
    let config = WorkerConfig::load(config_path)?;
    observability::init_tracing(&config.log_format);
    worker_sdk::run(config).await
}
