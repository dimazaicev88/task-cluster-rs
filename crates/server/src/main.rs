use common::observability;
use server::{app, config, nats};
use std::error::Error;

/// Точка входа бинарника сервера. Команды:
/// `provision` — создаёт стримы и консьюмеры в NATS,
/// `run` (по умолчанию) — запускает сервер.
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let command = std::env::args().nth(1).unwrap_or_else(|| "run".into());
    let config = config::ServerConfig::load()?;
    observability::init_tracing(&config.log_format);

    match command.as_str() {
        "provision" => {
            nats::provision::connect_and_provision(&config).await?;
            tracing::info!("nats resources provisioned");
        }
        "run" => {
            app::run(&config).await?;
            tracing::info!(
                drain_timeout_secs = config.shutdown_timeout.0.as_secs(),
                "shutdown signal received, stopping"
            );
        }
        other => {
            return Err(format!("unknown command: {other}; expected `provision` or `run`").into());
        }
    }
    Ok(())
}
