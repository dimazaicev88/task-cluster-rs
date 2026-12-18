mod config;
mod nats;
mod observability;
mod shutdown;

use std::error::Error;

type AnyError = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), AnyError> {
    let command = std::env::args().nth(1).unwrap_or_else(|| "run".into());

    let config = config::ServerConfig::load()?;
    observability::init_tracing(&config.log_format);

    match command.as_str() {
        "provision" => {
            nats::provision::connect_and_provision(&config.nats_url, config.nats_replicas).await?;
            tracing::info!("nats resources provisioned");
        }
        "run" => {
            config.validate_for_run()?;
            tracing::info!(
                http_addr = %config.http_addr,
                auth_enabled = !config.api_token.is_empty(),
                "server started"
            );

            // HTTP API и фоновые сервисы — roadmap, Этап 4.
            shutdown::wait().await;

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
