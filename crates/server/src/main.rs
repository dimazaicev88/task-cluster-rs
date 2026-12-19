use common::observability;
use server::{config, nats, shutdown};
use std::error::Error;

type AnyError = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), AnyError> {
    let command = std::env::args().nth(1).unwrap_or_else(|| "run".into());

    let config = config::ServerConfig::load()?;
    observability::init_tracing(&config.log_format);

    match command.as_str() {
        "provision" => {
            nats::provision::connect_and_provision(&config).await?;
            tracing::info!("nats resources provisioned");
        }
        "run" => {
            config.validate_for_run()?;
            let nats_client = async_nats::connect(&config.nats_url).await?;
            let mut dlq_manager = tokio::spawn(server::services::dlq_manager::run(nats_client));

            tracing::info!(
                http_addr = %config.http_addr,
                auth_enabled = !config.api_token.is_empty(),
                "server started"
            );

            // HTTP API и фоновые сервисы — roadmap, Этап 4.
            tokio::select! {
                _ = shutdown::wait() => {
                    dlq_manager.abort();
                }
                result = &mut dlq_manager => {
                    result??;
                    return Err("DLQ advisory subscription stopped".into());
                }
            }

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
