use std::error::Error;
use worker_sdk::WorkerConfig;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let config = WorkerConfig::load()?;
    worker_sdk::init_tracing(&config.log_format);
    worker_sdk::run(config).await
}
