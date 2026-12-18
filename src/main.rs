use std::error::Error;
use task_runner_rs::{config, worker};

type AnyError = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), AnyError> {
    let config = config::load_worker_config()?;
    worker::run(config).await
}
