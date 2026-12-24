use common::observability;
use serde_json::json;
use std::error::Error;
use std::time::Duration;
use worker_sdk::{ClientConfig, Task, TaskClient, TaskContext, TaskError, Worker, WorkerConfig};

fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let config_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "config.toml".into());
    let config = WorkerConfig::load(config_path)?;
    observability::init_tracing(&config.log_format);

    let _producer = TaskClient::new(ClientConfig {
        grpc_addr: std::env::var("SERVER_GRPC_ADDR").unwrap_or_else(|_| "127.0.0.1:50051".into()),
        api_token: std::env::var("SERVER_API_TOKEN").unwrap_or_default(),
        tls_ca_cert: std::env::var("SERVER_GRPC_TLS_CA_CERT").unwrap_or_default(),
        tls_domain: std::env::var("SERVER_GRPC_TLS_DOMAIN").unwrap_or_default(),
        ..Default::default()
    })?;

    Worker::new(config)
        .handler("example.blocking", |ctx: TaskContext, task: Task| {
            let duration_ms = task
                .payload
                .get("duration_ms")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            let deadline = std::time::Instant::now() + Duration::from_millis(duration_ms);
            while std::time::Instant::now() < deadline {
                if ctx.is_cancelled() {
                    return Err(TaskError::Cancelled);
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(json!({"completed": true}))
        })
        .handler("example.echo", |_ctx: TaskContext, task: Task| {
            Ok(task.payload)
        })
        .run_with_runtime()
}
