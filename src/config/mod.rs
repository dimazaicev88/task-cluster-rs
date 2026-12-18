use envconfig::Envconfig;
use envro::load_dotenv_in_env_vars;
use std::env;
use std::str::FromStr;
use std::time::Duration;

/// Длительность в формате `60s` или просто в секундах (`60`).
#[derive(Debug, Clone, Copy)]
pub struct EnvDuration(pub Duration);

impl FromStr for EnvDuration {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let seconds = value
            .trim_end_matches('s')
            .parse::<u64>()
            .map_err(|_| format!("invalid duration: {value}"))?;
        Ok(Self(Duration::from_secs(seconds)))
    }
}

/// Конфигурация сервера (plan.md, раздел 14).
#[derive(Envconfig, Debug, Clone)]
pub struct ServerConfig {
    #[envconfig(from = "SERVER_HTTP_ADDR", default = "0.0.0.0:8080")]
    pub http_addr: String,

    #[envconfig(from = "NATS_URL", default = "nats://127.0.0.1:4222")]
    pub nats_url: String,

    #[envconfig(from = "DATABASE_URL")]
    pub database_url: String,

    #[envconfig(from = "NATS_REPLICAS", default = "1")]
    pub nats_replicas: usize,

    #[envconfig(from = "SHUTDOWN_TIMEOUT", default = "30s")]
    pub shutdown_timeout: EnvDuration,

    #[envconfig(from = "LOG_FORMAT", default = "json")]
    pub log_format: String,
}

/// Конфигурация воркера (plan.md, раздел 14).
#[derive(Envconfig, Debug, Clone)]
pub struct WorkerConfig {
    #[envconfig(from = "NATS_URL", default = "nats://127.0.0.1:4222")]
    pub nats_url: String,

    #[envconfig(from = "WORKER_ID", default = "")]
    pub worker_id: String,

    #[envconfig(from = "WORKER_QUEUE", default = "default")]
    pub queue: String,

    #[envconfig(from = "WORKER_STREAM", default = "JOBS")]
    pub stream: String,

    #[envconfig(from = "WORKER_CONSUMER", default = "WORKERS_DEFAULT")]
    pub consumer: String,

    #[envconfig(from = "WORKER_CONCURRENCY", default = "1")]
    pub concurrency: usize,

    #[envconfig(from = "WORKER_ACK_WAIT", default = "60s")]
    pub ack_wait: EnvDuration,

    #[envconfig(from = "WORKER_HEARTBEAT_INTERVAL", default = "5s")]
    pub heartbeat_interval: EnvDuration,

    #[envconfig(from = "WORKER_SHUTDOWN_TIMEOUT", default = "30s")]
    pub shutdown_timeout: EnvDuration,

    #[envconfig(from = "LOG_FORMAT", default = "json")]
    pub log_format: String,
}

impl WorkerConfig {
    /// Валидация при старте (plan.md, раздел 14).
    pub fn validate(&self) -> Result<(), String> {
        if self.worker_id.trim().is_empty() {
            return Err("WORKER_ID must not be empty".into());
        }
        if self.concurrency < 1 {
            return Err("WORKER_CONCURRENCY must be >= 1".into());
        }
        if !is_valid_queue_token(&self.queue) {
            return Err(format!(
                "WORKER_QUEUE must be a single NATS subject token without dots and spaces: {}",
                self.queue
            ));
        }
        Ok(())
    }
}

fn is_valid_queue_token(queue: &str) -> bool {
    !queue.is_empty()
        && queue
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

fn load_dotenv() {
    if let Ok(dir) = env::current_dir() {
        let env_file = dir.join(".env");
        if env_file.is_file() {
            let _ = load_dotenv_in_env_vars(&env_file, false);
        }
    }
}

pub fn load_server_config() -> Result<ServerConfig, String> {
    load_dotenv();
    ServerConfig::init_from_env().map_err(|e| e.to_string())
}

pub fn load_worker_config() -> Result<WorkerConfig, String> {
    load_dotenv();
    let mut config = WorkerConfig::init_from_env().map_err(|e| e.to_string())?;
    if config.worker_id.trim().is_empty() {
        config.worker_id = default_worker_id();
    }
    config.validate()?;
    Ok(config)
}

fn default_worker_id() -> String {
    let hostname = env::var("HOSTNAME").unwrap_or_else(|_| "worker".into());
    format!("{hostname}-{}", std::process::id())
}
