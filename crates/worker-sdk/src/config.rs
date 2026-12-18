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
    /// Загружает конфигурацию из переменных окружения (и `.env`, если есть).
    pub fn load() -> Result<Self, String> {
        load_dotenv();
        let mut config = Self::init_from_env().map_err(|e| e.to_string())?;
        if config.worker_id.trim().is_empty() {
            config.worker_id = default_worker_id();
        }
        config.validate()?;
        Ok(config)
    }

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

fn default_worker_id() -> String {
    let hostname = env::var("HOSTNAME").unwrap_or_else(|_| "worker".into());
    format!("{hostname}-{}", std::process::id())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_config() -> WorkerConfig {
        WorkerConfig {
            nats_url: "nats://127.0.0.1:4222".into(),
            worker_id: "worker-1".into(),
            queue: "default".into(),
            stream: "JOBS".into(),
            consumer: "WORKERS_DEFAULT".into(),
            concurrency: 1,
            ack_wait: EnvDuration(Duration::from_secs(60)),
            heartbeat_interval: EnvDuration(Duration::from_secs(5)),
            shutdown_timeout: EnvDuration(Duration::from_secs(30)),
            log_format: "json".into(),
        }
    }

    #[test]
    fn parses_duration_with_and_without_suffix() {
        assert_eq!(
            "60s".parse::<EnvDuration>().unwrap().0,
            Duration::from_secs(60)
        );
        assert_eq!(
            "45".parse::<EnvDuration>().unwrap().0,
            Duration::from_secs(45)
        );
        assert!("abc".parse::<EnvDuration>().is_err());
    }

    #[test]
    fn validates_queue_token() {
        assert!(is_valid_queue_token("default"));
        assert!(is_valid_queue_token("high-priority_1"));
        assert!(!is_valid_queue_token("has.dot"));
        assert!(!is_valid_queue_token("has space"));
        assert!(!is_valid_queue_token(""));
    }

    #[test]
    fn accepts_valid_config() {
        assert!(valid_config().validate().is_ok());
    }

    #[test]
    fn rejects_empty_worker_id() {
        let mut config = valid_config();
        config.worker_id = " ".into();
        assert!(config.validate().is_err());
    }

    #[test]
    fn rejects_zero_concurrency() {
        let mut config = valid_config();
        config.concurrency = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn rejects_invalid_queue() {
        let mut config = valid_config();
        config.queue = "two.tokens".into();
        assert!(config.validate().is_err());
    }
}
