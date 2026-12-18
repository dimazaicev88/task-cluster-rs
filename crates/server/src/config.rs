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

    #[envconfig(from = "SERVER_API_TOKEN", default = "")]
    pub api_token: String,

    #[envconfig(from = "NATS_URL", default = "nats://127.0.0.1:4222")]
    pub nats_url: String,

    #[envconfig(from = "DATABASE_URL", default = "")]
    pub database_url: String,

    #[envconfig(from = "NATS_REPLICAS", default = "1")]
    pub nats_replicas: usize,

    #[envconfig(from = "SHUTDOWN_TIMEOUT", default = "30s")]
    pub shutdown_timeout: EnvDuration,

    #[envconfig(from = "LOG_FORMAT", default = "json")]
    pub log_format: String,
}

impl ServerConfig {
    /// Загружает конфигурацию из переменных окружения (и `.env`, если есть).
    pub fn load() -> Result<Self, String> {
        load_dotenv();
        Self::init_from_env().map_err(|e| e.to_string())
    }

    /// Проверки для команды `run`. Provision работает без PostgreSQL.
    pub fn validate_for_run(&self) -> Result<(), String> {
        if self.database_url.trim().is_empty() {
            return Err("DATABASE_URL must not be empty".into());
        }
        Ok(())
    }
}

fn load_dotenv() {
    if let Ok(dir) = env::current_dir() {
        let env_file = dir.join(".env");
        if env_file.is_file() {
            let _ = load_dotenv_in_env_vars(&env_file, false);
        }
    }
}
