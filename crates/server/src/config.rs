use common::duration::EnvDuration;
use envconfig::Envconfig;
use envro::load_dotenv_in_env_vars;
use std::env;

/// Конфигурация сервера (plan.md, раздел 14).
#[derive(Envconfig, Debug, Clone)]
pub struct ServerConfig {
    #[envconfig(from = "SERVER_HTTP_ADDR", default = "0.0.0.0:8080")]
    pub http_addr: String,

    #[envconfig(from = "SERVER_API_TOKEN", default = "")]
    pub api_token: String,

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

impl ServerConfig {
    /// Загружает конфигурацию из переменных окружения (и `.env`, если есть).
    pub fn load() -> Result<Self, String> {
        let dir = env::current_dir().expect("can't get current dir");
        let env_file = dir.join(".env");
        if env_file.is_file() {
            let _ = load_dotenv_in_env_vars(&env_file, false);
        }
        Self::init_from_env().map_err(|e| e.to_string())
    }
}
