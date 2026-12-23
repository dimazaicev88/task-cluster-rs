use common::duration::EnvDuration;
use envconfig::Envconfig;
use envro::load_dotenv_in_env_vars;
use std::env;

/// Конфигурация сервера (plan.md, раздел 14).
#[derive(Envconfig, Debug, Clone)]
pub struct ServerConfig {
    #[envconfig(from = "SERVER_HTTP_ADDR", default = "0.0.0.0:8080")]
    pub http_addr: String,

    #[envconfig(from = "SERVER_GRPC_ADDR", default = "0.0.0.0:50051")]
    pub grpc_addr: String,

    #[envconfig(from = "SERVER_GRPC_TLS_CERT", default = "")]
    pub grpc_tls_cert: String,

    #[envconfig(from = "SERVER_GRPC_TLS_KEY", default = "")]
    pub grpc_tls_key: String,

    #[envconfig(from = "SERVER_API_TOKEN", default = "")]
    pub api_token: String,

    #[envconfig(from = "CENTRIFUGO_URL", default = "")]
    pub centrifugo_url: String,

    #[envconfig(from = "CENTRIFUGO_API_TOKEN", default = "")]
    pub centrifugo_api_token: String,

    #[envconfig(from = "NATS_URL", default = "nats://127.0.0.1:4222")]
    pub nats_url: String,

    #[envconfig(from = "DATABASE_URL", default = "")]
    pub database_url: String,

    #[envconfig(from = "NATS_REPLICAS", default = "1")]
    pub nats_replicas: usize,

    #[envconfig(from = "NATS_JOBS_MAX_BYTES", default = "-1")]
    pub nats_jobs_max_bytes: i64,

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

    /// Проверяет обязательные для запуска сервера параметры.
    pub fn validate_for_run(&self) -> Result<(), String> {
        if self.database_url.trim().is_empty() {
            return Err("DATABASE_URL must not be empty".into());
        }
        Ok(())
    }

    /// Проверяет параметры провижининга NATS. Консьюмеры очередей
    /// создают сами воркеры по своему `config.toml`.
    pub fn validate_for_provision(&self) -> Result<(), String> {
        if self.nats_replicas == 0 {
            return Err("NATS_REPLICAS must be >= 1".into());
        }
        if self.nats_jobs_max_bytes == 0 || self.nats_jobs_max_bytes < -1 {
            return Err("NATS_JOBS_MAX_BYTES must be -1 or greater than 0".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_config() -> ServerConfig {
        ServerConfig {
            http_addr: "0.0.0.0:8080".into(),
            grpc_addr: "0.0.0.0:50051".into(),
            grpc_tls_cert: String::new(),
            grpc_tls_key: String::new(),
            api_token: String::new(),
            centrifugo_url: String::new(),
            centrifugo_api_token: String::new(),
            nats_url: "nats://127.0.0.1:4222".into(),
            database_url: "postgres://localhost/test".into(),
            nats_replicas: 1,
            nats_jobs_max_bytes: -1,
            shutdown_timeout: EnvDuration(std::time::Duration::from_secs(30)),
            log_format: "json".into(),
        }
    }

    #[test]
    fn accepts_valid_provision_config() {
        assert!(valid_config().validate_for_provision().is_ok());
    }

    #[test]
    fn rejects_invalid_provision_config() {
        let mut config = valid_config();
        config.nats_replicas = 0;
        assert!(config.validate_for_provision().is_err());

        let mut config = valid_config();
        config.nats_jobs_max_bytes = 0;
        assert!(config.validate_for_provision().is_err());
    }
}
