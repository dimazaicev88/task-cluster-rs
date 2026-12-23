use common::duration::EnvDuration;
use envconfig::Envconfig;
use envro::load_dotenv_in_env_vars;
use std::env;

/// Конфигурация одной очереди для провижининга в NATS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueConfig {
    pub name: String,
    /// Суммарная ёмкость очереди по всем воркерам.
    pub total_capacity: i64,
}

impl QueueConfig {
    /// Лимит одновременных сообщений для консьюмера JetStream —
    /// примерно 1.5x от суммарной ёмкости (запас на ретраи),
    /// с округлением вверх. Ошибка при нулевой или слишком
    /// большой ёмкости.
    pub fn consumer_limit(&self) -> Result<i64, String> {
        if self.total_capacity <= 0 {
            return Err(format!("queue {} capacity must be >= 1", self.name));
        }

        self.total_capacity
            .checked_mul(3)
            .map(|value| value / 2 + value % 2)
            .ok_or_else(|| format!("queue {} capacity is too large", self.name))
    }
}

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

    #[envconfig(from = "PROVISION_QUEUES", default = "default:2000")]
    pub provision_queues: String,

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

    /// Проверяет параметры провижининга NATS и возвращает
    /// распарсенный список очередей из `PROVISION_QUEUES`.
    pub fn validate_for_provision(&self) -> Result<Vec<QueueConfig>, String> {
        if self.nats_replicas == 0 {
            return Err("NATS_REPLICAS must be >= 1".into());
        }
        if self.nats_jobs_max_bytes == 0 || self.nats_jobs_max_bytes < -1 {
            return Err("NATS_JOBS_MAX_BYTES must be -1 or greater than 0".into());
        }
        parse_queue_configs(&self.provision_queues)
    }
}

/// Парсит `PROVISION_QUEUES` формата `name:capacity[,name:capacity...]`.
/// Отклоняет пустые значения, невалидные имена, дубликаты и
/// ёмкость меньше 1.
fn parse_queue_configs(value: &str) -> Result<Vec<QueueConfig>, String> {
    let mut queues = Vec::new();

    for entry in value.split(',') {
        let (name, capacity) = entry.split_once(':').ok_or_else(|| {
            format!("invalid PROVISION_QUEUES entry: {entry}; expected NAME:CAPACITY")
        })?;

        let name = name.trim();
        if !is_valid_queue_token(name) {
            return Err(format!("invalid queue name in PROVISION_QUEUES: {name}"));
        }
        if queues.iter().any(|queue: &QueueConfig| queue.name == name) {
            return Err(format!("duplicate queue in PROVISION_QUEUES: {name}"));
        }

        let total_capacity = capacity
            .trim()
            .parse::<i64>()
            .map_err(|_| format!("invalid capacity for queue {name}"))?;
        if total_capacity < 1 {
            return Err(format!("capacity for queue {name} must be >= 1"));
        }

        queues.push(QueueConfig {
            name: name.into(),
            total_capacity,
        });
    }

    if queues.is_empty() {
        return Err("PROVISION_QUEUES must contain at least one queue".into());
    }
    Ok(queues)
}

/// Проверяет, что имя очереди — один валидный токен NATS-субжекта.
fn is_valid_queue_token(queue: &str) -> bool {
    !queue.is_empty()
        && queue
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multiple_queue_capacities() {
        let queues = parse_queue_configs("default:2000, high-priority:4").unwrap();
        assert_eq!(
            queues,
            vec![
                QueueConfig {
                    name: "default".into(),
                    total_capacity: 2000,
                },
                QueueConfig {
                    name: "high-priority".into(),
                    total_capacity: 4,
                },
            ]
        );
    }

    #[test]
    fn rejects_invalid_queue_configs() {
        for value in [
            "",
            "default",
            "default:0",
            "two.tokens:1",
            "default:1,default:2",
        ] {
            assert!(parse_queue_configs(value).is_err(), "accepted {value}");
        }
    }

    #[test]
    fn calculates_consumer_limits_from_total_capacity() {
        let queue = QueueConfig {
            name: "default".into(),
            total_capacity: 2000,
        };
        assert_eq!(queue.consumer_limit().unwrap(), 3000);

        let queue = QueueConfig {
            name: "small".into(),
            total_capacity: 1,
        };
        assert_eq!(queue.consumer_limit().unwrap(), 2);
    }
}
