use common::duration::EnvDuration;
use envconfig::Envconfig;
use envro::load_dotenv_in_env_vars;
use std::env;

/// Конфигурация сервера (plan.md, раздел 14).
#[derive(Envconfig, Debug, Clone)]
pub struct ServerConfig {
    /// Адрес публичного HTTP API.
    #[envconfig(from = "SERVER_HTTP_ADDR", default = "0.0.0.0:8080")]
    pub http_addr: String,

    /// Адрес gRPC API для SDK.
    #[envconfig(from = "SERVER_GRPC_ADDR", default = "0.0.0.0:50051")]
    pub grpc_addr: String,

    /// Путь к TLS-сертификату gRPC.
    #[envconfig(from = "SERVER_GRPC_TLS_CERT", default = "")]
    pub grpc_tls_cert: String,

    /// Путь к закрытому ключу TLS-сертификата gRPC.
    #[envconfig(from = "SERVER_GRPC_TLS_KEY", default = "")]
    pub grpc_tls_key: String,

    /// Максимальный размер входящего gRPC-сообщения в байтах.
    #[envconfig(from = "SERVER_GRPC_MAX_DECODING_MESSAGE_SIZE", default = "4194304")]
    pub grpc_max_decoding_message_size: usize,

    /// Максимальный размер исходящего gRPC-сообщения в байтах.
    #[envconfig(from = "SERVER_GRPC_MAX_ENCODING_MESSAGE_SIZE", default = "4194304")]
    pub grpc_max_encoding_message_size: usize,

    /// Максимальное число одновременных HTTP/2 streams на соединение.
    #[envconfig(from = "SERVER_GRPC_MAX_CONCURRENT_STREAMS", default = "256")]
    pub grpc_max_concurrent_streams: u32,

    /// Максимальное время жизни одного `Watch`-stream.
    #[envconfig(from = "SERVER_GRPC_STREAM_TIMEOUT", default = "1h")]
    pub grpc_stream_timeout: EnvDuration,

    /// Статический bearer-токен REST и gRPC API.
    #[envconfig(from = "SERVER_API_TOKEN", default = "")]
    pub api_token: String,

    /// WebSocket URL сервера Centrifugo.
    #[envconfig(from = "CENTRIFUGO_URL", default = "")]
    pub centrifugo_url: String,

    /// Токен подключения к Centrifugo.
    #[envconfig(from = "CENTRIFUGO_API_TOKEN", default = "")]
    pub centrifugo_api_token: String,

    /// Список адресов NATS через запятую.
    #[envconfig(from = "NATS_URL", default = "nats://127.0.0.1:4222")]
    pub nats_url: String,

    /// Строка подключения к PostgreSQL.
    #[envconfig(from = "DATABASE_URL", default = "")]
    pub database_url: String,

    /// Число реплик создаваемых JetStream-ресурсов.
    #[envconfig(from = "NATS_REPLICAS", default = "1")]
    pub nats_replicas: usize,

    /// Максимальный размер stream `JOBS`; `-1` снимает ограничение.
    #[envconfig(from = "NATS_JOBS_MAX_BYTES", default = "-1")]
    pub nats_jobs_max_bytes: i64,

    /// Очереди и суммарные ёмкости в формате `queue:capacity` через запятую.
    #[envconfig(from = "NATS_QUEUES", default = "")]
    pub nats_queues: String,

    /// Время ожидания завершения сервера после сигнала остановки.
    #[envconfig(from = "SHUTDOWN_TIMEOUT", default = "30s")]
    pub shutdown_timeout: EnvDuration,

    /// Формат структурированных журналов.
    #[envconfig(from = "LOG_FORMAT", default = "json")]
    pub log_format: String,
}

/// Очередь и суммарная конкурентность всех её воркеров.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueCapacity {
    /// Имя очереди — один NATS subject token.
    pub queue: String,
    /// Сумма `concurrency` всех реплик очереди.
    pub capacity: usize,
}

impl QueueCapacity {
    /// Формирует имя durable consumer для очереди.
    pub fn consumer_name(&self) -> String {
        format!("WORKERS_{}", self.queue.to_uppercase())
    }

    /// Вычисляет `max_ack_pending` и `max_waiting` как `ceil(1.5 * capacity)`.
    pub fn consumer_limit(&self) -> Result<i64, String> {
        let capacity =
            i64::try_from(self.capacity).map_err(|_| "queue capacity is too large".to_string())?;
        capacity
            .checked_mul(3)
            .map(|value| value / 2 + value % 2)
            .ok_or_else(|| "queue capacity is too large".to_string())
    }
}

/// Разбирает `NATS_QUEUES` в записи `queue:capacity` и валидирует каждую запись.
pub fn parse_queue_capacities(value: &str) -> Result<Vec<QueueCapacity>, String> {
    value
        .split(',')
        .filter(|entry| !entry.trim().is_empty())
        .map(|entry| {
            let (queue, capacity) = entry.trim().split_once(':').ok_or_else(|| {
                format!("invalid NATS_QUEUES entry: {entry}; expected queue:capacity")
            })?;
            let queue = queue.trim();
            if queue.is_empty()
                || !queue
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
            {
                return Err(format!("invalid queue in NATS_QUEUES: {queue}"));
            }
            let capacity = capacity
                .trim()
                .parse::<usize>()
                .ok()
                .filter(|capacity| *capacity > 0)
                .ok_or_else(|| format!("capacity for queue {queue} must be >= 1"))?;
            let queue = QueueCapacity {
                queue: queue.into(),
                capacity,
            };
            queue.consumer_limit()?;
            Ok(queue)
        })
        .collect()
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
        if self.grpc_tls_cert.is_empty() != self.grpc_tls_key.is_empty() {
            return Err("SERVER_GRPC_TLS_CERT and SERVER_GRPC_TLS_KEY must be set together".into());
        }
        if self.grpc_max_decoding_message_size == 0 || self.grpc_max_encoding_message_size == 0 {
            return Err("gRPC message size limits must be greater than zero".into());
        }
        if self.grpc_max_concurrent_streams == 0 {
            return Err("SERVER_GRPC_MAX_CONCURRENT_STREAMS must be greater than zero".into());
        }
        if self.grpc_stream_timeout.0.is_zero() {
            return Err("SERVER_GRPC_STREAM_TIMEOUT must be greater than zero".into());
        }
        Ok(())
    }

    /// Проверяет репликацию, размер `JOBS` и список очередей перед provision.
    pub fn validate_for_provision(&self) -> Result<(), String> {
        if self.nats_replicas == 0 {
            return Err("NATS_REPLICAS must be >= 1".into());
        }
        if self.nats_jobs_max_bytes == 0 || self.nats_jobs_max_bytes < -1 {
            return Err("NATS_JOBS_MAX_BYTES must be -1 or greater than 0".into());
        }
        parse_queue_capacities(&self.nats_queues)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Создаёт валидную конфигурацию сервера для unit-тестов.
    fn valid_config() -> ServerConfig {
        ServerConfig {
            http_addr: "0.0.0.0:8080".into(),
            grpc_addr: "0.0.0.0:50051".into(),
            grpc_tls_cert: String::new(),
            grpc_tls_key: String::new(),
            grpc_max_decoding_message_size: 4 * 1024 * 1024,
            grpc_max_encoding_message_size: 4 * 1024 * 1024,
            grpc_max_concurrent_streams: 256,
            grpc_stream_timeout: EnvDuration(std::time::Duration::from_secs(3600)),
            api_token: String::new(),
            centrifugo_url: String::new(),
            centrifugo_api_token: String::new(),
            nats_url: "nats://127.0.0.1:4222".into(),
            database_url: "postgres://localhost/test".into(),
            nats_replicas: 1,
            nats_jobs_max_bytes: -1,
            nats_queues: String::new(),
            shutdown_timeout: EnvDuration(std::time::Duration::from_secs(30)),
            log_format: "json".into(),
        }
    }

    #[test]
    /// Проверяет принятие валидных параметров provision.
    fn accepts_valid_provision_config() {
        assert!(valid_config().validate_for_provision().is_ok());
    }

    #[test]
    /// Проверяет отклонение нулевых replicas и недопустимого размера `JOBS`.
    fn rejects_invalid_provision_config() {
        let mut config = valid_config();
        config.nats_replicas = 0;
        assert!(config.validate_for_provision().is_err());

        let mut config = valid_config();
        config.nats_jobs_max_bytes = 0;
        assert!(config.validate_for_provision().is_err());
    }
}
