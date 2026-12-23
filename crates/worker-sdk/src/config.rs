use common::duration::EnvDuration;
use serde::{Deserialize, Deserializer};
use std::path::Path;

/// Конфигурация воркера (plan.md, раздел 14).
///
/// Воркер разворачивается в LXC- или Docker-контейнере и читает
/// настройки из TOML-файла (`config.toml`), путь к которому передаётся
/// аргументом командной строки. Минимальный файл:
///
/// ```toml
/// nats_url = "nats://nats:4222"
/// queue = "default"
/// concurrency = 4
/// ```
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {

    /// Адрес NATS, например `nats://nats:4222`.
    pub nats_url: String,

    /// Очередь, которую обслуживает воркер (один токен NATS-субжекта).
    pub queue: String,

    /// Идентификатор воркера; если не задан — hostname контейнера.
    #[serde(default)]
    pub worker_id: String,

    /// Стрим JetStream с задачами.
    #[serde(default = "default_stream")]
    pub stream: String,

    /// Durable-консьюмер очереди; если не задан — `WORKERS_<QUEUE>`.
    #[serde(default)]
    pub consumer: String,

    /// Число одновременно выполняемых задач.
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,

    /// Время ожидания подтверждения задачи до повторной доставки.
    #[serde(default = "default_ack_wait", deserialize_with = "de_duration")]
    pub ack_wait: EnvDuration,

    /// Интервал отправки heartbeat.
    #[serde(
        default = "default_heartbeat_interval",
        deserialize_with = "de_duration"
    )]
    pub heartbeat_interval: EnvDuration,

    /// Таймаут ожидания завершения активных задач при остановке.
    #[serde(default = "default_shutdown_timeout", deserialize_with = "de_duration")]
    pub shutdown_timeout: EnvDuration,

    /// Формат логов: `json` или `pretty`.
    #[serde(default = "default_log_format")]
    pub log_format: String,
}

impl WorkerConfig {
    /// Загружает конфигурацию из TOML-файла, подставляет значения
    /// по умолчанию и валидирует результат.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref();
        let content = std::fs::read_to_string(path)
            .map_err(|e| format!("can't read config file {}: {e}", path.display()))?;
        let mut config: Self =
            toml::from_str(&content).map_err(|e| format!("invalid config file: {e}"))?;

        if config.worker_id.is_empty() {
            config.worker_id = default_worker_id();
        }
        if config.consumer.is_empty() {
            config.consumer = format!("WORKERS_{}", config.queue.to_uppercase());
        }

        config.validate()?;
        Ok(config)
    }

    /// Валидация при старте (plan.md, раздел 14).
    pub fn validate(&self) -> Result<(), String> {
        if self.concurrency < 1 {
            return Err("concurrency must be >= 1".into());
        }

        if !is_valid_queue_token(&self.queue) {
            return Err(format!(
                "queue must be a single NATS subject token without dots and spaces: {}",
                self.queue
            ));
        }
        Ok(())
    }

    /// Лимит одновременных сообщений для консьюмера JetStream —
    /// примерно 1.5x от concurrency воркера (запас на ретраи),
    /// с округлением вверх.
    pub fn consumer_limit(&self) -> Result<i64, String> {
        let concurrency =
            i64::try_from(self.concurrency).map_err(|_| "concurrency is too large".to_string())?;
        concurrency
            .checked_mul(3)
            .map(|value| value / 2 + value % 2)
            .ok_or_else(|| "concurrency is too large".to_string())
    }
}

/// Идентификатор воркера по умолчанию — hostname контейнера,
/// иначе случайный суффикс.
fn default_worker_id() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| format!("worker-{}", &uuid::Uuid::now_v7().simple().to_string()[..8]))
}

fn default_stream() -> String {
    "JOBS".into()
}

fn default_concurrency() -> usize {
    1
}

fn default_ack_wait() -> EnvDuration {
    EnvDuration(std::time::Duration::from_secs(60))
}

fn default_heartbeat_interval() -> EnvDuration {
    EnvDuration(std::time::Duration::from_secs(5))
}

fn default_shutdown_timeout() -> EnvDuration {
    EnvDuration(std::time::Duration::from_secs(30))
}

fn default_log_format() -> String {
    "json".into()
}

/// Десериализует длительность из строки вида `60s` или `60`.
fn de_duration<'de, D>(deserializer: D) -> Result<EnvDuration, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    value.parse().map_err(serde::de::Error::custom)
}

/// Проверяет, что имя очереди — один валидный токен NATS-субжекта
/// (латиница, цифры, `-` и `_`, без точек и пробелов).
fn is_valid_queue_token(queue: &str) -> bool {
    !queue.is_empty()
        && queue
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn valid_config() -> WorkerConfig {
        toml::from_str(
            r#"
            nats_url = "nats://127.0.0.1:4222"
            worker_id = "worker-1"
            queue = "default"
            "#,
        )
        .unwrap()
    }

    #[test]
    fn fills_defaults_for_minimal_config() {
        let config = valid_config();
        assert_eq!(config.stream, "JOBS");
        assert_eq!(config.consumer, "");
        assert_eq!(config.concurrency, 1);
        assert_eq!(config.ack_wait.0, Duration::from_secs(60));
        assert_eq!(config.heartbeat_interval.0, Duration::from_secs(5));
        assert_eq!(config.shutdown_timeout.0, Duration::from_secs(30));
        assert_eq!(config.log_format, "json");
    }

    #[test]
    fn parses_full_config() {
        let config: WorkerConfig = toml::from_str(
            r#"
            nats_url = "nats://nats:4222"
            worker_id = "worker-lxc-001"
            queue = "high-priority"
            stream = "JOBS"
            consumer = "WORKERS_HIGH"
            concurrency = 4
            ack_wait = "90s"
            heartbeat_interval = "10s"
            shutdown_timeout = "45"
            log_format = "pretty"
            "#,
        )
        .unwrap();
        assert_eq!(config.queue, "high-priority");
        assert_eq!(config.concurrency, 4);
        assert_eq!(config.ack_wait.0, Duration::from_secs(90));
        assert_eq!(config.shutdown_timeout.0, Duration::from_secs(45));
        assert_eq!(config.log_format, "pretty");
    }

    #[test]
    fn rejects_unknown_fields() {
        let result: Result<WorkerConfig, _> = toml::from_str(
            r#"
            nats_url = "nats://127.0.0.1:4222"
            queue = "default"
            unknown_option = 1
            "#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn load_derives_consumer_from_queue() {
        let dir = std::env::temp_dir().join(format!("worker-sdk-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(
            &path,
            r#"
            nats_url = "nats://127.0.0.1:4222"
            worker_id = "worker-1"
            queue = "high-priority"
            "#,
        )
        .unwrap();

        let config = WorkerConfig::load(&path).unwrap();
        assert_eq!(config.consumer, "WORKERS_HIGH-PRIORITY");

        std::fs::remove_dir_all(&dir).ok();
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

    #[test]
    fn calculates_consumer_limit_from_concurrency() {
        let mut config = valid_config();
        config.concurrency = 2000;
        assert_eq!(config.consumer_limit().unwrap(), 3000);

        config.concurrency = 1;
        assert_eq!(config.consumer_limit().unwrap(), 2);
    }
}
