use common::duration::EnvDuration;
use serde::{Deserialize, Deserializer};
use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;

/// Настройки одной очереди воркера.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueConfig {
    /// Имя очереди — один NATS subject token.
    pub queue: String,

    /// Максимальное число одновременно выполняемых задач очереди.
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,

    /// Явное имя durable consumer; пустое значение формируется из очереди.
    #[serde(default)]
    pub consumer: String,
}

impl QueueConfig {
    /// Создаёт настройки очереди с consumer по умолчанию.
    pub fn new(queue: impl Into<String>, concurrency: usize) -> Self {
        Self {
            queue: queue.into(),
            concurrency,
            consumer: String::new(),
        }
    }

    /// Возвращает явный consumer или формирует `WORKERS_<QUEUE>`.
    pub fn consumer_name(&self) -> String {
        if self.consumer.is_empty() {
            format!("WORKERS_{}", self.queue.to_uppercase())
        } else {
            self.consumer.clone()
        }
    }

    /// Вычисляет consumer limits как `ceil(1.5 * concurrency)` с проверкой переполнения.
    pub fn consumer_limit(&self) -> Result<i64, String> {
        let concurrency =
            i64::try_from(self.concurrency).map_err(|_| "concurrency is too large".to_string())?;
        concurrency
            .checked_mul(3)
            .map(|value| value / 2 + value % 2)
            .ok_or_else(|| "concurrency is too large".to_string())
    }
}

/// Конфигурация воркера, загружаемая из TOML и переменных окружения.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    /// Список адресов NATS через запятую.
    pub nats_url: String,

    /// Основная очередь в профиле одной очереди на процесс.
    #[serde(default = "default_queue")]
    pub queue: String,

    /// Стабильный идентификатор воркера; по умолчанию hostname.
    #[serde(default)]
    pub worker_id: String,

    /// JetStream stream с задачами.
    #[serde(default = "default_stream")]
    pub stream: String,

    /// Consumer основной очереди; пустое значение формируется автоматически.
    #[serde(default)]
    pub consumer: String,

    /// Конкурентность основной очереди.
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,

    /// Независимые настройки нескольких очередей вместо основной.
    #[serde(default)]
    pub queues: Vec<QueueConfig>,

    /// Разрешает создавать отсутствующий consumer; в production отключается.
    #[serde(default = "default_create_consumer")]
    pub create_consumer: bool,

    /// Путь файла запроса для внешнего systemd self-update service.
    #[serde(default)]
    pub update_request_path: String,

    /// Время аренды задачи без `Progress`.
    #[serde(default = "default_ack_wait", deserialize_with = "de_duration")]
    pub ack_wait: EnvDuration,

    /// Интервал отправки heartbeat.
    #[serde(
        default = "default_heartbeat_interval",
        deserialize_with = "de_duration"
    )]
    pub heartbeat_interval: EnvDuration,

    /// Время graceful drain активных задач.
    #[serde(default = "default_shutdown_timeout", deserialize_with = "de_duration")]
    pub shutdown_timeout: EnvDuration,

    /// Формат журналов воркера.
    #[serde(default = "default_log_format")]
    pub log_format: String,

    /// Версия бинарника, передаваемая в heartbeat.
    #[serde(default = "default_version")]
    pub version: String,
}

impl Default for WorkerConfig {
    /// Создаёт локальную конфигурацию с очередью `default`.
    fn default() -> Self {
        Self {
            nats_url: "nats://127.0.0.1:4222".into(),
            queue: default_queue(),
            worker_id: default_worker_id(),
            stream: default_stream(),
            consumer: String::new(),
            concurrency: default_concurrency(),
            queues: Vec::new(),
            create_consumer: default_create_consumer(),
            update_request_path: String::new(),
            ack_wait: default_ack_wait(),
            heartbeat_interval: default_heartbeat_interval(),
            shutdown_timeout: default_shutdown_timeout(),
            log_format: default_log_format(),
            version: default_version(),
        }
    }
}

impl WorkerConfig {
    /// Загружает TOML, применяет ENV-overrides, заполняет defaults и валидирует результат.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref();
        let content = std::fs::read_to_string(path)
            .map_err(|e| format!("can't read config file {}: {e}", path.display()))?;
        let mut config: Self =
            toml::from_str(&content).map_err(|e| format!("invalid config file: {e}"))?;
        config.apply_environment()?;

        if config.worker_id.is_empty() {
            config.worker_id = default_worker_id();
        }
        if config.queues.is_empty() && config.consumer.is_empty() {
            config.consumer = format!("WORKERS_{}", config.queue.to_uppercase());
        }
        config.validate()?;
        Ok(config)
    }

    /// Применяет поддерживаемые переменные окружения к настройкам TOML.
    fn apply_environment(&mut self) -> Result<(), String> {
        if let Some(value) = nonempty_env("NATS_URL") {
            self.nats_url = value;
        }
        if let Some(value) = nonempty_env("WORKER_ID") {
            self.worker_id = value;
        }
        if let Some(value) = nonempty_env("WORKER_QUEUE") {
            if !self.queues.is_empty() {
                return Err("WORKER_QUEUE cannot be combined with [[queues]]".into());
            }
            self.queue = value;
            self.consumer.clear();
        }
        if let Some(value) = nonempty_env("WORKER_CONCURRENCY") {
            self.concurrency = value
                .parse()
                .map_err(|_| "WORKER_CONCURRENCY must be an integer".to_string())?;
        }
        if let Some(value) = nonempty_env("WORKER_VERSION") {
            self.version = value;
        }
        if let Some(value) = nonempty_env("WORKER_SHUTDOWN_TIMEOUT") {
            self.shutdown_timeout = value.parse()?;
        }
        if let Some(value) = nonempty_env("WORKER_UPDATE_REQUEST_PATH") {
            self.update_request_path = value;
        }
        if let Some(value) = nonempty_env("WORKER_CREATE_CONSUMER") {
            self.create_consumer = match value.as_str() {
                "true" | "1" => true,
                "false" | "0" => false,
                _ => return Err("WORKER_CREATE_CONSUMER must be true or false".into()),
            };
        }
        Ok(())
    }

    /// Возвращает список очередей, преобразуя legacy-поля в один `QueueConfig`.
    pub fn resolved_queues(&self) -> Vec<QueueConfig> {
        if self.queues.is_empty() {
            vec![QueueConfig {
                queue: self.queue.clone(),
                concurrency: self.concurrency,
                consumer: self.consumer.clone(),
            }]
        } else {
            self.queues.clone()
        }
    }

    /// Суммирует конкурентность очередей с проверкой переполнения.
    pub fn total_concurrency(&self) -> Result<usize, String> {
        self.resolved_queues()
            .iter()
            .try_fold(0usize, |total, queue| {
                total
                    .checked_add(queue.concurrency)
                    .ok_or_else(|| "total concurrency is too large".to_string())
            })
    }

    /// Проверяет адреса, идентификаторы, лимиты и уникальность очередей.
    pub fn validate(&self) -> Result<(), String> {
        if self.nats_url.trim().is_empty() {
            return Err("nats_url must not be empty".into());
        }
        if !is_valid_token(&self.worker_id) {
            return Err("worker_id must be a single non-empty NATS subject token".into());
        }
        if !is_valid_resource_name(&self.stream) {
            return Err("stream contains invalid characters".into());
        }
        if self.ack_wait.0.is_zero() {
            return Err("ack_wait must be greater than zero".into());
        }
        if self.heartbeat_interval.0.is_zero() {
            return Err("heartbeat_interval must be greater than zero".into());
        }
        if self.shutdown_timeout.0.is_zero() {
            return Err("shutdown_timeout must be greater than zero".into());
        }
        if self.version.trim().is_empty() {
            return Err("version must not be empty".into());
        }
        if !self.update_request_path.is_empty()
            && !Path::new(&self.update_request_path).is_absolute()
        {
            return Err("update_request_path must be absolute".into());
        }

        let queues = self.resolved_queues();
        if queues.is_empty() {
            return Err("at least one queue is required".into());
        }
        let mut queue_names = HashSet::new();
        let mut consumer_names = HashSet::new();
        for queue in queues {
            if queue.concurrency < 1 {
                return Err(format!(
                    "concurrency for queue {} must be >= 1",
                    queue.queue
                ));
            }
            if !is_valid_token(&queue.queue) {
                return Err(format!(
                    "queue must be a single NATS subject token without dots and spaces: {}",
                    queue.queue
                ));
            }
            let consumer = queue.consumer_name();
            if !is_valid_resource_name(&consumer) {
                return Err(format!("consumer contains invalid characters: {consumer}"));
            }
            queue.consumer_limit()?;
            if !queue_names.insert(queue.queue.clone()) {
                return Err(format!("duplicate queue: {}", queue.queue));
            }
            if !consumer_names.insert(consumer.clone()) {
                return Err(format!("duplicate consumer: {consumer}"));
            }
        }
        self.total_concurrency()?;
        Ok(())
    }

    /// Вычисляет consumer limit для legacy-полей основной очереди.
    pub fn consumer_limit(&self) -> Result<i64, String> {
        QueueConfig {
            queue: self.queue.clone(),
            concurrency: self.concurrency,
            consumer: self.consumer.clone(),
        }
        .consumer_limit()
    }
}

/// Возвращает непустое значение переменной окружения.
fn nonempty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

/// Формирует worker ID из hostname или случайного UUID-суффикса.
fn default_worker_id() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .filter(|value| is_valid_token(value))
        .unwrap_or_else(|| format!("worker-{}", &uuid::Uuid::now_v7().simple().to_string()[..8]))
}

/// Берёт версию из `WORKER_VERSION` или метаданных сборки.
fn default_version() -> String {
    std::env::var("WORKER_VERSION")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| env!("CARGO_PKG_VERSION").into())
}

/// Возвращает стандартный stream задач `JOBS`.
fn default_stream() -> String {
    "JOBS".into()
}

/// Возвращает очередь `default` для локального запуска.
fn default_queue() -> String {
    "default".into()
}

/// Возвращает безопасную конкурентность 1.
fn default_concurrency() -> usize {
    1
}

/// Разрешает создание consumer в локальном профиле по умолчанию.
fn default_create_consumer() -> bool {
    true
}

/// Возвращает стандартное время аренды задачи 60 секунд.
fn default_ack_wait() -> EnvDuration {
    EnvDuration(Duration::from_secs(60))
}

/// Возвращает стандартный интервал heartbeat 5 секунд.
fn default_heartbeat_interval() -> EnvDuration {
    EnvDuration(Duration::from_secs(5))
}

/// Возвращает стандартный graceful shutdown timeout 30 секунд.
fn default_shutdown_timeout() -> EnvDuration {
    EnvDuration(Duration::from_secs(30))
}

/// Включает JSON-журналы по умолчанию.
fn default_log_format() -> String {
    "json".into()
}

/// Десериализует строковую длительность TOML в `EnvDuration`.
fn de_duration<'de, D>(deserializer: D) -> Result<EnvDuration, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    value.parse().map_err(serde::de::Error::custom)
}

/// Проверяет, что строка является одним безопасным NATS subject token.
fn is_valid_token(value: &str) -> bool {
    !value.is_empty()
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

/// Проверяет имя stream или consumer на отсутствие служебных символов.
fn is_valid_resource_name(value: &str) -> bool {
    !value.is_empty()
        && !value
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '.' | '*' | '>' | '/' | '\\'))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Создаёт минимальную валидную конфигурацию для unit-тестов.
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
    /// Проверяет заполнение defaults для минимального TOML.
    fn fills_defaults_for_minimal_config() {
        let config = valid_config();
        assert_eq!(config.stream, "JOBS");
        assert_eq!(config.consumer, "");
        assert_eq!(config.concurrency, 1);
        assert_eq!(config.ack_wait.0, Duration::from_secs(60));
        assert_eq!(config.heartbeat_interval.0, Duration::from_secs(5));
        assert_eq!(config.shutdown_timeout.0, Duration::from_secs(30));
        assert_eq!(config.log_format, "json");
        assert!(config.create_consumer);
        assert!(config.update_request_path.is_empty());
        assert!(!config.version.is_empty());
    }

    #[test]
    /// Проверяет независимые consumer names и limits нескольких очередей.
    fn parses_multiple_queues_with_independent_limits() {
        let config: WorkerConfig = toml::from_str(
            r#"
            nats_url = "nats://nats:4222"
            worker_id = "worker-lxc-001"

            [[queues]]
            queue = "critical"
            concurrency = 2
            consumer = "WORKERS_CRITICAL"

            [[queues]]
            queue = "batch"
            concurrency = 7
            "#,
        )
        .unwrap();
        config.validate().unwrap();
        let queues = config.resolved_queues();
        assert_eq!(queues.len(), 2);
        assert_eq!(queues[0].consumer_limit().unwrap(), 3);
        assert_eq!(queues[1].consumer_name(), "WORKERS_BATCH");
        assert_eq!(queues[1].consumer_limit().unwrap(), 11);
        assert_eq!(config.total_concurrency().unwrap(), 9);
    }

    #[test]
    /// Проверяет отклонение повторяющихся очередей и consumer names.
    fn rejects_duplicate_queues_and_consumers() {
        let mut config = valid_config();
        config.queues = vec![QueueConfig::new("one", 1), QueueConfig::new("one", 2)];
        assert!(config.validate().is_err());

        config.queues = vec![
            QueueConfig {
                queue: "one".into(),
                concurrency: 1,
                consumer: "SHARED".into(),
            },
            QueueConfig {
                queue: "two".into(),
                concurrency: 1,
                consumer: "SHARED".into(),
            },
        ];
        assert!(config.validate().is_err());
    }

    #[test]
    /// Проверяет, что неизвестные поля TOML вызывают ошибку.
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
    /// Проверяет вычисление worker ID и consumer при загрузке файла.
    fn load_derives_worker_and_consumer_defaults() {
        let dir = std::env::temp_dir().join(format!(
            "worker-sdk-test-{}-{}",
            std::process::id(),
            uuid::Uuid::now_v7()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(
            &path,
            r#"
            nats_url = "nats://127.0.0.1:4222"
            queue = "high-priority"
            "#,
        )
        .unwrap();

        let config = WorkerConfig::load(&path).unwrap();
        assert_eq!(config.consumer, "WORKERS_HIGH-PRIORITY");
        assert!(!config.worker_id.is_empty());

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    /// Проверяет допустимые и запрещённые символы в queue и worker ID.
    fn validates_queue_and_worker_tokens() {
        assert!(is_valid_token("default"));
        assert!(is_valid_token("high-priority_1"));
        assert!(!is_valid_token("has.dot"));
        assert!(!is_valid_token("has space"));
        assert!(!is_valid_token(""));

        let mut config = valid_config();
        config.worker_id.clear();
        assert!(config.validate().is_err());
    }

    #[test]
    /// Проверяет отклонение нулевой конкурентности и длительностей.
    fn rejects_zero_concurrency_and_durations() {
        let mut config = valid_config();
        config.concurrency = 0;
        assert!(config.validate().is_err());

        let mut config = valid_config();
        config.heartbeat_interval = EnvDuration(Duration::ZERO);
        assert!(config.validate().is_err());
    }

    #[test]
    /// Проверяет расчёт limits из legacy-поля `concurrency`.
    fn calculates_legacy_consumer_limit_from_concurrency() {
        let mut config = valid_config();
        config.concurrency = 2000;
        assert_eq!(config.consumer_limit().unwrap(), 3000);

        config.concurrency = 1;
        assert_eq!(config.consumer_limit().unwrap(), 2);
    }
}
