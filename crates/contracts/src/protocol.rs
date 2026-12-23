use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Текущая версия схемы протокола. Инкрементируется при ломающих изменениях
/// формата сообщений, которыми обмениваются сервер и воркеры.
pub const SCHEMA_VERSION: u32 = 1;

/// «Конверт» задачи: сообщение, которое сервер публикует в очередь,
/// а воркер получает для выполнения.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskEnvelope {
    /// Версия схемы сообщения (см. [`SCHEMA_VERSION`]).
    pub schema_version: u32,

    /// Уникальный идентификатор задачи.
    pub id: String,

    /// Имя очереди, в которую попала задача.
    pub queue: String,

    /// Тип задачи — определяет, какой обработчик её исполнит.
    pub kind: String,

    /// Время создания задачи (RFC 3339).
    pub created_at: String,

    /// Идентификатор трассировки для сквозной наблюдаемости.
    pub trace_id: String,

    /// Произвольные входные данные задачи.
    pub payload: Value,
}

/// Событие жизненного цикла задачи, которое воркер отправляет на сервер
/// во время выполнения.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskEvent {
    /// Версия схемы сообщения (см. [`SCHEMA_VERSION`]).
    pub schema_version: u32,

    /// Уникальный идентификатор самого события.
    pub event_id: String,

    /// Идентификатор задачи, к которой относится событие.
    pub task_id: String,

    /// Тип события (старт, прогресс, завершение и т.д.).
    pub event_type: TaskEventType,

    /// Идентификатор воркера, породившего событие.
    pub worker_id: String,

    /// Идентификатор конкретного экземпляра (процесса) воркера.
    pub instance_id: String,

    /// Номер попытки выполнения задачи (начиная с 1).
    pub attempt: u32,

    /// Время возникновения события (RFC 3339).
    pub occurred_at: String,

    /// Дополнительные данные события (прогресс, ошибка и т.п.).
    pub payload: Value,
}

/// Тип события жизненного цикла задачи.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskEventType {
    /// Воркер приступил к выполнению задачи.
    #[serde(rename = "task.started")]
    Started,

    /// Промежуточный прогресс выполнения.
    #[serde(rename = "task.progress")]
    Progress,

    /// Задача будет повторена после неудачной попытки.
    #[serde(rename = "task.retrying")]
    Retrying,

    /// Задача успешно завершена.
    #[serde(rename = "task.succeeded")]
    Succeeded,

    /// Задача завершилась с ошибкой (попытки исчерпаны).
    #[serde(rename = "task.failed")]
    Failed,

    /// Воркер получил сигнал отмены задачи.
    #[serde(rename = "task.cancel_signal_received")]
    CancelSignalReceived,

    /// Оператор восстановил задачу из DLQ.
    #[serde(rename = "task.requeued")]
    Requeued,
}

/// Результат успешного выполнения задачи.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskResult {
    /// Произвольные выходные данные, возвращённые обработчиком.
    pub result: Value,
}

/// Запрос на отмену выполняющейся задачи, рассылаемый воркерам.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CancelRequest {
    /// Версия схемы сообщения (см. [`SCHEMA_VERSION`]).
    pub schema_version: u32,

    /// Идентификатор отменяемой задачи.
    pub task_id: String,

    /// Время запроса отмены (RFC 3339).
    pub requested_at: String,
}

/// Периодический сигнал «живости» от экземпляра воркера: сервер использует
/// его, чтобы отслеживать доступные мощности и отключать зависшие воркеры.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerHeartbeat {
    /// Версия схемы сообщения (см. [`SCHEMA_VERSION`]).
    pub schema_version: u32,

    /// Идентификатор воркера.
    pub worker_id: String,

    /// Идентификатор конкретного экземпляра (процесса) воркера.
    pub instance_id: String,

    /// Язык реализации воркера.
    pub language: WorkerLanguage,

    /// Очередь, которую обслуживает воркер.
    pub queue: String,

    /// Максимальное число одновременно выполняемых задач.
    pub capacity: usize,
    /// Число задач, выполняемых в данный момент.
    pub in_flight: usize,

    /// Время запуска экземпляра воркера (RFC 3339).
    pub started_at: String,

    /// Время отправки heartbeat (RFC 3339).
    pub timestamp: String,

    /// Версия кода воркера.
    pub version: String,
}

/// Язык, на котором реализован воркер.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerLanguage {
    Rust,
    Go,
}

/// Команда обновления воркера: сообщает экземплярам, откуда скачать
/// новую версию артефакта.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkerUpdate {
    /// Версия схемы сообщения (см. [`SCHEMA_VERSION`]).
    pub schema_version: u32,

    /// Версия, до которой нужно обновиться.
    pub version: String,

    /// URL, по которому доступен новый артефакт.
    pub artifact_url: String,

    /// SHA-256 контрольная сумма артефакта для проверки целостности.
    pub sha256: String,

    /// Очередь, к которой применяется обновление (все, если не указано).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,

    /// Язык воркеров, к которым применяется обновление (все, если не указано).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<WorkerLanguage>,
}
