use contracts::task_cluster::v1::{TaskState as GrpcTaskState, WorkerState as GrpcWorkerState};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::FromRow;
use std::fmt::{Display, Formatter};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use uuid::Uuid;

pub type AppResult<T> = Result<T, AppError>;

/// Доменная ошибка приложения; вариант определяет HTTP/gRPC-статус ответа.
#[derive(Debug)]
pub enum AppError {
    /// Невалидный запрос клиента (400 / invalid_argument).
    Invalid(String),
    /// Ресурс не найден (404 / not_found).
    NotFound(String),
    /// Конфликт состояния (409 / failed_precondition).
    Conflict(String),
    /// Внутренняя ошибка (500 / unavailable).
    Internal(String),
}

impl Display for AppError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message)
            | Self::NotFound(message)
            | Self::Conflict(message)
            | Self::Internal(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for AppError {}

impl From<sqlx::Error> for AppError {
    fn from(error: sqlx::Error) -> Self {
        Self::Internal(error.to_string())
    }
}

impl From<serde_json::Error> for AppError {
    fn from(error: serde_json::Error) -> Self {
        Self::Internal(error.to_string())
    }
}

impl From<time::error::Format> for AppError {
    fn from(error: time::error::Format) -> Self {
        Self::Internal(error.to_string())
    }
}

impl<T> From<async_nats::error::Error<T>> for AppError
where
    T: Clone + std::fmt::Debug + Display + PartialEq,
{
    fn from(error: async_nats::error::Error<T>) -> Self {
        Self::Internal(error.to_string())
    }
}

impl From<sqlx::migrate::MigrateError> for AppError {
    fn from(error: sqlx::migrate::MigrateError) -> Self {
        Self::Internal(error.to_string())
    }
}

impl From<Box<dyn std::error::Error + Send + Sync>> for AppError {
    fn from(error: Box<dyn std::error::Error + Send + Sync>) -> Self {
        Self::Internal(error.to_string())
    }
}

/// Состояние жизненного цикла задачи.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TaskState {
    Pending,
    Running,
    Retry,
    Succeeded,
    Failed,
    Archived,
}

impl TaskState {
    /// Строковое представление для записи в БД.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Retry => "retry",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Archived => "archived",
        }
    }

    /// Парсит строковый статус из БД/запроса.
    pub fn parse(value: &str) -> AppResult<Self> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "retry" => Ok(Self::Retry),
            "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed),
            "archived" => Ok(Self::Archived),
            _ => Err(AppError::Invalid(format!("unknown task status: {value}"))),
        }
    }

    /// Терминальный ли статус: после него задача уже не меняет состояние.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Archived)
    }

    /// Конвертирует в gRPC-представление статуса.
    pub fn to_grpc(self) -> GrpcTaskState {
        match self {
            Self::Pending => GrpcTaskState::Pending,
            Self::Running => GrpcTaskState::Running,
            Self::Retry => GrpcTaskState::Retry,
            Self::Succeeded => GrpcTaskState::Succeeded,
            Self::Failed => GrpcTaskState::Failed,
            Self::Archived => GrpcTaskState::Archived,
        }
    }

    /// Конвертирует числовой gRPC-код статуса; `Unspecified` и
    /// неизвестные значения дают ошибку `Invalid`.
    pub fn from_grpc(value: i32) -> AppResult<Self> {
        match GrpcTaskState::try_from(value).unwrap_or(GrpcTaskState::Unspecified) {
            GrpcTaskState::Pending => Ok(Self::Pending),
            GrpcTaskState::Running => Ok(Self::Running),
            GrpcTaskState::Retry => Ok(Self::Retry),
            GrpcTaskState::Succeeded => Ok(Self::Succeeded),
            GrpcTaskState::Failed => Ok(Self::Failed),
            GrpcTaskState::Archived => Ok(Self::Archived),
            _ => Err(AppError::Invalid("task status is required".into())),
        }
    }
}

/// Входные данные для постановки задачи в очередь.
#[derive(Debug, Clone, Serialize)]
pub struct TaskSubmission {
    pub queue: String,
    pub kind: String,
    pub payload: Value,
    pub idempotency_key: Option<String>,
}

/// Подтверждение приёма задачи (или запроса на отмену).
#[derive(Debug, Clone, Serialize)]
pub struct TaskAccepted {
    pub task_id: String,
    pub status: TaskState,
}

/// Полный статус задачи для отдачи клиентам API.
#[derive(Debug, Clone, Serialize)]
pub struct TaskStatus {
    pub task_id: String,
    pub queue: String,
    pub kind: String,
    pub status: TaskState,
    pub attempts: i32,
    pub worker_id: Option<String>,
    pub result: Option<Value>,
    pub last_error: Option<String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub updated_at: String,
}

/// Строка таблицы `tasks` в том виде, как она хранится в PostgreSQL.
#[derive(Debug, FromRow)]
pub struct TaskRecord {
    pub id: Uuid,
    pub idempotency_key: Option<String>,
    pub queue: String,
    pub kind: String,
    pub schema_version: i32,
    pub payload: Value,
    pub status: String,
    pub attempts: i32,
    pub worker_id: Option<String>,
    pub result: Option<Value>,
    pub last_error: Option<String>,
    pub created_at: OffsetDateTime,
    pub started_at: Option<OffsetDateTime>,
    pub finished_at: Option<OffsetDateTime>,
    pub updated_at: OffsetDateTime,
}

impl TaskRecord {
    /// Конвертирует запись БД в публичный статус задачи,
    /// форматируя временные метки в RFC 3339.
    pub fn into_status(self) -> AppResult<TaskStatus> {
        Ok(TaskStatus {
            task_id: self.id.to_string(),
            queue: self.queue,
            kind: self.kind,
            status: TaskState::parse(&self.status)?,
            attempts: self.attempts,
            worker_id: self.worker_id,
            result: self.result,
            last_error: self.last_error,
            created_at: self.created_at.format(&Rfc3339)?,
            started_at: format_optional_time(self.started_at)?,
            finished_at: format_optional_time(self.finished_at)?,
            updated_at: self.updated_at.format(&Rfc3339)?,
        })
    }
}

/// Фильтр выборки задач с курсорной пагинацией.
#[derive(Debug, Default)]
pub struct TaskFilter {
    pub queue: Option<String>,
    pub status: Option<TaskState>,
    pub kind: Option<String>,
    pub cursor: Option<String>,
    pub limit: u32,
}

/// Страница задач с курсором следующей страницы.
#[derive(Debug, Serialize)]
pub struct TaskPage {
    pub tasks: Vec<TaskStatus>,
    pub next_cursor: Option<String>,
}

/// Статус воркера по данным его последнего heartbeat'а.
#[derive(Debug, Clone, Serialize)]
pub struct WorkerStatus {
    pub worker_id: String,
    pub instance_id: String,
    pub language: String,
    pub queue: String,
    pub capacity: usize,
    pub in_flight: usize,
    pub started_at: String,
    pub last_heartbeat_at: String,
    pub version: String,
    pub status: WorkerState,
    pub artifact_sha256: Option<String>,
}

/// Доступность воркера по свежести его heartbeat'а.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerState {
    Online,
    Offline,
}

impl WorkerState {
    /// Конвертирует в gRPC-представление состояния.
    pub fn to_grpc(self) -> GrpcWorkerState {
        match self {
            Self::Online => GrpcWorkerState::Online,
            Self::Offline => GrpcWorkerState::Offline,
        }
    }
}

/// Прогресс rollout'а обновления воркеров до целевой версии.
#[derive(Debug, Clone, Serialize)]
pub struct RolloutProgress {
    pub target_version: String,
    pub total: u32,
    pub updated: u32,
}

/// Список воркеров вместе с прогрессом текущего rollout'а.
#[derive(Debug, Clone, Serialize)]
pub struct WorkerList {
    pub workers: Vec<WorkerStatus>,
    pub rollout: Option<RolloutProgress>,
}

/// Параметры команды обновления воркеров.
#[derive(Debug, Clone)]
pub struct WorkerUpdateRequest {
    pub worker_id: Option<String>,
    pub version: String,
    pub artifact_url: String,
    pub sha256: String,
    pub queue: Option<String>,
    pub language: Option<String>,
}

/// Результат рассылки команды обновления одному воркеру.
#[derive(Debug, Clone, Serialize)]
pub struct WorkerUpdateResult {
    pub worker_id: String,
    pub accepted: bool,
    pub error: Option<String>,
}

/// Форматирует опциональную метку времени в RFC 3339.
pub fn format_optional_time(value: Option<OffsetDateTime>) -> AppResult<Option<String>> {
    value
        .map(|timestamp| timestamp.format(&Rfc3339).map_err(AppError::from))
        .transpose()
}

/// Текущее время в UTC в формате RFC 3339.
pub fn now_rfc3339() -> AppResult<String> {
    Ok(OffsetDateTime::now_utc().format(&Rfc3339)?)
}

/// Проверяет, что имя очереди — один валидный токен NATS-субжекта
/// (латиница, цифры, `-` и `_`).
pub fn is_valid_queue(queue: &str) -> bool {
    !queue.is_empty()
        && queue
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

/// Валидирует заявку на постановку задачи: имя очереди, непустой тип,
/// payload — JSON-объект, непустой ключ идемпотентности.
pub fn validate_submission(submission: &TaskSubmission) -> AppResult<()> {
    if !is_valid_queue(&submission.queue) {
        return Err(AppError::Invalid(
            "queue must be one NATS subject token".into(),
        ));
    }
    if submission.kind.trim().is_empty() {
        return Err(AppError::Invalid("kind must not be empty".into()));
    }
    if !submission.payload.is_object() {
        return Err(AppError::Invalid("payload must be a JSON object".into()));
    }
    if let Some(key) = &submission.idempotency_key
        && key.trim().is_empty()
    {
        return Err(AppError::Invalid(
            "idempotency key must not be empty".into(),
        ));
    }
    Ok(())
}
