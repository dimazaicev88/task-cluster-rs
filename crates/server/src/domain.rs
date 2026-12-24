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
    /// Выводит текст доменной ошибки без внутренней структуры.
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
    /// Преобразует ошибку PostgreSQL во внутреннюю ошибку приложения.
    fn from(error: sqlx::Error) -> Self {
        Self::Internal(error.to_string())
    }
}

impl From<serde_json::Error> for AppError {
    /// Преобразует ошибку JSON во внутреннюю ошибку приложения.
    fn from(error: serde_json::Error) -> Self {
        Self::Internal(error.to_string())
    }
}

impl From<time::error::Format> for AppError {
    /// Преобразует ошибку форматирования времени во внутреннюю ошибку.
    fn from(error: time::error::Format) -> Self {
        Self::Internal(error.to_string())
    }
}

impl<T> From<async_nats::error::Error<T>> for AppError
where
    T: Clone + std::fmt::Debug + Display + PartialEq,
{
    /// Преобразует ошибку NATS во внутреннюю ошибку приложения.
    fn from(error: async_nats::error::Error<T>) -> Self {
        Self::Internal(error.to_string())
    }
}

impl From<sqlx::migrate::MigrateError> for AppError {
    /// Преобразует ошибку миграции во внутреннюю ошибку приложения.
    fn from(error: sqlx::migrate::MigrateError) -> Self {
        Self::Internal(error.to_string())
    }
}

impl From<Box<dyn std::error::Error + Send + Sync>> for AppError {
    /// Преобразует произвольную ошибку библиотеки во внутреннюю ошибку.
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
    /// Очередь, в которую помещается задача.
    pub queue: String,

    /// Тип задачи, по которому воркер выбирает обработчик.
    pub kind: String,

    /// Входные данные задачи в формате JSON.
    pub payload: Value,

    /// Необязательный ключ идемпотентной постановки.
    pub idempotency_key: Option<String>,
}

/// Подтверждение приёма задачи (или запроса на отмену).
#[derive(Debug, Clone, Serialize)]
pub struct TaskAccepted {
    /// Идентификатор принятой задачи.
    pub task_id: String,

    /// Текущее состояние задачи после выполнения запроса.
    pub status: TaskState,
}

/// Полный статус задачи для отдачи клиентам API.
#[derive(Debug, Clone, Serialize)]
pub struct TaskStatus {
    /// Уникальный идентификатор задачи.
    pub task_id: String,

    /// Очередь задачи.
    pub queue: String,

    /// Тип задачи.
    pub kind: String,

    /// Текущее состояние жизненного цикла.
    pub status: TaskState,

    /// Число начатых попыток выполнения.
    pub attempts: i32,

    /// Воркер, выполняющий последнюю попытку.
    pub worker_id: Option<String>,

    /// Результат успешного выполнения.
    pub result: Option<Value>,

    /// Описание последней ошибки.
    pub last_error: Option<String>,

    /// Время создания в RFC 3339.
    pub created_at: String,

    /// Время первого запуска в RFC 3339.
    pub started_at: Option<String>,

    /// Время перехода в терминальное состояние в RFC 3339.
    pub finished_at: Option<String>,

    /// Время последнего обновления в RFC 3339.
    pub updated_at: String,
}

/// Строка таблицы `tasks` в том виде, как она хранится в PostgreSQL.
#[derive(Debug, FromRow)]
pub struct TaskRecord {
    /// Первичный ключ задачи.
    pub id: Uuid,

    /// Ключ идемпотентности, заданный клиентом.
    pub idempotency_key: Option<String>,

    /// Очередь задачи.
    pub queue: String,

    /// Тип задачи.
    pub kind: String,

    /// Версия схемы envelope.
    pub schema_version: i32,

    /// Входные данные задачи.
    pub payload: Value,

    /// Строковый статус в БД.
    pub status: String,

    /// Число начатых попыток.
    pub attempts: i32,

    /// Воркер последней попытки.
    pub worker_id: Option<String>,

    /// Сохранённый результат.
    pub result: Option<Value>,

    /// Последняя сохранённая ошибка.
    pub last_error: Option<String>,

    /// Время создания записи.
    pub created_at: OffsetDateTime,

    /// Время первого запуска.
    pub started_at: Option<OffsetDateTime>,

    /// Время завершения.
    pub finished_at: Option<OffsetDateTime>,

    /// Время последнего изменения.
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
    /// Фильтр по очереди.
    pub queue: Option<String>,

    /// Фильтр по состоянию задачи.
    pub status: Option<TaskState>,

    /// Фильтр по типу задачи.
    pub kind: Option<String>,

    /// Позиция начала следующей страницы.
    pub cursor: Option<String>,

    /// Максимальное число записей на странице.
    pub limit: u32,
}

/// Страница задач с курсором следующей страницы.
#[derive(Debug, Serialize)]
pub struct TaskPage {
    /// Задачи текущей страницы.
    pub tasks: Vec<TaskStatus>,

    /// Курсор следующей страницы, если она существует.
    pub next_cursor: Option<String>,
}

/// Статус воркера по данным его последнего heartbeat'а.
#[derive(Debug, Clone, Serialize)]
pub struct WorkerStatus {
    /// Стабильный идентификатор воркера.
    pub worker_id: String,

    /// Идентификатор текущего запущенного экземпляра.
    pub instance_id: String,

    /// Язык SDK воркера.
    pub language: String,

    /// Обслуживаемая очередь.
    pub queue: String,

    /// Максимальная конкурентность воркера.
    pub capacity: usize,

    /// Число выполняемых задач.
    pub in_flight: usize,

    /// Время запуска экземпляра.
    pub started_at: String,

    /// Время последнего heartbeat.
    pub last_heartbeat_at: String,

    /// Версия бинарника воркера.
    pub version: String,

    /// Доступность по свежести heartbeat.
    pub status: WorkerState,

    /// SHA-256 текущего артефакта, если он передан.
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
    /// Версия, на которую выполняется обновление.
    pub target_version: String,

    /// Число воркеров, подходящих под фильтры rollout.
    pub total: u32,

    /// Число воркеров, уже подтвердивших целевую версию.
    pub updated: u32,
}

/// Список воркеров вместе с прогрессом текущего rollout'а.
#[derive(Debug, Clone, Serialize)]
pub struct WorkerList {
    /// Известные воркеры и их состояния.
    pub workers: Vec<WorkerStatus>,

    /// Прогресс последнего зарегистрированного rollout.
    pub rollout: Option<RolloutProgress>,
}

/// Параметры команды обновления воркеров.
#[derive(Debug, Clone)]
pub struct WorkerUpdateRequest {
    /// Конкретный воркер; `None` означает массовое обновление.
    pub worker_id: Option<String>,

    /// Целевая версия бинарника.
    pub version: String,

    /// URL скачивания нового артефакта.
    pub artifact_url: String,

    /// Ожидаемая SHA-256 контрольная сумма.
    pub sha256: String,

    /// Необязательный фильтр по очереди.
    pub queue: Option<String>,

    /// Необязательный фильтр по языку SDK.
    pub language: Option<String>,
}

/// Результат рассылки команды обновления одному воркеру.
#[derive(Debug, Clone, Serialize)]
pub struct WorkerUpdateResult {
    /// Воркер, которому адресована команда.
    pub worker_id: String,

    /// Был ли воркер online при отправке best-effort команды.
    pub accepted: bool,

    /// Причина, по которой команда не принята.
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
