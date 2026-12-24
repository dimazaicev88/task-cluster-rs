use serde_json::Value;
use std::fmt::{Display, Formatter};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub type Task = contracts::protocol::TaskEnvelope;

/// Контекст одной попытки выполнения задачи.
#[derive(Debug, Clone)]
pub struct TaskContext {
    /// Токен cooperative cancellation.
    pub cancellation_token: CancellationToken,

    /// Идентификатор выполняемой задачи.
    pub task_id: String,

    /// Номер текущей попытки.
    pub attempt: u32,

    /// Идентификатор сквозной трассировки.
    pub trace_id: String,
}

impl TaskContext {
    /// Возвращает `true` после получения cooperative cancellation.
    pub fn is_cancelled(&self) -> bool {
        self.cancellation_token.is_cancelled()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskError {
    Cancelled,
    Temporary(String),
    Permanent(String),
}

impl Display for TaskError {
    /// Форматирует класс и текст ошибки обработчика.
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Cancelled => formatter.write_str("task cancelled"),
            Self::Temporary(message) => write!(formatter, "temporary task error: {message}"),
            Self::Permanent(message) => write!(formatter, "permanent task error: {message}"),
        }
    }
}

impl std::error::Error for TaskError {}

/// Доменный обработчик задачи, вызываемый в blocking pool.
pub trait TaskHandler: Send + Sync + 'static {
    /// Выполняет задачу и возвращает JSON-результат или классифицированную ошибку.
    fn execute(&self, ctx: TaskContext, task: Task) -> Result<Value, TaskError>;
}

impl<F> TaskHandler for F
where
    F: Fn(TaskContext, Task) -> Result<Value, TaskError> + Send + Sync + 'static,
{
    /// Вызывает замыкание как доменный обработчик.
    fn execute(&self, ctx: TaskContext, task: Task) -> Result<Value, TaskError> {
        self(ctx, task)
    }
}

pub(crate) type SharedHandler = Arc<dyn TaskHandler>;
