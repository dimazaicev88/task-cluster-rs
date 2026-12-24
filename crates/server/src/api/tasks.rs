use crate::api::error_response;
use crate::domain::{TaskFilter, TaskState, TaskSubmission};
use crate::services::tasks;
use crate::state::AppState;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::Value;

/// Тело запроса на создание задачи (POST /v1/tasks).
#[derive(Debug, Deserialize)]
pub struct CreateTaskRequest {
    /// Очередь, в которую ставится задача.
    pub queue: String,

    /// Тип задачи — определяет обработчик на стороне воркера.
    pub kind: String,

    /// Входные данные задачи.
    pub payload: Value,
}

/// Параметры фильтрации и пагинации списка задач (GET /v1/tasks).
#[derive(Debug, Default, Deserialize)]
pub struct ListTasksQuery {
    /// Фильтр по очереди.
    pub queue: Option<String>,
    /// Фильтр по строковому статусу задачи.
    pub status: Option<String>,
    /// Фильтр по доменному типу задачи.
    pub kind: Option<String>,

    /// Курсор для постраничной выборки.
    pub cursor: Option<String>,

    /// Максимальное число задач в ответе (по умолчанию 50).
    pub limit: Option<u32>,
}

/// Роутер эндпоинтов задач: создание, список, получение и отмена.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/v1/tasks", post(create).get(list))
        .route("/v1/tasks/{task_id}", get(get_task))
        .route("/v1/tasks/{task_id}/cancel", post(cancel))
        .route("/v1/tasks/{task_id}/requeue", post(requeue))
}

/// POST /v1/tasks — ставит задачу в очередь.
/// Поддерживает заголовок `Idempotency-Key` для защиты от дублей.
async fn create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<CreateTaskRequest>,
) -> Result<impl IntoResponse, impl IntoResponse> {
    let idempotency_key = headers
        .get("Idempotency-Key")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    tasks::enqueue(
        &state,
        TaskSubmission {
            queue: request.queue,
            kind: request.kind,
            payload: request.payload,
            idempotency_key,
        },
    )
    .await
    .map(|accepted| (StatusCode::ACCEPTED, Json(accepted)))
    .map_err(error_response)
}

/// GET /v1/tasks/{task_id} — возвращает состояние одной задачи.
async fn get_task(
    State(state): State<AppState>,
    Path(task_id): Path<String>,
) -> Result<impl IntoResponse, impl IntoResponse> {
    tasks::get(&state, &task_id)
        .await
        .map(Json)
        .map_err(error_response)
}

/// GET /v1/tasks — возвращает список задач с фильтрацией
/// по очереди, статусу и типу, с курсорной пагинацией.
async fn list(
    State(state): State<AppState>,
    Query(query): Query<ListTasksQuery>,
) -> Result<impl IntoResponse, impl IntoResponse> {
    let status = query
        .status
        .as_deref()
        .map(TaskState::parse)
        .transpose()
        .map_err(error_response)?;
    tasks::list(
        &state,
        TaskFilter {
            queue: query.queue,
            status,
            kind: query.kind,
            cursor: query.cursor,
            limit: query.limit.unwrap_or(50),
        },
    )
    .await
    .map(Json)
    .map_err(error_response)
}

/// POST /v1/tasks/{task_id}/cancel — запрашивает отмену задачи.
async fn cancel(
    State(state): State<AppState>,
    Path(task_id): Path<String>,
) -> Result<StatusCode, impl IntoResponse> {
    tasks::cancel(&state, &task_id)
        .await
        .map(|_| StatusCode::ACCEPTED)
        .map_err(error_response)
}

/// Обрабатывает `POST /v1/tasks/{task_id}/requeue` с обязательным ключом идемпотентности.
async fn requeue(
    State(state): State<AppState>,
    Path(task_id): Path<String>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, impl IntoResponse> {
    let requeue_key = headers
        .get("Idempotency-Key")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    tasks::requeue(&state, &task_id, requeue_key)
        .await
        .map(|accepted| (StatusCode::ACCEPTED, Json(accepted)))
        .map_err(error_response)
}
