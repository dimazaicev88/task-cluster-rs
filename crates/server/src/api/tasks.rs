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

#[derive(Debug, Deserialize)]
pub struct CreateTaskRequest {
    pub queue: String,
    pub kind: String,
    pub payload: Value,
}

#[derive(Debug, Default, Deserialize)]
pub struct ListTasksQuery {
    pub queue: Option<String>,
    pub status: Option<String>,
    pub kind: Option<String>,
    pub cursor: Option<String>,
    pub limit: Option<u32>,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/v1/tasks", post(create).get(list))
        .route("/v1/tasks/{task_id}", get(get_task))
        .route("/v1/tasks/{task_id}/cancel", post(cancel))
}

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

async fn get_task(
    State(state): State<AppState>,
    Path(task_id): Path<String>,
) -> Result<impl IntoResponse, impl IntoResponse> {
    tasks::get(&state, &task_id)
        .await
        .map(Json)
        .map_err(error_response)
}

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

async fn cancel(
    State(state): State<AppState>,
    Path(task_id): Path<String>,
) -> Result<StatusCode, impl IntoResponse> {
    tasks::cancel(&state, &task_id)
        .await
        .map(|_| StatusCode::ACCEPTED)
        .map_err(error_response)
}
