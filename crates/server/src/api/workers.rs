use crate::api::{error_response, update_request};
use crate::services::workers;
use crate::state::AppState;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;

/// Тело запроса на обновление воркера(ов): новая версия, артефакт
/// и необязательные фильтры по очереди и языку.
#[derive(Debug, Deserialize)]
pub struct UpdateWorkerRequest {
    /// Целевая версия воркера.
    pub version: String,

    /// URL нового бинарного артефакта.
    pub artifact_url: String,

    /// Ожидаемая SHA-256 контрольная сумма.
    pub sha256: String,

    /// Необязательный фильтр по очереди.
    pub queue: Option<String>,

    /// Необязательный фильтр по языку SDK.
    pub language: Option<String>,
}

/// Роутер эндпоинтов воркеров: список, получение и команды обновления.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/v1/workers", get(list))
        .route("/v1/workers/update", post(update_all))
        .route("/v1/workers/{worker_id}", get(get_worker))
        .route("/v1/workers/{worker_id}/update", post(update_one))
}

/// GET /v1/workers — список известных воркеров.
async fn list(State(state): State<AppState>) -> Result<impl IntoResponse, impl IntoResponse> {
    workers::list(&state)
        .await
        .map(Json)
        .map_err(error_response)
}

/// GET /v1/workers/{worker_id} — информация об одном воркере.
async fn get_worker(
    State(state): State<AppState>,
    Path(worker_id): Path<String>,
) -> Result<impl IntoResponse, impl IntoResponse> {
    workers::get(&state, &worker_id)
        .await
        .map(Json)
        .map_err(error_response)
}

/// POST /v1/workers/update — рассылает команду обновления всем воркерам
/// (опционально отфильтрованным по очереди и языку).
async fn update_all(
    State(state): State<AppState>,
    Json(request): Json<UpdateWorkerRequest>,
) -> Result<StatusCode, impl IntoResponse> {
    workers::update(
        &state,
        update_request(
            None,
            request.version,
            request.artifact_url,
            request.sha256,
            request.queue,
            request.language,
        ),
    )
    .await
    .map(|_| StatusCode::ACCEPTED)
    .map_err(error_response)
}

/// POST /v1/workers/{worker_id}/update — обновление конкретного воркера.
async fn update_one(
    State(state): State<AppState>,
    Path(worker_id): Path<String>,
    Json(request): Json<UpdateWorkerRequest>,
) -> Result<StatusCode, impl IntoResponse> {
    workers::update(
        &state,
        update_request(
            Some(worker_id),
            request.version,
            request.artifact_url,
            request.sha256,
            request.queue,
            request.language,
        ),
    )
    .await
    .map(|_| StatusCode::ACCEPTED)
    .map_err(error_response)
}
