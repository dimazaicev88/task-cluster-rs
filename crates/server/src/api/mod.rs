pub mod tasks;
pub mod workers;

use crate::domain::{AppError, WorkerUpdateRequest};
use crate::services::outbox_publisher;
use crate::state::AppState;
use axum::Json;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::Response;
use axum::routing::get;
use axum::{Router, middleware as axum_middleware};
use serde::Serialize;
use sqlx::Row;

/// Тело ответа об ошибке в JSON-формате.
#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    /// Безопасное для клиента описание ошибки.
    pub error: String,
}

/// Статус проверки здоровья сервиса и его зависимостей.
#[derive(Debug, Serialize)]
pub struct HealthStatus {
    /// Общий результат проверки.
    pub status: String,
    /// Состояние подключения PostgreSQL.
    pub postgres: String,
    /// Состояние подключения NATS.
    pub nats: String,
}

/// Собирает корневой HTTP-роутер: маршруты задач и воркеров,
/// health-эндпоинты, метрики и middleware авторизации по токену.
pub fn router(state: AppState) -> Router {
    let token = state.config.api_token.clone();
    Router::new()
        .merge(tasks::router())
        .merge(workers::router())
        .route("/health/live", get(liveness))
        .route("/health/ready", get(readiness))
        .route("/metrics", get(metrics))
        .layer(axum_middleware::from_fn_with_state(token, authorize))
        .with_state(state)
}

/// Middleware авторизации: если в конфиге задан токен, требует заголовок
/// `Authorization: Bearer <token>`. При пустом токене пропускает всё.
async fn authorize(
    State(token): State<String>,
    request: Request<Body>,
    next: Next,
) -> Result<Response, (StatusCode, Json<ErrorResponse>)> {
    if token.is_empty() {
        return Ok(next.run(request).await);
    }
    let authorized = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value == format!("Bearer {token}"));
    if authorized {
        Ok(next.run(request).await)
    } else {
        Err((
            StatusCode::UNAUTHORIZED,
            Json(ErrorResponse {
                error: "missing or invalid bearer token".into(),
            }),
        ))
    }
}

/// Liveness-проба: процесс запущен, зависимости не проверяются.
async fn liveness() -> Json<HealthStatus> {
    Json(HealthStatus {
        status: "ok".into(),
        postgres: "ok".into(),
        nats: "ok".into(),
    })
}

/// Readiness-проба: проверяет доступность PostgreSQL и NATS.
/// Возвращает 503, если хотя бы одна зависимость недоступна.
async fn readiness(
    State(state): State<AppState>,
) -> Result<Json<HealthStatus>, (StatusCode, Json<HealthStatus>)> {
    let postgres_ok = sqlx::query("SELECT 1")
        .fetch_one(&state.pool)
        .await
        .map(|row| row.get::<i32, _>(0) == 1)
        .unwrap_or(false);
    let nats_ok = state.nats.connection_state() == async_nats::connection::State::Connected;
    let status = if postgres_ok && nats_ok {
        "ok"
    } else {
        "error"
    };
    let response = HealthStatus {
        status: status.into(),
        postgres: if postgres_ok { "ok" } else { "error" }.into(),
        nats: if nats_ok { "ok" } else { "error" }.into(),
    };
    if postgres_ok && nats_ok {
        Ok(Json(response))
    } else {
        Err((StatusCode::SERVICE_UNAVAILABLE, Json(response)))
    }
}

/// Отдаёт метрики в формате Prometheus: глубину outbox, лаг проектора
/// событий и суммарные показатели воркеров (in-flight / capacity).
async fn metrics(
    State(state): State<AppState>,
) -> Result<String, (StatusCode, Json<ErrorResponse>)> {
    let pending = outbox_publisher::pending_count(&state.pool)
        .await
        .map_err(error_response)?;
    let lag = crate::services::event_projector::lag(&state)
        .await
        .map_err(error_response)?;
    let (in_flight, capacity) = state.workers.totals().await;
    Ok(state.metrics.render(pending, lag, in_flight, capacity))
}

/// Преобразует доменную ошибку в HTTP-ответ с подходящим статус-кодом.
/// Внутренние ошибки логируются, но наружу отдаётся общее сообщение.
pub fn error_response(error: AppError) -> (StatusCode, Json<ErrorResponse>) {
    match error {
        AppError::Invalid(message) => (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse { error: message }),
        ),
        AppError::NotFound(message) => (
            StatusCode::NOT_FOUND,
            Json(ErrorResponse { error: message }),
        ),
        AppError::Conflict(message) => {
            (StatusCode::CONFLICT, Json(ErrorResponse { error: message }))
        }
        AppError::Internal(message) => {
            tracing::error!(error = %message, "request failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: "internal server error".into(),
                }),
            )
        }
    }
}

/// Собирает запрос на обновление воркера из параметров API
/// (общий хелпер для HTTP- и gRPC-слоёв).
pub fn update_request(
    worker_id: Option<String>,
    version: String,
    artifact_url: String,
    sha256: String,
    queue: Option<String>,
    language: Option<String>,
) -> WorkerUpdateRequest {
    WorkerUpdateRequest {
        worker_id,
        version,
        artifact_url,
        sha256,
        queue,
        language,
    }
}
