pub mod tasks;
pub mod workers;

use crate::domain::AppError;
use crate::state::AppState;
use contracts::task_cluster::v1::task_service_server::TaskServiceServer;
use contracts::task_cluster::v1::worker_service_server::WorkerServiceServer;
use std::net::SocketAddr;
use std::time::Duration;
use tonic::transport::{Identity, ServerTlsConfig};
use tonic::{Request, Status};

/// Запускает gRPC-сервер с сервисами задач и воркеров.
///
/// Если в конфиге заданы пути к TLS-сертификату и ключу — включает TLS
/// (они обязаны быть заданы вместе, иначе ошибка конфигурации).
/// Оба сервиса защищены bearer-интерсептором, аналогичным HTTP API.
pub async fn serve(state: AppState, address: SocketAddr) -> Result<(), AppError> {
    let token = state.config.api_token.clone();
    let task_service = tasks::TaskGrpc {
        state: state.clone(),
    };
    let worker_service = workers::WorkerGrpc {
        state: state.clone(),
    };
    let task_interceptor = interceptor(token.clone());
    let worker_interceptor = interceptor(token);

    let mut builder = tonic::transport::Server::builder()
        .max_concurrent_streams(256)
        .http2_keepalive_interval(Some(Duration::from_secs(30)))
        .http2_keepalive_timeout(Some(Duration::from_secs(10)))
        .tcp_keepalive(Some(Duration::from_secs(60)));

    match (&state.config.grpc_tls_cert, &state.config.grpc_tls_key) {
        (cert, key) if !cert.is_empty() && !key.is_empty() => {
            let identity = Identity::from_pem(
                std::fs::read(cert).map_err(|error| AppError::Internal(error.to_string()))?,
                std::fs::read(key).map_err(|error| AppError::Internal(error.to_string()))?,
            );
            builder = builder
                .tls_config(ServerTlsConfig::new().identity(identity))
                .map_err(|error| AppError::Internal(error.to_string()))?;
        }
        (cert, key) if cert.is_empty() && key.is_empty() => {}
        _ => {
            return Err(AppError::Invalid(
                "SERVER_GRPC_TLS_CERT and SERVER_GRPC_TLS_KEY must be set together".into(),
            ));
        }
    }

    builder
        .add_service(TaskServiceServer::with_interceptor(
            task_service,
            task_interceptor,
        ))
        .add_service(WorkerServiceServer::with_interceptor(
            worker_service,
            worker_interceptor,
        ))
        .serve(address)
        .await
        .map_err(|error| AppError::Internal(error.to_string()))
}

/// Строит интерсептор авторизации: при непустом токене требует
/// metadata `authorization: Bearer <token>`, иначе пропускает всё.
fn interceptor(
    token: String,
) -> impl Fn(Request<()>) -> Result<Request<()>, Status> + Clone + Send + 'static {
    move |request| {
        if token.is_empty() {
            return Ok(request);
        }
        let authorized = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value == format!("Bearer {token}"));
        if authorized {
            Ok(request)
        } else {
            Err(Status::unauthenticated("missing or invalid bearer token"))
        }
    }
}

/// Преобразует доменную ошибку в gRPC-статус с подходящим кодом.
pub fn status(error: AppError) -> Status {
    match error {
        AppError::Invalid(message) => Status::invalid_argument(message),
        AppError::NotFound(message) => Status::not_found(message),
        AppError::Conflict(message) => Status::failed_precondition(message),
        AppError::Internal(message) => Status::unavailable(message),
    }
}
