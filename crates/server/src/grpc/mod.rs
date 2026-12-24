pub mod tasks;
pub mod workers;

use crate::domain::AppError;
use crate::state::AppState;
use contracts::task_cluster::v1::task_service_server::TaskServiceServer;
use contracts::task_cluster::v1::worker_service_server::WorkerServiceServer;
use std::future::Future;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tonic::transport::{Identity, ServerTlsConfig};
use tonic::{Code, Request, Response, Status};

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

    let max_decoding = state.config.grpc_max_decoding_message_size;
    let max_encoding = state.config.grpc_max_encoding_message_size;
    let mut builder = tonic::transport::Server::builder()
        .max_concurrent_streams(state.config.grpc_max_concurrent_streams)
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
        .add_service(tonic::service::interceptor::InterceptedService::new(
            TaskServiceServer::new(task_service)
                .max_decoding_message_size(max_decoding)
                .max_encoding_message_size(max_encoding),
            task_interceptor,
        ))
        .add_service(tonic::service::interceptor::InterceptedService::new(
            WorkerServiceServer::new(worker_service)
                .max_decoding_message_size(max_decoding)
                .max_encoding_message_size(max_encoding),
            worker_interceptor,
        ))
        .serve(address)
        .await
        .map_err(|error| AppError::Internal(error.to_string()))
}

/// Измеряет длительность RPC и регистрирует его результат в метриках указанного метода.
pub async fn measure<T, F>(
    state: &AppState,
    method: &'static str,
    operation: F,
) -> Result<Response<T>, Status>
where
    F: Future<Output = Result<Response<T>, Status>>,
{
    let started = Instant::now();
    let result = operation.await;
    let code = result
        .as_ref()
        .map(|_| Code::Ok)
        .unwrap_or_else(|status| status.code());
    state
        .metrics
        .record_grpc_request(method, started.elapsed(), code);
    result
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
