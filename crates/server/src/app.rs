use crate::api;
use crate::config::ServerConfig;
use crate::db;
use crate::domain::{AppError, AppResult};
use crate::grpc;
use crate::metrics::Metrics;
use crate::services::centrifugo::CentrifugoPublisher;
use crate::services::{dlq_manager, event_projector, heartbeat_monitor, outbox_publisher};
use crate::state::AppState;
use async_nats::jetstream;
use std::sync::Arc;
use tokio::task::JoinSet;

/// Точка входа приложения: поднимает подключения к PostgreSQL, NATS
/// и Centrifugo, запускает фоновые сервисы (outbox-публикатор,
/// проектор событий, монитор heartbeat'ов, DLQ-менеджер) и оба API
/// (HTTP и gRPC). Завершается по сигналу остановки или при падении
/// любого из сервисов.
pub async fn run(config: &ServerConfig) -> AppResult<()> {
    config.validate_for_run().map_err(AppError::Invalid)?;

    let pool = db::connect(&config.database_url).await?;
    let nats = async_nats::connect(&config.nats_url)
        .await
        .map_err(|error| AppError::Internal(error.to_string()))?;
    let jet_stream = jetstream::new(nats.clone());

    let centrifugo =
        CentrifugoPublisher::connect(&config.centrifugo_url, &config.centrifugo_api_token).await?;

    let state = AppState {
        pool,
        nats,
        jetstream: jet_stream,
        config: Arc::new(config.clone()),
        metrics: Arc::new(Metrics::new()),
        workers: heartbeat_monitor::WorkerRegistry::default(),
        centrifugo,
    };

    let http_listener = tokio::net::TcpListener::bind(&config.http_addr)
        .await
        .map_err(|error| AppError::Internal(error.to_string()))?;

    let grpc_address = config
        .grpc_addr
        .parse()
        .map_err(|error| AppError::Internal(format!("invalid SERVER_GRPC_ADDR: {error}")))?;

    let mut tasks = JoinSet::new();
    tasks.spawn(outbox_publisher::run(state.clone()));
    tasks.spawn(event_projector::run(state.clone()));
    tasks.spawn(heartbeat_monitor::run(
        state.nats.clone(),
        state.workers.clone(),
        state.metrics.clone(),
    ));
    
    let nats = state.nats.clone();
    tasks.spawn(async move {
        dlq_manager::run(nats)
            .await
            .map_err(|error| AppError::Internal(error.to_string()))
    });
    
    let http_router = api::router(state.clone());
    tasks.spawn(async move {
        axum::serve(http_listener, http_router)
            .await
            .map_err(|error| AppError::Internal(error.to_string()))
    });
    tasks.spawn(grpc::serve(state.clone(), grpc_address));

    tracing::info!(
        http_addr = %config.http_addr,
        grpc_addr = %config.grpc_addr,
        auth_enabled = !config.api_token.is_empty(),
        centrifugo_enabled = !config.centrifugo_url.is_empty(),
        "server started"
    );

    let mut services = Box::pin(async move {
        if let Some(result) = tasks.join_next().await {
            match result {
                Ok(Ok(())) => Err(AppError::Internal("background service stopped".into())),
                Ok(Err(error)) => Err(error),
                Err(error) => Err(AppError::Internal(error.to_string())),
            }
        } else {
            Ok(())
        }
    });

    let result = tokio::select! {
        _ = crate::shutdown::wait() => Ok(()),
        result = &mut services => result,
    };
    state.centrifugo.close().await;
    result
}
