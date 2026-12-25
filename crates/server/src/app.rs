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
    let metrics = Arc::new(Metrics::new());
    let connection_metrics = metrics.clone();
    let nats = common::nats::connect_options()
        .event_callback(move |event| {
            let metrics = connection_metrics.clone();
            async move {
                match event {
                    async_nats::Event::Connected => {
                        metrics.increment(crate::metrics::Metric::NatsReconnects);
                        tracing::info!("NATS connection established");
                    }
                    async_nats::Event::Disconnected => {
                        tracing::warn!("NATS connection lost; reconnecting");
                    }
                    _ => {}
                }
            }
        })
        .connect(&config.nats_url)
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
        metrics,
        workers: heartbeat_monitor::WorkerRegistry::default(),
        centrifugo,
        instance_id: uuid::Uuid::now_v7(),
    };

    let http_listener = tokio::net::TcpListener::bind(&config.http_addr)
        .await
        .map_err(|error| AppError::Internal(error.to_string()))?;

    let grpc_address = config
        .grpc_addr
        .parse()
        .map_err(|error| AppError::Internal(format!("invalid SERVER_GRPC_ADDR: {error}")))?;

    let mut tasks = JoinSet::new();
    spawn_supervised(&mut tasks, "outbox publisher", {
        let state = state.clone();
        move || outbox_publisher::run(state.clone())
    });
    spawn_supervised(&mut tasks, "event projector", {
        let state = state.clone();
        move || event_projector::run(state.clone())
    });
    spawn_supervised(&mut tasks, "heartbeat monitor", {
        let state = state.clone();
        move || {
            heartbeat_monitor::run(
                state.nats.clone(),
                state.workers.clone(),
                state.metrics.clone(),
            )
        }
    });
    spawn_supervised(&mut tasks, "DLQ manager", {
        let state = state.clone();
        move || dlq_manager::run(state.clone())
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

/// Запускает фоновый сервис с перезапуском и exponential backoff после остановки или ошибки.
fn spawn_supervised<F, Fut>(
    tasks: &mut JoinSet<AppResult<()>>,
    name: &'static str,
    mut operation: F,
) where
    F: FnMut() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = AppResult<()>> + Send + 'static,
{
    tasks.spawn(async move {
        let mut attempt = 0usize;
        loop {
            match operation().await {
                Ok(()) => tracing::warn!(service = name, "background service stopped; restarting"),
                Err(error) => {
                    tracing::error!(service = name, error = %error, "background service failed; restarting")
                }
            }
            let delay = common::backoff::exponential(
                attempt,
                std::time::Duration::from_millis(100),
                std::time::Duration::from_secs(5),
            );
            tokio::time::sleep(delay).await;
            attempt = attempt.saturating_add(1);
        }
    });
}
