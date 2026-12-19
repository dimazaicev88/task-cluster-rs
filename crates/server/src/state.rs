use crate::config::ServerConfig;
use crate::metrics::Metrics;
use crate::services::centrifugo::CentrifugoPublisher;
use crate::services::heartbeat_monitor::WorkerRegistry;
use async_nats::jetstream::Context as JetStream;
use sqlx::PgPool;
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub nats: async_nats::Client,
    pub jetstream: JetStream,
    pub config: Arc<ServerConfig>,
    pub metrics: Arc<Metrics>,
    pub workers: WorkerRegistry,
    pub centrifugo: CentrifugoPublisher,
}
