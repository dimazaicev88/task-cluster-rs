use crate::config::ServerConfig;
use crate::metrics::Metrics;
use crate::services::centrifugo::CentrifugoPublisher;
use crate::services::heartbeat_monitor::WorkerRegistry;
use async_nats::jetstream::Context as JetStream;
use sqlx::PgPool;
use std::sync::Arc;

/// Разделяемое состояние приложения, доступное всем обработчикам
/// и фоновым сервисам.
#[derive(Clone)]
pub struct AppState {
    /// Пул подключений PostgreSQL.
    pub pool: PgPool,

    /// Клиент Core NATS.
    pub nats: async_nats::Client,

    /// Контекст JetStream.
    pub jetstream: JetStream,

    /// Общая конфигурация сервера.
    pub config: Arc<ServerConfig>,

    /// Реестр метрик Prometheus.
    pub metrics: Arc<Metrics>,

    /// In-memory реестр воркеров.
    pub workers: WorkerRegistry,

    /// Издатель realtime-событий Centrifugo.
    pub centrifugo: CentrifugoPublisher,

    /// Уникальный идентификатор текущего экземпляра сервера.
    pub instance_id: uuid::Uuid,
}
