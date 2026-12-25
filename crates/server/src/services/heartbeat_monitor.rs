use crate::domain::{AppResult, RolloutProgress, WorkerState, WorkerStatus, WorkerUpdateRequest};
use crate::metrics::{Metric, Metrics};
use async_nats::Client;
use contracts::protocol::{WorkerHeartbeat, WorkerLanguage};
use futures_util::StreamExt;
use std::collections::HashMap;
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::sync::RwLock;

/// In-memory реестр воркеров, построенный на их heartbeat'ах,
/// плюс состояние текущего rollout'а обновлений.
#[derive(Clone, Default)]
pub struct WorkerRegistry {
    /// Последние heartbeat, индексированные `worker_id`.
    workers: Arc<RwLock<HashMap<String, WorkerHeartbeat>>>,

    /// Параметры текущего rollout обновления.
    rollout: Arc<RwLock<Option<WorkerUpdateRequest>>>,
}

impl WorkerRegistry {
    /// Сохраняет свежий heartbeat воркера (перезаписывает предыдущий).
    pub async fn record(&self, heartbeat: WorkerHeartbeat) {
        self.workers
            .write()
            .await
            .insert(heartbeat.worker_id.clone(), heartbeat);
    }

    /// Возвращает статус воркера по идентификатору.
    pub async fn get(&self, worker_id: &str) -> Option<WorkerStatus> {
        self.workers.read().await.get(worker_id).map(worker_status)
    }

    /// Возвращает статусы всех известных воркеров, отсортированные
    /// по `worker_id`.
    pub async fn list(&self) -> Vec<WorkerStatus> {
        let mut workers = self
            .workers
            .read()
            .await
            .values()
            .map(worker_status)
            .collect::<Vec<_>>();
        workers.sort_by(|left, right| left.worker_id.cmp(&right.worker_id));
        workers
    }

    /// Фиксирует начало rollout'а обновления на целевую версию.
    pub async fn set_rollout(&self, update: WorkerUpdateRequest) {
        *self.rollout.write().await = Some(update);
    }

    /// Считает прогресс rollout'а: сколько воркеров, подходящих под
    /// фильтры, уже перешли на целевую версию.
    pub async fn rollout(&self) -> Option<RolloutProgress> {
        let rollout = self.rollout.read().await.clone()?;
        let workers = self.list().await;
        let matching = workers.iter().filter(|worker| {
            rollout
                .queue
                .as_ref()
                .is_none_or(|queue| queue == &worker.queue)
                && rollout
                    .language
                    .as_ref()
                    .is_none_or(|language| language == &worker.language)
        });
        let total = matching.clone().count() as u32;
        let updated = matching
            .filter(|worker| worker.version == rollout.version)
            .count() as u32;
        Some(RolloutProgress {
            target_version: rollout.version,
            total,
            updated,
        })
    }

    /// Возвращает суммарные (in_flight, capacity) по всем онлайн-воркерам.
    pub async fn totals(&self) -> (usize, usize) {
        self.list()
            .await
            .iter()
            .filter(|worker| matches!(worker.status, WorkerState::Online))
            .map(|worker| (worker.in_flight, worker.capacity))
            .fold((0, 0), |acc, value| (acc.0 + value.0, acc.1 + value.1))
    }
}

/// Цикл мониторинга: подписывается на `workers.heartbeat.*` в NATS
/// и обновляет реестр воркеров по каждому heartbeat'у.
pub async fn run(client: Client, registry: WorkerRegistry, metrics: Arc<Metrics>) -> AppResult<()> {
    let mut heartbeats = client.subscribe("workers.heartbeat.*").await?;
    while let Some(message) = heartbeats.next().await {
        match serde_json::from_slice::<WorkerHeartbeat>(&message.payload) {
            Ok(heartbeat) => {
                registry.record(heartbeat).await;
                metrics.increment(Metric::WorkerHeartbeat);
            }
            Err(error) => {
                tracing::warn!(error = %error, "invalid worker heartbeat");
            }
        }
    }
    Ok(())
}

/// Строит статус воркера из его последнего heartbeat'а,
/// вычисляя онлайн/оффлайн по свежести метки времени.
fn worker_status(heartbeat: &WorkerHeartbeat) -> WorkerStatus {
    WorkerStatus {
        worker_id: heartbeat.worker_id.clone(),
        instance_id: heartbeat.instance_id.clone(),
        language: match heartbeat.language {
            WorkerLanguage::Rust => "rust".into(),
            WorkerLanguage::Go => "go".into(),
        },
        queue: heartbeat.queue.clone(),
        capacity: heartbeat.capacity,
        in_flight: heartbeat.in_flight,
        started_at: heartbeat.started_at.clone(),
        last_heartbeat_at: heartbeat.timestamp.clone(),
        version: heartbeat.version.clone(),
        status: if heartbeat_is_online(heartbeat) {
            WorkerState::Online
        } else {
            WorkerState::Offline
        },
        artifact_sha256: None,
    }
}

/// Воркер считается онлайн, если его последний heartbeat
/// пришёл не более 15 секунд назад.
fn heartbeat_is_online(heartbeat: &WorkerHeartbeat) -> bool {
    let Ok(timestamp) = OffsetDateTime::parse(
        &heartbeat.timestamp,
        &time::format_description::well_known::Rfc3339,
    ) else {
        return false;
    };
    (OffsetDateTime::now_utc() - timestamp).as_seconds_f64() <= 15.0
}
