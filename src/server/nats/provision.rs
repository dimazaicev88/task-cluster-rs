use async_nats::jetstream::stream::{
    Config as StreamConfig, DiscardPolicy, RetentionPolicy, StorageType,
};
use async_nats::jetstream::{self, Context};
use std::error::Error;
use std::time::Duration;

type AnyError = Box<dyn Error + Send + Sync>;

/// Создаёт stream `JOBS` (plan.md, раздел 6) и возвращает JetStream-контекст.
/// Остальные ресурсы (TASK_EVENTS, JOBS_DLQ, consumers) — roadmap, Этап 3.
pub async fn connect_and_provision(nats_url: &str, replicas: usize) -> Result<Context, AnyError> {
    let client = async_nats::connect(nats_url).await?;
    let js = jetstream::new(client);

    js.get_or_create_stream(StreamConfig {
        name: "JOBS".into(),
        subjects: vec!["jobs.submit.>".into()],
        retention: RetentionPolicy::WorkQueue,
        storage: StorageType::File,

        // Для production-кластера из трёх NATS-нод: 3.
        // Для локального одиночного сервера: 1.
        num_replicas: replicas,

        // При переполнении отклонять новые задачи,
        // а не молча удалять старые.
        discard: DiscardPolicy::New,

        duplicate_window: Duration::from_secs(120),

        ..Default::default()
    })
    .await?;

    Ok(js)
}
