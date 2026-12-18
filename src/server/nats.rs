use async_nats::jetstream;
use async_nats::jetstream::Context;
use async_nats::jetstream::stream::{
    Config as StreamConfig, DiscardPolicy, RetentionPolicy, StorageType,
};
use std::error::Error;

pub struct NatsServer;

type AnyError = Box<dyn Error + Send + Sync>;

impl NatsServer {
    pub async fn new(nats_url: &str) -> Result<Context, AnyError> {
        let client = async_nats::connect(nats_url).await?;
        let js = jetstream::new(client.clone());

        let stream = js
            .get_or_create_stream(StreamConfig {
                name: "JOBS".into(),
                subjects: vec!["jobs.submit".into()],
                retention: RetentionPolicy::WorkQueue,
                storage: StorageType::File,

                // Для production-кластера из трёх NATS-нод.
                // Для локального одиночного сервера поставьте 1.
                num_replicas: 1,

                // При переполнении отклонять новые задачи,
                // а не молча удалять старые.
                discard: DiscardPolicy::New,

                ..Default::default()
            })
            .await?;

        Ok(js)
    }
}
