use crate::domain::{AppError, AppResult};
use centrifuge::{Client, Subscription};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

type Subscriptions = Arc<Mutex<HashMap<String, Subscription>>>;

/// Издатель событий задач в Centrifugo для realtime-подписок клиентов.
/// При отсутствии подключения (пустой URL) работает как no-op.
#[derive(Clone)]
pub struct CentrifugoPublisher {
    /// Подключённый клиент; `None` включает no-op режим.
    client: Option<Client>,

    /// Каналы и переиспользуемые подписки на них.
    subscriptions: Subscriptions,
}

impl CentrifugoPublisher {
    /// Подключается к Centrifugo. Если URL пустой — возвращает
    /// отключённый (no-op) издатель. Токен опционален.
    pub async fn connect(url: &str, token: &str) -> AppResult<Self> {
        if url.trim().is_empty() {
            return Ok(Self {
                client: None,
                subscriptions: Arc::new(Mutex::new(HashMap::new())),
            });
        }

        let mut builder = Client::builder(url);
        if !token.is_empty() {
            builder = builder.token(token.to_owned());
        }

        let client = builder
            .build()
            .map_err(|error| AppError::Internal(error.to_string()))?;

        client
            .connect()
            .map_err(|error| AppError::Internal(error.to_string()))?;

        client
            .ready(Some(Duration::from_secs(5)))
            .await
            .map_err(|error| AppError::Internal(error.to_string()))?;

        Ok(Self {
            client: Some(client),
            subscriptions: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Создаёт издатель без подключения: все вызовы `publish` — no-op.
    pub fn disabled() -> Self {
        Self {
            client: None,
            subscriptions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Публикует событие в канал `tasks.events.<task_id>`.
    /// Подписки на каналы создаются лениво и переиспользуются.
    pub async fn publish(&self, task_id: &str, payload: &str) -> AppResult<()> {
        let Some(client) = &self.client else {
            return Ok(());
        };
        let channel = format!("tasks.events.{task_id}");
        let mut subscriptions = self.subscriptions.lock().await;
        if !subscriptions.contains_key(&channel) {
            let subscription = client
                .new_subscription(&channel)
                .build()
                .map_err(|error| AppError::Internal(error.to_string()))?;
            subscription.subscribe();
            subscriptions.insert(channel.clone(), subscription);
        }
        let subscription = subscriptions
            .get(&channel)
            .expect("subscription was inserted")
            .clone();
        drop(subscriptions);

        subscription
            .ready(Some(Duration::from_secs(5)))
            .await
            .map_err(|error| AppError::Internal(error.to_string()))?;

        subscription
            .publish(payload.to_owned())
            .await
            .map_err(|error| AppError::Internal(error.to_string()))
    }

    /// Закрывает подключение к Centrifugo, если оно было установлено.
    pub async fn close(&self) {
        if let Some(client) = &self.client {
            client.close().await;
        }
    }
}
