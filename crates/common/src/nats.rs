use crate::backoff;
use async_nats::{Client, ConnectError, ConnectOptions};
use std::time::Duration;

pub fn connect_options() -> ConnectOptions {
    ConnectOptions::new()
        .retry_on_initial_connect()
        .reconnect_delay_callback(|attempt| {
            backoff::exponential(attempt, Duration::from_millis(100), Duration::from_secs(5))
        })
        .event_callback(|event| async move {
            match event {
                async_nats::Event::Connected => tracing::info!("NATS connection established"),
                async_nats::Event::Disconnected => {
                    tracing::warn!("NATS connection lost; reconnecting")
                }
                async_nats::Event::ClientError(error) => {
                    tracing::warn!(error = %error, "NATS client error")
                }
                _ => {}
            }
        })
}

pub async fn connect(urls: &str) -> Result<Client, ConnectError> {
    connect_options().connect(urls).await
}
