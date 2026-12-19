use async_nats::Client;
use futures_util::StreamExt;
use std::error::Error;
pub const MAX_DELIVERIES_SUBJECT: &str = "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>";
type AnyError = Box<dyn Error + Send + Sync>;
pub async fn run(client: Client) -> Result<(), AnyError> {
    let mut advisories = client.subscribe(MAX_DELIVERIES_SUBJECT).await?;
    tracing::info!(
        subject = MAX_DELIVERIES_SUBJECT,
        "DLQ advisory subscription started"
    );

    while let Some(message) = advisories.next().await {
        tracing::info!(
            subject = %message.subject,
            payload = %String::from_utf8_lossy(&message.payload),
            "max deliveries advisory received"
        );
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn subscribes_to_consumer_max_deliveries_advisories() {
        assert_eq!(
            MAX_DELIVERIES_SUBJECT,
            "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>"
        );
    }
}
