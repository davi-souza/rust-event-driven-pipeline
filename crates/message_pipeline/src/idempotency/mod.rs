use crate::domain::{MessageApproach, PipelineError};
use async_trait::async_trait;
use redis::AsyncCommands;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

#[async_trait]
pub trait ProcessedMessageStore: Send + Sync {
    async fn was_processed(
        &self,
        approach: MessageApproach,
        message_id: &str,
    ) -> Result<bool, PipelineError>;

    async fn mark_processed(
        &self,
        approach: MessageApproach,
        message_id: &str,
    ) -> Result<(), PipelineError>;
}

#[derive(Clone)]
pub struct RedisProcessedMessageStore {
    client: redis::Client,
    ttl: Duration,
}

impl RedisProcessedMessageStore {
    pub fn new(client: redis::Client, ttl: Duration) -> Self {
        Self { client, ttl }
    }

    fn key(approach: MessageApproach, message_id: &str) -> String {
        format!("processed:{approach}:{message_id}")
    }
}

#[async_trait]
impl ProcessedMessageStore for RedisProcessedMessageStore {
    async fn was_processed(
        &self,
        approach: MessageApproach,
        message_id: &str,
    ) -> Result<bool, PipelineError> {
        let mut connection = self.client.get_multiplexed_async_connection().await?;
        let key_exists: bool = connection.exists(Self::key(approach, message_id)).await?;
        Ok(key_exists)
    }

    async fn mark_processed(
        &self,
        approach: MessageApproach,
        message_id: &str,
    ) -> Result<(), PipelineError> {
        let mut connection = self.client.get_multiplexed_async_connection().await?;
        let seconds = self.ttl.as_secs().max(1);
        connection
            .set_ex::<_, _, ()>(Self::key(approach, message_id), "1", seconds)
            .await?;
        Ok(())
    }
}

#[derive(Clone, Default)]
pub struct InMemoryProcessedMessageStore {
    processed_ids: Arc<Mutex<HashSet<String>>>,
}

#[async_trait]
impl ProcessedMessageStore for InMemoryProcessedMessageStore {
    async fn was_processed(
        &self,
        approach: MessageApproach,
        message_id: &str,
    ) -> Result<bool, PipelineError> {
        let processed_ids = self.processed_ids.lock().await;
        Ok(processed_ids.contains(&Self::key(approach, message_id)))
    }

    async fn mark_processed(
        &self,
        approach: MessageApproach,
        message_id: &str,
    ) -> Result<(), PipelineError> {
        let mut processed_ids = self.processed_ids.lock().await;
        processed_ids.insert(Self::key(approach, message_id));
        Ok(())
    }
}

impl InMemoryProcessedMessageStore {
    fn key(approach: MessageApproach, message_id: &str) -> String {
        format!("processed:{approach}:{message_id}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn in_memory_store_marks_successful_messages() {
        let store = InMemoryProcessedMessageStore::default();

        assert!(!store
            .was_processed(MessageApproach::Lambda, "message-1")
            .await
            .expect("check first"));

        store
            .mark_processed(MessageApproach::Lambda, "message-1")
            .await
            .expect("mark");

        assert!(store
            .was_processed(MessageApproach::Lambda, "message-1")
            .await
            .expect("check second"));
    }
}
