use crate::domain::{PipelineError, QueueMessage};
use async_trait::async_trait;
use aws_sdk_sqs::Client as SqsClient;
use redis::streams::{StreamReadOptions, StreamReadReply};
use redis::{AsyncCommands, Value};

#[derive(Clone, Debug)]
pub struct SourceMessageBatch {
    pub messages: Vec<QueueMessage>,
}

#[async_trait]
pub trait MessageSource: Send + Sync {
    async fn receive(&self) -> Result<SourceMessageBatch, PipelineError>;
}

#[async_trait]
pub trait MessageAcknowledger: Send + Sync {
    async fn acknowledge(&self, message: &QueueMessage) -> Result<(), PipelineError>;
}

#[derive(Clone, Debug)]
pub struct NoopAcknowledger;

#[async_trait]
impl MessageAcknowledger for NoopAcknowledger {
    async fn acknowledge(&self, _message: &QueueMessage) -> Result<(), PipelineError> {
        Ok(())
    }
}

#[derive(Clone)]
pub struct AwsSqsQueue {
    client: SqsClient,
    queue_url: String,
    max_messages: i32,
}

impl AwsSqsQueue {
    pub fn new(client: SqsClient, queue_url: impl Into<String>, max_messages: i32) -> Self {
        Self {
            client,
            queue_url: queue_url.into(),
            max_messages,
        }
    }
}

#[async_trait]
impl MessageSource for AwsSqsQueue {
    async fn receive(&self) -> Result<SourceMessageBatch, PipelineError> {
        let output = self
            .client
            .receive_message()
            .queue_url(&self.queue_url)
            .max_number_of_messages(self.max_messages)
            .wait_time_seconds(20)
            .send()
            .await
            .map_err(|error| PipelineError::AwsSqs(error.to_string()))?;
        let messages = output
            .messages()
            .iter()
            .filter_map(|message| {
                let id = message.message_id()?.to_owned();
                let body = message.body().unwrap_or_default().to_owned();
                let receipt = message.receipt_handle()?.to_owned();
                Some(
                    QueueMessage::new(id, body, self.queue_url.clone())
                        .with_receipt_handle(receipt),
                )
            })
            .collect();
        Ok(SourceMessageBatch { messages })
    }
}

#[async_trait]
impl MessageAcknowledger for AwsSqsQueue {
    async fn acknowledge(&self, message: &QueueMessage) -> Result<(), PipelineError> {
        let receipt = message
            .receipt_handle
            .as_ref()
            .ok_or_else(|| PipelineError::MissingReceiptHandle(message.id.clone()))?;
        self.client
            .delete_message()
            .queue_url(&self.queue_url)
            .receipt_handle(receipt)
            .send()
            .await
            .map_err(|error| PipelineError::AwsSqs(error.to_string()))?;
        Ok(())
    }
}

#[derive(Clone)]
pub struct RedisStreamQueue {
    client: redis::Client,
    stream_name: String,
    consumer_group: String,
    consumer_name: String,
    batch_size: usize,
}

pub struct RedisStreamQueueConfig {
    pub client: redis::Client,
    pub stream_name: String,
    pub consumer_group: String,
    pub consumer_name: String,
    pub batch_size: usize,
}

impl RedisStreamQueue {
    pub fn new(config: RedisStreamQueueConfig) -> Self {
        Self {
            client: config.client,
            stream_name: config.stream_name,
            consumer_group: config.consumer_group,
            consumer_name: config.consumer_name,
            batch_size: config.batch_size,
        }
    }

    pub async fn ensure_group(&self) -> Result<(), PipelineError> {
        let mut connection = self.client.get_multiplexed_async_connection().await?;
        let result: redis::RedisResult<()> = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(&self.stream_name)
            .arg(&self.consumer_group)
            .arg("0")
            .arg("MKSTREAM")
            .query_async(&mut connection)
            .await;
        match result {
            Ok(()) => Ok(()),
            Err(error) if error.to_string().contains("BUSYGROUP") => Ok(()),
            Err(error) => Err(PipelineError::Redis(error)),
        }
    }
}

#[async_trait]
impl MessageSource for RedisStreamQueue {
    async fn receive(&self) -> Result<SourceMessageBatch, PipelineError> {
        self.ensure_group().await?;
        let mut connection = self.client.get_multiplexed_async_connection().await?;
        let options = StreamReadOptions::default()
            .group(&self.consumer_group, &self.consumer_name)
            .count(self.batch_size)
            .block(1000);
        let reply: StreamReadReply = connection
            .xread_options(&[&self.stream_name], &[">"], &options)
            .await?;
        Ok(SourceMessageBatch {
            messages: redis_messages(reply, &self.stream_name),
        })
    }
}

#[async_trait]
impl MessageAcknowledger for RedisStreamQueue {
    async fn acknowledge(&self, message: &QueueMessage) -> Result<(), PipelineError> {
        let mut connection = self.client.get_multiplexed_async_connection().await?;
        let receipt = message
            .receipt_handle
            .as_ref()
            .ok_or_else(|| PipelineError::MissingReceiptHandle(message.id.clone()))?;
        connection
            .xack::<_, _, _, ()>(&self.stream_name, &self.consumer_group, &[receipt])
            .await?;
        Ok(())
    }
}

fn redis_messages(reply: StreamReadReply, stream_name: &str) -> Vec<QueueMessage> {
    reply
        .keys
        .into_iter()
        .flat_map(|stream| stream.ids)
        .filter_map(|stream_id| redis_message(stream_id.id, stream_id.map, stream_name))
        .collect()
}

fn redis_message(
    stream_id: String,
    fields: std::collections::HashMap<String, Value>,
    stream_name: &str,
) -> Option<QueueMessage> {
    let id = redis_string(fields.get("id"))?;
    let body = redis_string(fields.get("body"))?;
    Some(QueueMessage::new(id, body, stream_name).with_receipt_handle(stream_id))
}

fn redis_string(value: Option<&Value>) -> Option<String> {
    match value {
        Some(Value::Data(bytes)) => String::from_utf8(bytes.clone()).ok(),
        Some(Value::Status(text)) => Some(text.clone()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn redis_stream_fields_map_to_queue_message() {
        let mut fields = HashMap::new();
        fields.insert("id".to_string(), Value::Data(b"m-1".to_vec()));
        fields.insert("body".to_string(), Value::Data(b"payload".to_vec()));

        let message = redis_message("1-0".to_string(), fields, "stream").expect("message");

        assert_eq!(message.id, "m-1");
        assert_eq!(message.receipt_handle.as_deref(), Some("1-0"));
    }
}
