use crate::domain::{MessageApproach, PipelineError, QueueMessage};
use crate::idempotency::ProcessedMessageStore;
use crate::queues::MessageAcknowledger;
use crate::telemetry::{TelemetryEvent, TelemetryEventType, TelemetrySink};
use async_trait::async_trait;
use futures::{stream, StreamExt};
use std::sync::Arc;

#[async_trait]
pub trait MessageProcessor: Send + Sync {
    async fn process(&self, message: &QueueMessage) -> Result<(), PipelineError>;
}

#[derive(Clone)]
pub struct HttpMessageProcessor {
    client: reqwest::Client,
    endpoint: String,
}

impl HttpMessageProcessor {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            client: reqwest::Client::new(),
            endpoint: endpoint.into(),
        }
    }
}

#[async_trait]
impl MessageProcessor for HttpMessageProcessor {
    async fn process(&self, message: &QueueMessage) -> Result<(), PipelineError> {
        let response = self
            .client
            .post(&self.endpoint)
            .body(message.body.clone())
            .send()
            .await
            .map_err(|error| PipelineError::HttpProcessor(error.to_string()))?;

        if response.status() == reqwest::StatusCode::OK {
            return Ok(());
        }

        Err(PipelineError::HttpProcessor(format!(
            "processor returned {}",
            response.status()
        )))
    }
}

#[derive(Clone)]
pub struct ConcurrentMessagePipeline {
    approach: MessageApproach,
    processor: Arc<dyn MessageProcessor>,
    telemetry: Arc<dyn TelemetrySink>,
    processed_store: Arc<dyn ProcessedMessageStore>,
}

pub struct MessagePipelineParts {
    pub approach: MessageApproach,
    pub processor: Arc<dyn MessageProcessor>,
    pub telemetry: Arc<dyn TelemetrySink>,
    pub processed_store: Arc<dyn ProcessedMessageStore>,
}

impl ConcurrentMessagePipeline {
    pub fn new(parts: MessagePipelineParts) -> Self {
        Self {
            approach: parts.approach,
            processor: parts.processor,
            telemetry: parts.telemetry,
            processed_store: parts.processed_store,
        }
    }

    pub async fn process_with_ack<A>(
        &self,
        messages: Vec<QueueMessage>,
        acknowledger: Arc<A>,
        concurrency_limit: usize,
    ) -> Vec<String>
    where
        A: MessageAcknowledger + 'static,
    {
        tracing::info!(
            approach = %self.approach,
            count = messages.len(),
            concurrency_limit,
            "processing message batch"
        );
        stream::iter(messages)
            .map(|message| self.process_one(message, acknowledger.clone()))
            .buffer_unordered(concurrency_limit)
            .filter_map(|failed_message_id| async move { failed_message_id })
            .collect()
            .await
    }

    async fn process_one<A>(&self, message: QueueMessage, acknowledger: Arc<A>) -> Option<String>
    where
        A: MessageAcknowledger + 'static,
    {
        self.record(TelemetryEventType::Received, &message).await;

        if self.message_was_processed(&message).await {
            tracing::info!(
                approach = %self.approach,
                message_id = %message.id,
                "skipping duplicate message"
            );
            self.record(TelemetryEventType::DuplicateSkipped, &message)
                .await;
            return self.ack_duplicate(message, acknowledger).await;
        }

        self.record(TelemetryEventType::ProcessingStarted, &message)
            .await;

        match self.processor.process(&message).await {
            Ok(()) => {
                tracing::info!(
                    approach = %self.approach,
                    message_id = %message.id,
                    "message processed successfully"
                );
                self.ack_success(message, acknowledger).await
            }
            Err(error) => self.fail_processing(message, error).await,
        }
    }

    async fn message_was_processed(&self, message: &QueueMessage) -> bool {
        self.processed_store
            .was_processed(self.approach.clone(), &message.id)
            .await
            .unwrap_or(false)
    }

    async fn ack_duplicate<A>(&self, message: QueueMessage, acknowledger: Arc<A>) -> Option<String>
    where
        A: MessageAcknowledger + 'static,
    {
        self.acknowledge(message, acknowledger).await
    }

    async fn ack_success<A>(&self, message: QueueMessage, acknowledger: Arc<A>) -> Option<String>
    where
        A: MessageAcknowledger + 'static,
    {
        if let Err(error) = self
            .processed_store
            .mark_processed(self.approach.clone(), &message.id)
            .await
        {
            return self.fail_processing(message, error).await;
        }

        self.record(TelemetryEventType::ProcessingSucceeded, &message)
            .await;
        self.acknowledge(message, acknowledger).await
    }

    async fn acknowledge<A>(&self, message: QueueMessage, acknowledger: Arc<A>) -> Option<String>
    where
        A: MessageAcknowledger + 'static,
    {
        match acknowledger.acknowledge(&message).await {
            Ok(()) => {
                self.record(TelemetryEventType::Acknowledged, &message)
                    .await;
                None
            }
            Err(error) => self.fail_ack(message, error).await,
        }
    }

    async fn fail_processing(&self, message: QueueMessage, error: PipelineError) -> Option<String> {
        tracing::warn!(
            approach = %self.approach,
            message_id = %message.id,
            error = %error,
            "message processing failed"
        );
        self.record_error(TelemetryEventType::ProcessingFailed, &message, &error)
            .await;
        Some(message.id)
    }

    async fn fail_ack(&self, message: QueueMessage, error: PipelineError) -> Option<String> {
        self.record_error(TelemetryEventType::AckFailed, &message, &error)
            .await;
        Some(message.id)
    }

    async fn record(&self, event_type: TelemetryEventType, message: &QueueMessage) {
        let event = TelemetryEvent::from_message(self.approach.clone(), event_type, message);
        let _ = self.telemetry.record(event).await;
    }

    async fn record_error(
        &self,
        event_type: TelemetryEventType,
        message: &QueueMessage,
        error: &PipelineError,
    ) {
        let event = TelemetryEvent::from_message(self.approach.clone(), event_type, message)
            .with_error(error.to_string());
        let _ = self.telemetry.record(event).await;
    }
}

#[cfg(test)]
mod tests;
