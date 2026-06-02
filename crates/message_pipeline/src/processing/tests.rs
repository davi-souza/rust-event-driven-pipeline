use super::*;
use crate::idempotency::InMemoryProcessedMessageStore;
use crate::queues::NoopAcknowledger;
use crate::telemetry::FileTelemetrySink;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Mutex;
use tokio::time::{sleep, Duration};

#[derive(Default)]
struct RecordingProcessor {
    processed: Mutex<Vec<String>>,
}

#[async_trait]
impl MessageProcessor for RecordingProcessor {
    async fn process(&self, message: &QueueMessage) -> Result<(), PipelineError> {
        self.processed.lock().await.push(message.id.clone());
        Ok(())
    }
}

struct FailingProcessor;

#[async_trait]
impl MessageProcessor for FailingProcessor {
    async fn process(&self, _message: &QueueMessage) -> Result<(), PipelineError> {
        Err(PipelineError::HttpProcessor("failed".to_string()))
    }
}

#[derive(Default)]
struct ConcurrencyProbeProcessor {
    active_tasks: AtomicUsize,
    max_seen_tasks: AtomicUsize,
}

#[async_trait]
impl MessageProcessor for ConcurrencyProbeProcessor {
    async fn process(&self, _message: &QueueMessage) -> Result<(), PipelineError> {
        let active_tasks = self.active_tasks.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_seen_tasks
            .fetch_max(active_tasks, Ordering::SeqCst);
        sleep(Duration::from_millis(10)).await;
        self.active_tasks.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn duplicate_message_is_acknowledged_without_reprocessing() {
    let directory = tempfile::tempdir().expect("tempdir");
    let telemetry = Arc::new(FileTelemetrySink::new(
        directory.path().join("events.jsonl"),
    ));
    let store = Arc::new(InMemoryProcessedMessageStore::default());
    let processor = Arc::new(RecordingProcessor::default());
    let pipeline = ConcurrentMessagePipeline::new(MessagePipelineParts {
        approach: MessageApproach::Standalone,
        processor: processor.clone(),
        telemetry,
        processed_store: store.clone(),
    });
    store
        .mark_processed(MessageApproach::Standalone, "m-1")
        .await
        .expect("mark duplicate");

    let failures = pipeline
        .process_with_ack(
            vec![QueueMessage::new("m-1", "body", "source")],
            Arc::new(NoopAcknowledger),
            1,
        )
        .await;

    assert!(failures.is_empty());
    assert!(processor.processed.lock().await.is_empty());
}

#[tokio::test]
async fn failed_message_is_not_marked_processed() {
    let directory = tempfile::tempdir().expect("tempdir");
    let telemetry = Arc::new(FileTelemetrySink::new(
        directory.path().join("events.jsonl"),
    ));
    let store = Arc::new(InMemoryProcessedMessageStore::default());
    let pipeline = ConcurrentMessagePipeline::new(MessagePipelineParts {
        approach: MessageApproach::Standalone,
        processor: Arc::new(FailingProcessor),
        telemetry,
        processed_store: store.clone(),
    });

    let failures = pipeline
        .process_with_ack(
            vec![QueueMessage::new("m-2", "body", "source")],
            Arc::new(NoopAcknowledger),
            1,
        )
        .await;

    assert_eq!(failures, vec!["m-2"]);
    assert!(!store
        .was_processed(MessageApproach::Standalone, "m-2")
        .await
        .expect("check processed"));
}

#[tokio::test]
async fn processing_respects_concurrency_limit() {
    let directory = tempfile::tempdir().expect("tempdir");
    let telemetry = Arc::new(FileTelemetrySink::new(
        directory.path().join("events.jsonl"),
    ));
    let store = Arc::new(InMemoryProcessedMessageStore::default());
    let processor = Arc::new(ConcurrencyProbeProcessor::default());
    let pipeline = ConcurrentMessagePipeline::new(MessagePipelineParts {
        approach: MessageApproach::Standalone,
        processor: processor.clone(),
        telemetry,
        processed_store: store,
    });
    let messages = (0..75)
        .map(|index| QueueMessage::new(format!("m-{index}"), "body", "source"))
        .collect();

    let failures = pipeline
        .process_with_ack(messages, Arc::new(NoopAcknowledger), 50)
        .await;

    assert!(failures.is_empty());
    assert!(processor.max_seen_tasks.load(Ordering::SeqCst) <= 50);
}
