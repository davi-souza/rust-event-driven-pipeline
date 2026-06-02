use crate::domain::{MessageApproach, PipelineError, QueueMessage};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TelemetryEventType {
    Received,
    DuplicateSkipped,
    ProcessingStarted,
    ProcessingSucceeded,
    ProcessingFailed,
    Acknowledged,
    AckFailed,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TelemetryEvent {
    pub message_id: String,
    pub approach: MessageApproach,
    pub source_name: String,
    pub event_type: TelemetryEventType,
    pub payload: String,
    pub occurred_at: DateTime<Utc>,
    pub error: Option<String>,
}

impl TelemetryEvent {
    pub fn from_message(
        approach: MessageApproach,
        event_type: TelemetryEventType,
        message: &QueueMessage,
    ) -> Self {
        Self {
            message_id: message.id.clone(),
            approach,
            source_name: message.source_name.clone(),
            event_type,
            payload: message.body.clone(),
            occurred_at: Utc::now(),
            error: None,
        }
    }

    pub fn with_error(mut self, error: impl Into<String>) -> Self {
        self.error = Some(error.into());
        self
    }
}

#[async_trait]
pub trait TelemetrySink: Send + Sync {
    async fn record(&self, event: TelemetryEvent) -> Result<(), PipelineError>;
}

#[derive(Clone, Debug)]
pub struct FileTelemetrySink {
    path: PathBuf,
    write_lock: Arc<Mutex<()>>,
}

impl FileTelemetrySink {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            write_lock: Arc::new(Mutex::new(())),
        }
    }

    async fn ensure_parent_exists(&self) -> Result<(), PipelineError> {
        let Some(parent) = self.path.parent() else {
            return Ok(());
        };

        tokio::fs::create_dir_all(parent).await?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[async_trait]
impl TelemetrySink for FileTelemetrySink {
    async fn record(&self, event: TelemetryEvent) -> Result<(), PipelineError> {
        let _write_guard = self.write_lock.lock().await;
        self.ensure_parent_exists().await?;
        let line = serde_json::to_string(&event)?;
        let mut file = tokio::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&self.path)
            .await?;
        file.write_all(line.as_bytes()).await?;
        file.write_all(b"\n").await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::QueueMessage;

    #[tokio::test]
    async fn file_sink_appends_jsonl() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("events.jsonl");
        let sink = FileTelemetrySink::new(&path);
        let message = QueueMessage::new("m-1", "payload", "source");
        let event = TelemetryEvent::from_message(
            MessageApproach::Standalone,
            TelemetryEventType::Received,
            &message,
        );

        sink.record(event).await.expect("record event");

        let saved = tokio::fs::read_to_string(path).await.expect("read events");
        assert!(saved.contains("\"message_id\":\"m-1\""));
    }

    #[tokio::test]
    async fn file_sink_serializes_concurrent_writes() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("events.jsonl");
        let sink = FileTelemetrySink::new(&path);
        let mut tasks = Vec::new();

        for index in 0..50 {
            let sink = sink.clone();
            tasks.push(tokio::spawn(async move {
                let message = QueueMessage::new(format!("m-{index}"), "payload", "source");
                let event = TelemetryEvent::from_message(
                    MessageApproach::Lambda,
                    TelemetryEventType::Received,
                    &message,
                );
                sink.record(event).await.expect("record event");
            }));
        }

        for task in tasks {
            task.await.expect("join task");
        }

        let saved = tokio::fs::read_to_string(path).await.expect("read events");
        assert_eq!(saved.lines().count(), 50);
        for line in saved.lines() {
            serde_json::from_str::<TelemetryEvent>(line).expect("valid jsonl event");
        }
    }
}
