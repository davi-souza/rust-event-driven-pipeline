use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter};
use thiserror::Error;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageApproach {
    Lambda,
    Standalone,
}

impl Display for MessageApproach {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Lambda => formatter.write_str("lambda"),
            Self::Standalone => formatter.write_str("standalone"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct QueueMessage {
    pub id: String,
    pub body: String,
    pub receipt_handle: Option<String>,
    pub source_name: String,
}

impl QueueMessage {
    pub fn new(
        id: impl Into<String>,
        body: impl Into<String>,
        source_name: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            body: body.into(),
            receipt_handle: None,
            source_name: source_name.into(),
        }
    }

    pub fn with_receipt_handle(mut self, receipt_handle: impl Into<String>) -> Self {
        self.receipt_handle = Some(receipt_handle.into());
        self
    }
}

#[derive(Debug, Error)]
pub enum PipelineError {
    #[error("aws sqs error: {0}")]
    AwsSqs(String),
    #[error("configuration error: {0}")]
    Configuration(String),
    #[error("http processor error: {0}")]
    HttpProcessor(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("queue message missing receipt handle: {0}")]
    MissingReceiptHandle(String),
    #[error("redis error: {0}")]
    Redis(#[from] redis::RedisError),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_uses_dashboard_names() {
        assert_eq!(MessageApproach::Lambda.to_string(), "lambda");
        assert_eq!(MessageApproach::Standalone.to_string(), "standalone");
    }

    #[test]
    fn receipt_handle_is_optional_until_queue_assigns_it() {
        let message = QueueMessage::new("id-1", "body", "source").with_receipt_handle("receipt");

        assert_eq!(message.receipt_handle.as_deref(), Some("receipt"));
    }
}
