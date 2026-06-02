use aws_lambda_events::event::sqs::{SqsBatchResponse, SqsEvent};
use lambda_runtime::{run, service_fn, Error, LambdaEvent};
use message_pipeline::{
    ConcurrentMessagePipeline, FileTelemetrySink, HttpMessageProcessor, MessageApproach,
    MessagePipelineParts, MessageSource, NoopAcknowledger, QueueMessage,
    RedisProcessedMessageStore, RedisStreamQueue, RedisStreamQueueConfig, SourceMessageBatch,
};
use std::env;
use std::sync::Arc;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

const LAMBDA_BATCH_SIZE: usize = 50;
type AppError = Box<dyn std::error::Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), Error> {
    init_tracing();
    let config = LambdaConfig::from_env();
    if config.runtime == "aws" {
        return run(service_fn(handle_lambda_event)).await;
    }

    run_local_lambda(config).await?;
    Ok(())
}

async fn handle_lambda_event(event: LambdaEvent<SqsEvent>) -> Result<SqsBatchResponse, Error> {
    let pipeline = build_pipeline(LambdaConfig::from_env())?;
    let messages = event
        .payload
        .records
        .into_iter()
        .filter_map(lambda_message)
        .collect::<Vec<_>>();
    let failures = pipeline
        .process_with_ack(messages, Arc::new(NoopAcknowledger), LAMBDA_BATCH_SIZE)
        .await;
    Ok(batch_response(failures))
}

async fn run_local_lambda(config: LambdaConfig) -> Result<(), AppError> {
    let redis_client = redis::Client::open(config.redis_url.clone())?;
    let queue = Arc::new(RedisStreamQueue::new(RedisStreamQueueConfig {
        client: redis_client,
        stream_name: config.redis_stream_name.clone(),
        consumer_group: "lambda-consumers".to_string(),
        consumer_name: config.consumer_name.clone(),
        batch_size: LAMBDA_BATCH_SIZE,
    }));
    let pipeline = build_pipeline(config)?;

    loop {
        let SourceMessageBatch { messages } = queue.receive().await?;
        if messages.is_empty() {
            continue;
        }
        let failures = pipeline
            .process_with_ack(messages, queue.clone(), LAMBDA_BATCH_SIZE)
            .await;
        if !failures.is_empty() {
            tracing::warn!(?failures, "local lambda batch has failed records");
        }
    }
}

fn build_pipeline(config: LambdaConfig) -> Result<ConcurrentMessagePipeline, AppError> {
    let redis_client = redis::Client::open(config.redis_url)?;
    let processed_store = Arc::new(RedisProcessedMessageStore::new(
        redis_client,
        Duration::from_secs(300),
    ));
    let telemetry = Arc::new(FileTelemetrySink::new(config.telemetry_path));
    let processor = Arc::new(HttpMessageProcessor::new(config.processor_endpoint));
    Ok(ConcurrentMessagePipeline::new(MessagePipelineParts {
        approach: MessageApproach::Lambda,
        processor,
        telemetry,
        processed_store,
    }))
}

fn lambda_message(record: aws_lambda_events::event::sqs::SqsMessage) -> Option<QueueMessage> {
    let id = record.message_id?;
    let body = record.body.unwrap_or_default();
    Some(QueueMessage::new(id, body, "aws_lambda_sqs_event"))
}

fn batch_response(failures: Vec<String>) -> SqsBatchResponse {
    let batch_item_failures = failures
        .into_iter()
        .map(|item_identifier| aws_lambda_events::event::sqs::BatchItemFailure { item_identifier })
        .collect();
    SqsBatchResponse {
        batch_item_failures,
    }
}

#[derive(Clone)]
struct LambdaConfig {
    consumer_name: String,
    processor_endpoint: String,
    redis_stream_name: String,
    redis_url: String,
    runtime: String,
    telemetry_path: String,
}

impl LambdaConfig {
    fn from_env() -> Self {
        Self {
            consumer_name: env_value("CONSUMER_NAME", "lambda-local"),
            processor_endpoint: env_value("PROCESSOR_ENDPOINT", "http://main:8080/process"),
            redis_stream_name: env_value("LAMBDA_REDIS_STREAM", "lambda_messages"),
            redis_url: env_value("REDIS_URL", "redis://redis:6379"),
            runtime: env_value("RUNTIME", "redis"),
            telemetry_path: env_value("LAMBDA_TELEMETRY_PATH", "var/telemetry/lambda.jsonl"),
        }
    }
}

fn env_value(name: &str, fallback: &str) -> String {
    env::var(name).unwrap_or_else(|_| fallback.to_string())
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_response_contains_failed_message_ids() {
        let response = batch_response(vec!["m-1".to_string(), "m-2".to_string()]);

        let ids = response
            .batch_item_failures
            .into_iter()
            .map(|failure| failure.item_identifier)
            .collect::<Vec<_>>();

        assert_eq!(ids, vec!["m-1", "m-2"]);
    }
}
