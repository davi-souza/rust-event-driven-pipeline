use aws_config::BehaviorVersion;
use aws_sdk_sqs::Client as SqsClient;
use message_pipeline::{
    AwsSqsQueue, ConcurrentMessagePipeline, FileTelemetrySink, HttpMessageProcessor,
    MessageApproach, MessagePipelineParts, MessageSource, RedisProcessedMessageStore,
    RedisStreamQueue, RedisStreamQueueConfig,
};
use std::env;
use std::sync::Arc;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

const MAX_CONCURRENT_MESSAGES: usize = 50;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    init_tracing();
    let config = StandaloneConfig::from_env();
    let redis_client = redis::Client::open(config.redis_url.clone())?;
    let processed_store = Arc::new(RedisProcessedMessageStore::new(
        redis_client.clone(),
        Duration::from_secs(300),
    ));
    let telemetry = Arc::new(FileTelemetrySink::new(config.telemetry_path.clone()));
    let processor = Arc::new(HttpMessageProcessor::new(config.processor_endpoint.clone()));
    let pipeline = ConcurrentMessagePipeline::new(MessagePipelineParts {
        approach: MessageApproach::Standalone,
        processor,
        telemetry,
        processed_store,
    });

    run_consumer(config, redis_client, pipeline).await
}

async fn run_consumer(
    config: StandaloneConfig,
    redis_client: redis::Client,
    pipeline: ConcurrentMessagePipeline,
) -> Result<(), Box<dyn std::error::Error>> {
    if config.runtime == "aws" {
        let aws_config = aws_config::load_defaults(BehaviorVersion::latest()).await;
        let queue = Arc::new(AwsSqsQueue::new(
            SqsClient::new(&aws_config),
            config.sqs_queue_url,
            10,
        ));
        return consume_forever(queue, pipeline).await;
    }

    let queue = Arc::new(RedisStreamQueue::new(RedisStreamQueueConfig {
        client: redis_client,
        stream_name: config.redis_stream_name,
        consumer_group: "standalone-consumers".to_string(),
        consumer_name: config.consumer_name,
        batch_size: MAX_CONCURRENT_MESSAGES,
    }));
    consume_forever(queue, pipeline).await
}

async fn consume_forever<Q>(
    queue: Arc<Q>,
    pipeline: ConcurrentMessagePipeline,
) -> Result<(), Box<dyn std::error::Error>>
where
    Q: MessageSource + message_pipeline::MessageAcknowledger + 'static,
{
    loop {
        let batch = queue.receive().await?;
        if batch.messages.is_empty() {
            continue;
        }

        let failures = pipeline
            .process_with_ack(batch.messages, queue.clone(), MAX_CONCURRENT_MESSAGES)
            .await;
        if !failures.is_empty() {
            tracing::warn!(?failures, "some messages failed and will be retried");
        }
    }
}

struct StandaloneConfig {
    consumer_name: String,
    processor_endpoint: String,
    redis_stream_name: String,
    redis_url: String,
    runtime: String,
    sqs_queue_url: String,
    telemetry_path: String,
}

impl StandaloneConfig {
    fn from_env() -> Self {
        Self {
            consumer_name: env_value("CONSUMER_NAME", "standalone-local"),
            processor_endpoint: env_value("PROCESSOR_ENDPOINT", "http://main:8080/process"),
            redis_stream_name: env_value("STANDALONE_REDIS_STREAM", "standalone_messages"),
            redis_url: env_value("REDIS_URL", "redis://redis:6379"),
            runtime: env_value("RUNTIME", "redis"),
            sqs_queue_url: env_value("SQS_QUEUE_URL", ""),
            telemetry_path: env_value(
                "STANDALONE_TELEMETRY_PATH",
                "var/telemetry/standalone.jsonl",
            ),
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
