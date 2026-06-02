use redis::AsyncCommands;
use serde_json::json;
use std::env;
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = SeederConfig::from_env();
    let client = redis::Client::open(config.redis_url)?;
    let mut connection = client.get_multiplexed_async_connection().await?;

    for index in 0..config.message_count {
        insert_message(&mut connection, &config.lambda_stream, index).await?;
        insert_message(&mut connection, &config.standalone_stream, index).await?;
    }

    println!(
        "inserted {} messages into {} and {}",
        config.message_count, config.lambda_stream, config.standalone_stream
    );
    Ok(())
}

async fn insert_message(
    connection: &mut redis::aio::MultiplexedConnection,
    stream_name: &str,
    index: usize,
) -> redis::RedisResult<()> {
    let message_id = Uuid::new_v4().to_string();
    let body = json!({
        "id": message_id,
        "sequence": index,
        "kind": "local-poc-message"
    })
    .to_string();

    connection
        .xadd::<_, _, _, _, ()>(stream_name, "*", &[("id", message_id), ("body", body)])
        .await
}

struct SeederConfig {
    lambda_stream: String,
    message_count: usize,
    redis_url: String,
    standalone_stream: String,
}

impl SeederConfig {
    fn from_env() -> Self {
        Self {
            lambda_stream: env_value("LAMBDA_REDIS_STREAM", "lambda_messages"),
            message_count: env_value("SEED_MESSAGE_COUNT", "25").parse().unwrap_or(25),
            redis_url: env_value("REDIS_URL", "redis://redis:6379"),
            standalone_stream: env_value("STANDALONE_REDIS_STREAM", "standalone_messages"),
        }
    }
}

fn env_value(name: &str, fallback: &str) -> String {
    env::var(name).unwrap_or_else(|_| fallback.to_string())
}
