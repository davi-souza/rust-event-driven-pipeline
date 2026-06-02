use axum::extract::State;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use message_pipeline::TelemetryDashboard;
use std::env;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    init_tracing();
    let config = DashboardConfig::from_env();
    let state = Arc::new(AppState {
        dashboard: TelemetryDashboard::new(config.telemetry_paths),
        renderer_path: config.renderer_path,
    });
    let app = Router::new()
        .route("/", get(render_dashboard))
        .route("/health", get(health))
        .route("/process", post(process_placeholder))
        .layer(TraceLayer::new_for_http())
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(config.bind_address).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn health() -> &'static str {
    "ok"
}

async fn process_placeholder(body: String) -> Response {
    let message_size = body.len().to_string();
    let mut response = StatusCode::OK.into_response();
    response.headers_mut().insert(
        "x-processed-message-bytes",
        HeaderValue::from_str(&message_size).unwrap_or(HeaderValue::from_static("0")),
    );
    response
}

async fn render_dashboard(State(state): State<Arc<AppState>>) -> Response {
    match dashboard_html(state).await {
        Ok(html) => Html(html).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("dashboard render failed: {error}"),
        )
            .into_response(),
    }
}

async fn dashboard_html(state: Arc<AppState>) -> Result<String, Box<dyn std::error::Error>> {
    let snapshot = state.dashboard.snapshot().await?;
    let payload = serde_json::to_vec(&snapshot)?;
    let mut child = Command::new("node")
        .arg(&state.renderer_path)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().expect("renderer stdin");
    stdin.write_all(&payload).await?;
    drop(stdin);
    let output = child.wait_with_output().await?;
    if output.status.success() {
        return Ok(String::from_utf8(output.stdout)?);
    }
    Err(String::from_utf8_lossy(&output.stderr).to_string().into())
}

#[derive(Clone)]
struct AppState {
    dashboard: TelemetryDashboard,
    renderer_path: String,
}

struct DashboardConfig {
    bind_address: String,
    renderer_path: String,
    telemetry_paths: Vec<PathBuf>,
}

impl DashboardConfig {
    fn from_env() -> Self {
        Self {
            bind_address: env_value("DASHBOARD_BIND_ADDRESS", "0.0.0.0:8080"),
            renderer_path: env_value(
                "DASHBOARD_RENDERER_PATH",
                "apps/dashboard_server/frontend/dist/render.mjs",
            ),
            telemetry_paths: vec![
                PathBuf::from(env_value(
                    "LAMBDA_TELEMETRY_PATH",
                    "var/telemetry/lambda.jsonl",
                )),
                PathBuf::from(env_value(
                    "STANDALONE_TELEMETRY_PATH",
                    "var/telemetry/standalone.jsonl",
                )),
            ],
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
