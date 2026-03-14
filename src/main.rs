mod adapters;
mod bridge;
mod config;
mod engine;
mod opencode;
mod service;
mod slack;
mod state;
mod types;

use crate::adapters::slack::SlackAdapter;
use crate::bridge::Bridge;
use crate::config::Config;
use crate::engine::Engine;
use crate::opencode::OpenCode;
use crate::service::ServiceHandler;
use crate::slack::SlackApp;
use crate::state::SessionStore;
use crate::types::AppResult;
use std::sync::Arc;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> AppResult<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let config = Config::load()?;
    let state = SessionStore::load(&config.state_path).await?;
    let engine: Arc<dyn Engine> = Arc::new(OpenCode::connect(config.engine.as_opencode()?).await?);
    let bridge = Bridge::new(state, engine);
    let handler: Arc<dyn ServiceHandler> = bridge.clone();
    let adapter = Arc::new(SlackAdapter::new(handler));
    let slack_app = SlackApp::connect(&config, adapter).await?;

    info!("Bridge is running");

    tokio::select! {
        _ = slack_app.serve() => {}
        _ = tokio::signal::ctrl_c() => {
            info!("Received Ctrl+C, shutting down");
            slack_app.shutdown().await;
        }
    }

    bridge.shutdown().await?;
    Ok(())
}
