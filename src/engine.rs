use crate::types::AppResult;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StreamSnapshot {
    pub status: String,
    pub reasoning: String,
    pub output: String,
    pub done: bool,
}

#[async_trait::async_trait]
pub trait StreamSink: Send + Sync {
    async fn update(&self, snapshot: StreamSnapshot) -> AppResult<()>;
}

#[async_trait::async_trait]
pub trait Engine: Send + Sync {
    async fn create_session(&self) -> AppResult<String>;
    async fn send(&self, session_id: &str, input: &str) -> AppResult<String>;
    async fn stream(
        &self,
        session_id: &str,
        input: &str,
        sink: Arc<dyn StreamSink>,
    ) -> AppResult<String> {
        let reply = self.send(session_id, input).await?;
        sink.update(StreamSnapshot {
            status: "Completed".to_string(),
            output: reply.clone(),
            done: true,
            ..StreamSnapshot::default()
        })
        .await?;
        Ok(reply)
    }
    async fn shutdown(&self) -> AppResult<()>;
}
