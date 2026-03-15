use crate::progress::ProgressUpdate;
use crate::types::AppResult;
use std::sync::Arc;

#[async_trait::async_trait]
pub trait StreamSink: Send + Sync {
    async fn update(&self, update: ProgressUpdate) -> AppResult<()>;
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
        sink.update(ProgressUpdate::completed(reply.clone())).await?;
        Ok(reply)
    }
    async fn shutdown(&self) -> AppResult<()>;
}
