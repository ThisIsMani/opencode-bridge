use crate::types::{AppResult, ThreadKey};
use async_trait::async_trait;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundMessage {
    pub thread: ThreadKey,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundMessage {
    pub thread: ThreadKey,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressUpdate {
    pub thread: ThreadKey,
    pub status: String,
    pub reasoning: String,
    pub output: String,
    pub done: bool,
}

#[async_trait]
pub trait ProgressSink: Send + Sync {
    async fn push(&self, update: ProgressUpdate) -> AppResult<()>;
}

#[async_trait]
pub trait ServiceHandler: Send + Sync {
    async fn handle_message(&self, message: InboundMessage) -> AppResult<OutboundMessage>;

    async fn handle_message_streaming(
        &self,
        message: InboundMessage,
        sink: Arc<dyn ProgressSink>,
    ) -> AppResult<OutboundMessage> {
        let reply = self.handle_message(message.clone()).await?;
        sink.push(ProgressUpdate {
            thread: reply.thread.clone(),
            status: "Completed".to_string(),
            reasoning: String::new(),
            output: reply.text.clone(),
            done: true,
        })
        .await?;
        Ok(reply)
    }
}

#[cfg(test)]
pub mod test_support {
    use super::{InboundMessage, OutboundMessage, ServiceHandler};
    use crate::types::{other, AppResult};
    use async_trait::async_trait;
    use std::sync::Mutex;

    pub struct MockHandler {
        calls: Mutex<Vec<InboundMessage>>,
        result: Mutex<Result<OutboundMessage, String>>,
    }

    impl MockHandler {
        pub fn ok(reply: OutboundMessage) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                result: Mutex::new(Ok(reply)),
            }
        }

        pub fn err(message: impl Into<String>) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                result: Mutex::new(Err(message.into())),
            }
        }

        pub fn calls(&self) -> Vec<InboundMessage> {
            self.calls.lock().expect("calls mutex poisoned").clone()
        }
    }

    #[async_trait]
    impl ServiceHandler for MockHandler {
        async fn handle_message(&self, message: InboundMessage) -> AppResult<OutboundMessage> {
            self.calls
                .lock()
                .expect("calls mutex poisoned")
                .push(message);

            match self.result.lock().expect("result mutex poisoned").clone() {
                Ok(reply) => Ok(reply),
                Err(message) => Err(other(message).into()),
            }
        }
    }
}
