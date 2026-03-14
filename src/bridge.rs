use crate::engine::{Engine, StreamSink, StreamSnapshot};
use crate::service::{InboundMessage, OutboundMessage, ProgressSink, ProgressUpdate, ServiceHandler};
use crate::state::SessionStore;
use crate::types::{AppResult, ThreadKey};
use async_trait::async_trait;
use std::sync::Arc;

pub struct Bridge {
    engine: Arc<dyn Engine>,
    state: SessionStore,
}

impl Bridge {
    pub fn new(state: SessionStore, engine: Arc<dyn Engine>) -> Arc<Self> {
        Arc::new(Self { engine, state })
    }

    async fn get_or_create_session(&self, thread: &ThreadKey) -> AppResult<String> {
        if let Some(session_id) = self.state.get(thread).await {
            return Ok(session_id);
        }

        let session_id = self.engine.create_session().await?;
        self.state.insert(thread.clone(), session_id.clone()).await?;
        Ok(session_id)
    }

    async fn run_message(&self, thread: ThreadKey, text: &str) -> AppResult<String> {
        let session_id = self.get_or_create_session(&thread).await?;
        self.engine.send(&session_id, text).await
    }

    pub async fn shutdown(&self) -> AppResult<()> {
        self.engine.shutdown().await
    }
}

#[async_trait]
impl ServiceHandler for Bridge {
    async fn handle_message(&self, message: InboundMessage) -> AppResult<OutboundMessage> {
        let reply = self.run_message(message.thread.clone(), &message.text).await?;

        Ok(OutboundMessage {
            thread: message.thread,
            text: reply,
        })
    }

    async fn handle_message_streaming(
        &self,
        message: InboundMessage,
        sink: Arc<dyn ProgressSink>,
    ) -> AppResult<OutboundMessage> {
        let session_id = self.get_or_create_session(&message.thread).await?;
        let bridge_sink = Arc::new(BridgeProgressSink {
            thread: message.thread.clone(),
            sink,
        });
        let reply = self
            .engine
            .stream(&session_id, &message.text, bridge_sink)
            .await?;

        Ok(OutboundMessage {
            thread: message.thread,
            text: reply,
        })
    }
}

struct BridgeProgressSink {
    thread: ThreadKey,
    sink: Arc<dyn ProgressSink>,
}

#[async_trait]
impl StreamSink for BridgeProgressSink {
    async fn update(&self, snapshot: StreamSnapshot) -> AppResult<()> {
        self.sink
            .push(ProgressUpdate {
                thread: self.thread.clone(),
                status: snapshot.status,
                reasoning: snapshot.reasoning,
                output: snapshot.output,
                done: snapshot.done,
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::SessionStore;
    use async_trait::async_trait;
    use std::collections::{HashMap, VecDeque};
    use std::env;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::sync::Mutex;

    struct MockEngine {
        next_session: AtomicUsize,
        create_calls: AtomicUsize,
        shutdown_calls: AtomicUsize,
        sent_messages: Mutex<Vec<(String, String)>>,
        replies: Mutex<HashMap<String, VecDeque<String>>>,
    }

    impl MockEngine {
        fn new() -> Self {
            Self {
                next_session: AtomicUsize::new(1),
                create_calls: AtomicUsize::new(0),
                shutdown_calls: AtomicUsize::new(0),
                sent_messages: Mutex::new(Vec::new()),
                replies: Mutex::new(HashMap::new()),
            }
        }

        async fn push_reply(&self, session_id: &str, reply: &str) {
            let mut replies = self.replies.lock().await;
            replies
                .entry(session_id.to_string())
                .or_default()
                .push_back(reply.to_string());
        }

        fn create_calls(&self) -> usize {
            self.create_calls.load(Ordering::SeqCst)
        }

        fn shutdown_calls(&self) -> usize {
            self.shutdown_calls.load(Ordering::SeqCst)
        }

        async fn sent_messages(&self) -> Vec<(String, String)> {
            self.sent_messages.lock().await.clone()
        }
    }

    #[async_trait]
    impl Engine for MockEngine {
        async fn create_session(&self) -> AppResult<String> {
            self.create_calls.fetch_add(1, Ordering::SeqCst);
            let id = self.next_session.fetch_add(1, Ordering::SeqCst);
            Ok(format!("ses_{id}"))
        }

        async fn send(&self, session_id: &str, input: &str) -> AppResult<String> {
            self.sent_messages
                .lock()
                .await
                .push((session_id.to_string(), input.to_string()));

            let mut replies = self.replies.lock().await;
            let reply = replies
                .get_mut(session_id)
                .and_then(|items| items.pop_front())
                .unwrap_or_else(|| format!("reply:{session_id}:{input}"));

            Ok(reply)
        }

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

        async fn shutdown(&self) -> AppResult<()> {
            self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn creates_session_for_first_message() {
        let engine_impl = Arc::new(MockEngine::new());
        engine_impl.push_reply("ses_1", "first reply").await;
        let bridge = Bridge::new(test_store().await, engine_impl.clone());

        let response = bridge
            .run_message(ThreadKey::new("C1", "T1"), "hello")
            .await
            .unwrap();

        assert_eq!(response, "first reply");
        assert_eq!(engine_impl.create_calls(), 1);
        assert_eq!(
            engine_impl.sent_messages().await,
            vec![("ses_1".to_string(), "hello".to_string())]
        );
    }

    #[tokio::test]
    async fn reuses_session_for_same_thread() {
        let engine_impl = Arc::new(MockEngine::new());
        engine_impl.push_reply("ses_1", "first").await;
        engine_impl.push_reply("ses_1", "second").await;
        let bridge = Bridge::new(test_store().await, engine_impl.clone());

        let first = bridge
            .run_message(ThreadKey::new("C1", "T1"), "hello")
            .await
            .unwrap();
        let second = bridge
            .run_message(ThreadKey::new("C1", "T1"), "again")
            .await
            .unwrap();

        assert_eq!(first, "first");
        assert_eq!(second, "second");
        assert_eq!(engine_impl.create_calls(), 1);
        assert_eq!(
            engine_impl.sent_messages().await,
            vec![
                ("ses_1".to_string(), "hello".to_string()),
                ("ses_1".to_string(), "again".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn creates_different_sessions_for_different_threads() {
        let engine_impl = Arc::new(MockEngine::new());
        engine_impl.push_reply("ses_1", "thread one").await;
        engine_impl.push_reply("ses_2", "thread two").await;
        let bridge = Bridge::new(test_store().await, engine_impl.clone());

        let first = bridge
            .run_message(ThreadKey::new("C1", "T1"), "hello")
            .await
            .unwrap();
        let second = bridge
            .run_message(ThreadKey::new("C1", "T2"), "hello")
            .await
            .unwrap();

        assert_eq!(first, "thread one");
        assert_eq!(second, "thread two");
        assert_eq!(engine_impl.create_calls(), 2);
        assert_eq!(
            engine_impl.sent_messages().await,
            vec![
                ("ses_1".to_string(), "hello".to_string()),
                ("ses_2".to_string(), "hello".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn shutdown_delegates_to_engine() {
        let engine_impl = Arc::new(MockEngine::new());
        let bridge = Bridge::new(test_store().await, engine_impl.clone());

        bridge.shutdown().await.unwrap();

        assert_eq!(engine_impl.shutdown_calls(), 1);
    }

    async fn test_store() -> SessionStore {
        let path = unique_state_path();
        let store = SessionStore::load(&path).await.unwrap();
        let _ = tokio::fs::remove_file(&path).await;
        store
    }

    fn unique_state_path() -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        env::temp_dir().join(format!(
            "opencode-bridge-test-{}-{nanos}.json",
            std::process::id()
        ))
    }
}
