use crate::service::{InboundMessage, OutboundMessage, ProgressSink, ServiceHandler};
use crate::types::{AppResult, ThreadKey};
use slack_morphism::prelude::*;
use std::sync::Arc;

pub struct SlackAdapter {
    handler: Arc<dyn ServiceHandler>,
}

impl SlackAdapter {
    pub fn new(handler: Arc<dyn ServiceHandler>) -> Self {
        Self { handler }
    }

    pub fn inbound_from_mention(
        &self,
        channel: &str,
        thread_ts: &str,
        user_id: Option<&str>,
        text: &str,
    ) -> Option<InboundMessage> {
        let text = clean_mention_text(text);
        if text.is_empty() {
            return None;
        }

        Some(InboundMessage {
            thread: ThreadKey::new(channel, thread_ts),
            user_id: user_id.map(ToString::to_string),
            text,
        })
    }

    pub async fn handle_inbound(&self, message: InboundMessage) -> AppResult<OutboundMessage> {
        self.handler.handle_message(message).await
    }

    pub async fn handle_inbound_streaming(
        &self,
        message: InboundMessage,
        sink: Arc<dyn ProgressSink>,
    ) -> AppResult<OutboundMessage> {
        self.handler.handle_message_streaming(message, sink).await
    }

    pub async fn post_progress_message(
        &self,
        client: &Arc<SlackHyperClient>,
        bot_token: &SlackApiToken,
        thread: &ThreadKey,
        text: &str,
    ) -> AppResult<String> {
        let session = client.open_session(bot_token);
        let request = SlackApiChatPostMessageRequest::new(
            SlackChannelId(thread.channel.clone()),
            SlackMessageContent::new().with_text(text.to_string()),
        )
        .with_thread_ts(SlackTs(thread.thread_ts.clone()));

        let response = session.chat_post_message(&request).await?;
        Ok(response.ts.to_string())
    }

    pub async fn update_progress_message(
        &self,
        client: &Arc<SlackHyperClient>,
        bot_token: &SlackApiToken,
        thread: &ThreadKey,
        message_ts: &str,
        text: &str,
    ) -> AppResult<()> {
        let session = client.open_session(bot_token);
        let request = SlackApiChatUpdateRequest {
            channel: SlackChannelId(thread.channel.clone()),
            content: SlackMessageContent::new().with_text(text.to_string()),
            ts: SlackTs(message_ts.to_string()),
            as_user: None,
            link_names: None,
            parse: None,
            reply_broadcast: None,
        };

        session.chat_update(&request).await?;
        Ok(())
    }
}

fn clean_mention_text(text: &str) -> String {
    let mut parts = text.split_whitespace();

    if matches!(parts.next(), Some(first) if first.starts_with("<@") && first.ends_with('>')) {
        parts.collect::<Vec<_>>().join(" ")
    } else {
        text.trim().to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::SlackAdapter;
    use crate::service::test_support::MockHandler;
    use crate::service::OutboundMessage;
    use crate::types::ThreadKey;
    use std::sync::Arc;

    #[tokio::test]
    async fn single_inbound_message_produces_single_reply() {
        let thread = ThreadKey::new("C123", "1710000000.100");
        let handler = Arc::new(MockHandler::ok(OutboundMessage {
            thread: thread.clone(),
            text: "hello back".to_string(),
        }));
        let adapter = SlackAdapter::new(handler.clone());

        let inbound = adapter
            .inbound_from_mention("C123", "1710000000.100", Some("U123"), "<@U999> hello bridge")
            .expect("mention should produce an inbound message");
        let outbound = adapter
            .handle_inbound(inbound.clone())
            .await
            .expect("handler should succeed");

        assert_eq!(handler.calls(), vec![inbound.clone()]);
        assert_eq!(inbound.user_id.as_deref(), Some("U123"));
        assert_eq!(outbound.text, "hello back");
        assert_eq!(outbound.thread, thread);
    }

    #[test]
    fn empty_mention_text_is_ignored() {
        let adapter = SlackAdapter::new(Arc::new(MockHandler::err("should not be called")));

        let inbound = adapter.inbound_from_mention("C123", "1710000000.100", Some("U123"), "<@U123>");

        assert!(inbound.is_none());
    }
}
