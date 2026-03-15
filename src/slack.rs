use crate::adapters::slack::SlackAdapter;
use crate::config::SlackConfig;
use crate::progress::{ProgressPhase, ProgressUpdate, TerminalState, ToolStatus};
use crate::service::{OutboundMessage, ProgressSink, ThreadProgressUpdate};
use crate::types::{other, AppResult, ThreadKey};
use slack_morphism::prelude::*;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::Mutex as AsyncMutex;
use tracing::{error, info, warn};

static SLACK_CONTEXT: OnceLock<Arc<SlackContext>> = OnceLock::new();
const EVENT_DEDUPE_TTL: Duration = Duration::from_secs(10 * 60);
const STREAM_UPDATE_INTERVAL: Duration = Duration::from_secs(2);
const STREAM_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const MAX_PROGRESS_CHARS: usize = 3500;

struct SlackContext {
    adapter: Arc<SlackAdapter>,
    client: Arc<SlackHyperClient>,
    bot_token: SlackApiToken,
    deduper: EventDeduper,
}

pub struct SlackApp {
    listener: SlackClientSocketModeListener<SlackClientHyperHttpsConnector>,
}

pub async fn push_event_handler(
    event: SlackPushEventCallback,
    _client: Arc<SlackHyperClient>,
    _states: SlackClientEventsUserState,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(context) = SLACK_CONTEXT.get() else {
        return Err(other("slack context not initialized").into());
    };

    let event_id = event.event_id.to_string();
    if !context.deduper.should_process(&event_id) {
        info!(event_id = %event_id, "Ignoring duplicate Slack event");
        return Ok(());
    }

    match event.event {
        SlackEventCallbackBody::AppMention(mention) => {
            let channel = mention.channel.to_string();
            let thread_ts = mention
                .origin
                .thread_ts
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_else(|| mention.origin.ts.to_string());
            let user_id = mention.user.to_string();
            let Some(inbound) = context.adapter.inbound_from_mention(
                &channel,
                &thread_ts,
                Some(&user_id),
                mention.content.text.as_deref().unwrap_or_default(),
            ) else {
                return Ok(());
            };
            
            info!(channel = %channel, thread_ts = %thread_ts, user_id = %user_id, "Received Slack mention");

            let progress_thread = ThreadKey::new(channel.clone(), thread_ts.clone());
            let progress_ts = context
                .adapter
                .post_progress_message(
                    &context.client,
                    &context.bot_token,
                    &progress_thread,
                    "Starting OpenCode run...",
                )
                .await?;

            let progress_sink = Arc::new(SlackProgressSink::new(
                context.adapter.clone(),
                context.client.clone(),
                context.bot_token.clone(),
                progress_thread.clone(),
                progress_ts.clone(),
            ));

            let stream_result = tokio::time::timeout(
                STREAM_TIMEOUT,
                context
                    .adapter
                    .handle_inbound_streaming(inbound.clone(), progress_sink.clone()),
            )
            .await;

            match stream_result {
                Ok(Ok(_)) => {
                    progress_sink.flush_pending().await?;
                }
                Ok(Err(error)) if error.to_string().contains("stream setup failed") => {
                    let reply = context.adapter.handle_inbound(inbound).await.unwrap_or_else(|fallback_error| OutboundMessage {
                        thread: progress_thread.clone(),
                        text: format!("Error: {fallback_error}"),
                    });
                    context
                        .adapter
                        .update_progress_message(
                            &context.client,
                            &context.bot_token,
                            &progress_thread,
                            &progress_ts,
                            &render_terminal_message(&reply.text, true),
                        )
                        .await?;
                }
                Ok(Err(error)) => {
                    error!(channel = %channel, thread_ts = %thread_ts, error = %error, "Streaming bridge request failed");
                    context
                        .adapter
                        .update_progress_message(
                            &context.client,
                            &context.bot_token,
                            &progress_thread,
                            &progress_ts,
                            &render_terminal_message(&format!("Error: {error}"), false),
                        )
                        .await?;
                }
                Err(_) => {
                    context
                        .adapter
                        .update_progress_message(
                            &context.client,
                            &context.bot_token,
                            &progress_thread,
                            &progress_ts,
                            &render_terminal_message("Error: streaming timed out", false),
                        )
                        .await?;
                }
            }
        }
        SlackEventCallbackBody::Message(message) => {
            info!(channel = ?message.origin.channel, user = ?message.sender.user, "Ignoring Slack message event");
        }
        other => {
            warn!(event = ?other, "Ignoring unsupported Slack push event");
        }
    }

    Ok(())
}

struct SlackProgressSink {
    adapter: Arc<SlackAdapter>,
    client: Arc<SlackHyperClient>,
    bot_token: SlackApiToken,
    thread: ThreadKey,
    message_ts: String,
    state: AsyncMutex<SlackProgressState>,
}

struct SlackProgressState {
    last_update: Option<Instant>,
    pending: Option<ThreadProgressUpdate>,
}

impl SlackProgressSink {
    fn new(
        adapter: Arc<SlackAdapter>,
        client: Arc<SlackHyperClient>,
        bot_token: SlackApiToken,
        thread: ThreadKey,
        message_ts: String,
    ) -> Self {
        Self {
            adapter,
            client,
            bot_token,
            thread,
            message_ts,
            state: AsyncMutex::new(SlackProgressState {
                last_update: None,
                pending: None,
            }),
        }
    }

    async fn flush_pending(&self) -> AppResult<()> {
        let update = {
            let mut state = self.state.lock().await;
            state.pending.take()
        };

        if let Some(update) = update {
            self.publish(update).await?;
        }

        Ok(())
    }

    async fn publish(&self, update: ThreadProgressUpdate) -> AppResult<()> {
        self.adapter
            .update_progress_message(
                &self.client,
                &self.bot_token,
                &self.thread,
                &self.message_ts,
                &render_progress_message(&update.progress),
            )
            .await?;

        let mut state = self.state.lock().await;
        state.last_update = Some(Instant::now());
        Ok(())
    }
}

#[async_trait::async_trait]
impl ProgressSink for SlackProgressSink {
    async fn push(&self, update: ThreadProgressUpdate) -> AppResult<()> {
        let should_publish = {
            let mut state = self.state.lock().await;
            let now = Instant::now();
            let should_publish = !matches!(update.progress.terminal, TerminalState::Running)
                || state
                    .last_update
                    .is_none_or(|last_update| now.duration_since(last_update) >= STREAM_UPDATE_INTERVAL);
            if should_publish {
                state.pending = None;
            } else {
                state.pending = Some(update.clone());
            }
            should_publish
        };

        if should_publish {
            self.publish(update).await?;
        }

        Ok(())
    }
}

fn render_progress_message(update: &ProgressUpdate) -> String {
    let mut sections = Vec::new();
    sections.push(format!("Status: {}", render_phase(&update.phase)));
    if !update.reasoning_preview.trim().is_empty() {
        sections.push(format!(
            "Thinking:\n{}",
            trim_for_slack(update.reasoning_preview.trim())
        ));
    }
    if !update.output_preview.trim().is_empty() {
        sections.push(format!(
            "Output:\n{}",
            trim_for_slack(update.output_preview.trim())
        ));
    }

    match &update.terminal {
        TerminalState::Running => {}
        TerminalState::Succeeded => sections.push("Done.".to_string()),
        TerminalState::Failed { message } => {
            sections.push(format!("Failed: {}", trim_for_slack(message.trim())));
        }
    }

    trim_for_slack(&sections.join("\n\n"))
}

fn render_phase(phase: &ProgressPhase) -> String {
    match phase {
        ProgressPhase::Initializing => "Initializing".to_string(),
        ProgressPhase::Working => "Working".to_string(),
        ProgressPhase::Finalizing => "Finalizing".to_string(),
        ProgressPhase::Tool { name, status } => match status {
            ToolStatus::Pending => format!("Waiting on {name}"),
            ToolStatus::Running => format!("Running {name}"),
            ToolStatus::Completed => format!("Completed {name}"),
            ToolStatus::Failed => format!("Failed {name}"),
        },
    }
}

fn render_terminal_message(text: &str, completed: bool) -> String {
    let status = if completed { "Completed" } else { "Failed" };
    trim_for_slack(&format!("Status: {status}\n\nOutput:\n{}", text.trim()))
}

fn trim_for_slack(text: &str) -> String {
    let trimmed = text.trim();
    if trimmed.chars().count() <= MAX_PROGRESS_CHARS {
        return trimmed.to_string();
    }

    let keep = MAX_PROGRESS_CHARS.saturating_sub(24);
    let tail = trimmed
        .chars()
        .rev()
        .take(keep)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<String>();
    format!("...\n\n{tail}")
}

impl SlackApp {
    pub(crate) async fn connect_with_config(slack: &SlackConfig, adapter: Arc<SlackAdapter>) -> AppResult<Self> {
        let connector = SlackClientHyperConnector::new()?;
        let client = Arc::new(SlackClient::new(connector));
        let bot_token = SlackApiToken::new(slack.bot_token.to_string().into());
        let app_token = SlackApiToken::new(slack.app_token.to_string().into());

        let session = client.open_session(&bot_token);
        let auth = session.auth_test().await?;
        info!(user_id = %auth.user_id, "Slack bot token verified");

        let _ = SLACK_CONTEXT.set(Arc::new(SlackContext {
            adapter,
            client: client.clone(),
            bot_token: bot_token.clone(),
            deduper: EventDeduper::new(EVENT_DEDUPE_TTL),
        }));

        let callbacks = SlackSocketModeListenerCallbacks::new().with_push_events(push_event_handler);
        let environment = Arc::new(SlackClientEventsListenerEnvironment::new(client));
        let listener = SlackClientSocketModeListener::new(
            &SlackClientSocketModeConfig::new(),
            environment,
            callbacks,
        );

        listener.listen_for(&app_token).await?;
        info!("Slack Socket Mode WebSocket connected");

        Ok(Self { listener })
    }

    pub async fn serve(&self) -> i32 {
        self.listener.serve().await
    }

    pub async fn shutdown(&self) {
        self.listener.shutdown().await;
    }
}

struct EventDeduper {
    ttl: Duration,
    seen: Mutex<HashMap<String, Instant>>,
}

impl EventDeduper {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            seen: Mutex::new(HashMap::new()),
        }
    }

    fn should_process(&self, event_id: &str) -> bool {
        self.should_process_at(event_id, Instant::now())
    }

    fn should_process_at(&self, event_id: &str, now: Instant) -> bool {
        let mut seen = self.seen.lock().expect("event dedupe mutex poisoned");
        seen.retain(|_, seen_at| now.duration_since(*seen_at) < self.ttl);

        if seen.contains_key(event_id) {
            return false;
        }

        seen.insert(event_id.to_string(), now);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::EventDeduper;
    use std::time::{Duration, Instant};

    #[test]
    fn duplicate_event_ids_are_dropped_within_ttl() {
        let deduper = EventDeduper::new(Duration::from_secs(600));
        let now = Instant::now();

        assert!(deduper.should_process_at("Ev123", now));
        assert!(!deduper.should_process_at("Ev123", now + Duration::from_secs(5)));
    }

    #[test]
    fn event_ids_are_accepted_again_after_ttl_expires() {
        let deduper = EventDeduper::new(Duration::from_secs(10));
        let now = Instant::now();

        assert!(deduper.should_process_at("Ev123", now));
        assert!(deduper.should_process_at("Ev123", now + Duration::from_secs(11)));
    }

    #[test]
    fn different_event_ids_are_processed_independently() {
        let deduper = EventDeduper::new(Duration::from_secs(600));
        let now = Instant::now();

        assert!(deduper.should_process_at("Ev123", now));
        assert!(deduper.should_process_at("Ev456", now + Duration::from_secs(1)));
    }
}
