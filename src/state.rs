use crate::config::ModelSelection;
use crate::types::{AppResult, ThreadKey, other};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::fs;
use tokio::sync::Mutex;

const APP_STATE_VERSION: u32 = 1;

pub struct AppStateStore {
    path: PathBuf,
    state: Mutex<PersistedAppState>,
}

pub type SessionStore = AppStateStore;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ChannelSettings {
    pub directory: Option<String>,
    pub default_agent: Option<String>,
    pub default_model: Option<ModelSelection>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedThreadContext {
    pub directory: Option<String>,
    pub agent: Option<String>,
    pub model: Option<ModelSelection>,
    pub created_at: u64,
    pub updated_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedAppState {
    version: u32,
    routes: Vec<RouteEntry>,
    channels: Vec<ChannelEntry>,
    pinned_threads: Vec<PinnedThreadEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct RouteEntry {
    channel: String,
    thread_ts: String,
    session_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ChannelEntry {
    channel_id: String,
    settings: ChannelSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PinnedThreadEntry {
    channel: String,
    thread_ts: String,
    context: PinnedThreadContext,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LegacyRoutes {
    routes: Vec<RouteEntry>,
}

impl Default for PersistedAppState {
    fn default() -> Self {
        Self {
            version: APP_STATE_VERSION,
            routes: Vec::new(),
            channels: Vec::new(),
            pinned_threads: Vec::new(),
        }
    }
}

impl AppStateStore {
    pub async fn load(path: impl AsRef<Path>) -> AppResult<Self> {
        let path = path.as_ref().to_path_buf();
        let (state, migrated) = match fs::read_to_string(&path).await {
            Ok(contents) => decode_state(&contents)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                (PersistedAppState::default(), false)
            }
            Err(error) => return Err(error.into()),
        };

        let store = Self {
            path,
            state: Mutex::new(state),
        };

        if migrated {
            store.persist_current_state().await?;
        }

        Ok(store)
    }

    pub async fn get_session(&self, key: &ThreadKey) -> Option<String> {
        let state = self.state.lock().await;
        state
            .routes
            .iter()
            .find(|entry| entry.channel == key.channel && entry.thread_ts == key.thread_ts)
            .map(|entry| entry.session_id.clone())
    }

    pub async fn set_session(&self, key: ThreadKey, session_id: String) -> AppResult<()> {
        let snapshot = {
            let mut state = self.state.lock().await;
            match state
                .routes
                .iter_mut()
                .find(|entry| entry.channel == key.channel && entry.thread_ts == key.thread_ts)
            {
                Some(entry) => entry.session_id = session_id,
                None => state.routes.push(RouteEntry {
                    channel: key.channel,
                    thread_ts: key.thread_ts,
                    session_id,
                }),
            }
            state.clone()
        };

        self.persist(snapshot).await
    }

    #[allow(dead_code)]
    pub async fn get_channel_settings(&self, channel_id: &str) -> Option<ChannelSettings> {
        let state = self.state.lock().await;
        state
            .channels
            .iter()
            .find(|entry| entry.channel_id == channel_id)
            .map(|entry| entry.settings.clone())
    }

    #[allow(dead_code)]
    pub async fn set_channel_settings(
        &self,
        channel_id: impl Into<String>,
        settings: ChannelSettings,
    ) -> AppResult<()> {
        let channel_id = channel_id.into();
        let snapshot = {
            let mut state = self.state.lock().await;
            match state.channels.iter_mut().find(|entry| entry.channel_id == channel_id) {
                Some(entry) => entry.settings = settings,
                None => state.channels.push(ChannelEntry { channel_id, settings }),
            }
            state.clone()
        };

        self.persist(snapshot).await
    }

    #[allow(dead_code)]
    pub async fn get_pinned_thread_context(
        &self,
        thread: &ThreadKey,
    ) -> Option<PinnedThreadContext> {
        let state = self.state.lock().await;
        state
            .pinned_threads
            .iter()
            .find(|entry| entry.channel == thread.channel && entry.thread_ts == thread.thread_ts)
            .map(|entry| entry.context.clone())
    }

    #[allow(dead_code)]
    pub async fn set_pinned_thread_context(
        &self,
        thread: &ThreadKey,
        context: PinnedThreadContext,
    ) -> AppResult<()> {
        let snapshot = {
            let mut state = self.state.lock().await;
            match state
                .pinned_threads
                .iter_mut()
                .find(|entry| entry.channel == thread.channel && entry.thread_ts == thread.thread_ts)
            {
                Some(entry) => entry.context = context,
                None => state.pinned_threads.push(PinnedThreadEntry {
                    channel: thread.channel.clone(),
                    thread_ts: thread.thread_ts.clone(),
                    context,
                }),
            }
            state.clone()
        };

        self.persist(snapshot).await
    }

    async fn persist_current_state(&self) -> AppResult<()> {
        let snapshot = self.state.lock().await.clone();
        self.persist(snapshot).await
    }

    async fn persist(&self, state: PersistedAppState) -> AppResult<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).await?;
        }

        let json = serde_json::to_string_pretty(&state)?;
        let temp_path = self.path.with_extension("json.tmp");
        fs::write(&temp_path, json).await?;
        fs::rename(&temp_path, &self.path).await?;
        Ok(())
    }
}

fn decode_state(contents: &str) -> AppResult<(PersistedAppState, bool)> {
    if let Ok(state) = serde_json::from_str::<PersistedAppState>(contents) {
        if state.version != APP_STATE_VERSION {
            return Err(other(format!(
                "unsupported state version `{}`; expected `{APP_STATE_VERSION}`",
                state.version
            ))
            .into());
        }
        return Ok((state, false));
    }

    let legacy: LegacyRoutes = serde_json::from_str(contents)?;
    Ok((
        PersistedAppState {
            routes: legacy.routes,
            ..PersistedAppState::default()
        },
        true,
    ))
}

#[allow(dead_code)]
pub fn current_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[tokio::test]
    async fn migrates_legacy_route_state() {
        let path = unique_state_path();
        fs::write(
            &path,
            r#"{
  "routes": [
    {
      "channel": "C1",
      "thread_ts": "T1",
      "session_id": "ses_1"
    }
  ]
}"#,
        )
        .await
        .unwrap();

        let store = AppStateStore::load(&path).await.unwrap();
        let session = store.get_session(&ThreadKey::new("C1", "T1")).await;
        let persisted = fs::read_to_string(&path).await.unwrap();

        assert_eq!(session.as_deref(), Some("ses_1"));
        assert!(persisted.contains("\"version\": 1"));
        assert!(persisted.contains("\"channels\": []"));
        assert!(persisted.contains("\"pinned_threads\": []"));

        let _ = fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn persists_channel_settings() {
        let path = unique_state_path();
        let store = AppStateStore::load(&path).await.unwrap();
        let settings = ChannelSettings {
            directory: Some("/tmp/project".to_string()),
            default_agent: Some("builder".to_string()),
            default_model: Some(ModelSelection {
                provider_id: "openai".to_string(),
                model_id: "gpt-5".to_string(),
            }),
        };

        store
            .set_channel_settings("C1", settings.clone())
            .await
            .unwrap();

        let reloaded = AppStateStore::load(&path).await.unwrap();
        let persisted_json = fs::read_to_string(&path).await.unwrap();
        let persisted = reloaded.get_channel_settings("C1").await;

        assert_eq!(persisted, Some(settings));
        assert!(persisted_json.contains("\"default_model\": \"openai/gpt-5\""));

        let _ = fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn persists_pinned_thread_context() {
        let path = unique_state_path();
        let store = AppStateStore::load(&path).await.unwrap();
        let thread = ThreadKey::new("C1", "T1");
        let context = PinnedThreadContext {
            directory: Some("/tmp/project".to_string()),
            agent: Some("builder".to_string()),
            model: None,
            created_at: current_timestamp(),
            updated_at: current_timestamp(),
        };

        store
            .set_pinned_thread_context(&thread, context.clone())
            .await
            .unwrap();

        let reloaded = AppStateStore::load(&path).await.unwrap();
        assert_eq!(reloaded.get_pinned_thread_context(&thread).await, Some(context));

        let _ = fs::remove_file(&path).await;
    }

    fn unique_state_path() -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        env::temp_dir().join(format!(
            "opencode-bridge-state-test-{}-{nanos}.json",
            std::process::id()
        ))
    }
}
