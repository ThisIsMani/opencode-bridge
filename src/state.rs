use crate::types::{AppResult, ThreadKey};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::fs;
use tokio::sync::Mutex;

#[derive(Default)]
pub struct SessionStore {
    path: PathBuf,
    routes: Mutex<HashMap<ThreadKey, String>>,
}

#[derive(Default, Serialize, Deserialize)]
struct PersistedRoutes {
    routes: Vec<RouteEntry>,
}

#[derive(Serialize, Deserialize)]
struct RouteEntry {
    channel: String,
    thread_ts: String,
    session_id: String,
}

impl SessionStore {
    pub async fn load(path: impl AsRef<Path>) -> AppResult<Self> {
        let path = path.as_ref().to_path_buf();
        let routes = match fs::read_to_string(&path).await {
            Ok(contents) => {
                let persisted: PersistedRoutes = serde_json::from_str(&contents)?;
                persisted
                    .routes
                    .into_iter()
                    .map(|entry| {
                        (
                            ThreadKey::new(entry.channel, entry.thread_ts),
                            entry.session_id,
                        )
                    })
                    .collect()
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(error) => return Err(error.into()),
        };

        Ok(Self {
            path,
            routes: Mutex::new(routes),
        })
    }

    pub async fn get(&self, key: &ThreadKey) -> Option<String> {
        self.routes.lock().await.get(key).cloned()
    }

    pub async fn insert(&self, key: ThreadKey, session_id: String) -> AppResult<()> {
        let snapshot = {
            let mut routes = self.routes.lock().await;
            routes.insert(key, session_id);
            routes.clone()
        };

        self.persist(snapshot).await
    }

    async fn persist(&self, routes: HashMap<ThreadKey, String>) -> AppResult<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).await?;
        }

        let persisted = PersistedRoutes {
            routes: routes
                .into_iter()
                .map(|(key, session_id)| RouteEntry {
                    channel: key.channel,
                    thread_ts: key.thread_ts,
                    session_id,
                })
                .collect(),
        };

        let json = serde_json::to_string_pretty(&persisted)?;
        fs::write(&self.path, json).await?;
        Ok(())
    }
}
