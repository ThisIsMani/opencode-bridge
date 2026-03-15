use crate::types::{AppResult, other};
use aes_gcm_siv::aead::{Aead, KeyInit};
use aes_gcm_siv::{Aes256GcmSiv, Nonce};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::fs;
use tokio::sync::Mutex;

const USER_SECRET_VERSION: u32 = 1;
const NONCE_SIZE: usize = 12;

#[allow(dead_code)]
#[async_trait]
pub trait UserSecretStore: Send + Sync {
    async fn get_api_key(&self, user_id: &str, provider_id: &str) -> AppResult<Option<String>>;
    async fn set_api_key(&self, user_id: &str, provider_id: &str, api_key: String) -> AppResult<()>;
}

#[allow(dead_code)]
pub struct EncryptedFileUserSecretStore {
    path: PathBuf,
    key: Option<[u8; 32]>,
    users: Mutex<HashMap<String, HashMap<String, String>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EncryptedSecretFile {
    version: u32,
    nonce: String,
    ciphertext: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct UserSecretPayload {
    users: Vec<UserSecretEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct UserSecretEntry {
    user_id: String,
    providers: Vec<ProviderSecretEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProviderSecretEntry {
    provider_id: String,
    api_key: String,
}

impl EncryptedFileUserSecretStore {
    pub async fn load(path: impl AsRef<Path>, key_env: &str) -> AppResult<Self> {
        let key = match std::env::var(key_env) {
            Ok(value) => Some(parse_base64_key(&value)?),
            Err(std::env::VarError::NotPresent) => None,
            Err(error) => return Err(other(format!("failed to read {key_env}: {error}")).into()),
        };

        Self::load_with_key(path, key).await
    }

    async fn load_with_key(path: impl AsRef<Path>, key: Option<[u8; 32]>) -> AppResult<Self> {
        let path = path.as_ref().to_path_buf();
        let users = match fs::read_to_string(&path).await {
            Ok(contents) => decode_user_secrets(&contents, key.as_ref())?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(error) => return Err(error.into()),
        };

        Ok(Self {
            path,
            key,
            users: Mutex::new(users),
        })
    }

    #[allow(dead_code)]
    async fn persist(&self, users: HashMap<String, HashMap<String, String>>) -> AppResult<()> {
        let key = self
            .key
            .as_ref()
            .ok_or_else(|| other("user secret encryption key is not configured"))?;

        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).await?;
        }

        let payload = UserSecretPayload {
            users: users
                .into_iter()
                .map(|(user_id, providers)| UserSecretEntry {
                    user_id,
                    providers: providers
                        .into_iter()
                        .map(|(provider_id, api_key)| ProviderSecretEntry { provider_id, api_key })
                        .collect(),
                })
                .collect(),
        };
        let plaintext = serde_json::to_vec(&payload)?;
        let encrypted = encrypt_payload(key, &plaintext)?;
        let json = serde_json::to_string_pretty(&encrypted)?;
        let temp_path = self.path.with_extension("enc.tmp");
        fs::write(&temp_path, json).await?;
        fs::rename(&temp_path, &self.path).await?;
        Ok(())
    }
}

#[async_trait]
impl UserSecretStore for EncryptedFileUserSecretStore {
    async fn get_api_key(&self, user_id: &str, provider_id: &str) -> AppResult<Option<String>> {
        Ok(self
            .users
            .lock()
            .await
            .get(user_id)
            .and_then(|providers| providers.get(provider_id))
            .cloned())
    }

    async fn set_api_key(&self, user_id: &str, provider_id: &str, api_key: String) -> AppResult<()> {
        if user_id.trim().is_empty() {
            return Err(other("user_id cannot be empty").into());
        }
        if provider_id.trim().is_empty() {
            return Err(other("provider_id cannot be empty").into());
        }
        if api_key.trim().is_empty() {
            return Err(other("api_key cannot be empty").into());
        }

        let snapshot = {
            let mut users = self.users.lock().await;
            users
                .entry(user_id.to_string())
                .or_default()
                .insert(provider_id.to_string(), api_key);
            users.clone()
        };

        self.persist(snapshot).await
    }
}

fn parse_base64_key(value: &str) -> AppResult<[u8; 32]> {
    let bytes = STANDARD
        .decode(value.trim())
        .map_err(|error| other(format!("invalid base64 secret key: {error}")))?;
    if bytes.len() != 32 {
        return Err(other("secret key must decode to exactly 32 bytes").into());
    }

    let mut key = [0u8; 32];
    key.copy_from_slice(&bytes);
    Ok(key)
}

fn decode_user_secrets(
    contents: &str,
    key: Option<&[u8; 32]>,
) -> AppResult<HashMap<String, HashMap<String, String>>> {
    let key = key.ok_or_else(|| other("user secret encryption key is required to decrypt stored credentials"))?;
    let encrypted: EncryptedSecretFile = serde_json::from_str(contents)?;
    if encrypted.version != USER_SECRET_VERSION {
        return Err(other(format!(
            "unsupported user secret version `{}`; expected `{USER_SECRET_VERSION}`",
            encrypted.version
        ))
        .into());
    }

    let plaintext = decrypt_payload(key, &encrypted)?;
    let payload: UserSecretPayload = serde_json::from_slice(&plaintext)?;
    Ok(payload
        .users
        .into_iter()
        .map(|entry| {
            (
                entry.user_id,
                entry
                    .providers
                    .into_iter()
                    .map(|provider| (provider.provider_id, provider.api_key))
                    .collect(),
            )
        })
        .collect())
}

#[allow(dead_code)]
fn encrypt_payload(key: &[u8; 32], plaintext: &[u8]) -> AppResult<EncryptedSecretFile> {
    let cipher = Aes256GcmSiv::new_from_slice(key)
        .map_err(|error| other(format!("failed to initialize cipher: {error}")))?;
    let mut nonce_bytes = [0u8; NONCE_SIZE];
    rand::thread_rng().fill_bytes(&mut nonce_bytes);
    let nonce = Nonce::from_slice(&nonce_bytes);
    let ciphertext = cipher
        .encrypt(nonce, plaintext)
        .map_err(|error| other(format!("failed to encrypt user secrets: {error}")))?;

    Ok(EncryptedSecretFile {
        version: USER_SECRET_VERSION,
        nonce: STANDARD.encode(nonce_bytes),
        ciphertext: STANDARD.encode(ciphertext),
    })
}

fn decrypt_payload(key: &[u8; 32], encrypted: &EncryptedSecretFile) -> AppResult<Vec<u8>> {
    let cipher = Aes256GcmSiv::new_from_slice(key)
        .map_err(|error| other(format!("failed to initialize cipher: {error}")))?;
    let nonce = STANDARD
        .decode(&encrypted.nonce)
        .map_err(|error| other(format!("invalid stored nonce: {error}")))?;
    if nonce.len() != NONCE_SIZE {
        return Err(other("stored nonce has invalid length").into());
    }
    let ciphertext = STANDARD
        .decode(&encrypted.ciphertext)
        .map_err(|error| other(format!("invalid stored ciphertext: {error}")))?;

    cipher
        .decrypt(Nonce::from_slice(&nonce), ciphertext.as_ref())
        .map_err(|error| other(format!("failed to decrypt user secrets: {error}")).into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use std::env;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[tokio::test]
    async fn encrypted_store_round_trips_without_plaintext_leak() {
        let path = unique_secret_path();
        let key = [7u8; 32];
        let store = EncryptedFileUserSecretStore::load_with_key(&path, Some(key))
            .await
            .unwrap();

        store
            .set_api_key("U123", "openai", "sk-live-secret".to_string())
            .await
            .unwrap();

        let reloaded = EncryptedFileUserSecretStore::load_with_key(&path, Some(key))
            .await
            .unwrap();
        let persisted = fs::read_to_string(&path).await.unwrap();

        assert_eq!(
            reloaded.get_api_key("U123", "openai").await.unwrap(),
            Some("sk-live-secret".to_string())
        );
        assert!(!persisted.contains("sk-live-secret"));
        assert!(persisted.contains("\"ciphertext\""));

        let _ = fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn missing_key_is_allowed_until_secrets_are_written() {
        let path = unique_secret_path();
        let store = EncryptedFileUserSecretStore::load_with_key(&path, None)
            .await
            .unwrap();

        assert_eq!(store.get_api_key("U123", "openai").await.unwrap(), None);
        assert!(store
            .set_api_key("U123", "openai", "sk-live-secret".to_string())
            .await
            .is_err());
    }

    #[test]
    fn parses_base64_key() {
        let encoded = STANDARD.encode([1u8; 32]);
        let parsed = parse_base64_key(&encoded).unwrap();
        assert_eq!(parsed, [1u8; 32]);
    }

    fn unique_secret_path() -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        env::temp_dir().join(format!(
            "opencode-bridge-secret-test-{}-{nanos}.enc",
            std::process::id()
        ))
    }
}
