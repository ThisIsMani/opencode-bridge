#[cfg(test)]
use super::ModelSelection;
use super::{EngineConfig, NonEmptyString, ServiceConfig};
use crate::types::{AppResult, other};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, serde::Deserialize)]
pub struct Config {
    #[serde(default = "default_state_path")]
    pub state_path: PathBuf,
    #[serde(default = "default_user_secret_path")]
    pub user_secret_path: PathBuf,
    #[serde(default = "default_user_secret_key_env")]
    pub user_secret_key_env: NonEmptyString,
    pub engine: EngineConfig,
    pub service: ServiceConfig,
}

pub(crate) trait Validator: Sized {
    fn validate(self) -> AppResult<Self>;
}

impl Config {
    pub fn load() -> AppResult<Self> {
        Self::from_file("config.toml")
    }

    pub fn from_file(path: impl AsRef<Path>) -> AppResult<Self> {
        let path = path.as_ref();
        let contents = fs::read_to_string(path)
            .map_err(|error| other(format!("failed to read {}: {error}", path.display())))?;
        Self::from_str(&contents)
            .map_err(|error| other(format!("failed to parse {}: {error}", path.display())))?
            .validate()
    }

    fn from_str(contents: &str) -> Result<Self, toml::de::Error> {
        toml::from_str(contents)
    }
}

impl Validator for Config {
    fn validate(mut self) -> AppResult<Self> {
        self.engine = self.engine.validate()?;
        self.service = self.service.validate()?;
        Ok(self)
    }
}

fn default_state_path() -> PathBuf {
    PathBuf::from(".opencode-bridge").join("state.json")
}

fn default_user_secret_path() -> PathBuf {
    PathBuf::from(".opencode-bridge")
        .join("secrets")
        .join("users.enc")
}

fn default_user_secret_key_env() -> NonEmptyString {
    NonEmptyString::new("OPENCODE_BRIDGE_SECRET_KEY").expect("default env key is non-empty")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::OpenCodeConnection;

    #[test]
    fn parses_managed_config_without_nested_sections() {
        let config = Config::from_str(
            r#"
                [engine]
                type = "opencode"
                mode = "managed"

                [service]
                type = "slack"
                app_token = "xapp-token"
                bot_token = "xoxb-token"
            "#,
        )
        .unwrap()
        .validate()
        .unwrap();

        match &config.engine {
            EngineConfig::Opencode(opencode) => {
                assert_eq!(opencode.agent, None);
                assert_eq!(opencode.model, None);

                match &opencode.connection {
                    OpenCodeConnection::Managed {
                        bin,
                        hostname,
                        port,
                    } => {
                        assert_eq!(bin.as_str(), "opencode");
                        assert_eq!(hostname.as_str(), "127.0.0.1");
                        assert!(*port > 0);
                    }
                    OpenCodeConnection::External { .. } => panic!("expected managed connection"),
                }
            }
        }
    }

    #[test]
    fn parses_external_config_and_normalizes_values() {
        let config = Config::from_str(
            r#"
                user_secret_key_env = "  CUSTOM_ENV  "

                [engine]
                type = "opencode"
                mode = "external"
                base_url = " http://127.0.0.1:7777/ "
                agent = "  builder  "
                model = "openai/gpt-5"

                [service]
                type = "slack"
                app_token = "xapp-token"
                bot_token = "xoxb-token"
            "#,
        )
        .unwrap()
        .validate()
        .unwrap();

        assert_eq!(config.user_secret_key_env.as_str(), "CUSTOM_ENV");

        match &config.engine {
            EngineConfig::Opencode(opencode) => {
                assert_eq!(opencode.agent.as_deref(), Some("  builder  "));
                assert_eq!(
                    opencode.model,
                    Some(ModelSelection {
                        provider_id: "openai".to_string(),
                        model_id: "gpt-5".to_string(),
                    })
                );

                match &opencode.connection {
                    OpenCodeConnection::External { base_url } => {
                        assert_eq!(base_url, "http://127.0.0.1:7777");
                    }
                    OpenCodeConnection::Managed { .. } => panic!("expected external connection"),
                }
            }
        }
    }
}
