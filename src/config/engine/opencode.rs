use super::super::core::Validator;
use super::super::{ModelSelection, NonEmptyString};
use crate::types::AppResult;
use serde::{Deserialize, Deserializer};
use std::net::TcpListener;

#[derive(Clone, Debug, Deserialize)]
pub struct OpenCodeConfig {
    #[serde(flatten)]
    pub connection: OpenCodeConnection,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub model: Option<ModelSelection>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum OpenCodeConnection {
    External {
        #[serde(deserialize_with = "deserialize_base_url")]
        base_url: String,
    },
    Managed {
        #[serde(default = "default_opencode_bin")]
        bin: NonEmptyString,
        #[serde(default = "default_opencode_hostname")]
        hostname: NonEmptyString,
        #[serde(default)]
        port: u16,
    },
}

impl Validator for OpenCodeConfig {
    fn validate(mut self) -> AppResult<Self> {
        self.connection = self.connection.validate()?;
        Ok(self)
    }
}

impl Validator for OpenCodeConnection {
    fn validate(self) -> AppResult<Self> {
        match self {
            Self::Managed {
                bin,
                hostname,
                port,
            } => Ok(Self::Managed {
                bin,
                hostname,
                port: if port == 0 { find_free_port()? } else { port },
            }),
            Self::External { base_url } => Ok(Self::External { base_url }),
        }
    }
}

fn default_opencode_bin() -> NonEmptyString {
    NonEmptyString::new("opencode").expect("default binary is non-empty")
}

fn default_opencode_hostname() -> NonEmptyString {
    NonEmptyString::new("127.0.0.1").expect("default hostname is non-empty")
}

fn deserialize_base_url<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let value = NonEmptyString::deserialize(deserializer)?;
    Ok(value.trim_end_matches('/').to_string())
}

fn find_free_port() -> AppResult<u16> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let port = listener.local_addr()?.port();
    drop(listener);
    Ok(port)
}
