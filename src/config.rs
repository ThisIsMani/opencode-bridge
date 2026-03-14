use crate::types::{other, AppResult};
use serde::Deserialize;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub struct Config {
    pub state_path: PathBuf,
    pub engine: EngineConfig,
    pub service: ServiceConfig,
}

#[derive(Clone, Debug)]
pub enum EngineConfig {
    Opencode(OpenCodeConfig),
}

#[derive(Clone, Debug)]
pub enum ServiceConfig {
    Slack(SlackConfig),
}

#[derive(Clone, Debug)]
pub struct OpenCodeConfig {
    pub connection: OpenCodeConnection,
    pub agent: Option<String>,
    pub model: Option<ModelSelection>,
}

#[derive(Clone, Debug)]
pub enum OpenCodeConnection {
    External {
        base_url: String,
    },
    Managed {
        bin: String,
        hostname: String,
        port: u16,
    },
}

#[derive(Clone, Debug)]
pub struct ModelSelection {
    pub provider_id: String,
    pub model_id: String,
}

#[derive(Clone, Debug)]
pub struct SlackConfig {
    pub app_token: String,
    pub bot_token: String,
}

#[derive(Deserialize)]
struct RawConfig {
    state_path: Option<PathBuf>,
    engine: RawEngineSelector,
    service: RawServiceSelector,
}

#[derive(Deserialize)]
struct RawEngineSelector {
    #[serde(rename = "type")]
    kind: String,
    opencode: Option<RawOpenCodeConfig>,
}

#[derive(Deserialize)]
struct RawServiceSelector {
    #[serde(rename = "type")]
    kind: String,
    slack: Option<RawSlackConfig>,
}

#[derive(Deserialize)]
struct RawOpenCodeConfig {
    mode: String,
    bin: Option<String>,
    hostname: Option<String>,
    port: Option<u16>,
    base_url: Option<String>,
    agent: Option<String>,
    model: Option<String>,
}

#[derive(Deserialize)]
struct RawSlackConfig {
    app_token: String,
    bot_token: String,
}

impl Config {
    pub fn load() -> AppResult<Self> {
        Self::from_file("config.toml")
    }

    pub fn from_file(path: impl AsRef<Path>) -> AppResult<Self> {
        let path = path.as_ref();
        let contents = fs::read_to_string(path)
            .map_err(|error| other(format!("failed to read {}: {error}", path.display())))?;
        let raw: RawConfig = toml::from_str(&contents)
            .map_err(|error| other(format!("failed to parse {}: {error}", path.display())))?;

        let state_path = raw.state_path.unwrap_or(default_state_path()?);

        Ok(Self {
            state_path,
            engine: parse_engine_config(raw.engine)?,
            service: parse_service_config(raw.service)?,
        })
    }
}

impl EngineConfig {
    pub fn as_opencode(&self) -> AppResult<&OpenCodeConfig> {
        match self {
            Self::Opencode(config) => Ok(config),
        }
    }
}

impl ServiceConfig {
    pub fn as_slack(&self) -> AppResult<&SlackConfig> {
        match self {
            Self::Slack(config) => Ok(config),
        }
    }
}

fn parse_engine_config(raw: RawEngineSelector) -> AppResult<EngineConfig> {
    match raw.kind.as_str() {
        "opencode" => {
            let raw = raw.opencode.ok_or_else(|| {
                other("missing [engine.opencode] section for engine.type = \"opencode\"")
            })?;
            Ok(EngineConfig::Opencode(parse_opencode_config(raw)?))
        }
        other_kind => Err(other(format!("unsupported engine.type `{other_kind}`")).into()),
    }
}

fn parse_service_config(raw: RawServiceSelector) -> AppResult<ServiceConfig> {
    match raw.kind.as_str() {
        "slack" => {
            let raw = raw.slack.ok_or_else(|| {
                other("missing [service.slack] section for service.type = \"slack\"")
            })?;
            Ok(ServiceConfig::Slack(parse_slack_config(raw)?))
        }
        other_kind => Err(other(format!("unsupported service.type `{other_kind}`")).into()),
    }
}

fn parse_opencode_config(raw: RawOpenCodeConfig) -> AppResult<OpenCodeConfig> {
    let agent = raw
        .agent
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let model = raw.model.map(|s| parse_model_selection(&s)).transpose()?;

    let connection = match raw.mode.as_str() {
        "external" => {
            let base_url = raw
                .base_url
                .ok_or_else(|| other("missing engine.opencode.base_url for external mode"))?
                .trim()
                .trim_end_matches('/')
                .to_string();
            if base_url.is_empty() {
                return Err(other("engine.opencode.base_url cannot be empty").into());
            }
            OpenCodeConnection::External { base_url }
        }
        "managed" => {
            let bin = raw
                .bin
                .unwrap_or_else(|| "opencode".to_string())
                .trim()
                .to_string();
            if bin.is_empty() {
                return Err(other("engine.opencode.bin cannot be empty").into());
            }

            let hostname = raw
                .hostname
                .unwrap_or_else(|| "127.0.0.1".to_string())
                .trim()
                .to_string();
            if hostname.is_empty() {
                return Err(other("engine.opencode.hostname cannot be empty").into());
            }

            let port = match raw.port.unwrap_or(0) {
                0 => find_free_port()?,
                value => value,
            };

            OpenCodeConnection::Managed {
                bin,
                hostname,
                port,
            }
        }
        other_mode => {
            return Err(other(format!("unsupported engine.opencode.mode `{other_mode}`")).into())
        }
    };

    Ok(OpenCodeConfig {
        connection,
        agent,
        model,
    })
}

fn parse_model_selection(value: &str) -> AppResult<ModelSelection> {
    let value = value.trim();
    let (provider_id, model_id) = value
        .split_once('/')
        .filter(|(provider, model)| !provider.is_empty() && !model.is_empty())
        .ok_or_else(|| other("engine.opencode.model must be in provider/model format"))?;

    Ok(ModelSelection {
        provider_id: provider_id.to_string(),
        model_id: model_id.to_string(),
    })
}

fn parse_slack_config(raw: RawSlackConfig) -> AppResult<SlackConfig> {
    let app_token = raw.app_token.trim().to_string();
    let bot_token = raw.bot_token.trim().to_string();

    if app_token.is_empty() {
        return Err(other("service.slack.app_token cannot be empty").into());
    }

    if bot_token.is_empty() {
        return Err(other("service.slack.bot_token cannot be empty").into());
    }

    Ok(SlackConfig {
        app_token,
        bot_token,
    })
}

fn default_state_path() -> AppResult<PathBuf> {
    Ok(std::env::current_dir()?
        .join(".opencode-bridge")
        .join("state.json"))
}

fn find_free_port() -> AppResult<u16> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let port = listener.local_addr()?.port();
    drop(listener);
    Ok(port)
}
