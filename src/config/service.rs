mod slack;

pub use self::slack::SlackConfig;
use super::core::Validator;
use crate::adapters::slack::SlackAdapter;
use crate::slack::SlackApp;
use crate::types::AppResult;
use serde::Deserialize;
use std::sync::Arc;

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServiceConfig {
    Slack(SlackConfig),
}

impl ServiceConfig {
    pub async fn build(&self, adapter: Arc<SlackAdapter>) -> AppResult<SlackApp> {
        match self {
            Self::Slack(config) => SlackApp::connect_with_config(config, adapter).await,
        }
    }
}

impl Validator for ServiceConfig {
    fn validate(self) -> AppResult<Self> {
        match self {
            Self::Slack(config) => Ok(Self::Slack(config.validate()?)),
        }
    }
}
