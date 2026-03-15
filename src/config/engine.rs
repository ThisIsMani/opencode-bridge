mod opencode;

pub use self::opencode::{OpenCodeConfig, OpenCodeConnection};
use super::core::Validator;
use crate::engine::Engine;
use crate::opencode::OpenCode;
use crate::types::AppResult;
use serde::Deserialize;
use std::sync::Arc;

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EngineConfig {
    Opencode(OpenCodeConfig),
}

impl EngineConfig {
    pub async fn build(&self) -> AppResult<Arc<dyn Engine>> {
        match self {
            Self::Opencode(config) => Ok(Arc::new(OpenCode::connect(config).await?)),
        }
    }
}

impl Validator for EngineConfig {
    fn validate(self) -> AppResult<Self> {
        match self {
            Self::Opencode(config) => Ok(Self::Opencode(config.validate()?)),
        }
    }
}
