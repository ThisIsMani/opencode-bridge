use super::super::core::Validator;
use super::super::NonEmptyString;
use crate::types::AppResult;
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
pub struct SlackConfig {
    pub app_token: NonEmptyString,
    pub bot_token: NonEmptyString,
}

impl Validator for SlackConfig {
    fn validate(self) -> AppResult<Self> {
        Ok(self)
    }
}
