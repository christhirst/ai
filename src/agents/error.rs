use crate::agents::tools::{ExaToolError, LiteratureToolError, OctenToolError};
use thiserror::Error;

/// Unified error type for agent configuration, runtime execution, tool usage, and orchestration.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AgentError {
    /// Missing or invalid configuration (e.g. API keys, base URLs, unsupported provider, empty candidates).
    #[error("Configuration error: {0}")]
    Config(String),

    /// Requested model is not supported by the selected provider.
    #[error("Unsupported model '{model}': {reason}")]
    UnsupportedModel { model: String, reason: String },

    /// Invalid thinking level specification.
    #[error("Invalid thinking_level '{0}': allowed values are 'minimal', 'low', 'medium', 'high'.")]
    InvalidThinkingLevel(String),

    /// Underlying LLM or HTTP provider failure.
    #[error("Provider/LLM error: {0}")]
    Provider(String),

    /// Quota exhaustion, billing limit, or rate limiting error.
    #[error("Quota or rate limit exceeded for model '{model}': {message}")]
    QuotaOrRateLimit { model: String, message: String },

    /// Failed to parse structured JSON output from an LLM response.
    #[error("JSON parse error: {0}")]
    JsonParse(String),

    /// External or internal tool invocation error.
    #[error("Tool error: {0}")]
    Tool(String),

    /// Requested agent role was not found in the role registry.
    #[error("Agent role '{0}' not found")]
    RoleNotFound(String),

    /// Subagent or execution budget exceeded.
    #[error("Agent budget exceeded: requested {requested}, remaining {remaining}")]
    BudgetExceeded { requested: usize, remaining: usize },

    /// Run-level execution timeout exceeded.
    #[error("Agent execution timed out after {0:?}")]
    Timeout(std::time::Duration),

    /// General agent execution failure.
    #[error("Agent execution error: {0}")]
    Execution(String),
}

impl AgentError {
    /// Returns `true` when this error represents LLM quota exhaustion or rate limiting.
    pub fn is_quota_or_rate_limit(&self) -> bool {
        match self {
            Self::QuotaOrRateLimit { .. } => true,
            Self::Provider(msg) | Self::Execution(msg) | Self::Tool(msg) => {
                crate::agents::runtime::is_quota_or_rate_limit_error(msg)
            }
            Self::Config(_)
            | Self::UnsupportedModel { .. }
            | Self::InvalidThinkingLevel(_)
            | Self::JsonParse(_)
            | Self::RoleNotFound(_)
            | Self::BudgetExceeded { .. }
            | Self::Timeout(_) => false,
        }
    }

    /// Annotates an error with the sequence of candidate models attempted when fallbacks were used.
    pub fn with_tried_models(self, tried_models: &[String]) -> Self {
        if tried_models.len() <= 1 {
            return self;
        }
        let suffix = format!(" (tried models: {})", tried_models.join(" -> "));
        match self {
            Self::QuotaOrRateLimit { model, message } => Self::QuotaOrRateLimit {
                model,
                message: format!("{message}{suffix}"),
            },
            Self::Provider(msg) => Self::Provider(format!("{msg}{suffix}")),
            Self::Execution(msg) => Self::Execution(format!("{msg}{suffix}")),
            Self::Tool(msg) => Self::Tool(format!("{msg}{suffix}")),
            other => other,
        }
    }
}

impl From<ExaToolError> for AgentError {
    fn from(err: ExaToolError) -> Self {
        Self::Tool(err.to_string())
    }
}

impl From<OctenToolError> for AgentError {
    fn from(err: OctenToolError) -> Self {
        Self::Tool(err.to_string())
    }
}

impl From<LiteratureToolError> for AgentError {
    fn from(err: LiteratureToolError) -> Self {
        Self::Tool(err.to_string())
    }
}

impl From<rig::http_client::Error> for AgentError {
    fn from(err: rig::http_client::Error) -> Self {
        Self::Provider(err.to_string())
    }
}

impl From<serde_json::Error> for AgentError {
    fn from(err: serde_json::Error) -> Self {
        Self::JsonParse(err.to_string())
    }
}
