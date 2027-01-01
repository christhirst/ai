use crate::agents::error::AgentError;
use crate::agents::evidence::EvidenceLedger;
use crate::agents::tools::{
    ResolvedMcpTools, ResolvedSearchTools, SearchToolsSelection, build_agent_with_tools,
    resolve_search_tool_instances_with_options,
};
use crate::config::{AppConfig, ModelProvider};
use crate::grpc::file_attachment::DocumentAttachment;
use rig::completion::Message;
use rig::completion::message::{Document, DocumentMediaType, DocumentSourceKind, UserContent};
use rig::prelude::*;
use rig::providers::{gemini, openai};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use serde_json::json;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

/// Thread-safe tracker recording models that have hit quota or rate limits during an operation.
#[derive(Clone, Default, Debug)]
pub struct ExhaustedModelTracker(Arc<Mutex<HashSet<String>>>);

impl ExhaustedModelTracker {
    /// Creates a new empty tracker.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a tracker initialized from a legacy `&Mutex<HashSet<String>>`.
    pub fn from_legacy_mutex(mutex: &Mutex<HashSet<String>>) -> Self {
        let initial = mutex.lock().map(|g| g.clone()).unwrap_or_default();
        Self(Arc::new(Mutex::new(initial)))
    }

    /// Merges any newly marked exhausted models back into a legacy `&Mutex<HashSet<String>>`.
    pub fn sync_to_legacy_mutex(&self, mutex: &Mutex<HashSet<String>>) {
        if let Ok(mut guard) = mutex.lock() {
            guard.extend(self.snapshot());
        }
    }

    /// Returns `true` if `model` has already been marked exhausted.
    pub fn is_exhausted(&self, model: &str) -> bool {
        self.0.lock().map(|g| g.contains(model)).unwrap_or(false)
    }

    /// Marks `model` as exhausted so subsequent steps can prefer fallback models first.
    pub fn mark_exhausted(&self, model: impl Into<String>) {
        if let Ok(mut guard) = self.0.lock() {
            guard.insert(model.into());
        }
    }

    /// Returns a cloned snapshot of all models currently marked as exhausted.
    pub fn snapshot(&self) -> HashSet<String> {
        self.0.lock().map(|g| g.clone()).unwrap_or_default()
    }
}

/// Default concurrency for executing multiple Rig tool calls emitted within a single LLM turn.
pub const DEFAULT_TOOL_CONCURRENCY: usize = 4;

/// Unified options controlling provider selection, model overrides, tools, attachments, and fallbacks.
#[derive(Debug, Clone)]
pub struct AgentRunOptions {
    pub provider: Option<String>,
    pub model: Option<String>,
    pub temperature: Option<f64>,
    pub preamble: Option<String>,
    pub enable_grounding: bool,
    pub thinking_level: Option<String>,
    pub base_url: Option<String>,
    pub attachments: Vec<DocumentAttachment>,
    pub search_tools: SearchToolsSelection,
    pub mcp_tools: ResolvedMcpTools,
    pub fallback_models: Vec<String>,
    pub exhausted_models: Option<ExhaustedModelTracker>,
    pub max_turns: Option<usize>,
    pub evidence_ledger: Option<EvidenceLedger>,
    pub verify_citations: bool,
    pub tool_concurrency: Option<usize>,
    pub llm_http_client: Option<rig::http_client::ReqwestClient>,
    pub tool_http_client: Option<reqwest::Client>,
}

impl Default for AgentRunOptions {
    fn default() -> Self {
        Self {
            provider: None,
            model: None,
            temperature: None,
            preamble: None,
            enable_grounding: false,
            thinking_level: None,
            base_url: None,
            attachments: Vec::new(),
            search_tools: SearchToolsSelection::default(),
            mcp_tools: ResolvedMcpTools::empty(),
            fallback_models: Vec::new(),
            exhausted_models: None,
            max_turns: None,
            evidence_ledger: None,
            verify_citations: true,
            tool_concurrency: None,
            llm_http_client: None,
            tool_http_client: None,
        }
    }
}

impl AgentRunOptions {
    /// Creates default [`AgentRunOptions`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Overrides the configured provider name.
    pub fn with_provider(mut self, provider: impl Into<String>) -> Self {
        self.provider = Some(provider.into());
        self
    }

    /// Overrides the configured model name.
    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    /// Overrides the sampling temperature.
    pub fn with_temperature(mut self, temperature: f64) -> Self {
        self.temperature = Some(temperature);
        self
    }

    /// Overrides the system preamble.
    pub fn with_preamble(mut self, preamble: impl Into<String>) -> Self {
        self.preamble = Some(preamble.into());
        self
    }

    /// Sets whether native search grounding should be enabled (when no external tools conflict).
    pub fn with_enable_grounding(mut self, enable_grounding: bool) -> Self {
        self.enable_grounding = enable_grounding;
        self
    }

    /// Sets the thinking level (`minimal`, `low`, `medium`, or `high`).
    pub fn with_thinking_level(mut self, thinking_level: impl Into<String>) -> Self {
        self.thinking_level = Some(thinking_level.into());
        self
    }

    /// Overrides the provider base URL.
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = Some(base_url.into());
        self
    }

    /// Attaches multimodal or text documents to the prompt.
    pub fn with_attachments(mut self, attachments: Vec<DocumentAttachment>) -> Self {
        self.attachments = attachments;
        self
    }

    /// Configures external search tools (Exa.ai / Octen.ai).
    pub fn with_search_tools(mut self, search_tools: SearchToolsSelection) -> Self {
        self.search_tools = search_tools;
        self
    }

    /// Attaches pre-resolved MCP tools (e.g. from `solid-api`) to this agent run.
    pub fn with_mcp_tools(mut self, mcp_tools: ResolvedMcpTools) -> Self {
        self.mcp_tools = mcp_tools;
        self
    }

    /// Configures ordered fallback model names to try when quota/rate limits occur.
    pub fn with_fallback_models(mut self, fallback_models: Vec<String>) -> Self {
        self.fallback_models = fallback_models;
        self
    }

    /// Attaches a shared [`ExhaustedModelTracker`] across multiple agent invocations.
    pub fn with_exhausted_models(mut self, exhausted_models: ExhaustedModelTracker) -> Self {
        self.exhausted_models = Some(exhausted_models);
        self
    }

    /// Overrides the maximum tool-calling turns for Rig's agent loop.
    pub fn with_max_turns(mut self, max_turns: usize) -> Self {
        self.max_turns = Some(max_turns);
        self
    }

    /// Attaches a shared [`EvidenceLedger`] across tool calls and sub-agents.
    pub fn with_evidence_ledger(mut self, ledger: EvidenceLedger) -> Self {
        self.evidence_ledger = Some(ledger);
        self
    }

    /// Enables or disables deterministic citation URL verification against the evidence ledger.
    pub fn with_verify_citations(mut self, verify_citations: bool) -> Self {
        self.verify_citations = verify_citations;
        self
    }

    /// Sets the maximum number of tool calls executed concurrently within a single LLM turn.
    pub fn with_tool_concurrency(mut self, tool_concurrency: usize) -> Self {
        self.tool_concurrency = Some(tool_concurrency.max(1));
        self
    }

    /// Supplies a reusable HTTP client for LLM provider requests (connection pool reuse).
    pub fn with_llm_http_client(mut self, client: rig::http_client::ReqwestClient) -> Self {
        self.llm_http_client = Some(client);
        self
    }

    /// Supplies a reusable HTTP client for external search and literature tool requests.
    pub fn with_tool_http_client(mut self, client: reqwest::Client) -> Self {
        self.tool_http_client = Some(client);
        self
    }
}

/// Output and execution metadata returned from an agent prompt run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentRunOutcome {
    pub raw_response: String,
    pub model_used: String,
    pub provider: ModelProvider,
    pub duration_ms: u64,
}

/// Combines any decoded UTF-8 text attachments with the user prompt.
pub fn build_effective_prompt_with_text_attachments(
    prompt: &str,
    attachments: &[DocumentAttachment],
) -> String {
    if attachments.is_empty() {
        return prompt.to_string();
    }

    let mut text_parts = Vec::new();
    for att in attachments {
        if let DocumentAttachment::Text { content, filename } = att {
            let file_label = filename
                .as_deref()
                .map(|n| format!(" (from file '{n}')"))
                .unwrap_or_default();
            text_parts.push(format!(
                "DOCUMENT CONTENT{file_label}:\n\
                ====================\n\
                {content}\n\
                ===================="
            ));
        }
    }

    if text_parts.is_empty() {
        prompt.to_string()
    } else {
        format!(
            "{}\n\nEXTRACTION INSTRUCTION:\n{prompt}",
            text_parts.join("\n\n")
        )
    }
}

/// Builds the shared HTTP client for LLM provider requests with connect and request timeouts.
pub fn build_llm_http_client() -> Result<rig::http_client::ReqwestClient, AgentError> {
    rig::http_client::ReqwestClient::builder()
        .connect_timeout(std::time::Duration::from_secs(15))
        .timeout(std::time::Duration::from_secs(180))
        .build()
        .map_err(|err| AgentError::Execution(format!("Failed to build LLM HTTP client: {err}")))
}

/// Builds a configured Gemini client using the shared HTTP client settings.
pub fn build_gemini_client(api_key: &str) -> Result<gemini::Client, AgentError> {
    build_gemini_client_with_http(api_key, None)
}

/// Builds a configured Gemini client, reusing `http_client` when supplied.
pub fn build_gemini_client_with_http(
    api_key: &str,
    http_client: Option<rig::http_client::ReqwestClient>,
) -> Result<gemini::Client, AgentError> {
    if api_key.trim().is_empty() {
        return Err(AgentError::Config(
            "Gemini API key is not configured. Please set GEMINI_API_KEY, gemini_api_key in config, or OpenBao/Vault".to_string(),
        ));
    }

    let http_client = match http_client {
        Some(client) => client,
        None => build_llm_http_client()?,
    };
    let client = gemini::Client::builder()
        .api_key(api_key)
        .http_client(http_client)
        .build()?;
    Ok(client)
}

fn build_openai_completions_client(
    api_key: &str,
    base_url: &str,
    http_client: Option<rig::http_client::ReqwestClient>,
) -> Result<openai::CompletionsClient, AgentError> {
    let http_client = match http_client {
        Some(client) => client,
        None => build_llm_http_client()?,
    };
    let client = openai::CompletionsClient::builder()
        .api_key(api_key)
        .base_url(base_url)
        .http_client(http_client)
        .build()?;
    Ok(client)
}

/// Builds an OpenAI-compatible [`openai::CompletionsClient`] for DashScope/Qwen and returns `(client, effective_base_url)`.
pub fn build_qwen_client(
    config: &AppConfig,
    base_url_override: Option<&str>,
) -> Result<(openai::CompletionsClient, String), AgentError> {
    build_qwen_client_with_http(config, base_url_override, None)
}

/// Builds an OpenAI-compatible [`openai::CompletionsClient`] for DashScope/Qwen, reusing `http_client` when supplied.
pub fn build_qwen_client_with_http(
    config: &AppConfig,
    base_url_override: Option<&str>,
    http_client: Option<rig::http_client::ReqwestClient>,
) -> Result<(openai::CompletionsClient, String), AgentError> {
    if config.qwen_api_key.trim().is_empty() {
        return Err(AgentError::Config(
            "Qwen API key is not configured. Please set QWEN_API_KEY / DASHSCOPE_API_KEY, qwen_api_key in config, or OpenBao/Vault".to_string(),
        ));
    }

    let effective_base_url = base_url_override
        .map(|u| u.trim().trim_end_matches('/'))
        .filter(|u| !u.is_empty())
        .unwrap_or_else(|| config.qwen_base_url.trim_end_matches('/'))
        .to_string();

    let client =
        build_openai_completions_client(&config.qwen_api_key, &effective_base_url, http_client)?;
    Ok((client, effective_base_url))
}

/// Builds an OpenAI-compatible [`openai::CompletionsClient`] for `Local1`/`Local2` and returns `(client, effective_base_url)`.
pub fn build_local_client(
    config: &AppConfig,
    provider: ModelProvider,
    base_url_override: Option<&str>,
) -> Result<(openai::CompletionsClient, String), AgentError> {
    build_local_client_with_http(config, provider, base_url_override, None)
}

/// Builds an OpenAI-compatible [`openai::CompletionsClient`] for `Local1`/`Local2`, reusing `http_client` when supplied.
pub fn build_local_client_with_http(
    config: &AppConfig,
    provider: ModelProvider,
    base_url_override: Option<&str>,
    http_client: Option<rig::http_client::ReqwestClient>,
) -> Result<(openai::CompletionsClient, String), AgentError> {
    let (effective_base_url, api_key) =
        resolve_local_endpoint_and_key(config, provider, base_url_override)?;
    let client = build_openai_completions_client(api_key, &effective_base_url, http_client)?;
    Ok((client, effective_base_url))
}

/// Resolves the active [`ModelProvider`] and primary model name from config and optional overrides.
pub fn resolve_provider_and_model(
    config: &AppConfig,
    provider_override: Option<&str>,
    model_override: Option<&str>,
) -> Result<(ModelProvider, String), AgentError> {
    let provider = match provider_override {
        Some(p) if !p.trim().is_empty() => {
            p.parse::<ModelProvider>().map_err(AgentError::Config)?
        }
        _ => config.provider,
    };

    let model = match model_override.filter(|m| !m.trim().is_empty()) {
        Some(m) => m.to_string(),
        None => match provider {
            ModelProvider::Gemini => config.model.clone(),
            ModelProvider::Qwen => {
                if config.model.contains("gemini") {
                    config.qwen_model.clone()
                } else {
                    config.model.clone()
                }
            }
            ModelProvider::Local1 => config
                .local1
                .as_ref()
                .and_then(|c| c.model.clone())
                .unwrap_or_else(|| "default".to_string()),
            ModelProvider::Local2 => config
                .local2
                .as_ref()
                .and_then(|c| c.model.clone())
                .unwrap_or_else(|| "default".to_string()),
        },
    };

    Ok((provider, model))
}

/// Resolves the normalized base URL and API key for `Local1` or `Local2`.
pub fn resolve_local_endpoint_and_key<'a>(
    config: &'a AppConfig,
    provider: ModelProvider,
    base_url_override: Option<&str>,
) -> Result<(String, &'a str), AgentError> {
    let local_cfg = match provider {
        ModelProvider::Local1 => config.local1.as_ref(),
        ModelProvider::Local2 => config.local2.as_ref(),
        _ => None,
    };

    let effective_base_url = base_url_override
        .map(|u| u.trim().trim_end_matches('/'))
        .filter(|u| !u.is_empty())
        .map(ToString::to_string)
        .or_else(|| {
            local_cfg.and_then(|c| {
                c.base_url
                    .as_deref()
                    .map(|u| u.trim_end_matches('/').to_string())
            })
        })
        .ok_or_else(|| {
            AgentError::Config(format!(
                "Base URL is not configured for provider '{provider}'. Please specify base_url in config [{provider}] or in request."
            ))
        })?;

    let api_key = local_cfg
        .and_then(|c| c.api_key.as_deref())
        .filter(|k| !k.trim().is_empty())
        .unwrap_or("none");

    Ok((effective_base_url, api_key))
}

/// Validates and normalizes an optional `thinking_level` (`minimal`, `low`, `medium`, `high`).
pub fn normalize_thinking_level(
    thinking_level_override: Option<&str>,
) -> Result<Option<String>, AgentError> {
    match thinking_level_override.map(|s| s.trim().to_lowercase()) {
        Some(s) if s.is_empty() => Ok(None),
        Some(s) => match s.as_str() {
            "minimal" | "low" | "medium" | "high" => Ok(Some(s)),
            other => Err(AgentError::InvalidThinkingLevel(other.to_string())),
        },
        None => Ok(None),
    }
}

/// Returns `true` when `model` is a Qwen-family model name (case-insensitive prefix `"qwen"`).
pub fn is_qwen_model(model: &str) -> bool {
    model.trim().to_ascii_lowercase().starts_with("qwen")
}

/// Builds DashScope/Qwen OpenAI-compatible `additional_params`.
///
/// Explicitly sets `"enable_thinking": false` unless `effective_thinking_level` is `"medium"` or `"high"`
/// so non-streaming tool-call turns on `qwen3.7-flash` / Qwen3 models remain fast and reliable.
/// Only sends `enable_search` / `search_options` when `model` starts with `qwen` (case-insensitive)
/// so non-Qwen models hosted on DashScope (e.g. `deepseek-*`) do not fail with unsupported parameter errors.
pub fn build_qwen_additional_params(
    model: &str,
    enable_native_search: bool,
    effective_thinking_level: Option<&str>,
) -> serde_json::Value {
    let enable_thinking = matches!(
        effective_thinking_level
            .map(|s| s.trim().to_ascii_lowercase())
            .as_deref(),
        Some("medium" | "high")
    );

    let mut params = serde_json::Map::new();
    params.insert("enable_thinking".to_string(), json!(enable_thinking));

    if enable_native_search && is_qwen_model(model) {
        params.insert("enable_search".to_string(), json!(true));
        params.insert(
            "search_options".to_string(),
            json!({
                "forced_search": true,
                "search_strategy": "max",
                "enable_source": true
            }),
        );
    }

    serde_json::Value::Object(params)
}

/// Builds Gemini `additional_params` for native Google Search grounding and `thinkingConfig`.
pub fn build_gemini_additional_params(
    enable_grounding: bool,
    effective_thinking_level: Option<&str>,
) -> Option<serde_json::Value> {
    let mut additional_params = serde_json::Map::new();

    if enable_grounding {
        additional_params.insert("tools".to_string(), json!([{"google_search": {}}]));
    }

    if let Some(level) = effective_thinking_level {
        let mut gen_config = serde_json::Map::new();
        gen_config.insert(
            "thinkingConfig".to_string(),
            json!({"thinkingLevel": level}),
        );
        additional_params.insert(
            "generationConfig".to_string(),
            serde_json::Value::Object(gen_config),
        );
    }

    if additional_params.is_empty() {
        None
    } else {
        Some(serde_json::Value::Object(additional_params))
    }
}

/// Dispatches an effective prompt (plus any multimodal PDF attachments) to a built Rig agent
/// using [`DEFAULT_TOOL_CONCURRENCY`].
pub async fn dispatch_agent_prompt<M>(
    agent: &rig::agent::Agent<M>,
    effective_prompt: &str,
    attachments: &[DocumentAttachment],
) -> Result<String, AgentError>
where
    M: rig::completion::CompletionModel + 'static,
{
    dispatch_agent_prompt_with_concurrency(
        agent,
        effective_prompt,
        attachments,
        DEFAULT_TOOL_CONCURRENCY,
    )
    .await
}

/// Dispatches an effective prompt (plus any multimodal PDF attachments) to a built Rig agent,
/// executing up to `tool_concurrency` tool calls emitted within the same turn concurrently.
pub async fn dispatch_agent_prompt_with_concurrency<M>(
    agent: &rig::agent::Agent<M>,
    effective_prompt: &str,
    attachments: &[DocumentAttachment],
    tool_concurrency: usize,
) -> Result<String, AgentError>
where
    M: rig::completion::CompletionModel + 'static,
{
    let started_at = std::time::Instant::now();
    let effective_concurrency = tool_concurrency.max(1);

    // Collect any multimodal PDF documents (text attachments are already in `effective_prompt`)
    let pdf_docs: Vec<Document> = attachments
        .iter()
        .filter_map(|att| match att {
            DocumentAttachment::Pdf { base64_data, .. } => Some(Document {
                data: DocumentSourceKind::Base64(base64_data.clone()),
                media_type: Some(DocumentMediaType::PDF),
                additional_params: None,
            }),
            DocumentAttachment::Text { .. } => None,
        })
        .collect();

    let result: Result<String, AgentError> = if pdf_docs.is_empty() {
        agent
            .prompt(effective_prompt)
            .tool_concurrency(effective_concurrency)
            .await
            .map_err(|err| AgentError::Provider(err.to_string()))
    } else {
        let mut user_parts = Vec::with_capacity(1 + pdf_docs.len());
        user_parts.push(UserContent::text(effective_prompt));
        for doc in pdf_docs {
            user_parts.push(UserContent::Document(doc));
        }
        let user_content = rig::OneOrMany::many(user_parts)
            .map_err(|e| AgentError::Execution(format!("Failed to build user content: {e}")))?;

        let message = Message::User {
            content: user_content,
        };
        agent
            .prompt(message)
            .tool_concurrency(effective_concurrency)
            .await
            .map_err(|err| AgentError::Provider(err.to_string()))
    };

    let duration_secs = started_at.elapsed().as_secs_f64();
    match result {
        Ok(response) => {
            tracing::info!(
                duration_secs = duration_secs,
                response_len = response.len(),
                tool_concurrency = effective_concurrency,
                "LLM agent prompt completed"
            );
            Ok(response)
        }
        Err(error) => {
            tracing::error!(
                duration_secs = duration_secs,
                tool_concurrency = effective_concurrency,
                error = %error,
                "LLM agent prompt failed"
            );
            Err(error)
        }
    }
}

fn contains_http_429(lower: &str) -> bool {
    let bytes = lower.as_bytes();
    for (idx, _) in lower.match_indices("429") {
        let prev_is_digit = idx > 0 && bytes[idx - 1].is_ascii_digit();
        let next_is_digit = idx + 3 < bytes.len() && bytes[idx + 3].is_ascii_digit();
        if prev_is_digit || next_is_digit {
            continue;
        }
        let prefix = lower[..idx].trim_end();
        let is_position_marker = [
            "column", "col", "line", "char", "byte", "offset", "pos", "index", "port",
        ]
        .iter()
        .any(|kw| prefix.ends_with(kw));
        if !is_position_marker {
            return true;
        }
    }
    false
}

/// Returns `true` when an error message indicates LLM quota exhaustion, billing/tier limit,
/// or rate limiting (e.g. HTTP 429, 402 Payment Required, DashScope `AllocationQuota.FreeTierOnly`),
/// and `false` for ordinary syntax, validation, or JSON parse errors.
pub fn is_quota_or_rate_limit_error(err_msg: &str) -> bool {
    let lower = err_msg.to_ascii_lowercase();
    if contains_http_429(&lower) {
        return true;
    }

    const QUOTA_MARKERS: &[&str] = &[
        "too many requests",
        "402 payment required",
        "allocationquota",
        "freetieronly",
        "free tier",
        "quotaexhausted",
        "quota_exhausted",
        "quota exceeded",
        "quota_exceeded",
        "insufficient_quota",
        "throttling",
        "ratelimit",
        "rate_limit",
        "rate limit",
        "requestratelimit",
        "tokensratelimit",
        "limit_requests",
        "limit_tokens",
        "arrearage",
        "modelnotopen",
        "accessdenied.unpurchased",
        "resource_exhausted",
        "resourceexhausted",
        "billing_not_active",
        "exceeded your current quota",
        "reached its quota",
        "quota has been exhausted",
        "overloaded",
        "server_overloaded",
        "capacity",
    ];

    QUOTA_MARKERS.iter().any(|marker| lower.contains(marker))
}

/// Parses raw LLM response text into a `Vec` of JSON objects,
/// handling markdown fences, whitespace, embedded JSON slices, and root object wrappers.
pub fn parse_json_response(raw: &str) -> Result<Vec<serde_json::Value>, AgentError> {
    let mut cleaned = raw.trim();

    if let Some(stripped) = cleaned.strip_prefix("```json") {
        cleaned = stripped;
    } else if let Some(stripped) = cleaned.strip_prefix("```") {
        cleaned = stripped;
    }

    if let Some(stripped) = cleaned.strip_suffix("```") {
        cleaned = stripped;
    }

    cleaned = cleaned.trim();

    let val: serde_json::Value = match serde_json::from_str(cleaned) {
        Ok(v) => v,
        Err(e) => {
            if let (Some(start), Some(end)) = (cleaned.find('['), cleaned.rfind(']')) {
                if start < end {
                    let slice = &cleaned[start..=end];
                    serde_json::from_str(slice).map_err(|e2| {
                        AgentError::JsonParse(format!(
                            "Failed to parse JSON array from slice: {e2} (original error: {e})"
                        ))
                    })?
                } else {
                    return Err(AgentError::JsonParse(format!(
                        "Failed to parse JSON: {e} | Raw text: {raw}"
                    )));
                }
            } else if let (Some(start), Some(end)) = (cleaned.find('{'), cleaned.rfind('}')) {
                if start < end {
                    let slice = &cleaned[start..=end];
                    serde_json::from_str(slice).map_err(|e2| {
                        AgentError::JsonParse(format!(
                            "Failed to parse JSON object from slice: {e2} (original error: {e})"
                        ))
                    })?
                } else {
                    return Err(AgentError::JsonParse(format!(
                        "Failed to parse JSON: {e} | Raw text: {raw}"
                    )));
                }
            } else {
                return Err(AgentError::JsonParse(format!(
                    "Failed to parse JSON from LLM: {e} | Raw text: {raw}"
                )));
            }
        }
    };

    match val {
        serde_json::Value::Array(arr) => Ok(arr),
        serde_json::Value::Object(map) => {
            for key in ["records", "data", "items", "results"] {
                if let Some(serde_json::Value::Array(inner_arr)) = map.get(key) {
                    return Ok(inner_arr.clone());
                }
            }
            Ok(vec![serde_json::Value::Object(map)])
        }
        _ => Err(AgentError::JsonParse(
            "Model response is neither a JSON array nor a JSON object".to_string(),
        )),
    }
}

enum BuiltProviderAgent {
    Gemini(rig::agent::Agent<gemini::completion::CompletionModel>),
    OpenAi(rig::agent::Agent<openai::completion::CompletionModel>),
}

fn configure_agent_builder<M>(
    mut builder: rig::agent::AgentBuilder<M>,
    preamble: Option<&str>,
    temperature: Option<f64>,
    additional_params: Option<serde_json::Value>,
    search_tools: ResolvedSearchTools,
    mcp_tools: ResolvedMcpTools,
    max_turns: Option<usize>,
) -> rig::agent::Agent<M>
where
    M: rig::completion::CompletionModel + 'static,
{
    if let Some(p) = preamble {
        builder = builder.preamble(p);
    }
    if let Some(params) = additional_params {
        builder = builder.additional_params(params);
    }
    if let Some(t) = temperature {
        builder = builder.temperature(t);
    }
    build_agent_with_tools(builder, search_tools, mcp_tools, max_turns)
}

fn build_provider_agent(
    config: &AppConfig,
    provider: ModelProvider,
    model: &str,
    system_instructions: &str,
    options: &AgentRunOptions,
    search_tools: ResolvedSearchTools,
) -> Result<BuiltProviderAgent, AgentError> {
    let mcp_tools = options.mcp_tools.clone();
    let has_mcp_tools = mcp_tools.has_any();
    let has_external_tools = search_tools.has_any() || has_mcp_tools;
    let exa_enabled = search_tools.exa.is_some();
    let octen_enabled = search_tools.octen.is_some();
    let temp = options.temperature.or(config.temperature);
    let effective_preamble = if !system_instructions.trim().is_empty() {
        Some(system_instructions)
    } else {
        options.preamble.as_deref()
    };

    match provider {
        ModelProvider::Gemini => {
            if !model.contains("gemini-3") {
                return Err(AgentError::UnsupportedModel {
                    model: model.to_string(),
                    reason: "only Gemini 3+ models (e.g. gemini-3.7-flash, gemini-3.8-flash) are supported for Gemini provider.".to_string(),
                });
            }

            let client = build_gemini_client_with_http(
                &config.gemini_api_key,
                options.llm_http_client.clone(),
            )?;

            // When external search tools are registered, disable native google_search tool to avoid Gemini API tool conflict
            let use_native_grounding = options.enable_grounding && !has_external_tools;

            let normalized_thinking_level =
                normalize_thinking_level(options.thinking_level.as_deref())?;
            let effective_thinking_level = match (
                normalized_thinking_level.as_deref(),
                options.enable_grounding || has_external_tools,
            ) {
                (Some(level), _) => Some(level),
                (None, true) => Some("low"),
                (None, false) => None,
            };

            let params =
                build_gemini_additional_params(use_native_grounding, effective_thinking_level);

            let agent = configure_agent_builder(
                client.agent(model),
                effective_preamble,
                temp,
                params,
                search_tools,
                mcp_tools,
                options.max_turns,
            );

            tracing::info!(
                provider = "gemini",
                model = %model,
                exa = exa_enabled,
                octen = octen_enabled,
                mcp = has_mcp_tools,
                has_attachment = !options.attachments.is_empty(),
                "AgentRuntime: requesting Gemini agent"
            );

            Ok(BuiltProviderAgent::Gemini(agent))
        }
        ModelProvider::Qwen => {
            let (client, effective_base_url) = build_qwen_client_with_http(
                config,
                options.base_url.as_deref(),
                options.llm_http_client.clone(),
            )?;

            let normalized_thinking_level =
                normalize_thinking_level(options.thinking_level.as_deref())?;
            let use_native_search =
                options.enable_grounding && !has_external_tools && is_qwen_model(model);
            let params = build_qwen_additional_params(
                model,
                options.enable_grounding && !has_external_tools,
                normalized_thinking_level.as_deref(),
            );

            let agent = configure_agent_builder(
                client.agent(model),
                effective_preamble,
                temp,
                Some(params),
                search_tools,
                mcp_tools,
                options.max_turns,
            );

            tracing::info!(
                provider = "qwen",
                model = %model,
                base_url = %effective_base_url,
                grounding = use_native_search,
                thinking_level = ?normalized_thinking_level,
                exa = exa_enabled,
                octen = octen_enabled,
                mcp = has_mcp_tools,
                has_attachment = !options.attachments.is_empty(),
                "AgentRuntime: requesting Qwen agent"
            );

            Ok(BuiltProviderAgent::OpenAi(agent))
        }
        ModelProvider::Local1 | ModelProvider::Local2 => {
            let (client, effective_base_url) = build_local_client_with_http(
                config,
                provider,
                options.base_url.as_deref(),
                options.llm_http_client.clone(),
            )?;

            let agent = configure_agent_builder(
                client.agent(model),
                effective_preamble,
                temp,
                None,
                search_tools,
                mcp_tools,
                options.max_turns,
            );

            tracing::info!(
                provider = %provider,
                model = %model,
                base_url = %effective_base_url,
                exa = exa_enabled,
                octen = octen_enabled,
                mcp = has_mcp_tools,
                has_attachment = !options.attachments.is_empty(),
                "AgentRuntime: requesting local agent"
            );

            Ok(BuiltProviderAgent::OpenAi(agent))
        }
    }
}

async fn execute_single_model_prompt(
    config: &AppConfig,
    provider: ModelProvider,
    model: &str,
    system_instructions: &str,
    effective_prompt: &str,
    options: &AgentRunOptions,
    search_tools: ResolvedSearchTools,
) -> Result<AgentRunOutcome, AgentError> {
    let started_at = std::time::Instant::now();
    let built = build_provider_agent(
        config,
        provider,
        model,
        system_instructions,
        options,
        search_tools,
    )?;

    let tool_concurrency = options
        .tool_concurrency
        .unwrap_or(config.research.tool_concurrency)
        .max(1);
    let raw_result = match built {
        BuiltProviderAgent::Gemini(agent) => {
            dispatch_agent_prompt_with_concurrency(
                &agent,
                effective_prompt,
                &options.attachments,
                tool_concurrency,
            )
            .await
        }
        BuiltProviderAgent::OpenAi(agent) => {
            dispatch_agent_prompt_with_concurrency(
                &agent,
                effective_prompt,
                &options.attachments,
                tool_concurrency,
            )
            .await
        }
    };

    let raw_response = match raw_result {
        Ok(raw) => raw,
        Err(AgentError::Provider(msg)) if is_quota_or_rate_limit_error(&msg) => {
            return Err(AgentError::QuotaOrRateLimit {
                model: model.to_string(),
                message: msg,
            });
        }
        Err(err) => return Err(err),
    };

    let trimmed = raw_response.trim();
    if !trimmed.starts_with('[')
        && !trimmed.starts_with('{')
        && !trimmed.contains("```")
        && is_quota_or_rate_limit_error(&raw_response)
    {
        return Err(AgentError::QuotaOrRateLimit {
            model: model.to_string(),
            message: format!("LLM returned quota/rate-limit error in body: {raw_response}"),
        });
    }

    Ok(AgentRunOutcome {
        raw_response,
        model_used: model.to_string(),
        provider,
        duration_ms: started_at.elapsed().as_millis() as u64,
    })
}

/// Executes a single prompt against the resolved provider/model without fallback retries.
pub async fn execute_agent_prompt(
    config: &AppConfig,
    system_instructions: &str,
    prompt: &str,
    options: &AgentRunOptions,
) -> Result<AgentRunOutcome, AgentError> {
    let (provider, model) = resolve_provider_and_model(
        config,
        options.provider.as_deref(),
        options.model.as_deref(),
    )?;
    let search_tools = resolve_search_tool_instances_with_options(
        config,
        &options.search_tools,
        options.evidence_ledger.clone(),
        options.tool_http_client.clone(),
    )?;
    let effective_prompt =
        build_effective_prompt_with_text_attachments(prompt, &options.attachments);

    execute_single_model_prompt(
        config,
        provider,
        &model,
        system_instructions,
        &effective_prompt,
        options,
        search_tools,
    )
    .await
}

/// Executes a prompt using the resolved provider/model chain, falling back on quota or rate-limit errors.
pub async fn execute_agent_prompt_with_fallbacks(
    config: &AppConfig,
    system_instructions: &str,
    prompt: &str,
    options: &AgentRunOptions,
) -> Result<AgentRunOutcome, AgentError> {
    let (provider, primary_model) = resolve_provider_and_model(
        config,
        options.provider.as_deref(),
        options.model.as_deref(),
    )?;
    let candidate_models =
        config.resolve_model_chain(provider, &primary_model, &options.fallback_models);
    let search_tools = resolve_search_tool_instances_with_options(
        config,
        &options.search_tools,
        options.evidence_ledger.clone(),
        options.tool_http_client.clone(),
    )?;
    let effective_prompt =
        build_effective_prompt_with_text_attachments(prompt, &options.attachments);

    let exhausted_snapshot = options
        .exhausted_models
        .as_ref()
        .map(ExhaustedModelTracker::snapshot)
        .unwrap_or_default();

    let mut ordered_candidates = Vec::with_capacity(candidate_models.len());
    let mut deferred_exhausted = Vec::new();
    for model in candidate_models {
        if exhausted_snapshot.contains(&model) {
            deferred_exhausted.push(model);
        } else {
            ordered_candidates.push(model);
        }
    }
    ordered_candidates.extend(deferred_exhausted);

    if ordered_candidates.is_empty() {
        return Err(AgentError::Config(
            "No candidate LLM models configured".to_string(),
        ));
    }

    for (idx, candidate_model) in ordered_candidates.iter().enumerate() {
        let attempt_res = execute_single_model_prompt(
            config,
            provider,
            candidate_model,
            system_instructions,
            &effective_prompt,
            options,
            search_tools.clone(),
        )
        .await;

        match attempt_res {
            Ok(outcome) => {
                if idx > 0 {
                    tracing::info!(
                        provider = %provider,
                        model = %candidate_model,
                        attempt = idx + 1,
                        total_models = ordered_candidates.len(),
                        "AgentRuntime: fallback model succeeded"
                    );
                }
                return Ok(outcome);
            }
            Err(err) => {
                if err.is_quota_or_rate_limit() {
                    if let Some(tracker) = &options.exhausted_models {
                        tracker.mark_exhausted(candidate_model.clone());
                    }

                    if idx + 1 < ordered_candidates.len() {
                        let next_model = &ordered_candidates[idx + 1];
                        tracing::warn!(
                            provider = %provider,
                            exhausted_model = %candidate_model,
                            next_model = %next_model,
                            attempt = idx + 1,
                            total_models = ordered_candidates.len(),
                            error = %err,
                            "AgentRuntime: model reached quota or rate limit; trying fallback model"
                        );
                        continue;
                    }
                }

                return Err(err.with_tried_models(&ordered_candidates[..=idx]));
            }
        }
    }

    unreachable!("ordered_candidates is guaranteed non-empty")
}

/// Executes a strongly-typed `prompt_typed::<T>` request using the shared provider client/agent setup.
pub async fn execute_typed_agent_prompt<T>(
    config: &AppConfig,
    system_instructions: &str,
    prompt: &str,
    options: &AgentRunOptions,
) -> Result<T, AgentError>
where
    T: JsonSchema + DeserializeOwned + Send + 'static,
{
    let (provider, model) = resolve_provider_and_model(
        config,
        options.provider.as_deref(),
        options.model.as_deref(),
    )?;
    let search_tools = resolve_search_tool_instances_with_options(
        config,
        &options.search_tools,
        options.evidence_ledger.clone(),
        options.tool_http_client.clone(),
    )?;
    let effective_prompt =
        build_effective_prompt_with_text_attachments(prompt, &options.attachments);

    let built = build_provider_agent(
        config,
        provider,
        &model,
        system_instructions,
        options,
        search_tools,
    )?;

    let tool_concurrency = options
        .tool_concurrency
        .unwrap_or(config.research.tool_concurrency)
        .max(1);
    match built {
        BuiltProviderAgent::Gemini(agent) => agent
            .prompt_typed::<T>(&effective_prompt)
            .tool_concurrency(tool_concurrency)
            .await
            .map_err(|err| AgentError::Provider(err.to_string())),
        BuiltProviderAgent::OpenAi(agent) => agent
            .prompt_typed::<T>(&effective_prompt)
            .tool_concurrency(tool_concurrency)
            .await
            .map_err(|err| AgentError::Provider(err.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send_sync_static<T: Send + Sync + 'static>() {}

    #[test]
    fn test_agent_error_is_send_sync_static_and_variants() {
        assert_send_sync_static::<AgentError>();

        let role_err = AgentError::RoleNotFound("researcher".to_string());
        assert_eq!(role_err.to_string(), "Agent role 'researcher' not found");
        assert!(!role_err.is_quota_or_rate_limit());

        let budget_err = AgentError::BudgetExceeded {
            requested: 3,
            remaining: 1,
        };
        assert_eq!(
            budget_err.to_string(),
            "Agent budget exceeded: requested 3, remaining 1"
        );
        assert!(!budget_err.is_quota_or_rate_limit());

        let quota_err = AgentError::QuotaOrRateLimit {
            model: "qwen3.7-flash".to_string(),
            message: "429 Too Many Requests".to_string(),
        };
        assert!(quota_err.is_quota_or_rate_limit());
        let annotated = quota_err
            .with_tried_models(&["qwen3.7-flash".to_string(), "qwen-plus".to_string()])
            .to_string();
        assert!(annotated.contains("tried models: qwen3.7-flash -> qwen-plus"));

        let json_429 = AgentError::JsonParse("EOF at line 1 column 429".to_string());
        assert!(!json_429.is_quota_or_rate_limit());

        let scalar_err = parse_json_response("42").unwrap_err();
        assert!(matches!(scalar_err, AgentError::JsonParse(_)));
    }

    #[test]
    fn test_exhausted_model_tracker() {
        let tracker = ExhaustedModelTracker::new();
        assert!(!tracker.is_exhausted("qwen3.7-flash"));
        assert!(tracker.snapshot().is_empty());

        tracker.mark_exhausted("qwen3.7-flash");
        assert!(tracker.is_exhausted("qwen3.7-flash"));
        assert_eq!(tracker.snapshot().len(), 1);

        let cloned = tracker.clone();
        cloned.mark_exhausted("qwen3.5-flash");
        assert!(tracker.is_exhausted("qwen3.5-flash"));

        let legacy_mutex = Mutex::new(HashSet::from(["model-a".to_string()]));
        let from_legacy = ExhaustedModelTracker::from_legacy_mutex(&legacy_mutex);
        assert!(from_legacy.is_exhausted("model-a"));
        from_legacy.mark_exhausted("model-b");
        from_legacy.sync_to_legacy_mutex(&legacy_mutex);
        let guard = legacy_mutex.lock().unwrap();
        assert!(guard.contains("model-a"));
        assert!(guard.contains("model-b"));
    }

    #[test]
    fn test_agent_run_options_builder() {
        let tracker = ExhaustedModelTracker::new();
        let opts = AgentRunOptions::new()
            .with_provider("qwen")
            .with_model("qwen-plus")
            .with_temperature(0.2)
            .with_preamble("Custom preamble")
            .with_enable_grounding(true)
            .with_thinking_level("low")
            .with_base_url("http://127.0.0.1:8000/v1")
            .with_search_tools(SearchToolsSelection {
                enable_exa: true,
                exa_api_key: Some("k".to_string()),
                enable_octen: false,
                octen_api_key: None,
                enable_literature: true,
            })
            .with_fallback_models(vec!["qwen3.5-flash".to_string()])
            .with_exhausted_models(tracker)
            .with_max_turns(6);

        assert_eq!(opts.provider.as_deref(), Some("qwen"));
        assert_eq!(opts.model.as_deref(), Some("qwen-plus"));
        assert_eq!(opts.temperature, Some(0.2));
        assert_eq!(opts.preamble.as_deref(), Some("Custom preamble"));
        assert!(opts.enable_grounding);
        assert_eq!(opts.thinking_level.as_deref(), Some("low"));
        assert_eq!(opts.base_url.as_deref(), Some("http://127.0.0.1:8000/v1"));
        assert!(opts.search_tools.enable_exa);
        assert_eq!(opts.fallback_models, vec!["qwen3.5-flash"]);
        assert!(opts.exhausted_models.is_some());
        assert_eq!(opts.max_turns, Some(6));
    }

    #[test]
    fn test_is_quota_or_rate_limit_error_true_cases() {
        let positive_cases = [
            "Invalid status code 429 Too Many Requests with message: rate limit reached",
            "HTTP 429 error from upstream",
            "402 Payment Required",
            r#"{"error":{"code":"AllocationQuota.FreeTierOnly","message":"You have exhausted your free tier allowance"}}"#,
            "Free tier quota reached for this model",
            "QuotaExhausted: please upgrade plan",
            "error code: quota_exhausted",
            "Quota exceeded for today",
            "quota_exceeded",
            "insufficient_quota: You exceeded your current quota, please check your plan and billing details.",
            "Throttling.RateQuota: Request rate limit exceeded",
            "RateLimit error",
            "rate_limit_reached",
            "RequestRateLimit exceeded",
            "TokensRateLimit exceeded",
            "limit_requests reached",
            "limit_tokens reached",
            "Arrearage: account has overdue balance",
            "ModelNotOpen for current workspace",
            "AccessDenied.Unpurchased: model access not purchased",
            "RESOURCE_EXHAUSTED: Gemini API quota exhausted",
            "ResourceExhausted from backend",
            "billing_not_active",
            "You have reached its quota for this billing cycle",
            "The quota has been exhausted",
            "Model is currently overloaded, try again later",
            "server_overloaded",
            "Insufficient capacity available",
        ];

        for msg in positive_cases {
            assert!(
                is_quota_or_rate_limit_error(msg),
                "Expected quota/rate-limit detection for: {msg}"
            );
        }
    }

    #[test]
    fn test_is_quota_or_rate_limit_error_false_cases() {
        let negative_cases = [
            "Failed to parse JSON: expected value at line 1 column 1",
            "Failed to parse JSON: EOF while parsing a string at line 1 column 429",
            "Unsupported model 'gemini-2.5-flash': only Gemini 3+ models are supported",
            "Invalid thinking_level 'extreme': allowed values are 'minimal', 'low', 'medium', 'high'.",
            "Gemini API key is not configured.",
            "400 Bad Request: invalid schema field",
            "401 Unauthorized: invalid API key",
            "Connection refused (os error 111)",
            "Order ID 14290 failed validation",
        ];

        for msg in negative_cases {
            assert!(
                !is_quota_or_rate_limit_error(msg),
                "Did NOT expect quota/rate-limit detection for: {msg}"
            );
        }
    }

    #[test]
    fn test_build_qwen_additional_params_guards_non_qwen_models() {
        assert!(is_qwen_model("qwen-plus"));
        assert!(is_qwen_model("QWEN3.5-flash"));
        assert!(is_qwen_model("  qwen-max  "));
        assert!(!is_qwen_model("deepseek-v3"));
        assert!(!is_qwen_model("DeepSeek-R1"));
        assert!(!is_qwen_model("glm-4.5"));

        // Qwen model with native search enabled gets enable_search + search_options
        let qwen_params = build_qwen_additional_params("qwen-plus", true, None);
        assert_eq!(qwen_params["enable_thinking"], json!(false));
        assert_eq!(qwen_params["enable_search"], json!(true));
        assert_eq!(qwen_params["search_options"]["forced_search"], json!(true));

        // Case-insensitive Qwen prefix also gets native search
        let qwen_upper = build_qwen_additional_params("Qwen3-Max", true, Some("high"));
        assert_eq!(qwen_upper["enable_thinking"], json!(true));
        assert_eq!(qwen_upper["enable_search"], json!(true));

        // Non-Qwen model on DashScope (e.g. deepseek-v3) MUST NOT receive enable_search/search_options
        let deepseek_params = build_qwen_additional_params("deepseek-v3", true, Some("low"));
        assert_eq!(deepseek_params, json!({ "enable_thinking": false }));
        assert!(deepseek_params.get("enable_search").is_none());
        assert!(deepseek_params.get("search_options").is_none());
    }

    #[tokio::test]
    async fn test_dispatch_agent_prompt_respects_tool_concurrency() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        async fn run_case(concurrency: usize) -> usize {
            let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let llm_addr = llm_listener.local_addr().unwrap();
            let exa_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let exa_addr = exa_listener.local_addr().unwrap();

            let in_flight = Arc::new(AtomicUsize::new(0));
            let peak = Arc::new(AtomicUsize::new(0));
            let exa_in_flight = Arc::clone(&in_flight);
            let exa_peak = Arc::clone(&peak);
            let (exa_shutdown_tx, mut exa_shutdown_rx) = tokio::sync::oneshot::channel::<()>();

            let exa_server = tokio::spawn(async move {
                loop {
                    let accepted = tokio::select! {
                        res = exa_listener.accept() => res,
                        _ = &mut exa_shutdown_rx => break,
                    };
                    let (mut stream, _) = accepted.unwrap();
                    let cur_in_flight = Arc::clone(&exa_in_flight);
                    let cur_peak = Arc::clone(&exa_peak);
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 4096];
                        let _ = stream.read(&mut buf).await.unwrap();
                        let now = cur_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        cur_peak.fetch_max(now, Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
                        cur_in_flight.fetch_sub(1, Ordering::SeqCst);
                        let body = r#"{"results":[{"title":"Hit","url":"https://example.org/h"}]}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    });
                }
            });

            let llm_server = tokio::spawn(async move {
                for turn in 0..2 {
                    let (mut stream, _) = llm_listener.accept().await.unwrap();
                    let mut buf = vec![0u8; 16384];
                    let _ = stream.read(&mut buf).await.unwrap();
                    let body = if turn == 0 {
                        json!({
                            "id": "chatcmpl-1",
                            "object": "chat.completion",
                            "created": 1700000400,
                            "model": "qwen-plus",
                            "choices": [{
                                "index": 0,
                                "message": {
                                    "role": "assistant",
                                    "content": serde_json::Value::Null,
                                    "tool_calls": [
                                        {
                                            "id": "call_1",
                                            "type": "function",
                                            "function": { "name": "exa_search", "arguments": r#"{"query":"q1"}"# }
                                        },
                                        {
                                            "id": "call_2",
                                            "type": "function",
                                            "function": { "name": "exa_search", "arguments": r#"{"query":"q2"}"# }
                                        },
                                        {
                                            "id": "call_3",
                                            "type": "function",
                                            "function": { "name": "exa_search", "arguments": r#"{"query":"q3"}"# }
                                        }
                                    ]
                                },
                                "finish_reason": "tool_calls"
                            }],
                            "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20}
                        })
                        .to_string()
                    } else {
                        json!({
                            "id": "chatcmpl-2",
                            "object": "chat.completion",
                            "created": 1700000401,
                            "model": "qwen-plus",
                            "choices": [{
                                "index": 0,
                                "message": { "role": "assistant", "content": "done" },
                                "finish_reason": "stop"
                            }],
                            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
                        })
                        .to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    stream.write_all(resp.as_bytes()).await.unwrap();
                }
            });

            let config = AppConfig {
                provider: ModelProvider::Qwen,
                qwen_api_key: "mock-key".to_string(),
                qwen_base_url: format!("http://{llm_addr}/v1"),
                exa_api_key: "mock-exa".to_string(),
                exa_base_url: format!("http://{exa_addr}"),
                ..Default::default()
            };
            let options = AgentRunOptions::new()
                .with_provider("qwen")
                .with_model("qwen-plus")
                .with_enable_grounding(false)
                .with_search_tools(SearchToolsSelection {
                    enable_exa: true,
                    exa_api_key: Some("mock-exa".to_string()),
                    enable_octen: false,
                    octen_api_key: None,
                    enable_literature: false,
                })
                .with_tool_concurrency(concurrency);

            let out = execute_agent_prompt(&config, "Use tools.", "Run 3 searches", &options)
                .await
                .expect("execute_agent_prompt should succeed");
            assert_eq!(out.raw_response, "done");

            let _ = exa_shutdown_tx.send(());
            llm_server.await.unwrap();
            let _ = exa_server.await;
            peak.load(Ordering::SeqCst)
        }

        assert_eq!(run_case(1).await, 1);
        assert!(run_case(3).await >= 2);
    }
}
