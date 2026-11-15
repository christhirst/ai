use crate::config::{AppConfig, ModelProvider};
use crate::grpc::exa_tool::{ExaContentsTool, ExaSearchTool};
use crate::grpc::file_attachment::DocumentAttachment;
use crate::grpc::octen_tool::{OctenExtractTool, OctenSearchTool};
use rig::completion::Message;
use rig::completion::message::{Document, DocumentMediaType, DocumentSourceKind, UserContent};
use rig::prelude::*;
use rig::providers::{gemini, openai};
use serde_json::json;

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

async fn dispatch_agent_prompt<M>(
    agent: &rig::agent::Agent<M>,
    effective_prompt: &str,
    attachments: &[DocumentAttachment],
) -> Result<String, Box<dyn std::error::Error>>
where
    M: rig::completion::CompletionModel + 'static,
{
    let started_at = std::time::Instant::now();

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

    let result: Result<String, Box<dyn std::error::Error>> = if pdf_docs.is_empty() {
        agent.prompt(effective_prompt).await.map_err(Into::into)
    } else {
        let mut user_parts = Vec::with_capacity(1 + pdf_docs.len());
        user_parts.push(UserContent::text(effective_prompt));
        for doc in pdf_docs {
            user_parts.push(UserContent::Document(doc));
        }
        let user_content = rig::OneOrMany::many(user_parts)
            .map_err(|e| format!("Failed to build user content: {e}"))?;

        let message = Message::User {
            content: user_content,
        };
        agent.prompt(message).await.map_err(Into::into)
    };

    let duration_secs = started_at.elapsed().as_secs_f64();
    match result {
        Ok(response) => {
            tracing::info!(
                duration_secs = duration_secs,
                response_len = response.len(),
                "LLM agent prompt completed"
            );
            Ok(response)
        }
        Err(error) => {
            tracing::error!(
                duration_secs = duration_secs,
                error = %error,
                "LLM agent prompt failed"
            );
            Err(error)
        }
    }
}

fn build_llm_http_client() -> Result<rig::http_client::ReqwestClient, Box<dyn std::error::Error>> {
    let client = rig::http_client::ReqwestClient::builder()
        .connect_timeout(std::time::Duration::from_secs(15))
        .timeout(std::time::Duration::from_secs(180))
        .build()?;
    Ok(client)
}

fn resolve_provider_and_model(
    config: &AppConfig,
    provider_override: Option<&str>,
    model_override: Option<&str>,
) -> Result<(ModelProvider, String), Box<dyn std::error::Error>> {
    let provider = match provider_override {
        Some(p) if !p.trim().is_empty() => p
            .parse::<ModelProvider>()
            .map_err(Box::<dyn std::error::Error>::from)?,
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

fn normalize_thinking_level(
    thinking_level_override: Option<&str>,
) -> Result<Option<String>, Box<dyn std::error::Error>> {
    match thinking_level_override.map(|s| s.trim().to_lowercase()) {
        Some(s) if s.is_empty() => Ok(None),
        Some(s) => match s.as_str() {
            "minimal" | "low" | "medium" | "high" => Ok(Some(s)),
            other => Err(format!(
                "Invalid thinking_level '{other}': allowed values are 'minimal', 'low', 'medium', 'high'."
            )
            .into()),
        },
        None => Ok(None),
    }
}

/// Builds DashScope/Qwen OpenAI-compatible `additional_params`.
///
/// Explicitly sets `"enable_thinking": false` unless `effective_thinking_level` is `"medium"` or `"high"`
/// so non-streaming tool-call turns on `qwen3.7-flash` / Qwen3 models remain fast and reliable.
pub fn build_qwen_additional_params(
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

    if enable_native_search {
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

fn build_gemini_additional_params(
    enable_grounding: bool,
    effective_thinking_level: Option<String>,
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

fn resolve_local_endpoint_and_key<'a>(
    config: &'a AppConfig,
    provider: ModelProvider,
    base_url_override: Option<&str>,
) -> Result<(String, &'a str), Box<dyn std::error::Error>> {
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
            format!(
                "Base URL is not configured for provider '{provider}'. Please specify base_url in config [{provider}] or in request."
            )
        })?;

    let api_key = local_cfg
        .and_then(|c| c.api_key.as_deref())
        .filter(|k| !k.trim().is_empty())
        .unwrap_or("none");

    Ok((effective_base_url, api_key))
}

/// Selection of external search tools (Exa.ai and/or Octen.ai) and optional API key overrides.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SearchToolsSelection {
    pub enable_exa: bool,
    pub exa_api_key: Option<String>,
    pub enable_octen: bool,
    pub octen_api_key: Option<String>,
}

#[derive(Clone)]
struct ResolvedSearchTools {
    exa: Option<(ExaSearchTool, ExaContentsTool)>,
    octen: Option<(OctenSearchTool, OctenExtractTool)>,
}

impl ResolvedSearchTools {
    fn has_any(&self) -> bool {
        self.exa.is_some() || self.octen.is_some()
    }
}

fn resolve_search_tool_instances(
    config: &AppConfig,
    selection: &SearchToolsSelection,
) -> Result<ResolvedSearchTools, Box<dyn std::error::Error>> {
    let exa = if selection.enable_exa {
        let exa_key = config
            .resolve_exa_api_key(selection.exa_api_key.as_deref())
            .ok_or(
                "Exa API key is not configured. Please set EXA_API_KEY, exa_api_key in config.toml, OpenBao/Vault, or pass exa_api_key / tool_search_api_key in the gRPC request.",
            )?;
        let exa_base_url = config.resolve_exa_base_url();
        Some((
            ExaSearchTool::new(exa_key.clone(), exa_base_url.clone()),
            ExaContentsTool::new(exa_key, exa_base_url),
        ))
    } else {
        None
    };

    let octen = if selection.enable_octen {
        let octen_key = config
            .resolve_octen_api_key(selection.octen_api_key.as_deref())
            .ok_or(
                "Octen API key is not configured. Please set OCTEN_API_KEY, octen_api_key in config.toml, OpenBao/Vault, or pass octen_api_key / tool_search_api_key in the gRPC request.",
            )?;
        let octen_base_url = config.resolve_octen_base_url();
        Some((
            OctenSearchTool::new(octen_key.clone(), octen_base_url.clone()),
            OctenExtractTool::new(octen_key, octen_base_url),
        ))
    } else {
        None
    };

    Ok(ResolvedSearchTools { exa, octen })
}

fn build_search_tool_instructions(
    enable_exa: bool,
    enable_octen: bool,
    for_fact_check: bool,
) -> String {
    let mut sections = String::new();
    if enable_exa {
        if for_fact_check {
            sections.push_str(
                "\n\nEXA.AI RESEARCH TOOLS:\n\
                You have access to `exa_search` and `exa_get_contents` tools for real-time web verification:\n\
                1. Call `exa_search` with targeted queries (and optional `start_published_date` / `end_published_date` in YYYY-MM-DD format) to locate primary reporting or official releases.\n\
                2. Optionally call `exa_get_contents` on promising URLs when you need full article text to verify specific facts.\n\
                3. Include verified supporting or contradicting URLs in `sources`.",
            );
        } else {
            sections.push_str(
                "\n\nEXA.AI RESEARCH TOOLS:\n\
                You have access to `exa_search` and `exa_get_contents` tools for real-time web research:\n\
                1. Call `exa_search` with targeted queries (and optional `start_published_date` / `end_published_date` in YYYY-MM-DD format) to discover relevant primary sources.\n\
                2. Optionally call `exa_get_contents` on promising URLs when you need full article text.\n\
                3. Record the exact search query used in `discovery_query` (if present in the schema) and verified URLs in `url`.",
            );
        }
    }
    if enable_octen {
        if for_fact_check {
            sections.push_str(
                "\n\nOCTEN.AI RESEARCH TOOLS:\n\
                You have access to `octen_search` and `octen_extract` tools for real-time web verification:\n\
                1. Call `octen_search` with targeted queries (and optional `start_time` / `end_time` or `time_range`) to locate primary reporting or official releases.\n\
                2. Optionally call `octen_extract` on promising URLs when you need full extracted page content to verify specific facts.\n\
                3. Include verified supporting or contradicting URLs in `sources`.",
            );
        } else {
            sections.push_str(
                "\n\nOCTEN.AI RESEARCH TOOLS:\n\
                You have access to `octen_search` and `octen_extract` tools for real-time web research:\n\
                1. Call `octen_search` with targeted queries (and optional `start_time` / `end_time` or `time_range`) to discover relevant primary sources.\n\
                2. Optionally call `octen_extract` on promising URLs when you need full extracted page content.\n\
                3. Record the exact search query used in `discovery_query` (if present in the schema) and verified URLs in `url`.",
            );
        }
    }
    sections
}

fn build_agent_with_search_tools<M>(
    builder: rig::agent::AgentBuilder<M>,
    tools: ResolvedSearchTools,
) -> rig::agent::Agent<M>
where
    M: rig::completion::CompletionModel + 'static,
{
    match (tools.exa, tools.octen) {
        (Some((es, ec)), Some((os, oe))) => builder
            .default_max_turns(10)
            .tool(es)
            .tool(ec)
            .tool(os)
            .tool(oe)
            .build(),
        (Some((es, ec)), None) => builder.default_max_turns(10).tool(es).tool(ec).build(),
        (None, Some((os, oe))) => builder.default_max_turns(10).tool(os).tool(oe).build(),
        (None, None) => builder.build(),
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

#[allow(clippy::too_many_arguments)]
async fn execute_llm_agent_prompt(
    config: &AppConfig,
    provider: ModelProvider,
    model: &str,
    system_instructions: &str,
    effective_prompt: &str,
    attachments: &[DocumentAttachment],
    temperature_override: Option<f64>,
    enable_grounding: bool,
    thinking_level_override: Option<&str>,
    base_url_override: Option<&str>,
    search_tools: ResolvedSearchTools,
    table_name: &str,
    log_prefix: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let has_external_tools = search_tools.has_any();
    let exa_enabled = search_tools.exa.is_some();
    let octen_enabled = search_tools.octen.is_some();
    let temp = temperature_override.or(config.temperature);

    let raw_response = match provider {
        ModelProvider::Gemini => {
            if !model.contains("gemini-3") {
                return Err(format!(
                    "Unsupported model '{model}': only Gemini 3+ models (e.g. gemini-3.7-flash, gemini-3.8-flash) are supported for Gemini provider."
                ).into());
            }

            if config.gemini_api_key.trim().is_empty() {
                return Err("Gemini API key is not configured. Please set GEMINI_API_KEY, gemini_api_key in config, or OpenBao/Vault".into());
            }

            let http_client = build_llm_http_client()?;
            let client = gemini::Client::builder()
                .api_key(&config.gemini_api_key)
                .http_client(http_client)
                .build()?;
            let mut builder = client.agent(model).preamble(system_instructions);

            // When external search tools are registered, disable native google_search tool to avoid Gemini API tool conflict
            let use_native_grounding = enable_grounding && !has_external_tools;

            let normalized_thinking_level = normalize_thinking_level(thinking_level_override)?;
            let effective_thinking_level = match (
                normalized_thinking_level,
                enable_grounding || has_external_tools,
            ) {
                (Some(level), _) => Some(level),
                (None, true) => Some("low".to_string()),
                (None, false) => None,
            };

            if let Some(params) =
                build_gemini_additional_params(use_native_grounding, effective_thinking_level)
            {
                builder = builder.additional_params(params);
            }

            if let Some(t) = temp {
                builder = builder.temperature(t);
            }

            let agent = build_agent_with_search_tools(builder, search_tools);

            tracing::info!(
                provider = "gemini",
                model = %model,
                table = %table_name,
                exa = exa_enabled,
                octen = octen_enabled,
                has_attachment = !attachments.is_empty(),
                "{log_prefix}: requesting Gemini agent"
            );

            dispatch_agent_prompt(&agent, effective_prompt, attachments).await?
        }
        ModelProvider::Qwen => {
            if config.qwen_api_key.trim().is_empty() {
                return Err("Qwen API key is not configured. Please set QWEN_API_KEY / DASHSCOPE_API_KEY, qwen_api_key in config, or OpenBao/Vault".into());
            }

            let effective_base_url = base_url_override
                .map(|u| u.trim().trim_end_matches('/'))
                .filter(|u| !u.is_empty())
                .unwrap_or_else(|| config.qwen_base_url.trim_end_matches('/'));

            let http_client = build_llm_http_client()?;
            let client = openai::CompletionsClient::builder()
                .api_key(&config.qwen_api_key)
                .base_url(effective_base_url)
                .http_client(http_client)
                .build()?;

            let mut builder = client.agent(model).preamble(system_instructions);

            let normalized_thinking_level = normalize_thinking_level(thinking_level_override)?;
            builder = builder.additional_params(build_qwen_additional_params(
                enable_grounding && !has_external_tools,
                normalized_thinking_level.as_deref(),
            ));

            if let Some(t) = temp {
                builder = builder.temperature(t);
            }

            let agent = build_agent_with_search_tools(builder, search_tools);

            tracing::info!(
                provider = "qwen",
                model = %model,
                base_url = %effective_base_url,
                table = %table_name,
                grounding = enable_grounding && !has_external_tools,
                thinking_level = ?normalized_thinking_level,
                exa = exa_enabled,
                octen = octen_enabled,
                has_attachment = !attachments.is_empty(),
                "{log_prefix}: requesting Qwen agent"
            );

            dispatch_agent_prompt(&agent, effective_prompt, attachments).await?
        }
        ModelProvider::Local1 | ModelProvider::Local2 => {
            let (effective_base_url, api_key) =
                resolve_local_endpoint_and_key(config, provider, base_url_override)?;

            let http_client = build_llm_http_client()?;
            let client = openai::CompletionsClient::builder()
                .api_key(api_key)
                .base_url(&effective_base_url)
                .http_client(http_client)
                .build()?;

            let mut builder = client.agent(model).preamble(system_instructions);

            if let Some(t) = temp {
                builder = builder.temperature(t);
            }

            let agent = build_agent_with_search_tools(builder, search_tools);

            tracing::info!(
                provider = %provider,
                model = %model,
                base_url = %effective_base_url,
                table = %table_name,
                exa = exa_enabled,
                octen = octen_enabled,
                has_attachment = !attachments.is_empty(),
                "{log_prefix}: requesting local agent"
            );

            dispatch_agent_prompt(&agent, effective_prompt, attachments).await?
        }
    };

    let trimmed = raw_response.trim();
    if !trimmed.starts_with('[')
        && !trimmed.starts_with('{')
        && !trimmed.contains("```")
        && is_quota_or_rate_limit_error(&raw_response)
    {
        return Err(format!("LLM returned quota/rate-limit error in body: {raw_response}").into());
    }

    Ok(raw_response)
}

#[allow(clippy::too_many_arguments)]
async fn execute_llm_agent_prompt_with_fallbacks(
    config: &AppConfig,
    provider: ModelProvider,
    candidate_models: &[String],
    system_instructions: &str,
    effective_prompt: &str,
    attachments: &[DocumentAttachment],
    temperature_override: Option<f64>,
    enable_grounding: bool,
    thinking_level_override: Option<&str>,
    base_url_override: Option<&str>,
    search_tools: ResolvedSearchTools,
    table_name: &str,
    log_prefix: &str,
    exhausted_models: Option<&std::sync::Mutex<std::collections::HashSet<String>>>,
) -> Result<String, Box<dyn std::error::Error>> {
    let exhausted_snapshot: std::collections::HashSet<String> = exhausted_models
        .and_then(|m| m.lock().ok())
        .map(|g| g.clone())
        .unwrap_or_default();

    let mut ordered_candidates = Vec::with_capacity(candidate_models.len());
    let mut deferred_exhausted = Vec::new();
    for model in candidate_models {
        if exhausted_snapshot.contains(model) {
            deferred_exhausted.push(model.clone());
        } else {
            ordered_candidates.push(model.clone());
        }
    }
    ordered_candidates.extend(deferred_exhausted);

    if ordered_candidates.is_empty() {
        return Err("No candidate LLM models configured".into());
    }

    for (idx, candidate_model) in ordered_candidates.iter().enumerate() {
        let attempt_res = execute_llm_agent_prompt(
            config,
            provider,
            candidate_model,
            system_instructions,
            effective_prompt,
            attachments,
            temperature_override,
            enable_grounding,
            thinking_level_override,
            base_url_override,
            search_tools.clone(),
            table_name,
            log_prefix,
        )
        .await;

        match attempt_res {
            Ok(raw) => {
                if idx > 0 {
                    tracing::info!(
                        provider = %provider,
                        model = %candidate_model,
                        table = %table_name,
                        attempt = idx + 1,
                        total_models = ordered_candidates.len(),
                        "{log_prefix}: fallback model succeeded"
                    );
                }
                return Ok(raw);
            }
            Err(err) => {
                let err_str = err.to_string();
                let is_quota = is_quota_or_rate_limit_error(&err_str);
                if is_quota {
                    if let Some(mutex) = exhausted_models
                        && let Ok(mut guard) = mutex.lock()
                    {
                        guard.insert(candidate_model.clone());
                    }

                    if idx + 1 < ordered_candidates.len() {
                        let next_model = &ordered_candidates[idx + 1];
                        tracing::warn!(
                            provider = %provider,
                            table = %table_name,
                            exhausted_model = %candidate_model,
                            next_model = %next_model,
                            attempt = idx + 1,
                            total_models = ordered_candidates.len(),
                            error = %err_str,
                            "{log_prefix}: model reached quota or rate limit; trying fallback model"
                        );
                        continue;
                    }
                }

                if idx > 0 {
                    return Err(format!(
                        "{err_str} (tried models: {})",
                        ordered_candidates[..=idx].join(" -> ")
                    )
                    .into());
                }
                return Err(err_str.into());
            }
        }
    }

    unreachable!("ordered_candidates is guaranteed non-empty")
}

/// Extracts structured data from Gemini / Qwen / Local1 / Local2 conforming to the given table schema.
#[allow(clippy::too_many_arguments)]
pub async fn extract_table_data(
    config: &AppConfig,
    prompt: &str,
    table_name: &str,
    fields: &[String],
    provider_override: Option<&str>,
    model_override: Option<&str>,
    temperature_override: Option<f64>,
    preamble_override: Option<&str>,
    enable_grounding: bool,
    thinking_level_override: Option<&str>,
    base_url_override: Option<&str>,
    attachments: &[DocumentAttachment],
) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error>> {
    extract_table_data_with_search_tools(
        config,
        prompt,
        table_name,
        fields,
        provider_override,
        model_override,
        temperature_override,
        preamble_override,
        enable_grounding,
        thinking_level_override,
        base_url_override,
        attachments,
        SearchToolsSelection::default(),
    )
    .await
}

/// Extracts structured data from Gemini / Qwen / Local1 / Local2 with optional Exa.ai research tools.
#[allow(clippy::too_many_arguments)]
pub async fn extract_table_data_with_exa(
    config: &AppConfig,
    prompt: &str,
    table_name: &str,
    fields: &[String],
    provider_override: Option<&str>,
    model_override: Option<&str>,
    temperature_override: Option<f64>,
    preamble_override: Option<&str>,
    enable_grounding: bool,
    thinking_level_override: Option<&str>,
    base_url_override: Option<&str>,
    attachments: &[DocumentAttachment],
    enable_exa: bool,
    exa_api_key_override: Option<&str>,
) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error>> {
    extract_table_data_with_search_tools(
        config,
        prompt,
        table_name,
        fields,
        provider_override,
        model_override,
        temperature_override,
        preamble_override,
        enable_grounding,
        thinking_level_override,
        base_url_override,
        attachments,
        SearchToolsSelection {
            enable_exa,
            exa_api_key: exa_api_key_override.map(ToString::to_string),
            enable_octen: false,
            octen_api_key: None,
        },
    )
    .await
}

/// Extracts structured data from Gemini / Qwen / Local1 / Local2 with configurable external search tools (Exa.ai and/or Octen.ai).
#[allow(clippy::too_many_arguments)]
pub async fn extract_table_data_with_search_tools(
    config: &AppConfig,
    prompt: &str,
    table_name: &str,
    fields: &[String],
    provider_override: Option<&str>,
    model_override: Option<&str>,
    temperature_override: Option<f64>,
    preamble_override: Option<&str>,
    enable_grounding: bool,
    thinking_level_override: Option<&str>,
    base_url_override: Option<&str>,
    attachments: &[DocumentAttachment],
    search_tools_selection: SearchToolsSelection,
) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error>> {
    extract_table_data_with_search_tools_and_fallback(
        config,
        prompt,
        table_name,
        fields,
        provider_override,
        model_override,
        temperature_override,
        preamble_override,
        enable_grounding,
        thinking_level_override,
        base_url_override,
        attachments,
        search_tools_selection,
        &[],
        None,
    )
    .await
}

/// Extracts structured data from Gemini / Qwen / Local1 / Local2 with configurable external
/// search tools and ordered fallback models when quota or rate limits are encountered.
#[allow(clippy::too_many_arguments)]
pub async fn extract_table_data_with_search_tools_and_fallback(
    config: &AppConfig,
    prompt: &str,
    table_name: &str,
    fields: &[String],
    provider_override: Option<&str>,
    model_override: Option<&str>,
    temperature_override: Option<f64>,
    preamble_override: Option<&str>,
    enable_grounding: bool,
    thinking_level_override: Option<&str>,
    base_url_override: Option<&str>,
    attachments: &[DocumentAttachment],
    search_tools_selection: SearchToolsSelection,
    fallback_models: &[String],
    exhausted_models: Option<&std::sync::Mutex<std::collections::HashSet<String>>>,
) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error>> {
    let (provider, primary_model) =
        resolve_provider_and_model(config, provider_override, model_override)?;
    let candidate_models = config.resolve_model_chain(provider, &primary_model, fallback_models);
    let search_tools = resolve_search_tool_instances(config, &search_tools_selection)?;

    let effective_prompt = build_effective_prompt_with_text_attachments(prompt, attachments);
    let field_spec = build_schema_prompt_section(table_name, fields);

    let base_preamble = preamble_override
        .or(config.preamble.as_deref())
        .unwrap_or("You are a helpful structured data extraction assistant.");

    let tool_instructions = build_search_tool_instructions(
        search_tools_selection.enable_exa,
        search_tools_selection.enable_octen,
        false,
    );

    let system_instructions = format!(
        "{base_preamble}{tool_instructions}\n\n\
        TASK:\n\
        You must perform research and extract factual, high-quality data according to the user request for table '{table_name}'.\n\
        \n\
        SCHEMA REQUIREMENTS:\n\
        {field_spec}\n\
        \n\
        OUTPUT FORMAT REQUIREMENTS:\n\
        1. Return ONLY a valid JSON array of objects `[ {{ ... }}, {{ ... }} ]`.\n\
        2. Do NOT wrap output in markdown code blocks like ```json ... ``` or write any conversational text before or after.\n\
        3. Strictly conform to the schema fields above. Do NOT invent new fields or properties.\n\
        4. Ensure all dates follow 'YYYY-MM-DD' formatting and numbers follow numeric types.\n\
        5. If no records or incidents are found matching the criteria for the specified timeframe, return an empty JSON array: `[]`. Do NOT return empty text or any conversational explanation."
    );

    let raw_response = execute_llm_agent_prompt_with_fallbacks(
        config,
        provider,
        &candidate_models,
        &system_instructions,
        &effective_prompt,
        attachments,
        temperature_override,
        enable_grounding,
        thinking_level_override,
        base_url_override,
        search_tools,
        table_name,
        "PopulateTable-Agent",
        exhausted_models,
    )
    .await?;

    let parsed_records = parse_json_response(&raw_response)?;

    tracing::info!(
        provider = %provider,
        count = parsed_records.len(),
        table = %table_name,
        exa = search_tools_selection.enable_exa,
        octen = search_tools_selection.enable_octen,
        "PopulateTable-Agent: successfully extracted structured records"
    );

    Ok(parsed_records)
}

/// Helper function to parse raw LLM response text into a Vec of JSON objects,
/// handling markdown fences, whitespace, and root object wrappers.
pub fn parse_json_response(
    raw: &str,
) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error>> {
    let mut cleaned = raw.trim();

    // Remove markdown code fences if present
    if cleaned.starts_with("```json") {
        cleaned = cleaned.trim_start_matches("```json");
    } else if cleaned.starts_with("```") {
        cleaned = cleaned.trim_start_matches("```");
    }

    if cleaned.ends_with("```") {
        cleaned = cleaned.trim_end_matches("```");
    }

    cleaned = cleaned.trim();

    // Try parsing as JSON Value
    let val: serde_json::Value = match serde_json::from_str(cleaned) {
        Ok(v) => v,
        Err(e) => {
            // Attempt to locate first '[' and last ']'
            if let (Some(start), Some(end)) = (cleaned.find('['), cleaned.rfind(']')) {
                if start < end {
                    let slice = &cleaned[start..=end];
                    serde_json::from_str(slice).map_err(|e2| {
                        format!("Failed to parse JSON array from slice: {e2} (original error: {e})")
                    })?
                } else {
                    return Err(format!("Failed to parse JSON: {e} | Raw text: {raw}").into());
                }
            } else if let (Some(start), Some(end)) = (cleaned.find('{'), cleaned.rfind('}')) {
                if start < end {
                    let slice = &cleaned[start..=end];
                    serde_json::from_str(slice).map_err(|e2| {
                        format!(
                            "Failed to parse JSON object from slice: {e2} (original error: {e})"
                        )
                    })?
                } else {
                    return Err(format!("Failed to parse JSON: {e} | Raw text: {raw}").into());
                }
            } else {
                return Err(format!("Failed to parse JSON from LLM: {e} | Raw text: {raw}").into());
            }
        }
    };

    match val {
        serde_json::Value::Array(arr) => Ok(arr),
        serde_json::Value::Object(map) => {
            // Check if any key contains the array of records
            for key in ["records", "data", "items", "results"] {
                if let Some(serde_json::Value::Array(inner_arr)) = map.get(key) {
                    return Ok(inner_arr.clone());
                }
            }
            // Otherwise treat the single object as a 1-element record array
            Ok(vec![serde_json::Value::Object(map)])
        }
        _ => Err("Model response is neither a JSON array nor a JSON object".into()),
    }
}

/// Helper to parse field definitions and construct a clean, human-readable schema specification
/// along with an example JSON template for the LLM.
pub fn build_schema_prompt_section(table_name: &str, fields: &[String]) -> String {
    if fields.is_empty() {
        return "Infer appropriate structured fields from the prompt and user request.".to_string();
    }

    let mut field_descriptions = Vec::new();
    let mut example_map = serde_json::Map::new();

    for f in fields {
        let (name, type_str, default_val) = parse_field_info(f);
        let hint = semantic_hint_for_field(&name, &type_str);

        let mut desc = format!("- `{name}` (type: {type_str})");
        if let Some(def) = default_val {
            desc.push_str(&format!(" [default: {def}]"));
        }
        desc.push_str(&format!(": {hint}"));
        field_descriptions.push(desc);

        if let Some(val) = example_value_for_field(&name, &type_str) {
            example_map.insert(name, val);
        }
    }

    let example_json = serde_json::to_string_pretty(&serde_json::json!([example_map]))
        .unwrap_or_else(|_| "[]".to_string());

    format!(
        "STRICT SCHEMA CONFORMANCE REQUIRED FOR TABLE '{table_name}':\n\
        The target database table is SCHEMAFULL. Every object in the returned JSON array MUST strictly use only the allowed keys listed below:\n\n\
        ALLOWED FIELD DEFINITIONS:\n\
        {}\n\n\
        EXAMPLE JSON STRUCTURE:\n\
        {}\n\n\
        CRITICAL RULES FOR FIELD MAPPING:\n\
        1. ONLY use the exact keys defined above. Do NOT output keys like 'title' or 'incident_title'; place all headlines and incident summaries together into 'raw_text'.\n\
        2. Format all dates as 'YYYY-MM-DD' strings (e.g. \"2000-02-15\").\n\
        3. Store the exact boolean search string used in 'discovery_query'.\n\
        4. Do NOT wrap fields in nested objects or alter column names.",
        field_descriptions.join("\n"),
        example_json
    )
}

pub fn parse_field_info(raw: &str) -> (String, String, Option<String>) {
    let name = if let Some(idx) = raw.find('(') {
        raw[..idx].trim().to_string()
    } else {
        raw.split_whitespace()
            .next()
            .unwrap_or(raw)
            .trim()
            .to_string()
    };

    let mut type_str = "string".to_string();
    let mut default_val = None;

    if let Some(start_paren) = raw.find('(') {
        let ddl = &raw[start_paren + 1..raw.rfind(')').unwrap_or(raw.len())];
        if let Some(type_idx) = ddl.find("TYPE ") {
            let rest = &ddl[type_idx + 5..];
            let after_type = if let Some(def_idx) = rest.find(" DEFAULT ") {
                let (t, rem) = rest.split_at(def_idx);
                let def_str = rem.trim_start_matches(" DEFAULT ");
                default_val = Some(
                    def_str
                        .split(" PERMISSIONS")
                        .next()
                        .unwrap_or(def_str)
                        .trim()
                        .to_string(),
                );
                t.trim()
            } else if let Some(perm_idx) = rest.find(" PERMISSIONS") {
                rest[..perm_idx].trim()
            } else {
                rest.trim()
            };
            type_str = after_type.to_string();
        }
    }

    (name, type_str, default_val)
}

fn semantic_hint_for_field(name: &str, type_str: &str) -> &'static str {
    match name {
        "url" | "link" => "Canonical URL link to the primary reporting news source or document",
        "discovery_query" | "query" => {
            "The exact boolean search query string used to discover this source document"
        }
        "raw_text" | "content" => {
            "Article headline/title and factual excerpt or quote describing the specific crime incident"
        }
        "incident_date" | "crime_date" | "date" => {
            "Date when the incident/crime occurred in ISO-8601 YYYY-MM-DD format"
        }
        "status" => "Initial processing lifecycle status; defaults to 'Pending'",
        "crime_id" => "Optional record pointer to parent crime record (omit or null if unlinked)",
        "fetched_at" => "Timestamp when retrieved (defaults to current time if omitted)",
        _ => {
            if type_str.contains("datetime") {
                "ISO-8601 date string (YYYY-MM-DD)"
            } else if type_str.contains("int") || type_str.contains("number") {
                "Numeric value"
            } else {
                "Factual data string"
            }
        }
    }
}

fn example_value_for_field(name: &str, type_str: &str) -> Option<serde_json::Value> {
    match name {
        "url" => Some(serde_json::json!(
            "https://www.example-news.de/incident-report.html"
        )),
        "discovery_query" => Some(serde_json::json!("\"Berlin\" homicide site:spiegel.de")),
        "raw_text" => Some(serde_json::json!(
            "Headline: Factual summary and quotation describing the criminal incident..."
        )),
        "incident_date" => Some(serde_json::json!("2000-02-15")),
        "status" => Some(serde_json::json!("Pending")),
        "crime_id" => None,
        "fetched_at" => None,
        _ => {
            if type_str.contains("datetime") {
                Some(serde_json::json!("2000-02-15"))
            } else if type_str.contains("int") {
                Some(serde_json::json!(100))
            } else if type_str.contains("float") || type_str.contains("number") {
                Some(serde_json::json!(12.5))
            } else if type_str.contains("bool") {
                Some(serde_json::json!(true))
            } else {
                Some(serde_json::json!("example value"))
            }
        }
    }
}

/// Fact-checking outcome returned from an LLM.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FactCheckOutcome {
    pub verdict: String,
    pub status: String,
    pub explanation: String,
    pub sources: Vec<String>,
}

/// Fact-checks a single database record by querying Gemini or Qwen with web grounding enabled.
#[allow(clippy::too_many_arguments)]
pub async fn fact_check_record(
    config: &AppConfig,
    record_json: &str,
    table_name: &str,
    provider_override: Option<&str>,
    model_override: Option<&str>,
    temperature_override: Option<f64>,
    preamble_override: Option<&str>,
    thinking_level_override: Option<&str>,
    base_url_override: Option<&str>,
) -> Result<FactCheckOutcome, Box<dyn std::error::Error>> {
    fact_check_record_with_search_tools(
        config,
        record_json,
        table_name,
        provider_override,
        model_override,
        temperature_override,
        preamble_override,
        thinking_level_override,
        base_url_override,
        SearchToolsSelection::default(),
    )
    .await
}

/// Fact-checks a single database record by querying Gemini or Qwen with optional Exa.ai research tools.
#[allow(clippy::too_many_arguments)]
pub async fn fact_check_record_with_exa(
    config: &AppConfig,
    record_json: &str,
    table_name: &str,
    provider_override: Option<&str>,
    model_override: Option<&str>,
    temperature_override: Option<f64>,
    preamble_override: Option<&str>,
    thinking_level_override: Option<&str>,
    base_url_override: Option<&str>,
    enable_exa: bool,
    exa_api_key_override: Option<&str>,
) -> Result<FactCheckOutcome, Box<dyn std::error::Error>> {
    fact_check_record_with_search_tools(
        config,
        record_json,
        table_name,
        provider_override,
        model_override,
        temperature_override,
        preamble_override,
        thinking_level_override,
        base_url_override,
        SearchToolsSelection {
            enable_exa,
            exa_api_key: exa_api_key_override.map(ToString::to_string),
            enable_octen: false,
            octen_api_key: None,
        },
    )
    .await
}

/// Fact-checks a single database record using configurable external search tools (Exa.ai and/or Octen.ai).
#[allow(clippy::too_many_arguments)]
pub async fn fact_check_record_with_search_tools(
    config: &AppConfig,
    record_json: &str,
    table_name: &str,
    provider_override: Option<&str>,
    model_override: Option<&str>,
    temperature_override: Option<f64>,
    preamble_override: Option<&str>,
    thinking_level_override: Option<&str>,
    base_url_override: Option<&str>,
    search_tools_selection: SearchToolsSelection,
) -> Result<FactCheckOutcome, Box<dyn std::error::Error>> {
    fact_check_record_with_search_tools_and_fallback(
        config,
        record_json,
        table_name,
        provider_override,
        model_override,
        temperature_override,
        preamble_override,
        thinking_level_override,
        base_url_override,
        search_tools_selection,
        &[],
        None,
    )
    .await
}

/// Fact-checks a single database record using configurable external search tools
/// and ordered fallback models when quota or rate limits are encountered.
#[allow(clippy::too_many_arguments)]
pub async fn fact_check_record_with_search_tools_and_fallback(
    config: &AppConfig,
    record_json: &str,
    table_name: &str,
    provider_override: Option<&str>,
    model_override: Option<&str>,
    temperature_override: Option<f64>,
    preamble_override: Option<&str>,
    thinking_level_override: Option<&str>,
    base_url_override: Option<&str>,
    search_tools_selection: SearchToolsSelection,
    fallback_models: &[String],
    exhausted_models: Option<&std::sync::Mutex<std::collections::HashSet<String>>>,
) -> Result<FactCheckOutcome, Box<dyn std::error::Error>> {
    let (provider, primary_model) =
        resolve_provider_and_model(config, provider_override, model_override)?;
    let candidate_models = config.resolve_model_chain(provider, &primary_model, fallback_models);
    let search_tools = resolve_search_tool_instances(config, &search_tools_selection)?;

    let base_preamble = preamble_override
        .or(config.preamble.as_deref())
        .unwrap_or("You are a meticulous investigative fact-checking assistant.");

    let tool_instructions = build_search_tool_instructions(
        search_tools_selection.enable_exa,
        search_tools_selection.enable_octen,
        true,
    );

    let system_instructions = format!(
        "{base_preamble}{tool_instructions}\n\n\
        TASK:\n\
        You must fact-check the factual claims in the provided record for table '{table_name}'.\n\
        Search the web for authoritative reporting, official police/court releases, or credible sources.\n\
        \n\
        CRITICAL DISTINCTIONS:\n\
        - 'incident_date': When the reported event, crime, or incident actually happened.\n\
        - 'fetched_at': When this record was originally retrieved or extracted by the system.\n\
        \n\
        OUTPUT FORMAT:\n\
        Return ONLY a single valid JSON object (no markdown code blocks, no other text):\n\
        {{\n\
          \"verdict\": \"confirmed\" | \"disputed\" | \"unverifiable\",\n\
          \"status\": \"Checked\" | \"Discarded_Irrelevant\",\n\
          \"explanation\": \"Detailed explanation citing facts found during research\",\n\
          \"sources\": [\"https://...\"]\n\
        }}\n\
        \n\
        VERDICT & STATUS RULES:\n\
        1. If the core factual claims are corroborated by credible sources: verdict=\"confirmed\", status=\"Checked\".\n\
        2. If the claims are contradicted, false, fabricated, or a known hoax: verdict=\"disputed\", status=\"Discarded_Irrelevant\".\n\
        3. If there is insufficient credible evidence online to verify or the record is irrelevant: verdict=\"unverifiable\", status=\"Discarded_Irrelevant\"."
    );

    let prompt = format!(
        "Please fact-check this database record from table '{table_name}':\n\n\
        ```json\n\
        {record_json}\n\
        ```\n\n\
        Investigate whether the incident, facts, locations, and dates reported here are accurate and corroborated by credible online sources.\n\
        Return ONLY the requested JSON object."
    );

    let raw_response = execute_llm_agent_prompt_with_fallbacks(
        config,
        provider,
        &candidate_models,
        &system_instructions,
        &prompt,
        &[],
        temperature_override,
        true,
        thinking_level_override,
        base_url_override,
        search_tools,
        table_name,
        "FactCheck-Agent",
        exhausted_models,
    )
    .await?;

    let parsed_records = parse_json_response(&raw_response)?;
    let first = parsed_records
        .into_iter()
        .next()
        .ok_or("Fact-check response did not contain a valid JSON object")?;

    let verdict = first
        .get("verdict")
        .and_then(|v| v.as_str())
        .unwrap_or("unverifiable")
        .trim()
        .to_lowercase();

    let status = if verdict == "confirmed" {
        "Checked".to_string()
    } else {
        "Discarded_Irrelevant".to_string()
    };

    let explanation = first
        .get("explanation")
        .and_then(|v| v.as_str())
        .unwrap_or("No explanation provided")
        .to_string();

    let sources = first
        .get("sources")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|s| s.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();

    Ok(FactCheckOutcome {
        verdict,
        status,
        explanation,
        sources,
    })
}

#[cfg(test)]
mod tests {
    use super::is_quota_or_rate_limit_error;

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
}
