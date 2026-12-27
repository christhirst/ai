use crate::agents::error::AgentError;
use crate::agents::evidence::EvidenceLedger;
use crate::agents::runtime::{
    AgentRunOptions, ExhaustedModelTracker, execute_agent_prompt_with_fallbacks,
    parse_json_response,
};
use crate::agents::tools::{SearchToolsSelection, build_search_tool_instructions_with_literature};
use crate::config::AppConfig;

/// Fact-checking outcome returned from an LLM.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FactCheckOutcome {
    pub verdict: String,
    pub status: String,
    pub explanation: String,
    pub sources: Vec<String>,
    #[serde(default)]
    pub unverified_sources: Vec<String>,
}

/// Investigative fact-checking agent powered by the shared agent runtime.
#[derive(Debug, Clone, Copy)]
pub struct FactCheckerAgent<'a> {
    config: &'a AppConfig,
}

impl<'a> FactCheckerAgent<'a> {
    /// Creates a new [`FactCheckerAgent`] bound to `config`.
    pub fn new(config: &'a AppConfig) -> Self {
        Self { config }
    }

    /// Fact-checks a single serialized database record from `table_name`.
    pub async fn check_record(
        &self,
        table_name: &str,
        record_json: &str,
        options: &AgentRunOptions,
    ) -> Result<FactCheckOutcome, AgentError> {
        let base_preamble = options
            .preamble
            .as_deref()
            .or(self.config.preamble.as_deref())
            .unwrap_or("You are a meticulous investigative fact-checking assistant.");

        let tool_instructions = build_search_tool_instructions_with_literature(
            options.search_tools.enable_exa,
            options.search_tools.enable_octen,
            options.search_tools.enable_literature,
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

        let has_external_tools = options.search_tools.enable_exa
            || options.search_tools.enable_octen
            || options.search_tools.enable_literature;
        let ledger = options.evidence_ledger.clone().or_else(|| {
            if has_external_tools && options.verify_citations {
                Some(EvidenceLedger::new())
            } else {
                None
            }
        });
        let mut effective_options = options.clone();
        if let Some(ref l) = ledger {
            effective_options.evidence_ledger = Some(l.clone());
        }

        let outcome = execute_agent_prompt_with_fallbacks(
            self.config,
            &system_instructions,
            &prompt,
            &effective_options,
        )
        .await?;

        let parsed_records = parse_json_response(&outcome.raw_response)?;
        let first = parsed_records.into_iter().next().ok_or_else(|| {
            AgentError::JsonParse("Fact-check response did not contain a valid JSON object".into())
        })?;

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

        let raw_sources: Vec<String> = first
            .get("sources")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|s| s.as_str().map(ToString::to_string))
                    .collect()
            })
            .unwrap_or_default();

        let (sources, unverified_sources) = if options.verify_citations
            && let Some(ref l) = ledger
        {
            let checked = l.verify_sources(raw_sources);
            (checked.verified, checked.dropped)
        } else {
            (raw_sources, Vec::new())
        };

        tracing::info!(
            provider = %outcome.provider,
            model = %outcome.model_used,
            duration_ms = outcome.duration_ms,
            table = %table_name,
            verdict = %verdict,
            status = %status,
            verified_sources = sources.len(),
            dropped_sources = unverified_sources.len(),
            "FactCheck-Agent: completed record verification"
        );

        Ok(FactCheckOutcome {
            verdict,
            status,
            explanation,
            sources,
            unverified_sources,
        })
    }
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
            enable_literature: false,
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
    let tracker = exhausted_models.map(ExhaustedModelTracker::from_legacy_mutex);
    let options = AgentRunOptions {
        provider: provider_override.map(ToString::to_string),
        model: model_override.map(ToString::to_string),
        temperature: temperature_override,
        preamble: preamble_override.map(ToString::to_string),
        enable_grounding: true,
        thinking_level: thinking_level_override.map(ToString::to_string),
        base_url: base_url_override.map(ToString::to_string),
        attachments: Vec::new(),
        search_tools: search_tools_selection,
        mcp_tools: crate::agents::tools::ResolvedMcpTools::empty(),
        fallback_models: fallback_models.to_vec(),
        exhausted_models: tracker.clone(),
        max_turns: None,
        evidence_ledger: None,
        verify_citations: config.research.verify_citations,
    };

    let result = FactCheckerAgent::new(config)
        .check_record(table_name, record_json, &options)
        .await;

    if let (Some(mutex), Some(t)) = (exhausted_models, &tracker) {
        t.sync_to_legacy_mutex(mutex);
    }

    result.map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn test_fact_checker_agent_check_record_with_mock_server() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let _ = stream.read(&mut buf).await.unwrap();

            let body = serde_json::json!({
                "id": "chatcmpl-fc-1",
                "object": "chat.completion",
                "created": 1700000300,
                "model": "qwen-plus",
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": serde_json::json!({
                            "verdict": "confirmed",
                            "status": "Checked",
                            "explanation": "Corroborated by official report.",
                            "sources": ["https://example.org/official"]
                        }).to_string()
                    },
                    "finish_reason": "stop"
                }],
                "usage": {"prompt_tokens": 10, "completion_tokens": 10, "total_tokens": 20}
            })
            .to_string();

            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
        });

        let config = AppConfig {
            qwen_api_key: "mock-qwen-key".to_string(),
            qwen_base_url: format!("http://{addr}/v1"),
            ..Default::default()
        };
        let options = AgentRunOptions::new()
            .with_provider("qwen")
            .with_model("qwen-plus")
            .with_enable_grounding(false);

        let outcome = FactCheckerAgent::new(&config)
            .check_record(
                "incident_source",
                r#"{"id":"incident_source:1","raw_text":"Test event"}"#,
                &options,
            )
            .await
            .expect("FactCheckerAgent::check_record should succeed");

        assert_eq!(outcome.verdict, "confirmed");
        assert_eq!(outcome.status, "Checked");
        assert_eq!(outcome.explanation, "Corroborated by official report.");
        assert_eq!(outcome.sources, vec!["https://example.org/official"]);

        server.await.unwrap();
    }
}
