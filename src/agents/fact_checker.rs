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

/// Detailed verification outcome returned by [`FactCheckerAgent::verify_record`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RecordVerificationOutcome {
    pub verdict: String, // "verified" | "partially_verified" | "disputed" | "unverifiable"
    pub credibility_score: f64, // clamped to [0.0, 1.0]
    pub explanation: String,
    pub sources: Vec<String>,
    #[serde(default)]
    pub unverified_sources: Vec<String>,
    #[serde(default)]
    pub field_updates: Option<serde_json::Map<String, serde_json::Value>>,
    pub verified_at: String, // chrono::Utc::now().to_rfc3339()
    pub verifier_model: String,
    pub verifier_provider: String,
}

/// Normalizes a raw verification verdict string into one of:
/// `"verified"`, `"partially_verified"`, `"disputed"`, or `"unverifiable"`.
pub fn normalize_verification_verdict(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "verified" | "confirmed" | "corroborated" | "true" => "verified",
        "partially_verified" | "partial" | "mostly_verified" | "mixed" => "partially_verified",
        "disputed" | "refuted" | "false" | "contradicted" | "debunked" => "disputed",
        _ => "unverifiable",
    }
}

/// Clamps a credibility score to `[0.0, 1.0]`, returning `0.0` for non-finite values.
pub fn clamp_credibility_score(raw: f64) -> f64 {
    if raw.is_finite() {
        raw.clamp(0.0, 1.0)
    } else {
        0.0
    }
}

/// Parses an optional JSON credibility score (number or numeric string) and clamps it to `[0.0, 1.0]`.
pub fn parse_credibility_score(value: Option<&serde_json::Value>, default_val: f64) -> f64 {
    let raw = match value {
        Some(serde_json::Value::Number(n)) => n.as_f64(),
        Some(serde_json::Value::String(s)) => s.trim().parse::<f64>().ok(),
        _ => None,
    };
    match raw {
        Some(score) if score.is_finite() => clamp_credibility_score(score),
        _ => clamp_credibility_score(default_val),
    }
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

    /// Independently verifies a serialized database record with credibility scoring,
    /// optional goal/criteria context, and optional verified field enrichment updates.
    pub async fn verify_record(
        &self,
        table_name: &str,
        record_json: &str,
        goal_context: Option<&str>,
        verification_criteria: &[String],
        allow_enrichment_updates: bool,
        options: &AgentRunOptions,
    ) -> Result<RecordVerificationOutcome, AgentError> {
        let base_preamble = options
            .preamble
            .as_deref()
            .or(self.config.preamble.as_deref())
            .unwrap_or("You are an independent investigative verification specialist.");

        let tool_instructions = build_search_tool_instructions_with_literature(
            options.search_tools.enable_exa,
            options.search_tools.enable_octen,
            options.search_tools.enable_literature,
            true,
        );

        let goal_section = goal_context
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|g| format!("\n\nRESEARCH GOAL CONTEXT:\n{g}"))
            .unwrap_or_default();

        let criteria_items: Vec<String> = verification_criteria
            .iter()
            .map(|c| c.trim())
            .filter(|c| !c.is_empty())
            .map(|c| format!("- {c}"))
            .collect();
        let criteria_section = if criteria_items.is_empty() {
            String::new()
        } else {
            format!("\n\nVERIFICATION CRITERIA:\n{}", criteria_items.join("\n"))
        };

        let enrichment_rules = if allow_enrichment_updates {
            "\n\nENRICHMENT UPDATES:\n\
            You MAY include an optional `field_updates` JSON object containing ONLY newly verified \
            missing or updated factual fields supported by cited sources (for example: conviction or \
            punishment outcome, official cause, disbursed amount, appellate ruling, or official reference). \
            Omit `field_updates` or set it to null if no reliable updates were found. Do NOT overwrite \
            accurate fields or fabricate missing values."
        } else {
            "\n\nENRICHMENT UPDATES:\n\
            Do NOT propose field updates. Omit `field_updates` or set it to null."
        };

        let field_updates_schema = if allow_enrichment_updates {
            ",\n  \"field_updates\": { \"field_name\": \"verified value\" } | null"
        } else {
            ""
        };

        let system_instructions = format!(
            "{base_preamble}{tool_instructions}\n\n\
            TASK:\n\
            Independently verify the factual claims in the provided record from table '{table_name}'.\n\
            Search authoritative primary sources, official agency/police/court/budget releases, or \
            credible corroborated reporting.{goal_section}{criteria_section}{enrichment_rules}\n\
            \n\
            CRITICAL DISTINCTIONS:\n\
            - 'incident_date' / event date: When the reported event actually occurred.\n\
            - 'fetched_at' / 'verified_at': System timestamps, NOT the event date.\n\
            \n\
            OUTPUT FORMAT:\n\
            Return ONLY a single valid JSON object (no markdown code blocks, no other text):\n\
            {{\n\
              \"verdict\": \"verified\" | \"partially_verified\" | \"disputed\" | \"unverifiable\",\n\
              \"credibility_score\": 0.0,\n\
              \"explanation\": \"Concise evidence-backed explanation citing what was verified or contradicted\",\n\
              \"sources\": [\"https://...\"]{field_updates_schema}\n\
            }}\n\
            \n\
            VERDICT & SCORE RULES:\n\
            - \"verified\": Core factual claims are corroborated by credible authoritative sources (typically score 0.75-1.0).\n\
            - \"partially_verified\": Core event appears real but important details are incomplete, dated, or only partially corroborated (typically score 0.4-0.75).\n\
            - \"disputed\": Core claims are contradicted, false, fabricated, or refuted by credible sources (typically score 0.0-0.3).\n\
            - \"unverifiable\": Insufficient credible evidence is available to confirm or refute the claims (typically score 0.0-0.4).\n\
            - `credibility_score` must be a number in [0.0, 1.0].\n\
            - Only cite exact URLs actually observed during this verification."
        );

        let prompt = format!(
            "Independently verify this database record from table '{table_name}':\n\n\
            ```json\n\
            {record_json}\n\
            ```\n\n\
            Verify accuracy, dates, entities, amounts/outcomes, and authoritative corroboration.\n\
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
            AgentError::JsonParse(
                "Record verification response did not contain a valid JSON object".into(),
            )
        })?;

        let verdict = first
            .get("verdict")
            .and_then(|v| v.as_str())
            .map(normalize_verification_verdict)
            .unwrap_or("unverifiable")
            .to_string();

        let credibility_score = parse_credibility_score(first.get("credibility_score"), 0.0);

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

        let field_updates = if allow_enrichment_updates {
            first
                .get("field_updates")
                .and_then(|v| v.as_object())
                .filter(|m| !m.is_empty())
                .cloned()
        } else {
            None
        };

        let verified_at = chrono::Utc::now().to_rfc3339();
        let verifier_model = outcome.model_used;
        let verifier_provider = outcome.provider.to_string();

        tracing::info!(
            provider = %verifier_provider,
            model = %verifier_model,
            duration_ms = outcome.duration_ms,
            table = %table_name,
            verdict = %verdict,
            credibility_score = credibility_score,
            verified_sources = sources.len(),
            dropped_sources = unverified_sources.len(),
            has_field_updates = field_updates.is_some(),
            "FactCheck-Agent: completed verify_record"
        );

        Ok(RecordVerificationOutcome {
            verdict,
            credibility_score,
            explanation,
            sources,
            unverified_sources,
            field_updates,
            verified_at,
            verifier_model,
            verifier_provider,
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
        tool_concurrency: Some(config.research.tool_concurrency.max(1)),
        llm_http_client: None,
        tool_http_client: None,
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

    #[tokio::test]
    async fn test_fact_checker_agent_verify_record_normalizes_and_clamps() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let responses = [
                serde_json::json!({
                    "verdict": "confirmed",
                    "credibility_score": 1.45,
                    "explanation": "Confirmed by court press release.",
                    "sources": ["https://court.example.org/verdict-123"],
                    "field_updates": {
                        "sentence_summary": "8 years imprisonment",
                        "verdict_date": "2026-04-12"
                    }
                }),
                serde_json::json!({
                    "verdict": "something_unexpected",
                    "credibility_score": -0.3,
                    "explanation": "Insufficient evidence.",
                    "sources": [],
                    "field_updates": {
                        "should_be_ignored": "yes"
                    }
                }),
            ];

            for payload in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let _ = stream.read(&mut buf).await.unwrap();

                let body = serde_json::json!({
                    "id": "chatcmpl-vr",
                    "object": "chat.completion",
                    "created": 1700000301,
                    "model": "qwen-plus",
                    "choices": [{
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": payload.to_string()
                        },
                        "finish_reason": "stop"
                    }],
                    "usage": {"prompt_tokens": 12, "completion_tokens": 18, "total_tokens": 30}
                })
                .to_string();

                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                stream.write_all(resp.as_bytes()).await.unwrap();
            }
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

        let agent = FactCheckerAgent::new(&config);

        let verified = agent
            .verify_record(
                "homicides",
                r#"{"id":"homicides:1","title":"Case A"}"#,
                Some("Collect verified homicide verdicts in Germany"),
                &["Verify court ruling and sentencing".to_string()],
                true,
                &options,
            )
            .await
            .expect("verify_record with enrichment should succeed");

        assert_eq!(verified.verdict, "verified");
        assert_eq!(verified.credibility_score, 1.0);
        assert_eq!(verified.explanation, "Confirmed by court press release.");
        assert_eq!(
            verified.sources,
            vec!["https://court.example.org/verdict-123"]
        );
        assert!(verified.unverified_sources.is_empty());
        assert_eq!(verified.verifier_model, "qwen-plus");
        assert_eq!(verified.verifier_provider, "qwen");
        assert!(!verified.verified_at.is_empty());
        let updates = verified
            .field_updates
            .expect("field_updates should be present");
        assert_eq!(
            updates.get("sentence_summary").and_then(|v| v.as_str()),
            Some("8 years imprisonment")
        );

        let fallback = agent
            .verify_record(
                "homicides",
                r#"{"id":"homicides:2","title":"Case B"}"#,
                None,
                &[],
                false,
                &options,
            )
            .await
            .expect("verify_record without enrichment should succeed");

        assert_eq!(fallback.verdict, "unverifiable");
        assert_eq!(fallback.credibility_score, 0.0);
        assert!(fallback.field_updates.is_none());

        server.await.unwrap();
    }

    #[test]
    fn test_verify_record_helpers() {
        assert_eq!(normalize_verification_verdict("confirmed"), "verified");
        assert_eq!(normalize_verification_verdict("VERIFIED"), "verified");
        assert_eq!(normalize_verification_verdict("corroborated"), "verified");
        assert_eq!(normalize_verification_verdict("true"), "verified");
        assert_eq!(
            normalize_verification_verdict("partial"),
            "partially_verified"
        );
        assert_eq!(
            normalize_verification_verdict("partially_verified"),
            "partially_verified"
        );
        assert_eq!(
            normalize_verification_verdict("mostly_verified"),
            "partially_verified"
        );
        assert_eq!(
            normalize_verification_verdict("mixed"),
            "partially_verified"
        );
        assert_eq!(normalize_verification_verdict("disputed"), "disputed");
        assert_eq!(normalize_verification_verdict("refuted"), "disputed");
        assert_eq!(normalize_verification_verdict("false"), "disputed");
        assert_eq!(normalize_verification_verdict("contradicted"), "disputed");
        assert_eq!(normalize_verification_verdict("debunked"), "disputed");
        assert_eq!(normalize_verification_verdict("unknown"), "unverifiable");
        assert_eq!(normalize_verification_verdict("unknown_x"), "unverifiable");

        assert_eq!(clamp_credibility_score(1.5), 1.0);
        assert_eq!(clamp_credibility_score(-0.2), 0.0);
        assert_eq!(clamp_credibility_score(0.73), 0.73);
        assert_eq!(clamp_credibility_score(f64::NAN), 0.0);
        assert_eq!(clamp_credibility_score(f64::INFINITY), 0.0);

        assert_eq!(
            parse_credibility_score(Some(&serde_json::json!(1.5)), 0.0),
            1.0
        );
        assert_eq!(
            parse_credibility_score(Some(&serde_json::json!(-0.2)), 0.0),
            0.0
        );
        assert_eq!(
            parse_credibility_score(Some(&serde_json::json!(0.73)), 0.0),
            0.73
        );
        assert_eq!(
            parse_credibility_score(Some(&serde_json::json!("NaN")), 0.0),
            0.0
        );
        assert_eq!(
            parse_credibility_score(Some(&serde_json::json!("inf")), 0.0),
            0.0
        );
        assert_eq!(parse_credibility_score(None, 0.0), 0.0);
        assert_eq!(parse_credibility_score(None, 1.5), 1.0);
    }
}
