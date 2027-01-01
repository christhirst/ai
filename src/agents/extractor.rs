use crate::agents::error::AgentError;
use crate::agents::evidence::EvidenceLedger;
use crate::agents::runtime::{
    AgentRunOptions, ExhaustedModelTracker, execute_agent_prompt_with_fallbacks,
    parse_json_response,
};
use crate::agents::schema::build_schema_prompt_section;
use crate::agents::tools::{SearchToolsSelection, build_search_tool_instructions_with_literature};
use crate::config::AppConfig;
use crate::grpc::file_attachment::DocumentAttachment;

/// Structured table-extraction agent powered by the shared agent runtime.
#[derive(Debug, Clone, Copy)]
pub struct TableExtractorAgent<'a> {
    config: &'a AppConfig,
}

impl<'a> TableExtractorAgent<'a> {
    /// Creates a new [`TableExtractorAgent`] bound to `config`.
    pub fn new(config: &'a AppConfig) -> Self {
        Self { config }
    }

    /// Extracts structured records for `table_name` matching `fields` according to `prompt` and `options`.
    pub async fn extract(
        &self,
        table_name: &str,
        prompt: &str,
        fields: &[String],
        options: &AgentRunOptions,
    ) -> Result<Vec<serde_json::Value>, AgentError> {
        let field_spec = build_schema_prompt_section(table_name, fields);
        let base_preamble = options
            .preamble
            .as_deref()
            .or(self.config.preamble.as_deref())
            .unwrap_or("You are a helpful structured data extraction assistant.");

        let tool_instructions = build_search_tool_instructions_with_literature(
            options.search_tools.enable_exa,
            options.search_tools.enable_octen,
            options.search_tools.enable_literature,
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
            prompt,
            &effective_options,
        )
        .await?;

        let mut parsed_records = parse_json_response(&outcome.raw_response)?;
        if options.verify_citations
            && let Some(ref l) = ledger
        {
            let audit = l.verify_extracted_records(&mut parsed_records);
            if !audit.dropped_urls.is_empty() {
                tracing::warn!(
                    table = %table_name,
                    dropped_count = audit.dropped_urls.len(),
                    dropped_urls = ?audit.dropped_urls,
                    "PopulateTable-Agent: filtered unobserved citation URLs from extracted records"
                );
            }
        }

        tracing::info!(
            provider = %outcome.provider,
            model = %outcome.model_used,
            duration_ms = outcome.duration_ms,
            count = parsed_records.len(),
            table = %table_name,
            exa = options.search_tools.enable_exa,
            octen = options.search_tools.enable_octen,
            "PopulateTable-Agent: successfully extracted structured records"
        );

        Ok(parsed_records)
    }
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
            enable_literature: false,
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
    let tracker = exhausted_models.map(ExhaustedModelTracker::from_legacy_mutex);
    let options = AgentRunOptions {
        provider: provider_override.map(ToString::to_string),
        model: model_override.map(ToString::to_string),
        temperature: temperature_override,
        preamble: preamble_override.map(ToString::to_string),
        enable_grounding,
        thinking_level: thinking_level_override.map(ToString::to_string),
        base_url: base_url_override.map(ToString::to_string),
        attachments: attachments.to_vec(),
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

    let result = TableExtractorAgent::new(config)
        .extract(table_name, prompt, fields, &options)
        .await;

    if let (Some(mutex), Some(t)) = (exhausted_models, &tracker) {
        t.sync_to_legacy_mutex(mutex);
    }

    result.map_err(Into::into)
}
