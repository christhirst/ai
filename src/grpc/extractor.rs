pub use crate::agents::extractor::{
    extract_table_data, extract_table_data_with_exa, extract_table_data_with_search_tools,
    extract_table_data_with_search_tools_and_fallback,
};
pub use crate::agents::fact_checker::{
    FactCheckOutcome, fact_check_record, fact_check_record_with_exa,
    fact_check_record_with_search_tools, fact_check_record_with_search_tools_and_fallback,
};
pub use crate::agents::runtime::{
    build_effective_prompt_with_text_attachments, build_qwen_additional_params,
    is_quota_or_rate_limit_error, is_qwen_model,
};
pub use crate::agents::schema::{build_schema_prompt_section, parse_field_info};
pub use crate::agents::tools::SearchToolsSelection;

/// Helper function to parse raw LLM response text into a Vec of JSON objects,
/// handling markdown fences, whitespace, and root object wrappers.
pub fn parse_json_response(
    raw: &str,
) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error>> {
    crate::agents::runtime::parse_json_response(raw).map_err(Into::into)
}
