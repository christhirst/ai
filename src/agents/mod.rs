pub mod error;
pub mod extractor;
pub mod fact_checker;
pub mod manager;
pub mod prompt;
pub mod prompt_typed;
pub mod runtime;
pub mod schema;
pub mod tools;

pub use error::AgentError;
pub use extractor::{
    TableExtractorAgent, extract_table_data, extract_table_data_with_exa,
    extract_table_data_with_search_tools, extract_table_data_with_search_tools_and_fallback,
};
pub use fact_checker::{
    FactCheckOutcome, FactCheckerAgent, fact_check_record, fact_check_record_with_exa,
    fact_check_record_with_search_tools, fact_check_record_with_search_tools_and_fallback,
};
pub use manager::{
    AgentRole, ListRolesArgs, ListRolesOutput, ListRolesTool, LlmRoleExecutor, ManagerAgent,
    ManagerConfig, ManagerRunResult, ManagerToolError, RoleExecutionOutput, RoleExecutionRecord,
    RoleExecutor, RoleRegistry, RoleSpec, RoleSummary, RoleTaskRequest, SpawnCoordinator,
    SpawnParallelArgs, SpawnParallelOutput, SpawnRoleAgentTool, SpawnRoleAgentsParallelTool,
};
pub use prompt_typed::{GdpRecord, Homecides};
pub use runtime::{
    AgentRunOptions, AgentRunOutcome, ExhaustedModelTracker,
    build_effective_prompt_with_text_attachments, build_gemini_additional_params,
    build_gemini_client, build_llm_http_client, build_local_client, build_qwen_additional_params,
    build_qwen_client, dispatch_agent_prompt, execute_agent_prompt,
    execute_agent_prompt_with_fallbacks, execute_typed_agent_prompt, is_quota_or_rate_limit_error,
    normalize_thinking_level, parse_json_response, resolve_local_endpoint_and_key,
    resolve_provider_and_model,
};
pub use schema::{
    build_schema_prompt_section, example_value_for_field, parse_field_info, semantic_hint_for_field,
};
pub use tools::{
    ExaContentsArgs, ExaContentsOutput, ExaContentsTool, ExaResultItem, ExaSearchArgs,
    ExaSearchOutput, ExaSearchTool, ExaToolError, McpSelection, McpToolDef, McpToolError,
    McpTransportClient, OctenExtractArgs, OctenExtractOutput, OctenExtractTool, OctenResultItem,
    OctenSearchArgs, OctenSearchOutput, OctenSearchTool, OctenToolError, ResolvedMcpTool,
    ResolvedMcpTools, ResolvedSearchTools, SearchToolsSelection, StdioMcpClient,
    StreamableHttpMcpClient, build_agent_with_search_tools, build_agent_with_tools,
    build_mcp_tool_instructions, build_search_tool_instructions, connect_mcp_server,
    normalize_exa_date, parse_octen_results, resolve_mcp_tools, resolve_search_tool_instances,
};
