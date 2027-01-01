pub mod autonomous;
pub mod error;
pub mod evidence;
pub mod extractor;
pub mod fact_checker;
pub mod manager;
pub mod prompt;
pub mod prompt_typed;
pub mod runtime;
pub mod schema;
pub mod tools;

pub use autonomous::*;
pub use error::AgentError;
pub use evidence::{CitationAuditSummary, EvidenceLedger, ExecutedQuery, VerifiedSources};
pub use extractor::{
    TableExtractorAgent, extract_table_data, extract_table_data_with_exa,
    extract_table_data_with_search_tools, extract_table_data_with_search_tools_and_fallback,
};
pub use fact_checker::{
    FactCheckOutcome, FactCheckerAgent, RecordVerificationOutcome, fact_check_record,
    fact_check_record_with_exa, fact_check_record_with_search_tools,
    fact_check_record_with_search_tools_and_fallback,
};
pub use manager::{
    AgentRole, DEFAULT_MAX_SPAWN_OUTPUT_BYTES, FreshEyesReviewReport, ListRolesArgs,
    ListRolesOutput, ListRolesTool, ListSkillsArgs, ListSkillsOutput, ListSkillsTool,
    LlmRoleExecutor, ManagerAgent, ManagerConfig, ManagerRunResult, ManagerToolError,
    OrchestrationPhase, QueryResearchLedgerArgs, QueryResearchLedgerOutput,
    QueryResearchLedgerTool, ReadSkillArgs, ReadSkillOutput, ReadSkillTool, ReadSpawnOutputArgs,
    ReadSpawnOutputResult, ReadSpawnOutputTool, RecordDeadEndArgs, RecordDeadEndOutput,
    RecordDeadEndTool, RoleExecutionOutput, RoleExecutionRecord, RoleExecutor, RoleRegistry,
    RoleSpec, RoleSummary, RoleTaskRequest, SkillSummary, SpawnCoordinator, SpawnParallelArgs,
    SpawnParallelOutput, SpawnRoleAgentTool, SpawnRoleAgentsParallelTool, SpawnRoleToolOutput,
    compact_head_tail_utf8,
};
pub use prompt_typed::{GdpRecord, Homecides};
pub use runtime::{
    AgentRunOptions, AgentRunOutcome, DEFAULT_TOOL_CONCURRENCY, ExhaustedModelTracker,
    build_effective_prompt_with_text_attachments, build_gemini_additional_params,
    build_gemini_client, build_gemini_client_with_http, build_llm_http_client, build_local_client,
    build_local_client_with_http, build_qwen_additional_params, build_qwen_client,
    build_qwen_client_with_http, dispatch_agent_prompt, dispatch_agent_prompt_with_concurrency,
    execute_agent_prompt, execute_agent_prompt_with_fallbacks, execute_typed_agent_prompt,
    is_quota_or_rate_limit_error, is_qwen_model, normalize_thinking_level, parse_json_response,
    resolve_local_endpoint_and_key, resolve_provider_and_model,
};
pub use schema::{
    build_schema_prompt_section, example_value_for_field, parse_field_info, semantic_hint_for_field,
};
pub use tools::{
    ExaContentsArgs, ExaContentsOutput, ExaContentsTool, ExaResultItem, ExaSearchArgs,
    ExaSearchOutput, ExaSearchTool, ExaToolError, LiteratureClientConfig, LiteratureHit,
    LiteratureSnippet, LiteratureToolError, McpSelection, McpToolDef, McpToolError,
    McpTransportClient, OctenExtractArgs, OctenExtractOutput, OctenExtractTool, OctenResultItem,
    OctenSearchArgs, OctenSearchOutput, OctenSearchTool, OctenToolError, PaperDiscoverArgs,
    PaperDiscoverOutput, PaperDiscoverTool, PaperReadArgs, PaperReadOutput, PaperReadTool,
    ResolvedMcpTool, ResolvedMcpTools, ResolvedSearchTools, SearchToolsSelection, StdioMcpClient,
    StreamableHttpMcpClient, build_agent_with_search_tools, build_agent_with_tools,
    build_mcp_tool_instructions, build_search_tool_instructions,
    build_search_tool_instructions_with_literature, build_shared_tool_http_client,
    connect_mcp_server, deduplicate_literature_hits, extract_acronym_query, normalize_exa_date,
    parse_octen_results, parse_pubmed_xml, parse_retry_after_secs, reconstruct_openalex_abstract,
    resolve_mcp_tools, resolve_search_tool_instances, resolve_search_tool_instances_with_ledger,
    resolve_search_tool_instances_with_options, versionless_paper_id,
};
