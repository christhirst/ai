pub mod agents;
pub mod config;
pub mod db;
pub mod grpc;
pub mod prompt;
pub mod prompt_typed;
pub mod vault;

pub use agents::{
    AgentError, AgentRole, AgentRunOptions, AgentRunOutcome, AutonomousGoalConfig,
    AutonomousGoalReport, AutonomousProgressEvent, AutonomousResearchEngine, ExhaustedModelTracker,
    FactCheckOutcome, FactCheckerAgent, ManagerAgent, ManagerConfig, ManagerRunResult,
    McpSelection, McpToolDef, McpToolError, ResolvedMcpTool, ResolvedMcpTools, RoleExecutionRecord,
    RoleExecutor, RoleRegistry, RoleSpec, RoleTaskRequest, SearchToolsSelection,
    TableExtractorAgent, TopicProfile, TopicUpdateConfig, TopicUpdateEntryReport,
    TopicUpdateReport, VerifyEntriesConfig, VerifyEntriesReport,
    build_autonomous_role_registry, build_mcp_tool_instructions, resolve_mcp_tools,
    resolve_topic_profile_from_inputs,
};
pub use config::{
    AppConfig, DatabaseConfig, ExecutionVariant, GrpcConfig, McpConfig, McpServerConfig,
    McpTransport, ModelProvider, PromptConfig, PromptTypedConfig,
};
pub use db::{AppDb, LocalDb};
pub use grpc::{
    AgentGrpcClient, PopulateTableRequest, PopulateTableResponse, TablePopulatorService,
    TablePopulatorServiceImpl, TablePopulatorServiceServer, connect_client, start_grpc_server,
};
pub use prompt_typed::{GdpRecord, Homecides};
use rig::providers::gemini;

/// Creates a Gemini client configured with the given API key.
pub fn create_gemini_client(api_key: &str) -> Result<gemini::Client, Box<dyn std::error::Error>> {
    agents::runtime::build_gemini_client(api_key).map_err(Into::into)
}
