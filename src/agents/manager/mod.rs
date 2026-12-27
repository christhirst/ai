pub mod ledger_tools;
pub mod orchestrator;
pub mod roles;
pub mod skill_tools;
pub mod spawn_tool;

pub use ledger_tools::{
    QueryResearchLedgerArgs, QueryResearchLedgerOutput, QueryResearchLedgerTool, RecordDeadEndArgs,
    RecordDeadEndOutput, RecordDeadEndTool,
};
pub use orchestrator::{FreshEyesReviewReport, ManagerAgent, ManagerConfig, ManagerRunResult};
pub use roles::{AgentRole, RoleRegistry, RoleSpec};
pub use skill_tools::{
    ListSkillsArgs, ListSkillsOutput, ListSkillsTool, ReadSkillArgs, ReadSkillOutput,
    ReadSkillTool, SkillSummary,
};
pub use spawn_tool::{
    DEFAULT_MAX_SPAWN_OUTPUT_BYTES, ListRolesArgs, ListRolesOutput, ListRolesTool, LlmRoleExecutor,
    ManagerToolError, OrchestrationPhase, ReadSpawnOutputArgs, ReadSpawnOutputResult,
    ReadSpawnOutputTool, RoleExecutionOutput, RoleExecutionRecord, RoleExecutor, RoleSummary,
    RoleTaskRequest, SpawnCoordinator, SpawnParallelArgs, SpawnParallelOutput, SpawnRoleAgentTool,
    SpawnRoleAgentsParallelTool, SpawnRoleToolOutput, compact_head_tail_utf8,
};
