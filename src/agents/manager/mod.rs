pub mod orchestrator;
pub mod roles;
pub mod spawn_tool;

pub use orchestrator::{ManagerAgent, ManagerConfig, ManagerRunResult};
pub use roles::{AgentRole, RoleRegistry, RoleSpec};
pub use spawn_tool::{
    ListRolesArgs, ListRolesOutput, ListRolesTool, LlmRoleExecutor, ManagerToolError,
    RoleExecutionOutput, RoleExecutionRecord, RoleExecutor, RoleSummary, RoleTaskRequest,
    SpawnCoordinator, SpawnParallelArgs, SpawnParallelOutput, SpawnRoleAgentTool,
    SpawnRoleAgentsParallelTool,
};
