use crate::agents::error::AgentError;
use crate::agents::manager::roles::{RoleRegistry, RoleSpec};
use crate::agents::runtime::{AgentRunOptions, execute_agent_prompt_with_fallbacks};
use crate::agents::tools::{ResolvedMcpTools, SearchToolsSelection, build_mcp_tool_instructions};
use crate::config::AppConfig;
use rig::tool::{PortableTool, ToolErrorKind, ToolExecutionError};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinSet;

/// Request payload for spawning a specialized role agent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoleTaskRequest {
    pub role: String,
    pub task: String,
    #[serde(default)]
    pub context: Option<String>,
    #[serde(default)]
    pub model_override: Option<String>,
    #[serde(default)]
    pub provider_override: Option<String>,
}

/// Output produced by executing a single specialized role agent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoleExecutionOutput {
    pub output: String,
    pub model_used: String,
    pub provider: String,
    pub duration_ms: u64,
}

/// Recorded execution result for a spawned role agent invocation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoleExecutionRecord {
    pub spawn_id: usize,
    pub role: String,
    pub task: String,
    pub output: String,
    pub model_used: String,
    pub provider: String,
    pub duration_ms: u64,
    pub success: bool,
    #[serde(default)]
    pub error: Option<String>,
}

/// Strategy trait for executing a specialized role task (real LLM runtime or test mock).
#[async_trait::async_trait]
pub trait RoleExecutor: Send + Sync {
    async fn execute_role(
        &self,
        spec: &RoleSpec,
        request: &RoleTaskRequest,
        base_options: &AgentRunOptions,
    ) -> Result<RoleExecutionOutput, AgentError>;
}

/// Default [`RoleExecutor`] backed by [`execute_agent_prompt_with_fallbacks`].
///
/// Spawned role agents share the parent's [`crate::agents::ExhaustedModelTracker`] and never
/// receive manager `spawn_*` tools, preventing recursive sub-agent spawning.
#[derive(Debug, Clone)]
pub struct LlmRoleExecutor {
    config: Arc<AppConfig>,
}

impl LlmRoleExecutor {
    /// Creates a new [`LlmRoleExecutor`] backed by `config`.
    pub fn new(config: Arc<AppConfig>) -> Self {
        Self { config }
    }

    fn build_role_options(
        &self,
        spec: &RoleSpec,
        request: &RoleTaskRequest,
        base_options: &AgentRunOptions,
    ) -> AgentRunOptions {
        let req_provider = non_empty_trimmed(request.provider_override.as_deref());
        let spec_provider = non_empty_trimmed(spec.provider.as_deref());
        let base_provider = non_empty_trimmed(base_options.provider.as_deref());

        let effective_provider = req_provider
            .clone()
            .or_else(|| spec_provider.clone())
            .or_else(|| base_provider.clone());

        let default_base_provider = base_provider
            .as_deref()
            .map(str::to_ascii_lowercase)
            .unwrap_or_else(|| self.config.provider.to_string());
        let provider_changed = effective_provider
            .as_deref()
            .is_some_and(|p| !p.eq_ignore_ascii_case(&default_base_provider));

        let req_model = non_empty_trimmed(request.model_override.as_deref());
        let spec_model = non_empty_trimmed(spec.model.as_deref());
        let effective_model = req_model.or(spec_model).or_else(|| {
            if provider_changed {
                None
            } else {
                non_empty_trimmed(base_options.model.as_deref())
            }
        });

        let search_tools = if spec.allow_search_tools {
            base_options.search_tools.clone()
        } else {
            SearchToolsSelection::default()
        };

        let mcp_tools = if spec.allow_mcp_tools {
            base_options.mcp_tools.clone()
        } else {
            ResolvedMcpTools::empty()
        };

        let enable_grounding = if spec.allow_mcp_tools && !spec.enable_grounding {
            false
        } else {
            spec.enable_grounding || base_options.enable_grounding
        };

        AgentRunOptions {
            provider: effective_provider,
            model: effective_model,
            temperature: spec.temperature.or(base_options.temperature),
            preamble: None,
            enable_grounding,
            thinking_level: non_empty_trimmed(spec.thinking_level.as_deref())
                .or_else(|| non_empty_trimmed(base_options.thinking_level.as_deref())),
            base_url: non_empty_trimmed(base_options.base_url.as_deref()),
            attachments: base_options.attachments.clone(),
            search_tools,
            mcp_tools,
            fallback_models: base_options.fallback_models.clone(),
            exhausted_models: base_options.exhausted_models.clone(),
            max_turns: spec.max_turns.or(base_options.max_turns),
        }
    }
}

#[async_trait::async_trait]
impl RoleExecutor for LlmRoleExecutor {
    async fn execute_role(
        &self,
        spec: &RoleSpec,
        request: &RoleTaskRequest,
        base_options: &AgentRunOptions,
    ) -> Result<RoleExecutionOutput, AgentError> {
        let role_options = self.build_role_options(spec, request, base_options);
        let prompt = format_role_task_prompt(request);
        let preamble = if role_options.mcp_tools.has_any() {
            format!(
                "{}{}",
                spec.system_preamble,
                build_mcp_tool_instructions(&role_options.mcp_tools, None)
            )
        } else {
            spec.system_preamble.clone()
        };

        let outcome =
            execute_agent_prompt_with_fallbacks(&self.config, &preamble, &prompt, &role_options)
                .await?;

        Ok(RoleExecutionOutput {
            output: outcome.raw_response,
            model_used: outcome.model_used,
            provider: outcome.provider.to_string(),
            duration_ms: outcome.duration_ms,
        })
    }
}

fn non_empty_trimmed(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn format_role_task_prompt(request: &RoleTaskRequest) -> String {
    let task = request.task.trim();
    match non_empty_trimmed(request.context.as_deref()) {
        Some(ctx) => format!("CONTEXT:\n{ctx}\n\nTASK:\n{task}"),
        None => task.to_string(),
    }
}

/// Coordinates bounded, budget-enforced, concurrent spawning of specialized role agents.
pub struct SpawnCoordinator {
    registry: RoleRegistry,
    executor: Arc<dyn RoleExecutor>,
    base_options: AgentRunOptions,
    max_spawns: usize,
    spawned_count: AtomicUsize,
    semaphore: Arc<Semaphore>,
    history: Mutex<Vec<RoleExecutionRecord>>,
}

impl SpawnCoordinator {
    /// Creates a new [`SpawnCoordinator`] enforcing `max_spawns` total spawns and `max_parallel` concurrent executions.
    pub fn new(
        registry: RoleRegistry,
        executor: Arc<dyn RoleExecutor>,
        base_options: AgentRunOptions,
        max_spawns: usize,
        max_parallel: usize,
    ) -> Self {
        Self {
            registry,
            executor,
            base_options,
            max_spawns,
            spawned_count: AtomicUsize::new(0),
            semaphore: Arc::new(Semaphore::new(max_parallel.max(1))),
            history: Mutex::new(Vec::new()),
        }
    }

    /// Returns a reference to the role registry used by this coordinator.
    pub fn registry(&self) -> &RoleRegistry {
        &self.registry
    }

    /// Returns the total spawn budget configured for this run.
    pub fn max_spawns(&self) -> usize {
        self.max_spawns
    }

    /// Returns the number of spawn budget slots still available.
    pub fn remaining_spawns(&self) -> usize {
        self.max_spawns
            .saturating_sub(self.spawned_count.load(Ordering::SeqCst))
    }

    /// Returns a cloned snapshot of all recorded role executions so far.
    pub async fn history_snapshot(&self) -> Vec<RoleExecutionRecord> {
        self.history.lock().await.clone()
    }

    /// Drains and returns all recorded role executions accumulated by this coordinator.
    pub async fn take_history(&self) -> Vec<RoleExecutionRecord> {
        let mut guard = self.history.lock().await;
        std::mem::take(&mut *guard)
    }

    fn validate_request(
        &self,
        mut req: RoleTaskRequest,
    ) -> Result<(RoleSpec, RoleTaskRequest), AgentError> {
        req.role = req.role.trim().to_string();
        req.task = req.task.trim().to_string();
        if req.task.is_empty() {
            return Err(AgentError::Tool(
                "Spawn role request task must not be empty".to_string(),
            ));
        }

        let spec = self
            .registry
            .get_by_name(&req.role)
            .cloned()
            .ok_or_else(|| AgentError::RoleNotFound(req.role.clone()))?;

        Ok((spec, req))
    }

    /// Atomically reserves `count` spawn slots before running any role tasks so concurrent calls
    /// cannot exceed `max_spawns`. Returns the 1-based starting `spawn_id`.
    fn reserve_slots(&self, count: usize) -> Result<usize, AgentError> {
        if count == 0 {
            return Ok(self.spawned_count.load(Ordering::SeqCst));
        }

        let prev = self
            .spawned_count
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                let next = current.checked_add(count)?;
                if next <= self.max_spawns {
                    Some(next)
                } else {
                    None
                }
            })
            .map_err(|current| AgentError::BudgetExceeded {
                requested: count,
                remaining: self.max_spawns.saturating_sub(current),
            })?;

        Ok(prev + 1)
    }

    /// Validates, reserves one budget slot, executes a single specialized role agent, and records the result.
    pub async fn spawn_one(&self, req: RoleTaskRequest) -> Result<RoleExecutionRecord, AgentError> {
        let (spec, validated_req) = self.validate_request(req)?;
        let spawn_id = self.reserve_slots(1)?;

        let (record, maybe_err) = execute_with_permit(
            &self.semaphore,
            &self.executor,
            &spec,
            validated_req,
            &self.base_options,
            spawn_id,
        )
        .await?;

        self.history.lock().await.push(record.clone());

        match maybe_err {
            Some(err) => Err(err),
            None => Ok(record),
        }
    }

    /// Validates all requests, atomically reserves `reqs.len()` budget slots upfront, runs tasks
    /// concurrently via `JoinSet` bounded by `semaphore`, preserves input order, and records all outcomes.
    pub async fn spawn_many_parallel(
        &self,
        reqs: Vec<RoleTaskRequest>,
    ) -> Result<Vec<RoleExecutionRecord>, AgentError> {
        if reqs.is_empty() {
            return Ok(Vec::new());
        }

        let mut validated = Vec::with_capacity(reqs.len());
        for req in reqs {
            validated.push(self.validate_request(req)?);
        }

        let total = validated.len();
        let first_spawn_id = self.reserve_slots(total)?;

        let mut join_set = JoinSet::new();
        for (idx, (spec, req)) in validated.into_iter().enumerate() {
            let spawn_id = first_spawn_id + idx;
            let semaphore = Arc::clone(&self.semaphore);
            let executor = Arc::clone(&self.executor);
            let base_options = self.base_options.clone();

            join_set.spawn(async move {
                let (record, _err) =
                    execute_with_permit(&semaphore, &executor, &spec, req, &base_options, spawn_id)
                        .await?;
                Ok::<(usize, RoleExecutionRecord), AgentError>((idx, record))
            });
        }

        let mut ordered_slots: Vec<Option<RoleExecutionRecord>> = vec![None; total];
        while let Some(joined) = join_set.join_next().await {
            let (idx, record) = joined.map_err(|err| {
                AgentError::Execution(format!(
                    "Spawned role task panicked or was cancelled: {err}"
                ))
            })??;
            ordered_slots[idx] = Some(record);
        }

        let records: Vec<RoleExecutionRecord> = ordered_slots
            .into_iter()
            .map(|slot| slot.expect("all JoinSet slots populated"))
            .collect();

        self.history.lock().await.extend(records.clone());
        Ok(records)
    }
}

async fn execute_with_permit(
    semaphore: &Arc<Semaphore>,
    executor: &Arc<dyn RoleExecutor>,
    spec: &RoleSpec,
    req: RoleTaskRequest,
    base_options: &AgentRunOptions,
    spawn_id: usize,
) -> Result<(RoleExecutionRecord, Option<AgentError>), AgentError> {
    let _permit = Arc::clone(semaphore)
        .acquire_owned()
        .await
        .map_err(|err| AgentError::Execution(format!("Spawn semaphore closed: {err}")))?;

    let started_at = std::time::Instant::now();
    let res = executor.execute_role(spec, &req, base_options).await;
    let role_name = spec.role.as_str().to_string();

    match res {
        Ok(out) => Ok((
            RoleExecutionRecord {
                spawn_id,
                role: role_name,
                task: req.task,
                output: out.output,
                model_used: out.model_used,
                provider: out.provider,
                duration_ms: out.duration_ms,
                success: true,
                error: None,
            },
            None,
        )),
        Err(err) => {
            let model_used = non_empty_trimmed(req.model_override.as_deref())
                .or_else(|| non_empty_trimmed(spec.model.as_deref()))
                .or_else(|| non_empty_trimmed(base_options.model.as_deref()))
                .unwrap_or_default();
            let provider = non_empty_trimmed(req.provider_override.as_deref())
                .or_else(|| non_empty_trimmed(spec.provider.as_deref()))
                .or_else(|| non_empty_trimmed(base_options.provider.as_deref()))
                .unwrap_or_default();
            let record = RoleExecutionRecord {
                spawn_id,
                role: role_name,
                task: req.task,
                output: String::new(),
                model_used,
                provider,
                duration_ms: started_at.elapsed().as_millis() as u64,
                success: false,
                error: Some(err.to_string()),
            };
            Ok((record, Some(err)))
        }
    }
}

/// Error type returned by manager Rig [`PortableTool`] implementations.
#[derive(Debug, thiserror::Error)]
pub enum ManagerToolError {
    #[error("Invalid tool arguments: {0}")]
    InvalidArgs(String),

    #[error("Agent role '{0}' not found")]
    RoleNotFound(String),

    #[error("Agent spawn budget exceeded: requested {requested}, remaining {remaining}")]
    BudgetExceeded { requested: usize, remaining: usize },

    #[error("Role rate limit or quota error: {0}")]
    RateLimited(String),

    #[error("Role execution error: {0}")]
    Execution(String),
}

impl From<AgentError> for ManagerToolError {
    fn from(err: AgentError) -> Self {
        match err {
            AgentError::RoleNotFound(role) => Self::RoleNotFound(role),
            AgentError::BudgetExceeded {
                requested,
                remaining,
            } => Self::BudgetExceeded {
                requested,
                remaining,
            },
            AgentError::Config(msg) | AgentError::InvalidThinkingLevel(msg) => {
                Self::InvalidArgs(msg)
            }
            AgentError::Tool(msg) => {
                if msg.to_ascii_lowercase().contains("empty") {
                    Self::InvalidArgs(msg)
                } else {
                    Self::Execution(msg)
                }
            }
            AgentError::QuotaOrRateLimit { message, .. } => Self::RateLimited(message),
            other => Self::Execution(other.to_string()),
        }
    }
}

fn map_manager_tool_error(error: ManagerToolError) -> ToolExecutionError {
    // Construct explicit ToolExecutionError::new so Rig does not redact model feedback to "the tool failed".
    let msg = error.to_string();
    let kind = match error {
        ManagerToolError::InvalidArgs(_) => ToolErrorKind::InvalidArgs,
        ManagerToolError::RoleNotFound(_) => ToolErrorKind::NotFound,
        ManagerToolError::BudgetExceeded { .. } => ToolErrorKind::PermissionDenied,
        ManagerToolError::RateLimited(_) => ToolErrorKind::RateLimited,
        ManagerToolError::Execution(_) => ToolErrorKind::Other,
    };
    ToolExecutionError::new(kind, msg)
}

/// Arguments for [`ListRolesTool`] (no inputs required).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListRolesArgs {}

/// Summary of an available role returned by [`ListRolesTool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoleSummary {
    pub role: String,
    pub description: String,
    pub allow_search_tools: bool,
    pub allow_mcp_tools: bool,
    pub enable_grounding: bool,
    pub provider: Option<String>,
    pub model: Option<String>,
}

/// Output returned by [`ListRolesTool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListRolesOutput {
    pub remaining_spawns: usize,
    pub max_spawns: usize,
    pub roles: Vec<RoleSummary>,
    pub summary: String,
}

/// Rig tool allowing the manager agent to inspect registered specialized roles and remaining budget.
#[derive(Clone)]
pub struct ListRolesTool {
    coordinator: Arc<SpawnCoordinator>,
}

impl ListRolesTool {
    /// Creates a new [`ListRolesTool`] backed by `coordinator`.
    pub fn new(coordinator: Arc<SpawnCoordinator>) -> Self {
        Self { coordinator }
    }
}

impl PortableTool for ListRolesTool {
    const NAME: &'static str = "list_available_roles";
    type Args = ListRolesArgs;
    type Output = ListRolesOutput;
    type Error = ManagerToolError;

    fn description(&self) -> String {
        "List all available specialized sub-agent roles, their capabilities, and the remaining spawn budget."
            .to_string()
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {}
        })
    }

    fn map_error(&self, error: Self::Error) -> ToolExecutionError {
        map_manager_tool_error(error)
    }

    async fn call(&self, _args: Self::Args) -> Result<Self::Output, Self::Error> {
        let roles = self
            .coordinator
            .registry()
            .list()
            .into_iter()
            .map(|spec| RoleSummary {
                role: spec.role.as_str().to_string(),
                description: spec.description.clone(),
                allow_search_tools: spec.allow_search_tools,
                allow_mcp_tools: spec.allow_mcp_tools,
                enable_grounding: spec.enable_grounding,
                provider: spec.provider.clone(),
                model: spec.model.clone(),
            })
            .collect();

        Ok(ListRolesOutput {
            remaining_spawns: self.coordinator.remaining_spawns(),
            max_spawns: self.coordinator.max_spawns(),
            roles,
            summary: self.coordinator.registry().describe_for_manager(),
        })
    }
}

/// Rig tool allowing the manager agent to spawn one specialized role agent and await its output.
#[derive(Clone)]
pub struct SpawnRoleAgentTool {
    coordinator: Arc<SpawnCoordinator>,
}

impl SpawnRoleAgentTool {
    /// Creates a new [`SpawnRoleAgentTool`] backed by `coordinator`.
    pub fn new(coordinator: Arc<SpawnCoordinator>) -> Self {
        Self { coordinator }
    }
}

impl PortableTool for SpawnRoleAgentTool {
    const NAME: &'static str = "spawn_role_agent";
    type Args = RoleTaskRequest;
    type Output = RoleExecutionRecord;
    type Error = ManagerToolError;

    fn description(&self) -> String {
        "Spawn a single specialized sub-agent for a specific role and self-contained task, optionally passing prior context or model/provider overrides."
            .to_string()
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {
                "role": {
                    "type": "string",
                    "description": "Specialized role name to spawn (e.g. 'researcher', 'fact_checker', 'extractor', 'analyst', 'reviewer', 'summarizer')."
                },
                "task": {
                    "type": "string",
                    "description": "Self-contained task instruction for the spawned agent."
                },
                "context": {
                    "type": "string",
                    "description": "Optional context, prior findings, or data to pass to the spawned agent."
                },
                "model_override": {
                    "type": "string",
                    "description": "Optional model name override for this role execution."
                },
                "provider_override": {
                    "type": "string",
                    "description": "Optional provider override ('gemini', 'qwen', 'local1', 'local2') for this role execution."
                }
            },
            "required": ["role", "task"]
        })
    }

    fn map_error(&self, error: Self::Error) -> ToolExecutionError {
        map_manager_tool_error(error)
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        if args.task.trim().is_empty() {
            return Err(ManagerToolError::InvalidArgs(
                "task must not be empty".to_string(),
            ));
        }
        self.coordinator.spawn_one(args).await.map_err(Into::into)
    }
}

/// Arguments for [`SpawnRoleAgentsParallelTool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnParallelArgs {
    pub requests: Vec<RoleTaskRequest>,
}

/// Output returned by [`SpawnRoleAgentsParallelTool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnParallelOutput {
    pub results: Vec<RoleExecutionRecord>,
    pub remaining_spawns: usize,
}

/// Rig tool allowing the manager agent to spawn multiple independent role agents concurrently.
#[derive(Clone)]
pub struct SpawnRoleAgentsParallelTool {
    coordinator: Arc<SpawnCoordinator>,
}

impl SpawnRoleAgentsParallelTool {
    /// Creates a new [`SpawnRoleAgentsParallelTool`] backed by `coordinator`.
    pub fn new(coordinator: Arc<SpawnCoordinator>) -> Self {
        Self { coordinator }
    }
}

impl PortableTool for SpawnRoleAgentsParallelTool {
    const NAME: &'static str = "spawn_role_agents_parallel";
    type Args = SpawnParallelArgs;
    type Output = SpawnParallelOutput;
    type Error = ManagerToolError;

    fn description(&self) -> String {
        "Spawn multiple independent specialized sub-agents concurrently in parallel and collect all their outputs in input order."
            .to_string()
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {
                "requests": {
                    "type": "array",
                    "description": "Ordered list of independent role task requests to run concurrently.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "role": {
                                "type": "string",
                                "description": "Specialized role name to spawn."
                            },
                            "task": {
                                "type": "string",
                                "description": "Self-contained task instruction for this role."
                            },
                            "context": {
                                "type": "string",
                                "description": "Optional context or prior findings for this role."
                            },
                            "model_override": {
                                "type": "string",
                                "description": "Optional model override for this task."
                            },
                            "provider_override": {
                                "type": "string",
                                "description": "Optional provider override for this task."
                            }
                        },
                        "required": ["role", "task"]
                    }
                }
            },
            "required": ["requests"]
        })
    }

    fn map_error(&self, error: Self::Error) -> ToolExecutionError {
        map_manager_tool_error(error)
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        if args.requests.is_empty() {
            return Err(ManagerToolError::InvalidArgs(
                "requests must contain at least one role task".to_string(),
            ));
        }

        for (idx, req) in args.requests.iter().enumerate() {
            if req.task.trim().is_empty() {
                return Err(ManagerToolError::InvalidArgs(format!(
                    "requests[{idx}].task must not be empty"
                )));
            }
        }

        let results = self
            .coordinator
            .spawn_many_parallel(args.requests)
            .await
            .map_err(ManagerToolError::from)?;

        Ok(SpawnParallelOutput {
            results,
            remaining_spawns: self.coordinator.remaining_spawns(),
        })
    }
}
