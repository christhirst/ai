use crate::agents::error::AgentError;
use crate::agents::manager::roles::{RoleRegistry, RoleSpec};
use crate::agents::manager::spawn_tool::{
    ListRolesTool, LlmRoleExecutor, RoleExecutionRecord, RoleExecutor, RoleTaskRequest,
    SpawnCoordinator, SpawnRoleAgentTool, SpawnRoleAgentsParallelTool,
};
use crate::agents::runtime::{
    AgentRunOptions, ExhaustedModelTracker, build_effective_prompt_with_text_attachments,
    build_gemini_additional_params, build_gemini_client, build_local_client,
    build_qwen_additional_params, build_qwen_client, dispatch_agent_prompt,
    is_quota_or_rate_limit_error, normalize_thinking_level, parse_json_response,
    resolve_provider_and_model,
};
use crate::agents::schema::build_schema_prompt_section;
use crate::config::{AppConfig, ModelProvider};
use rig::prelude::*;
use rig::providers::{gemini, openai};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Configuration governing [`ManagerAgent`] orchestration limits and available role specs.
#[derive(Debug, Clone)]
pub struct ManagerConfig {
    pub max_spawns: usize,
    pub max_parallel: usize,
    pub max_manager_turns: usize,
    pub roles: RoleRegistry,
    pub manager_preamble: Option<String>,
}

impl Default for ManagerConfig {
    fn default() -> Self {
        Self {
            max_spawns: 8,
            max_parallel: 4,
            max_manager_turns: 12,
            roles: RoleRegistry::with_defaults(),
            manager_preamble: None,
        }
    }
}

impl ManagerConfig {
    /// Creates a [`ManagerConfig`] with default orchestration settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the maximum total number of spawned sub-agent invocations per manager run.
    pub fn with_max_spawns(mut self, max_spawns: usize) -> Self {
        self.max_spawns = max_spawns;
        self
    }

    /// Sets the maximum number of sub-agents executed concurrently in parallel.
    pub fn with_max_parallel(mut self, max_parallel: usize) -> Self {
        self.max_parallel = max_parallel;
        self
    }

    /// Sets the maximum tool-calling turns allowed for the manager LLM loop (clamped to `>= 2`).
    pub fn with_max_manager_turns(mut self, max_manager_turns: usize) -> Self {
        self.max_manager_turns = max_manager_turns;
        self
    }

    /// Replaces the [`RoleRegistry`] used by the manager.
    pub fn with_roles(mut self, roles: RoleRegistry) -> Self {
        self.roles = roles;
        self
    }

    /// Registers or replaces a single [`RoleSpec`] in this config's role registry.
    pub fn with_role(mut self, spec: RoleSpec) -> Self {
        self.roles.register(spec);
        self
    }

    /// Sets a custom preamble for the manager LLM.
    pub fn with_manager_preamble(mut self, preamble: impl Into<String>) -> Self {
        self.manager_preamble = Some(preamble.into());
        self
    }
}

/// Complete output and spawn trace returned by [`ManagerAgent::run`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManagerRunResult {
    pub final_response: String,
    pub manager_model: String,
    pub spawned_runs: Vec<RoleExecutionRecord>,
    pub total_duration_ms: u64,
}

enum BuiltManagerAgent {
    Gemini(rig::agent::Agent<gemini::completion::CompletionModel>),
    OpenAi(rig::agent::Agent<openai::completion::CompletionModel>),
}

/// Orchestrator agent that delegates subtasks to role-specialized sub-agents via Rig tools.
#[derive(Clone)]
pub struct ManagerAgent {
    config: Arc<AppConfig>,
    manager_config: ManagerConfig,
    executor: Arc<dyn RoleExecutor>,
}

impl ManagerAgent {
    /// Creates a [`ManagerAgent`] with default [`ManagerConfig`] and [`LlmRoleExecutor`].
    pub fn new(config: Arc<AppConfig>) -> Self {
        Self::with_config(config, ManagerConfig::default())
    }

    /// Creates a [`ManagerAgent`] with an explicit [`ManagerConfig`] and [`LlmRoleExecutor`].
    pub fn with_config(config: Arc<AppConfig>, manager_config: ManagerConfig) -> Self {
        let executor = Arc::new(LlmRoleExecutor::new(Arc::clone(&config)));
        Self {
            config,
            manager_config,
            executor,
        }
    }

    /// Replaces the [`RoleExecutor`] strategy (useful for unit tests or custom routing).
    pub fn with_executor(mut self, executor: Arc<dyn RoleExecutor>) -> Self {
        self.executor = executor;
        self
    }

    /// Returns the shared application configuration.
    pub fn config(&self) -> &Arc<AppConfig> {
        &self.config
    }

    /// Returns the manager orchestration configuration.
    pub fn manager_config(&self) -> &ManagerConfig {
        &self.manager_config
    }

    /// Directly spawns one specialized role agent without invoking the manager LLM loop.
    pub async fn spawn_role(
        &self,
        role: &str,
        task: &str,
        context: Option<String>,
        options: &AgentRunOptions,
    ) -> Result<RoleExecutionRecord, AgentError> {
        let coordinator = self.build_coordinator(options.clone());
        coordinator
            .spawn_one(RoleTaskRequest {
                role: role.to_string(),
                task: task.to_string(),
                context,
                model_override: None,
                provider_override: None,
            })
            .await
    }

    /// Directly spawns multiple specialized role agents in parallel without invoking the manager LLM loop.
    pub async fn spawn_roles_parallel(
        &self,
        requests: Vec<RoleTaskRequest>,
        options: &AgentRunOptions,
    ) -> Result<Vec<RoleExecutionRecord>, AgentError> {
        let coordinator = self.build_coordinator(options.clone());
        coordinator.spawn_many_parallel(requests).await
    }

    /// Runs the multi-turn manager LLM loop for `objective`, automatically spawning role agents
    /// and sharing one [`ExhaustedModelTracker`] across manager and spawned sub-agents.
    pub async fn run(
        &self,
        objective: &str,
        options: &AgentRunOptions,
    ) -> Result<ManagerRunResult, AgentError> {
        if objective.trim().is_empty() && options.attachments.is_empty() {
            return Err(AgentError::Config(
                "Manager objective must not be empty".to_string(),
            ));
        }

        let started_at = std::time::Instant::now();
        let (provider, primary_model) = resolve_provider_and_model(
            &self.config,
            options.provider.as_deref(),
            options.model.as_deref(),
        )?;
        let candidate_models =
            self.config
                .resolve_model_chain(provider, &primary_model, &options.fallback_models);

        let shared_tracker = options.exhausted_models.clone().unwrap_or_default();
        let mut shared_options = options.clone();
        shared_options.exhausted_models = Some(shared_tracker.clone());

        let ordered_candidates = order_candidates_with_tracker(candidate_models, &shared_tracker);
        if ordered_candidates.is_empty() {
            return Err(AgentError::Config(
                "No candidate LLM models configured for manager agent".to_string(),
            ));
        }

        let coordinator = Arc::new(self.build_coordinator(shared_options));
        let manager_preamble = self.build_manager_preamble(options);
        let effective_prompt =
            build_effective_prompt_with_text_attachments(objective, &options.attachments);

        for (idx, candidate_model) in ordered_candidates.iter().enumerate() {
            let built = self.build_manager_provider_agent(
                provider,
                candidate_model,
                &manager_preamble,
                options,
                &coordinator,
            )?;

            let attempt_res = match built {
                BuiltManagerAgent::Gemini(agent) => {
                    dispatch_agent_prompt(&agent, &effective_prompt, &options.attachments).await
                }
                BuiltManagerAgent::OpenAi(agent) => {
                    dispatch_agent_prompt(&agent, &effective_prompt, &options.attachments).await
                }
            };

            match attempt_res {
                Ok(final_response) => {
                    if idx > 0 {
                        tracing::info!(
                            provider = %provider,
                            model = %candidate_model,
                            attempt = idx + 1,
                            total_models = ordered_candidates.len(),
                            "ManagerAgent: fallback model succeeded"
                        );
                    }
                    let spawned_runs = coordinator.take_history().await;
                    return Ok(ManagerRunResult {
                        final_response,
                        manager_model: candidate_model.clone(),
                        spawned_runs,
                        total_duration_ms: started_at.elapsed().as_millis() as u64,
                    });
                }
                Err(err) => {
                    let normalized_err = normalize_manager_provider_error(candidate_model, err);
                    if normalized_err.is_quota_or_rate_limit() {
                        shared_tracker.mark_exhausted(candidate_model.clone());
                        if idx + 1 < ordered_candidates.len() {
                            let next_model = &ordered_candidates[idx + 1];
                            tracing::warn!(
                                provider = %provider,
                                exhausted_model = %candidate_model,
                                next_model = %next_model,
                                attempt = idx + 1,
                                total_models = ordered_candidates.len(),
                                error = %normalized_err,
                                "ManagerAgent: model reached quota or rate limit; trying fallback model"
                            );
                            continue;
                        }
                    }

                    return Err(normalized_err.with_tried_models(&ordered_candidates[..=idx]));
                }
            }
        }

        unreachable!("ordered_candidates is guaranteed non-empty")
    }

    /// Runs [`Self::run`] with schema guidance for `table_name` and `fields`, returning
    /// both the parsed JSON records and the underlying [`ManagerRunResult`].
    pub async fn run_for_table_extraction(
        &self,
        table_name: &str,
        prompt: &str,
        fields: &[String],
        options: &AgentRunOptions,
    ) -> Result<(Vec<serde_json::Value>, ManagerRunResult), AgentError> {
        let field_spec = build_schema_prompt_section(table_name, fields);
        let extraction_objective = format!(
            "TABLE EXTRACTION OBJECTIVE FOR TABLE '{table_name}':\n\
            {prompt}\n\n\
            COORDINATION GUIDANCE:\n\
            1. Coordinate specialized roles as needed (e.g. `researcher` to gather evidence, `extractor` to map structured data, `fact_checker` to verify claims/URLs/dates, and `reviewer` to check schema compliance).\n\
            2. Ensure every extracted record strictly conforms to the schema below.\n\n\
            {field_spec}\n\n\
            FINAL OUTPUT FORMAT REQUIREMENTS:\n\
            1. Return ONLY a valid JSON array of objects `[ {{ ... }}, {{ ... }} ]`.\n\
            2. Do NOT wrap output in markdown code blocks like ```json ... ``` or write any conversational text before or after.\n\
            3. Strictly conform to the schema fields above. Do NOT invent new fields or properties.\n\
            4. Ensure all dates follow 'YYYY-MM-DD' formatting and numbers follow numeric types.\n\
            5. If no records or incidents match the criteria, return an empty JSON array: `[]`."
        );

        let run_result = self.run(&extraction_objective, options).await?;
        let records = parse_json_response(&run_result.final_response)?;

        tracing::info!(
            manager_model = %run_result.manager_model,
            spawned_count = run_result.spawned_runs.len(),
            extracted_count = records.len(),
            table = %table_name,
            duration_ms = run_result.total_duration_ms,
            "ManagerAgent: completed table extraction"
        );

        Ok((records, run_result))
    }

    fn build_coordinator(&self, base_options: AgentRunOptions) -> SpawnCoordinator {
        SpawnCoordinator::new(
            self.manager_config.roles.clone(),
            Arc::clone(&self.executor),
            base_options,
            self.manager_config.max_spawns,
            self.manager_config.max_parallel,
        )
    }

    fn build_manager_preamble(&self, options: &AgentRunOptions) -> String {
        let base_preamble = self
            .manager_config
            .manager_preamble
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                options
                    .preamble
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .or_else(|| {
                self.config
                    .preamble
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or("You are an orchestration manager coordinating specialized AI sub-agents.");

        let roles_desc = self.manager_config.roles.describe_for_manager();
        let mcp_guidance = if options.mcp_tools.has_any() {
            let tool_list = options.mcp_tools.tool_names().join(", ");
            format!(
                "\n\nMCP RESEARCH-TO-DATABASE WORKFLOW:\n\
                Connected MCP tools ({tool_list}) are available to roles with `[mcp_tools]` (such as `data_architect`).\n\
                When the objective asks to research data and persist it in SurrealDB:\n\
                1. First spawn `researcher` (and `fact_checker` if verification is helpful) to gather factual, cited data from the web.\n\
                2. Then spawn `data_architect` with the verified research findings in `context` (and any requested target database name) so it can create a dedicated SurrealDB database (NEVER 'main'), define `SCHEMAFULL` tables with typed fields and unique indexes, verify schemas via `describe_table`, upsert the researched records, and confirm row counts with `query_records`.\n\
                3. Summarize the final research findings along with the exact database name, tables, schemas, and inserted row counts returned by `data_architect`."
            )
        } else {
            String::new()
        };

        format!(
            "{base_preamble}\n\n\
            ORCHESTRATION TOOLS & WORKFLOW:\n\
            You coordinate specialized role agents using your tools:\n\
            - `list_available_roles`: Inspect registered roles, capabilities, and remaining spawn budget.\n\
            - `spawn_role_agent`: Spawn a single specialized role agent for a targeted task, optionally passing prior findings via `context`.\n\
            - `spawn_role_agents_parallel`: Spawn multiple independent role agents concurrently (up to {max_parallel} in parallel).\n\
            \n\
            CONSTRAINTS:\n\
            - Total spawn budget for this run: {max_spawns} spawned role agents.\n\
            - Use `spawn_role_agents_parallel` when subtasks are independent, and `spawn_role_agent` for sequential follow-up steps (such as fact-checking, review, database creation/persistence, or synthesis).\n\
            - Give each spawned agent a clear, self-contained task and pass relevant prior outputs via `context`.\n\
            - After delegating and verifying results, return a clear, accurate final response.\n\
            \n\
            AVAILABLE SPECIALIZED ROLES:\n\
            {roles_desc}{mcp_guidance}",
            max_parallel = self.manager_config.max_parallel.max(1),
            max_spawns = self.manager_config.max_spawns,
        )
    }

    fn build_manager_provider_agent(
        &self,
        provider: ModelProvider,
        model: &str,
        preamble: &str,
        options: &AgentRunOptions,
        coordinator: &Arc<SpawnCoordinator>,
    ) -> Result<BuiltManagerAgent, AgentError> {
        let temp = options.temperature.or(self.config.temperature);
        let max_turns = self.manager_config.max_manager_turns.max(2);

        match provider {
            ModelProvider::Gemini => {
                if !model.contains("gemini-3") {
                    return Err(AgentError::UnsupportedModel {
                        model: model.to_string(),
                        reason: "only Gemini 3+ models (e.g. gemini-3.7-flash, gemini-3.8-flash) are supported for Gemini provider.".to_string(),
                    });
                }

                let client = build_gemini_client(&self.config.gemini_api_key)?;
                let normalized_thinking_level =
                    normalize_thinking_level(options.thinking_level.as_deref())?;
                let effective_thinking_level = normalized_thinking_level.as_deref().or(Some("low"));

                // Native google_search conflicts with Rig functionDeclarations on Gemini; always disable on manager.
                let params = build_gemini_additional_params(false, effective_thinking_level);
                let agent = attach_manager_tools(
                    client.agent(model),
                    preamble,
                    temp,
                    params,
                    max_turns,
                    coordinator,
                );

                tracing::info!(
                    provider = "gemini",
                    model = %model,
                    max_turns = max_turns,
                    max_spawns = self.manager_config.max_spawns,
                    "ManagerAgent: requesting Gemini orchestrator"
                );

                Ok(BuiltManagerAgent::Gemini(agent))
            }
            ModelProvider::Qwen => {
                let (client, effective_base_url) =
                    build_qwen_client(&self.config, options.base_url.as_deref())?;
                let normalized_thinking_level =
                    normalize_thinking_level(options.thinking_level.as_deref())?;

                // Never enable native DashScope search on the manager when Rig tools are attached,
                // and keep enable_thinking=false unless thinking_level is medium/high.
                let params =
                    build_qwen_additional_params(false, normalized_thinking_level.as_deref());
                let agent = attach_manager_tools(
                    client.agent(model),
                    preamble,
                    temp,
                    Some(params),
                    max_turns,
                    coordinator,
                );

                tracing::info!(
                    provider = "qwen",
                    model = %model,
                    base_url = %effective_base_url,
                    thinking_level = ?normalized_thinking_level,
                    max_turns = max_turns,
                    max_spawns = self.manager_config.max_spawns,
                    "ManagerAgent: requesting Qwen orchestrator"
                );

                Ok(BuiltManagerAgent::OpenAi(agent))
            }
            ModelProvider::Local1 | ModelProvider::Local2 => {
                let (client, effective_base_url) =
                    build_local_client(&self.config, provider, options.base_url.as_deref())?;
                let agent = attach_manager_tools(
                    client.agent(model),
                    preamble,
                    temp,
                    None,
                    max_turns,
                    coordinator,
                );

                tracing::info!(
                    provider = %provider,
                    model = %model,
                    base_url = %effective_base_url,
                    max_turns = max_turns,
                    max_spawns = self.manager_config.max_spawns,
                    "ManagerAgent: requesting local orchestrator"
                );

                Ok(BuiltManagerAgent::OpenAi(agent))
            }
        }
    }
}

fn attach_manager_tools<M>(
    builder: rig::agent::AgentBuilder<M>,
    preamble: &str,
    temperature: Option<f64>,
    additional_params: Option<serde_json::Value>,
    max_turns: usize,
    coordinator: &Arc<SpawnCoordinator>,
) -> rig::agent::Agent<M>
where
    M: rig::completion::CompletionModel + 'static,
{
    let mut builder = builder
        .preamble(preamble)
        .default_max_turns(max_turns.max(2));
    if let Some(params) = additional_params {
        builder = builder.additional_params(params);
    }
    if let Some(t) = temperature {
        builder = builder.temperature(t);
    }
    builder
        .tool(ListRolesTool::new(Arc::clone(coordinator)))
        .tool(SpawnRoleAgentTool::new(Arc::clone(coordinator)))
        .tool(SpawnRoleAgentsParallelTool::new(Arc::clone(coordinator)))
        .build()
}

fn order_candidates_with_tracker(
    candidate_models: Vec<String>,
    tracker: &ExhaustedModelTracker,
) -> Vec<String> {
    let exhausted_snapshot = tracker.snapshot();
    let mut ordered = Vec::with_capacity(candidate_models.len());
    let mut deferred = Vec::new();
    for model in candidate_models {
        if exhausted_snapshot.contains(&model) {
            deferred.push(model);
        } else {
            ordered.push(model);
        }
    }
    ordered.extend(deferred);
    ordered
}

fn normalize_manager_provider_error(model: &str, err: AgentError) -> AgentError {
    match err {
        AgentError::Provider(msg) if is_quota_or_rate_limit_error(&msg) => {
            AgentError::QuotaOrRateLimit {
                model: model.to_string(),
                message: msg,
            }
        }
        other => other,
    }
}
