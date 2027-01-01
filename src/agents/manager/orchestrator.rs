use crate::agents::error::AgentError;
use crate::agents::evidence::EvidenceLedger;
use crate::agents::manager::ledger_tools::{QueryResearchLedgerTool, RecordDeadEndTool};
use crate::agents::manager::roles::{AgentRole, RoleRegistry, RoleSpec};
use crate::agents::manager::skill_tools::{ListSkillsTool, ReadSkillTool};
use crate::agents::manager::spawn_tool::{
    DEFAULT_MAX_SPAWN_OUTPUT_BYTES, ListRolesTool, LlmRoleExecutor, ReadSpawnOutputTool,
    RoleExecutionRecord, RoleExecutor, RoleTaskRequest, SpawnCoordinator, SpawnRoleAgentTool,
    SpawnRoleAgentsParallelTool, compact_head_tail_utf8,
};
use crate::agents::runtime::{
    AgentRunOptions, ExhaustedModelTracker, build_effective_prompt_with_text_attachments,
    build_gemini_additional_params, build_gemini_client_with_http, build_local_client_with_http,
    build_qwen_additional_params, build_qwen_client_with_http,
    dispatch_agent_prompt_with_concurrency, is_quota_or_rate_limit_error, normalize_thinking_level,
    parse_json_response, resolve_provider_and_model,
};
use crate::agents::schema::build_schema_prompt_section;
use crate::config::{AppConfig, ModelProvider};
use crate::db::{AppDb, ResearchRunEntry, get_skill, list_skills, record_research_run};
use rig::prelude::*;
use rig::providers::{gemini, openai};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

/// Structured report produced by the unbiased "fresh-eyes" reviewer gate.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FreshEyesReviewReport {
    pub verdict: String,
    pub summary: String,
    #[serde(default)]
    pub defects: Vec<String>,
    #[serde(default)]
    pub missing_angles: Vec<String>,
    pub reviewer_model: String,
    pub reviewer_provider: String,
}

/// Configuration governing [`ManagerAgent`] orchestration limits and available role specs.
#[derive(Clone)]
pub struct ManagerConfig {
    pub max_spawns: usize,
    pub max_parallel: usize,
    pub max_manager_turns: usize,
    pub roles: RoleRegistry,
    pub manager_preamble: Option<String>,
    pub fresh_eyes_review: bool,
    pub audit_provider: Option<String>,
    pub audit_model: Option<String>,
    pub timeout_secs: Option<u64>,
    pub max_spawn_output_bytes: usize,
    pub verify_citations: bool,
    pub db: Option<Arc<AppDb>>,
    pub ledger_enabled: bool,
    pub skills_enabled: bool,
    pub preload_skills: Vec<String>,
}

impl std::fmt::Debug for ManagerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagerConfig")
            .field("max_spawns", &self.max_spawns)
            .field("max_parallel", &self.max_parallel)
            .field("max_manager_turns", &self.max_manager_turns)
            .field("fresh_eyes_review", &self.fresh_eyes_review)
            .field("audit_provider", &self.audit_provider)
            .field("audit_model", &self.audit_model)
            .field("timeout_secs", &self.timeout_secs)
            .field("max_spawn_output_bytes", &self.max_spawn_output_bytes)
            .field("verify_citations", &self.verify_citations)
            .field("has_db", &self.db.is_some())
            .field("ledger_enabled", &self.ledger_enabled)
            .field("skills_enabled", &self.skills_enabled)
            .field("preload_skills", &self.preload_skills)
            .finish()
    }
}

impl Default for ManagerConfig {
    fn default() -> Self {
        Self {
            max_spawns: 8,
            max_parallel: 4,
            max_manager_turns: 12,
            roles: RoleRegistry::with_defaults(),
            manager_preamble: None,
            fresh_eyes_review: false,
            audit_provider: None,
            audit_model: None,
            timeout_secs: None,
            max_spawn_output_bytes: DEFAULT_MAX_SPAWN_OUTPUT_BYTES,
            verify_citations: true,
            db: None,
            ledger_enabled: false,
            skills_enabled: true,
            preload_skills: Vec::new(),
        }
    }
}

impl ManagerConfig {
    /// Creates a [`ManagerConfig`] with default orchestration settings.
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_spawns(mut self, max_spawns: usize) -> Self {
        self.max_spawns = max_spawns;
        self
    }

    pub fn with_max_parallel(mut self, max_parallel: usize) -> Self {
        self.max_parallel = max_parallel;
        self
    }

    pub fn with_max_manager_turns(mut self, max_manager_turns: usize) -> Self {
        self.max_manager_turns = max_manager_turns;
        self
    }

    pub fn with_roles(mut self, roles: RoleRegistry) -> Self {
        self.roles = roles;
        self
    }

    pub fn with_role(mut self, spec: RoleSpec) -> Self {
        self.roles.register(spec);
        self
    }

    pub fn with_manager_preamble(mut self, preamble: impl Into<String>) -> Self {
        self.manager_preamble = Some(preamble.into());
        self
    }

    pub fn with_fresh_eyes_review(mut self, enabled: bool) -> Self {
        self.fresh_eyes_review = enabled;
        self
    }

    pub fn with_audit_provider(mut self, provider: impl Into<String>) -> Self {
        self.audit_provider = Some(provider.into());
        self
    }

    pub fn with_audit_model(mut self, model: impl Into<String>) -> Self {
        self.audit_model = Some(model.into());
        self
    }

    pub fn with_timeout_secs(mut self, timeout_secs: u64) -> Self {
        self.timeout_secs = (timeout_secs > 0).then_some(timeout_secs);
        self
    }

    pub fn with_max_spawn_output_bytes(mut self, max_bytes: usize) -> Self {
        self.max_spawn_output_bytes = max_bytes;
        self
    }

    pub fn with_verify_citations(mut self, verify: bool) -> Self {
        self.verify_citations = verify;
        self
    }

    pub fn with_db(mut self, db: Arc<AppDb>) -> Self {
        self.db = Some(db);
        self
    }

    pub fn with_ledger_enabled(mut self, enabled: bool) -> Self {
        self.ledger_enabled = enabled;
        self
    }

    pub fn with_skills_enabled(mut self, enabled: bool) -> Self {
        self.skills_enabled = enabled;
        self
    }

    pub fn with_preload_skills(mut self, skills: Vec<String>) -> Self {
        self.preload_skills = skills;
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
    #[serde(default)]
    pub verified_sources: Vec<String>,
    #[serde(default)]
    pub unverified_sources: Vec<String>,
    #[serde(default)]
    pub fresh_eyes_review: Option<FreshEyesReviewReport>,
    #[serde(default)]
    pub ledger_run_id: Option<String>,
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
    pub fn new(config: Arc<AppConfig>) -> Self {
        Self::with_config(config, ManagerConfig::default())
    }

    pub fn with_config(config: Arc<AppConfig>, manager_config: ManagerConfig) -> Self {
        let executor = Arc::new(LlmRoleExecutor::new(Arc::clone(&config)));
        Self {
            config,
            manager_config,
            executor,
        }
    }

    pub fn with_executor(mut self, executor: Arc<dyn RoleExecutor>) -> Self {
        self.executor = executor;
        self
    }

    pub fn config(&self) -> &Arc<AppConfig> {
        &self.config
    }

    pub fn manager_config(&self) -> &ManagerConfig {
        &self.manager_config
    }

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

    pub async fn spawn_roles_parallel(
        &self,
        requests: Vec<RoleTaskRequest>,
        options: &AgentRunOptions,
    ) -> Result<Vec<RoleExecutionRecord>, AgentError> {
        let coordinator = self.build_coordinator(options.clone());
        coordinator.spawn_many_parallel(requests).await
    }

    pub async fn run(
        &self,
        objective: &str,
        options: &AgentRunOptions,
    ) -> Result<ManagerRunResult, AgentError> {
        let timeout_secs = self
            .manager_config
            .timeout_secs
            .or(self.config.research.default_timeout_secs)
            .filter(|&s| s > 0);

        if let Some(secs) = timeout_secs {
            let dur = Duration::from_secs(secs);
            tokio::time::timeout(dur, self.run_inner(objective, options))
                .await
                .map_err(|_| AgentError::Timeout(dur))?
        } else {
            self.run_inner(objective, options).await
        }
    }

    async fn run_inner(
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
        let shared_ledger = options.evidence_ledger.clone().unwrap_or_default();
        let verify_citations = options.verify_citations && self.manager_config.verify_citations;

        let mut shared_options = options.clone();
        shared_options.exhausted_models = Some(shared_tracker.clone());
        shared_options.evidence_ledger = Some(shared_ledger.clone());
        shared_options.verify_citations = verify_citations;

        let ordered_candidates = order_candidates_with_tracker(candidate_models, &shared_tracker);
        if ordered_candidates.is_empty() {
            return Err(AgentError::Config(
                "No candidate LLM models configured for manager agent".to_string(),
            ));
        }

        let run_id = if self.manager_config.ledger_enabled && self.manager_config.db.is_some() {
            Some(format!(
                "run_{}",
                chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
            ))
        } else {
            None
        };

        let skill_prompt_section = self.build_skill_prompt_section().await?;
        let coordinator = Arc::new(self.build_coordinator(shared_options.clone()));
        let manager_preamble = self.build_manager_preamble(options, &skill_prompt_section);
        let effective_prompt =
            build_effective_prompt_with_text_attachments(objective, &options.attachments);

        let (mut final_response, manager_model) = self
            .run_manager_llm_with_fallbacks(
                provider,
                &ordered_candidates,
                &manager_preamble,
                &effective_prompt,
                options,
                &coordinator,
                &shared_tracker,
                run_id.as_deref(),
            )
            .await?;

        // Optional unbiased fresh-eyes review gate (sees ONLY raw objective + spawned outputs + observed URLs).
        let fresh_eyes_review = if self.manager_config.fresh_eyes_review {
            let snapshot = coordinator.history_snapshot().await;
            let report = self
                .run_fresh_eyes_review(objective, &snapshot, &shared_ledger, &shared_options)
                .await?;
            if let Some(ref rep) = report
                && rep.verdict != "accept"
                && coordinator.remaining_spawns() > 0
            {
                let refinement_prompt = format!(
                    "{effective_prompt}\n\n\
                    FRESH-EYES REVIEWER FEEDBACK (verdict: {}):\n\
                    Summary: {}\n\
                    Defects: {}\n\
                    Missing angles: {}\n\n\
                    Run one focused follow-up round to address these defects/gaps (remaining spawns: {}), then return the improved final response.",
                    rep.verdict,
                    rep.summary,
                    rep.defects.join("; "),
                    rep.missing_angles.join("; "),
                    coordinator.remaining_spawns()
                );
                if let Ok((refined, refined_model)) = self
                    .run_manager_llm_with_fallbacks(
                        provider,
                        std::slice::from_ref(&manager_model),
                        &manager_preamble,
                        &refinement_prompt,
                        options,
                        &coordinator,
                        &shared_tracker,
                        run_id.as_deref(),
                    )
                    .await
                {
                    final_response = refined;
                    let _ = refined_model;
                }
            }
            report
        } else {
            None
        };

        let spawned_runs = coordinator.take_history().await;
        let verified_sources = shared_ledger.observed_urls_snapshot();
        let unverified_sources = if verify_citations && shared_ledger.has_recorded_tool_calls() {
            let cited_urls = extract_http_urls(&final_response);
            let checked = shared_ledger.verify_sources(cited_urls);
            checked.dropped
        } else {
            Vec::new()
        };
        let total_duration_ms = started_at.elapsed().as_millis() as u64;

        let ledger_run_id = if let (Some(id), Some(db)) = (run_id, self.manager_config.db.as_ref())
        {
            let summary: String = final_response.chars().take(500).collect();
            let entry = ResearchRunEntry {
                run_id: id.clone(),
                objective: objective.to_string(),
                target_table: None,
                manager_model: manager_model.clone(),
                provider: provider.to_string(),
                spawned_count: spawned_runs.len() as u64,
                records_count: 0,
                verified_urls: verified_sources.clone(),
                dropped_urls: unverified_sources.clone(),
                fresh_eyes_verdict: fresh_eyes_review.as_ref().map(|r| r.verdict.clone()),
                summary,
                success: true,
                duration_ms: total_duration_ms,
                created_at: chrono::Utc::now().to_rfc3339(),
            };
            if let Err(err) = record_research_run(db, &entry).await {
                tracing::warn!(error = %err, run_id = %id, "Failed to persist research run entry to SurrealDB ledger");
                None
            } else {
                Some(id)
            }
        } else {
            None
        };

        Ok(ManagerRunResult {
            final_response,
            manager_model,
            spawned_runs,
            total_duration_ms,
            verified_sources,
            unverified_sources,
            fresh_eyes_review,
            ledger_run_id,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_manager_llm_with_fallbacks(
        &self,
        provider: ModelProvider,
        ordered_candidates: &[String],
        manager_preamble: &str,
        effective_prompt: &str,
        options: &AgentRunOptions,
        coordinator: &Arc<SpawnCoordinator>,
        shared_tracker: &ExhaustedModelTracker,
        run_id: Option<&str>,
    ) -> Result<(String, String), AgentError> {
        for (idx, candidate_model) in ordered_candidates.iter().enumerate() {
            let built = self.build_manager_provider_agent(
                provider,
                candidate_model,
                manager_preamble,
                options,
                coordinator,
                run_id,
            )?;

            let manager_tool_concurrency = self.manager_config.max_parallel.max(1);
            let attempt_res = match built {
                BuiltManagerAgent::Gemini(agent) => {
                    dispatch_agent_prompt_with_concurrency(
                        &agent,
                        effective_prompt,
                        &options.attachments,
                        manager_tool_concurrency,
                    )
                    .await
                }
                BuiltManagerAgent::OpenAi(agent) => {
                    dispatch_agent_prompt_with_concurrency(
                        &agent,
                        effective_prompt,
                        &options.attachments,
                        manager_tool_concurrency,
                    )
                    .await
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
                    return Ok((final_response, candidate_model.clone()));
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

    async fn run_fresh_eyes_review(
        &self,
        objective: &str,
        spawned_runs: &[RoleExecutionRecord],
        ledger: &EvidenceLedger,
        shared_options: &AgentRunOptions,
    ) -> Result<Option<FreshEyesReviewReport>, AgentError> {
        let roles = self.effective_roles();
        let Some(reviewer_spec) = roles.get(&AgentRole::Reviewer).cloned() else {
            return Ok(None);
        };

        let mut evidence_parts = Vec::with_capacity(spawned_runs.len());
        for rec in spawned_runs {
            let (snippet, _) = compact_head_tail_utf8(&rec.output, 2000, rec.spawn_id);
            evidence_parts.push(format!(
                "[spawn_id={} role={} model={} success={}]\nTask: {}\nOutput: {}",
                rec.spawn_id, rec.role, rec.model_used, rec.success, rec.task, snippet
            ));
        }
        let observed_urls = ledger.observed_urls_snapshot();
        let review_context = format!(
            "ORIGINAL OBJECTIVE:\n{objective}\n\n\
            RAW SUB-AGENT EVIDENCE (manager summary intentionally omitted to prevent bias):\n{}\n\n\
            OBSERVED TOOL URLS ({}):\n{}",
            if evidence_parts.is_empty() {
                "(no sub-agents were spawned)".to_string()
            } else {
                evidence_parts.join("\n\n")
            },
            observed_urls.len(),
            if observed_urls.is_empty() {
                "(none)".to_string()
            } else {
                observed_urls.join("\n")
            }
        );

        let review_task = "Review the research progress with fresh eyes. Answer four questions:\n\
            1. Is the evidence real and grounded in observed sources?\n\
            2. Did the executed tasks move directly toward the objective?\n\
            3. What is the strongest missing angle, verification check, or contradiction not yet checked?\n\
            4. Recommend one verdict: 'accept', 'refine', or 'pivot'.\n\n\
            Return ONLY a single JSON object:\n\
            {\"verdict\": \"accept\"|\"refine\"|\"pivot\", \"summary\": \"...\", \"defects\": [\"...\"], \"missing_angles\": [\"...\"]}";

        let req = RoleTaskRequest {
            role: reviewer_spec.role.as_str().to_string(),
            task: review_task.to_string(),
            context: Some(review_context),
            model_override: None,
            provider_override: None,
        };

        let out = self
            .executor
            .execute_role(&reviewer_spec, &req, shared_options)
            .await?;

        let parsed = parse_json_response(&out.output)
            .ok()
            .and_then(|mut arr| arr.drain(..).next());
        let (verdict, summary, defects, missing_angles) = if let Some(val) = parsed {
            let v = val
                .get("verdict")
                .and_then(|v| v.as_str())
                .unwrap_or("accept")
                .trim()
                .to_ascii_lowercase();
            let verdict = match v.as_str() {
                "refine" | "pivot" | "accept" => v,
                _ => "accept".to_string(),
            };
            let summary = val
                .get("summary")
                .and_then(|v| v.as_str())
                .unwrap_or(&out.output)
                .to_string();
            let extract_list = |key: &str| -> Vec<String> {
                val.get(key)
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|x| x.as_str().map(ToString::to_string))
                            .collect()
                    })
                    .unwrap_or_default()
            };
            (
                verdict,
                summary,
                extract_list("defects"),
                extract_list("missing_angles"),
            )
        } else {
            ("accept".to_string(), out.output, Vec::new(), Vec::new())
        };

        Ok(Some(FreshEyesReviewReport {
            verdict,
            summary,
            defects,
            missing_angles,
            reviewer_model: out.model_used,
            reviewer_provider: out.provider,
        }))
    }

    pub async fn run_for_table_extraction(
        &self,
        table_name: &str,
        prompt: &str,
        fields: &[String],
        options: &AgentRunOptions,
    ) -> Result<(Vec<serde_json::Value>, ManagerRunResult), AgentError> {
        let ledger = options.evidence_ledger.clone().unwrap_or_default();
        let mut effective_options = options.clone();
        effective_options.evidence_ledger = Some(ledger.clone());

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

        let mut run_result = self.run(&extraction_objective, &effective_options).await?;
        let mut records = parse_json_response(&run_result.final_response)?;

        if effective_options.verify_citations && self.manager_config.verify_citations {
            let audit = ledger.verify_extracted_records(&mut records);
            if !audit.verified_urls.is_empty() || !audit.dropped_urls.is_empty() {
                run_result.verified_sources = audit.verified_urls;
                run_result.unverified_sources = audit.dropped_urls;
            }
        }

        tracing::info!(
            manager_model = %run_result.manager_model,
            spawned_count = run_result.spawned_runs.len(),
            extracted_count = records.len(),
            dropped_urls = run_result.unverified_sources.len(),
            table = %table_name,
            duration_ms = run_result.total_duration_ms,
            "ManagerAgent: completed table extraction"
        );

        Ok((records, run_result))
    }

    fn effective_roles(&self) -> RoleRegistry {
        let mut roles = self.manager_config.roles.clone();
        let audit_provider = self
            .manager_config
            .audit_provider
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let audit_model = self
            .manager_config
            .audit_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        if audit_provider.is_some() || audit_model.is_some() {
            for target_role in [AgentRole::Reviewer, AgentRole::FactChecker] {
                if let Some(mut spec) = roles.get(&target_role).cloned() {
                    if spec.provider.is_none()
                        && let Some(p) = audit_provider
                    {
                        spec.provider = Some(p.to_string());
                    }
                    if spec.model.is_none()
                        && let Some(m) = audit_model
                    {
                        spec.model = Some(m.to_string());
                    }
                    roles.register(spec);
                }
            }
        }

        roles
    }

    fn build_coordinator(&self, base_options: AgentRunOptions) -> SpawnCoordinator {
        SpawnCoordinator::new(
            self.effective_roles(),
            Arc::clone(&self.executor),
            base_options,
            self.manager_config.max_spawns,
            self.manager_config.max_parallel,
        )
        .with_max_spawn_output_bytes(self.manager_config.max_spawn_output_bytes)
    }

    async fn build_skill_prompt_section(&self) -> Result<String, AgentError> {
        let Some(ref db) = self.manager_config.db else {
            if !self.manager_config.preload_skills.is_empty() {
                return Err(AgentError::Config(
                    "Requested preload skills require a SurrealDB connection".to_string(),
                ));
            }
            return Ok(String::new());
        };

        let mut sections = String::new();
        for skill_name in &self.manager_config.preload_skills {
            let trimmed = skill_name.trim();
            if trimmed.is_empty() {
                continue;
            }
            let skill = get_skill(db, trimmed)
                .await
                .map_err(|e| AgentError::Config(format!("Failed to load skill '{trimmed}': {e}")))?
                .ok_or_else(|| {
                    AgentError::Config(format!("Skill '{trimmed}' not found in database"))
                })?;
            if !skill.enabled {
                return Err(AgentError::Config(format!(
                    "Skill '{trimmed}' is disabled in database"
                )));
            }
            sections.push_str(&format!(
                "\n\nPRELOADED SKILL `{}`:\n{}",
                skill.name, skill.content
            ));
        }

        if self.manager_config.skills_enabled
            && let Ok(available) = list_skills(db, true, None).await
            && !available.is_empty()
        {
            let lines: Vec<String> = available
                .iter()
                .map(|s| format!("- `{}`: {}", s.name, s.description))
                .collect();
            sections.push_str(&format!(
                "\n\nDATABASE SKILLS (load on demand with `list_skills` / `read_skill`):\n{}",
                lines.join("\n")
            ));
        }

        Ok(sections)
    }

    fn build_manager_preamble(
        &self,
        options: &AgentRunOptions,
        skill_prompt_section: &str,
    ) -> String {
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

        let roles_desc = self.effective_roles().describe_for_manager();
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

        let ledger_guidance = if self.manager_config.ledger_enabled
            && self.manager_config.db.is_some()
        {
            "\n\nRESEARCH LEDGER:\n\
                Persistent research memory is enabled. Use `query_research_ledger` early to check prior runs and ruled-out dead ends, and call `record_research_dead_end` when a query/angle yields no useful evidence."
        } else {
            ""
        };

        format!(
            "{base_preamble}\n\n\
            ORCHESTRATION TOOLS & WORKFLOW:\n\
            You coordinate specialized role agents using your tools:\n\
            - `list_available_roles`: Inspect registered roles, capabilities, phase, and remaining spawn budget.\n\
            - `spawn_role_agent`: Spawn a single specialized role agent for a targeted task, optionally passing prior findings via `context`.\n\
            - `spawn_role_agents_parallel`: Spawn multiple independent role agents concurrently (up to {max_parallel} in parallel).\n\
            - `read_spawn_output`: Page through full uncompacted output of any spawned run whose inline output was truncated.\n\
            \n\
            CONSTRAINTS:\n\
            - Total spawn budget for this run: {max_spawns} spawned role agents.\n\
            - Follow the `phase` guidance returned by tools (`explore` -> `converge` -> `finalize`).\n\
            - Use `spawn_role_agents_parallel` when subtasks are independent, and `spawn_role_agent` for sequential follow-up steps (such as fact-checking, review, database creation/persistence, or synthesis).\n\
            - Give each spawned agent a clear, self-contained task and pass relevant prior outputs via `context`.\n\
            - Cite ONLY URLs/IDs actually observed in tool outputs; never invent URLs.\n\
            - After delegating and verifying results, return a clear, accurate final response.\n\
            \n\
            AVAILABLE SPECIALIZED ROLES:\n\
            {roles_desc}{mcp_guidance}{ledger_guidance}{skill_prompt_section}",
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
        run_id: Option<&str>,
    ) -> Result<BuiltManagerAgent, AgentError> {
        let temp = options.temperature.or(self.config.temperature);
        let max_turns = self.manager_config.max_manager_turns.max(2);
        let db = self.manager_config.db.clone();
        let enable_skills = self.manager_config.skills_enabled && db.is_some();
        let enable_ledger = self.manager_config.ledger_enabled && db.is_some();

        match provider {
            ModelProvider::Gemini => {
                if !model.contains("gemini-3") {
                    return Err(AgentError::UnsupportedModel {
                        model: model.to_string(),
                        reason: "only Gemini 3+ models (e.g. gemini-3.7-flash, gemini-3.8-flash) are supported for Gemini provider.".to_string(),
                    });
                }

                let client = build_gemini_client_with_http(
                    &self.config.gemini_api_key,
                    options.llm_http_client.clone(),
                )?;
                let normalized_thinking_level =
                    normalize_thinking_level(options.thinking_level.as_deref())?;
                let effective_thinking_level = normalized_thinking_level.as_deref().or(Some("low"));

                let params = build_gemini_additional_params(false, effective_thinking_level);
                let agent = attach_manager_tools(
                    client.agent(model),
                    preamble,
                    temp,
                    params,
                    max_turns,
                    coordinator,
                    db,
                    enable_skills,
                    enable_ledger,
                    run_id.map(ToString::to_string),
                );

                Ok(BuiltManagerAgent::Gemini(agent))
            }
            ModelProvider::Qwen => {
                let (client, _effective_base_url) = build_qwen_client_with_http(
                    &self.config,
                    options.base_url.as_deref(),
                    options.llm_http_client.clone(),
                )?;
                let normalized_thinking_level =
                    normalize_thinking_level(options.thinking_level.as_deref())?;
                let params = build_qwen_additional_params(
                    model,
                    false,
                    normalized_thinking_level.as_deref(),
                );
                let agent = attach_manager_tools(
                    client.agent(model),
                    preamble,
                    temp,
                    Some(params),
                    max_turns,
                    coordinator,
                    db,
                    enable_skills,
                    enable_ledger,
                    run_id.map(ToString::to_string),
                );

                Ok(BuiltManagerAgent::OpenAi(agent))
            }
            ModelProvider::Local1 | ModelProvider::Local2 => {
                let (client, _effective_base_url) = build_local_client_with_http(
                    &self.config,
                    provider,
                    options.base_url.as_deref(),
                    options.llm_http_client.clone(),
                )?;
                let agent = attach_manager_tools(
                    client.agent(model),
                    preamble,
                    temp,
                    None,
                    max_turns,
                    coordinator,
                    db,
                    enable_skills,
                    enable_ledger,
                    run_id.map(ToString::to_string),
                );

                Ok(BuiltManagerAgent::OpenAi(agent))
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn attach_manager_tools<M>(
    builder: rig::agent::AgentBuilder<M>,
    preamble: &str,
    temperature: Option<f64>,
    additional_params: Option<serde_json::Value>,
    max_turns: usize,
    coordinator: &Arc<SpawnCoordinator>,
    db: Option<Arc<AppDb>>,
    enable_skills: bool,
    enable_ledger: bool,
    run_id: Option<String>,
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
    let mut b = builder
        .tool(ListRolesTool::new(Arc::clone(coordinator)))
        .tool(SpawnRoleAgentTool::new(Arc::clone(coordinator)))
        .tool(SpawnRoleAgentsParallelTool::new(Arc::clone(coordinator)))
        .tool(ReadSpawnOutputTool::new(Arc::clone(coordinator)));

    if let Some(db) = db {
        if enable_skills {
            b = b
                .tool(ListSkillsTool::new(Arc::clone(&db)))
                .tool(ReadSkillTool::new(Arc::clone(&db)));
        }
        if enable_ledger {
            b = b
                .tool(QueryResearchLedgerTool::new(Arc::clone(&db)))
                .tool(RecordDeadEndTool::new(db, run_id));
        }
    }

    b.build()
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

fn extract_http_urls(text: &str) -> Vec<String> {
    static URL_RE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r#"https?://[^\s<>"'`)\]]+"#).expect("valid URL regex")
    });
    let mut urls = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for m in URL_RE.find_iter(text) {
        let trimmed = m.as_str().trim_end_matches(['.', ',', ';', ':']);
        if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
            urls.push(trimmed.to_string());
        }
    }
    urls
}
