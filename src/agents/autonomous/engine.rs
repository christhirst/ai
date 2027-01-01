use crate::agents::autonomous::topics::{
    TopicProfile, build_autonomous_role_registry, resolve_topic_profile_from_inputs,
};
use crate::agents::autonomous::types::{
    AutonomousGoalConfig, AutonomousGoalReport, AutonomousProgressEvent, AutonomousRoundSummary,
    TopicUpdateConfig, TopicUpdateEntryReport, TopicUpdateReport, VerifiedEntryReport,
    VerifyEntriesConfig, VerifyEntriesReport,
};
use crate::agents::error::AgentError;
use crate::agents::evidence::EvidenceLedger;
use crate::agents::fact_checker::{
    clamp_credibility_score, normalize_verification_verdict, parse_credibility_score,
};
use crate::agents::manager::{LlmRoleExecutor, RoleExecutor, RoleRegistry, RoleTaskRequest};
use crate::agents::runtime::{AgentRunOptions, parse_json_response};
use crate::config::AppConfig;
use crate::db::{
    AppDb, CandidateOccurrence, CandidateStageStatus, DEFAULT_TOPICS_TABLE, GoalStateRecord,
    GoalStatus, ResearchDeadEnd, ResearchRunEntry, ResearchTopicRecord, VERIFICATION_FIELD_NAMES,
    VerificationEntry, WorkSlice, WorkSliceStatus, cleanup_goal_temp_data,
    compute_candidate_dedup_key, compute_incremental_update_window, default_candidates_table,
    default_state_table, ensure_result_verification_fields, ensure_staging_tables,
    ensure_topics_table, execute_surrealql, extract_record_id_string, format_surreal_ident,
    get_research_topic, get_skill, get_table_schema_summary, list_candidates_for_goal,
    list_research_topics, load_goal_state, normalize_and_validate_topic_name,
    promote_verified_record, query_dead_ends, query_result_entries_for_verification,
    record_dead_end, record_research_run, record_verification_on_result_entry, save_goal_state,
    set_table_comment, update_candidate, update_research_topic_run_watermark, upsert_candidates,
    upsert_research_topic,
};
use crate::grpc::intervals::{generate_interval_steps, parse_flexible_date, parse_interval};
use crate::grpc::service::{sanitize_and_map_records, should_execute_ddl};
use serde_json::{Map, Value, json};
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Semaphore, mpsc};
use tokio::task::JoinSet;

const RESULT_PREVIEW_LIMIT: usize = 500;
static ID_COUNTER: AtomicU64 = AtomicU64::new(1);

fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339()
}

fn next_unique_id(prefix: &str) -> String {
    let nanos = chrono::Utc::now()
        .timestamp_nanos_opt()
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis() * 1_000_000);
    let seq = ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}_{nanos}_{seq}")
}

fn db_err_to_agent(err: impl std::fmt::Display) -> AgentError {
    AgentError::Execution(err.to_string())
}

fn non_empty_trimmed(opt: Option<&str>) -> Option<String> {
    opt.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn is_empty_object(val: &Value) -> bool {
    match val {
        Value::Null => true,
        Value::Object(map) => map.is_empty(),
        _ => false,
    }
}

fn is_non_empty_value(val: &Value) -> bool {
    match val {
        Value::Null => false,
        Value::String(s) => !s.trim().is_empty(),
        Value::Array(arr) => !arr.is_empty(),
        Value::Object(map) => !map.is_empty(),
        _ => true,
    }
}

fn merge_unique_strings(target: &mut Vec<String>, incoming: &[String]) {
    let mut seen: HashSet<String> = target
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    for item in incoming {
        let trimmed = item.trim();
        if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
            target.push(trimmed.to_string());
        }
    }
}

fn extract_string_array(map: &Map<String, Value>, keys: &[&str]) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for key in keys {
        match map.get(*key) {
            Some(Value::Array(arr)) => {
                for item in arr {
                    if let Some(s) = item.as_str() {
                        let t = s.trim();
                        if !t.is_empty() && seen.insert(t.to_string()) {
                            out.push(t.to_string());
                        }
                    }
                }
            }
            Some(Value::String(s)) => {
                let t = s.trim();
                if !t.is_empty() && seen.insert(t.to_string()) {
                    out.push(t.to_string());
                }
            }
            _ => {}
        }
    }
    out
}

fn extract_first_string(map: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(s) = map.get(*key).and_then(|v| v.as_str()) {
            let t = s.trim();
            if !t.is_empty() {
                return Some(t.to_string());
            }
        }
    }
    None
}

fn parse_json_value_flexible(raw: &str) -> Result<Value, AgentError> {
    let mut cleaned = raw.trim();
    if let Some(stripped) = cleaned.strip_prefix("```json") {
        cleaned = stripped;
    } else if let Some(stripped) = cleaned.strip_prefix("```") {
        cleaned = stripped;
    }
    if let Some(stripped) = cleaned.strip_suffix("```") {
        cleaned = stripped;
    }
    cleaned = cleaned.trim();

    if let Ok(val) = serde_json::from_str::<Value>(cleaned) {
        return Ok(val);
    }

    // Try extracting the outermost JSON array or object embedded in prose.
    let arr_span = cleaned
        .find('[')
        .and_then(|s| cleaned.rfind(']').filter(|&e| e > s).map(|e| (s, e)));
    let obj_span = cleaned
        .find('{')
        .and_then(|s| cleaned.rfind('}').filter(|&e| e > s).map(|e| (s, e)));

    let candidate_span = match (arr_span, obj_span) {
        (Some(a), Some(o)) => Some(if a.0 < o.0 { a } else { o }),
        (Some(a), None) => Some(a),
        (None, Some(o)) => Some(o),
        (None, None) => None,
    };

    if let Some((start, end)) = candidate_span
        && let Ok(val) = serde_json::from_str::<Value>(&cleaned[start..=end])
    {
        return Ok(val);
    }

    let records = parse_json_response(raw)?;
    Ok(Value::Array(records))
}

#[derive(Debug, Clone)]
struct SpawnBudget {
    round_used: u32,
    round_limit: u32,
    total_used: u32,
    total_limit: u32,
}

impl SpawnBudget {
    fn new(round_limit: u32, total_used: u32, total_limit: u32) -> Self {
        Self {
            round_used: 0,
            round_limit,
            total_used,
            total_limit,
        }
    }

    fn try_consume(&mut self) -> bool {
        if self.round_used < self.round_limit && self.total_used < self.total_limit {
            self.round_used += 1;
            self.total_used += 1;
            true
        } else {
            false
        }
    }

    fn total_exhausted(&self) -> bool {
        self.total_used >= self.total_limit
    }
}

struct EmitContext<'a> {
    tx: Option<&'a mpsc::Sender<AutonomousProgressEvent>>,
    goal_id: String,
}

impl<'a> EmitContext<'a> {
    #[allow(clippy::too_many_arguments)]
    async fn emit(
        &self,
        event_type: &str,
        round: u32,
        message: impl Into<String>,
        slice_id: Option<String>,
        candidate_id: Option<String>,
        result_record_id: Option<String>,
        promoted_so_far: u64,
        spawns_used: u32,
        payload: Value,
    ) {
        let Some(tx) = self.tx else {
            return;
        };
        let event = AutonomousProgressEvent {
            goal_id: self.goal_id.clone(),
            event_type: event_type.to_string(),
            round,
            message: message.into(),
            slice_id,
            candidate_id,
            result_record_id,
            promoted_so_far,
            spawns_used,
            payload_json: payload.to_string(),
            timestamp: now_rfc3339(),
        };
        let _ = tx.send(event).await;
    }
}

struct ParsedDiscoveryOutput {
    occurrences: Vec<Value>,
    dead_ends: Vec<(String, String)>,
}

struct ParsedEvalOutput {
    is_relevant: bool,
    credibility_score: f64,
    verdict: String,
    notes: String,
    follow_up_needed: bool,
    follow_up_questions: Vec<String>,
    sources: Vec<String>,
}

struct ParsedJudgeOutput {
    verdict: String,
    summary: String,
    coverage_notes: Vec<String>,
    new_slices: Vec<WorkSlice>,
}

struct DiscoveryTaskResult {
    slice_id: String,
    slice_label: String,
    slice_query_focus: String,
    outcome: Result<ParsedDiscoveryOutput, AgentError>,
}

struct EvalTaskResult {
    candidate_id: String,
    evaluated: bool,
    rejected: bool,
    error: Option<AgentError>,
    persistence_error: Option<AgentError>,
}

struct EnrichTaskResult {
    candidate_id: String,
    enriched: bool,
    error: Option<AgentError>,
    persistence_error: Option<AgentError>,
}

struct PromoteTaskResult {
    candidate: CandidateOccurrence,
    record_id: Option<String>,
    verified: bool,
    verdict: Option<String>,
    verification_entry: Option<VerificationEntry>,
    promoted: bool,
    rejected: bool,
    error: Option<String>,
}

/// Metadata and merged configuration produced when initializing an autonomous research goal
/// checkpoint prior to spawning background execution.
#[derive(Debug, Clone)]
pub struct InitializedAutonomousGoal {
    pub goal_id: String,
    pub status: String,
    pub result_table: String,
    pub candidates_table: String,
    pub state_table: String,
    pub merged_cfg: AutonomousGoalConfig,
}

struct ResolvedGoalInputs {
    topics_table: String,
    normalized_topic_slug: Option<String>,
    stored_topic: Option<ResearchTopicRecord>,
    merged_cfg: AutonomousGoalConfig,
    goal: String,
    result_table: String,
    candidates_table: String,
    state_table: String,
    topic: TopicProfile,
}

/// Closed-loop Qoder-style autonomous research engine coordinating planning, parallel discovery,
/// deduplication, credibility evaluation, deep enrichment, independent verification, promotion,
/// and fresh-eyes convergence judging with persistent SurrealDB checkpointing.
#[derive(Clone)]
pub struct AutonomousResearchEngine {
    config: Arc<AppConfig>,
    db: Arc<AppDb>,
    executor: Arc<dyn RoleExecutor>,
}

impl AutonomousResearchEngine {
    /// Creates a new [`AutonomousResearchEngine`] backed by the default [`LlmRoleExecutor`].
    pub fn new(config: Arc<AppConfig>, db: Arc<AppDb>) -> Self {
        let executor = Arc::new(LlmRoleExecutor::new(Arc::clone(&config)));
        Self {
            config,
            db,
            executor,
        }
    }

    /// Replaces the [`RoleExecutor`] (e.g. with a deterministic mock executor for tests).
    pub fn with_executor(mut self, executor: Arc<dyn RoleExecutor>) -> Self {
        self.executor = executor;
        self
    }

    /// Loads the persisted [`GoalStateRecord`] for `goal_id` from `state_table`.
    pub async fn get_status(
        &self,
        state_table: &str,
        goal_id: &str,
    ) -> Result<Option<GoalStateRecord>, AgentError> {
        let state_table = state_table.trim();
        let goal_id = goal_id.trim();
        if state_table.is_empty() {
            return Err(AgentError::Config("state_table must not be empty".into()));
        }
        if goal_id.is_empty() {
            return Err(AgentError::Config("goal_id must not be empty".into()));
        }
        format_surreal_ident(state_table).map_err(AgentError::Config)?;
        load_goal_state(&self.db, state_table, goal_id)
            .await
            .map_err(db_err_to_agent)
    }

    async fn resolve_goal_inputs(
        &self,
        goal_cfg: &AutonomousGoalConfig,
    ) -> Result<ResolvedGoalInputs, AgentError> {
        let topics_table = non_empty_trimmed(goal_cfg.topics_table.as_deref())
            .unwrap_or_else(|| DEFAULT_TOPICS_TABLE.to_string());
        format_surreal_ident(&topics_table).map_err(AgentError::Config)?;

        let normalized_topic_slug = match non_empty_trimmed(goal_cfg.topic.as_deref()) {
            Some(raw_topic) => {
                Some(normalize_and_validate_topic_name(&raw_topic).map_err(AgentError::Config)?)
            }
            None => None,
        };

        let stored_topic = match normalized_topic_slug.as_deref() {
            Some(slug) => get_research_topic(&self.db, &topics_table, slug)
                .await
                .map_err(db_err_to_agent)?,
            None => None,
        };

        let mut merged_cfg = goal_cfg.clone();
        if let Some(ref slug) = normalized_topic_slug {
            merged_cfg.topic = Some(slug.clone());
        }
        if let Some(ref stored) = stored_topic {
            if merged_cfg.goal.trim().is_empty() {
                merged_cfg.goal = stored.goal.clone();
            }
            if merged_cfg.result_table.trim().is_empty() {
                merged_cfg.result_table = stored.result_table.clone();
            }
            if non_empty_trimmed(merged_cfg.candidates_table.as_deref()).is_none()
                && !stored.candidates_table.trim().is_empty()
            {
                merged_cfg.candidates_table = Some(stored.candidates_table.clone());
            }
            if non_empty_trimmed(merged_cfg.state_table.as_deref()).is_none()
                && !stored.state_table.trim().is_empty()
            {
                merged_cfg.state_table = Some(stored.state_table.clone());
            }
            if non_empty_trimmed(merged_cfg.result_table_ddl.as_deref()).is_none() {
                merged_cfg.result_table_ddl = stored.result_table_ddl.clone();
            }
            if non_empty_trimmed(merged_cfg.candidates_table_ddl.as_deref()).is_none() {
                merged_cfg.candidates_table_ddl = stored.candidates_table_ddl.clone();
            }
            if non_empty_trimmed(merged_cfg.state_table_ddl.as_deref()).is_none() {
                merged_cfg.state_table_ddl = stored.state_table_ddl.clone();
            }
            if merged_cfg.omit_fields.is_empty() && !stored.omit_fields.is_empty() {
                merged_cfg.omit_fields = stored.omit_fields.clone();
            }
            if non_empty_trimmed(merged_cfg.region.as_deref()).is_none() {
                merged_cfg.region = stored.region.clone();
            }
            if non_empty_trimmed(merged_cfg.interval.as_deref()).is_none() {
                merged_cfg.interval = stored.default_interval.clone();
            }
            if non_empty_trimmed(merged_cfg.description.as_deref()).is_none()
                && !stored.description.trim().is_empty()
            {
                merged_cfg.description = Some(stored.description.clone());
            }
            if non_empty_trimmed(merged_cfg.discovery_guidance.as_deref()).is_none() {
                merged_cfg.discovery_guidance = stored.discovery_guidance.clone();
            }
            if merged_cfg.evaluation_criteria.is_empty() && !stored.evaluation_criteria.is_empty() {
                merged_cfg.evaluation_criteria = stored.evaluation_criteria.clone();
            }
            if merged_cfg.enrichment_objectives.is_empty()
                && !stored.enrichment_objectives.is_empty()
            {
                merged_cfg.enrichment_objectives = stored.enrichment_objectives.clone();
            }
            if merged_cfg.recommended_result_fields.is_empty()
                && !stored.recommended_result_fields.is_empty()
            {
                merged_cfg.recommended_result_fields = stored.recommended_result_fields.clone();
            }
        }

        let goal = merged_cfg.goal.trim().to_string();
        if goal.is_empty() {
            return Err(AgentError::Config("goal must not be empty".into()));
        }
        let result_table = merged_cfg.result_table.trim().to_string();
        if result_table.is_empty() {
            return Err(AgentError::Config("result_table must not be empty".into()));
        }
        let candidates_table = non_empty_trimmed(merged_cfg.candidates_table.as_deref())
            .unwrap_or_else(|| default_candidates_table(&result_table));
        let state_table = non_empty_trimmed(merged_cfg.state_table.as_deref())
            .unwrap_or_else(|| default_state_table(&result_table));

        format_surreal_ident(&result_table).map_err(AgentError::Config)?;
        format_surreal_ident(&candidates_table).map_err(AgentError::Config)?;
        format_surreal_ident(&state_table).map_err(AgentError::Config)?;

        let topic = resolve_topic_profile_from_inputs(
            normalized_topic_slug.as_deref(),
            stored_topic.as_ref(),
            merged_cfg.description.as_deref(),
            merged_cfg.discovery_guidance.as_deref(),
            &merged_cfg.evaluation_criteria,
            &merged_cfg.enrichment_objectives,
            &merged_cfg.recommended_result_fields,
        );

        Ok(ResolvedGoalInputs {
            topics_table,
            normalized_topic_slug,
            stored_topic,
            merged_cfg,
            goal,
            result_table,
            candidates_table,
            state_table,
            topic,
        })
    }

    /// Validates goal inputs, ensures staging tables exist, and persists an initial `"running"`
    /// checkpoint in `state_table` so non-blocking callers can return `goal_id` immediately
    /// before spawning [`Self::run`] in a detached background task.
    pub async fn initialize_goal(
        &self,
        goal_cfg: &AutonomousGoalConfig,
    ) -> Result<InitializedAutonomousGoal, AgentError> {
        let mut resolved = self.resolve_goal_inputs(goal_cfg).await?;

        ensure_staging_tables(
            &self.db,
            &resolved.candidates_table,
            resolved.merged_cfg.candidates_table_ddl.as_deref(),
            &resolved.state_table,
            resolved.merged_cfg.state_table_ddl.as_deref(),
        )
        .await
        .map_err(db_err_to_agent)?;

        let max_rounds = resolved.merged_cfg.max_rounds.max(1);
        let state = self
            .init_or_resume_state(
                &resolved.merged_cfg,
                &resolved.goal,
                &resolved.topic.canonical_name,
                &resolved.result_table,
                &resolved.candidates_table,
                &resolved.state_table,
                max_rounds,
            )
            .await?;

        save_goal_state(&self.db, &resolved.state_table, &state)
            .await
            .map_err(db_err_to_agent)?;

        let goal_id = state.goal_id;
        let status = state.status.as_str().to_string();
        resolved.merged_cfg.resume_goal_id = Some(goal_id.clone());

        Ok(InitializedAutonomousGoal {
            goal_id,
            status,
            result_table: resolved.result_table,
            candidates_table: resolved.candidates_table,
            state_table: resolved.state_table,
            merged_cfg: resolved.merged_cfg,
        })
    }

    /// Marks a persisted goal checkpoint as `failed` if it is still `running`.
    /// Used by detached background runners so polling clients observe terminal errors.
    pub async fn mark_goal_failed_if_running(
        &self,
        state_table: &str,
        goal_id: &str,
        reason: &str,
    ) {
        match load_goal_state(&self.db, state_table, goal_id).await {
            Ok(Some(mut state)) if state.status == GoalStatus::Running => {
                state.status = GoalStatus::Failed;
                state.stop_reason = reason.to_string();
                state.updated_at = now_rfc3339();
                if let Err(err) = save_goal_state(&self.db, state_table, &state).await {
                    tracing::warn!(
                        goal_id = %goal_id,
                        state_table = %state_table,
                        error = %err,
                        "Failed to checkpoint failed goal state"
                    );
                }
            }
            Ok(_) => {}
            Err(err) => {
                tracing::warn!(
                    goal_id = %goal_id,
                    state_table = %state_table,
                    error = %err,
                    "Failed to reload goal state when marking background failure"
                );
            }
        }
    }

    /// Executes a closed-loop autonomous goal-driven research run.
    pub async fn run(
        &self,
        goal_cfg: &AutonomousGoalConfig,
        options: &AgentRunOptions,
        event_tx: Option<mpsc::Sender<AutonomousProgressEvent>>,
    ) -> Result<AutonomousGoalReport, AgentError> {
        let timeout_secs = goal_cfg
            .timeout_secs
            .or(self.config.research.default_timeout_secs)
            .filter(|&s| s > 0);
        let active_state: Arc<Mutex<Option<(String, GoalStateRecord)>>> =
            Arc::new(Mutex::new(None));

        let fut = self.run_inner(goal_cfg, options, event_tx, Arc::clone(&active_state));

        if let Some(secs) = timeout_secs {
            let duration = Duration::from_secs(secs);
            match tokio::time::timeout(duration, fut).await {
                Ok(res) => res,
                Err(_) => {
                    let checkpoint = active_state.lock().await.clone();
                    if let Some((state_table, mut state)) = checkpoint {
                        state.status = GoalStatus::StoppedTimeout;
                        state.stop_reason = format!("Timed out after {secs}s");
                        state.updated_at = now_rfc3339();
                        if let Err(err) = save_goal_state(&self.db, &state_table, &state).await {
                            tracing::warn!(
                                goal_id = %state.goal_id,
                                error = %err,
                                "Failed to checkpoint timed-out goal state"
                            );
                        }
                    }
                    Err(AgentError::Timeout(duration))
                }
            }
        } else {
            fut.await
        }
    }

    async fn run_inner(
        &self,
        goal_cfg: &AutonomousGoalConfig,
        options: &AgentRunOptions,
        event_tx: Option<mpsc::Sender<AutonomousProgressEvent>>,
        active_state: Arc<Mutex<Option<(String, GoalStateRecord)>>>,
    ) -> Result<AutonomousGoalReport, AgentError> {
        let started_at = Instant::now();
        let resolved = self.resolve_goal_inputs(goal_cfg).await?;
        let topics_table = resolved.topics_table;
        let normalized_topic_slug = resolved.normalized_topic_slug;
        let stored_topic = resolved.stored_topic;
        let goal_cfg = &resolved.merged_cfg;
        let goal = resolved.goal;
        let result_table = resolved.result_table;
        let candidates_table = resolved.candidates_table;
        let state_table = resolved.state_table;
        let topic = resolved.topic;

        if goal_cfg.save_topic
            && let Some(ref topic_slug) = normalized_topic_slug
        {
            ensure_topics_table(&self.db, &topics_table)
                .await
                .map_err(db_err_to_agent)?;
            let now = now_rfc3339();
            let topic_rec = ResearchTopicRecord {
                topic: topic_slug.clone(),
                goal: goal.clone(),
                description: topic.description.clone(),
                result_table: result_table.clone(),
                candidates_table: candidates_table.clone(),
                state_table: state_table.clone(),
                result_table_ddl: non_empty_trimmed(goal_cfg.result_table_ddl.as_deref()),
                candidates_table_ddl: non_empty_trimmed(goal_cfg.candidates_table_ddl.as_deref()),
                state_table_ddl: non_empty_trimmed(goal_cfg.state_table_ddl.as_deref()),
                omit_fields: goal_cfg.omit_fields.clone(),
                discovery_guidance: Some(topic.discovery_guidance.clone()),
                evaluation_criteria: topic.evaluation_criteria.clone(),
                enrichment_objectives: topic.enrichment_objectives.clone(),
                recommended_result_fields: topic.recommended_result_fields.clone(),
                region: non_empty_trimmed(goal_cfg.region.as_deref()),
                default_interval: non_empty_trimmed(goal_cfg.interval.as_deref()),
                min_credibility_score: Some(goal_cfg.min_credibility_score),
                require_verification: Some(goal_cfg.require_verification),
                enable_enrichment: Some(goal_cfg.enable_enrichment),
                auto_define_verification_fields: Some(goal_cfg.auto_define_verification_fields),
                enabled: goal_cfg.topic_enabled,
                initial_start_date: non_empty_trimmed(goal_cfg.start_date.as_deref()),
                last_covered_date: None,
                last_run_at: None,
                last_goal_id: None,
                last_run_status: None,
                total_runs: 0,
                total_promoted_records: 0,
                created_at: now.clone(),
                updated_at: now,
            };
            upsert_research_topic(&self.db, &topics_table, &topic_rec)
                .await
                .map_err(db_err_to_agent)?;
        }

        let registry = build_autonomous_role_registry(
            &goal_cfg.custom_roles,
            goal_cfg.audit_provider.as_deref(),
            goal_cfg.audit_model.as_deref(),
        );

        // Share ONE ExhaustedModelTracker and ONE EvidenceLedger across the entire run.
        let exhausted_tracker = options.exhausted_models.clone().unwrap_or_default();
        let evidence_ledger = options.evidence_ledger.clone().unwrap_or_default();
        let mut base_options = options.clone();
        base_options.exhausted_models = Some(exhausted_tracker);
        base_options.evidence_ledger = Some(evidence_ledger.clone());
        base_options.verify_citations = goal_cfg.verify_citations && options.verify_citations;

        let target_field_names = self
            .prepare_result_table(goal_cfg, &result_table, &goal)
            .await?;

        ensure_staging_tables(
            &self.db,
            &candidates_table,
            goal_cfg.candidates_table_ddl.as_deref(),
            &state_table,
            goal_cfg.state_table_ddl.as_deref(),
        )
        .await
        .map_err(db_err_to_agent)?;

        let max_rounds = goal_cfg.max_rounds.max(1);
        let mut state = self
            .init_or_resume_state(
                goal_cfg,
                &goal,
                &topic.canonical_name,
                &result_table,
                &candidates_table,
                &state_table,
                max_rounds,
            )
            .await?;

        let dead_ends_context = if goal_cfg.ledger_enabled {
            self.load_past_dead_ends(&topic.canonical_name, &mut state)
                .await
        } else {
            String::new()
        };

        let skills_context = self.load_preloaded_skills(&goal_cfg.preload_skills).await?;
        let shared_context =
            build_shared_context(&topic, goal_cfg, &dead_ends_context, &skills_context);

        save_goal_state(&self.db, &state_table, &state)
            .await
            .map_err(db_err_to_agent)?;
        *active_state.lock().await = Some((state_table.clone(), state.clone()));

        let emitter = EmitContext {
            tx: event_tx.as_ref(),
            goal_id: state.goal_id.clone(),
        };
        emitter
            .emit(
                "goal_started",
                state.current_round,
                format!(
                    "Started autonomous research goal '{}' (topic: {})",
                    state.goal_id, topic.canonical_name
                ),
                None,
                None,
                None,
                state.promoted_count,
                state.total_spawns_used,
                json!({
                    "topic": topic.canonical_name,
                    "result_table": result_table,
                    "candidates_table": candidates_table,
                    "state_table": state_table,
                    "resumed": non_empty_trimmed(goal_cfg.resume_goal_id.as_deref()).is_some(),
                }),
            )
            .await;

        // Planning phase if no slices exist yet.
        if state.slices.is_empty() {
            let slices = self
                .build_initial_plan(
                    goal_cfg,
                    &topic,
                    &registry,
                    &base_options,
                    &shared_context,
                    &mut state,
                )
                .await?;
            state.slices = slices;
            state.updated_at = now_rfc3339();
            save_goal_state(&self.db, &state_table, &state)
                .await
                .map_err(db_err_to_agent)?;
            *active_state.lock().await = Some((state_table.clone(), state.clone()));

            emitter
                .emit(
                    "plan_created",
                    state.current_round,
                    format!("Created {} work slice(s)", state.slices.len()),
                    None,
                    None,
                    None,
                    state.promoted_count,
                    state.total_spawns_used,
                    json!({ "slice_count": state.slices.len() }),
                )
                .await;
        }

        let semaphore = Arc::new(Semaphore::new(goal_cfg.max_parallel.max(1) as usize));
        let mut rounds_summary = Vec::new();
        let mut consecutive_zero_yield_rounds = 0u32;

        // Bounded multi-round execution loop.
        for round in (state.current_round + 1)..=max_rounds {
            let round_started = Instant::now();
            let mut budget = SpawnBudget::new(
                goal_cfg.max_spawns_per_round,
                state.total_spawns_used,
                goal_cfg.max_total_spawns,
            );
            let round_spawns_start = state.total_spawns_used;

            emitter
                .emit(
                    "round_started",
                    round,
                    format!("Starting round {round}/{max_rounds}"),
                    None,
                    None,
                    None,
                    state.promoted_count,
                    state.total_spawns_used,
                    json!({
                        "pending_slices": count_pending_slices(&state.slices),
                        "round": round,
                        "max_rounds": max_rounds,
                    }),
                )
                .await;

            // Stage A — Parallel Discovery.
            let (slices_processed, round_discovered, round_duplicates) = self
                .run_discovery_stage(
                    round,
                    goal_cfg,
                    &topic,
                    &registry,
                    &base_options,
                    &evidence_ledger,
                    &shared_context,
                    &candidates_table,
                    &state_table,
                    &mut state,
                    &mut budget,
                    &semaphore,
                    &emitter,
                )
                .await?;
            state.total_spawns_used = budget.total_used;
            *active_state.lock().await = Some((state_table.clone(), state.clone()));

            // Stage B — Parallel Credibility Evaluation.
            let (round_evaluated, mut round_rejected) = self
                .run_evaluation_stage(
                    round,
                    goal_cfg,
                    &topic,
                    &registry,
                    &base_options,
                    &evidence_ledger,
                    &shared_context,
                    &candidates_table,
                    &state,
                    &mut budget,
                    &semaphore,
                    &emitter,
                )
                .await?;
            state.total_spawns_used = budget.total_used;

            // Stage C — Parallel Deep Enrichment.
            let round_enriched = if goal_cfg.enable_enrichment {
                let count = self
                    .run_enrichment_stage(
                        round,
                        goal_cfg,
                        &topic,
                        &registry,
                        &base_options,
                        &evidence_ledger,
                        &shared_context,
                        &candidates_table,
                        &state,
                        &mut budget,
                        &semaphore,
                        &emitter,
                    )
                    .await?;
                state.total_spawns_used = budget.total_used;
                count
            } else {
                0
            };

            // Stage D — Schema Mapping, Independent Verification & Promotion.
            let (round_verified, round_promoted, promo_rejected) = self
                .run_promotion_stage(
                    round,
                    goal_cfg,
                    &topic,
                    &registry,
                    &base_options,
                    &evidence_ledger,
                    &shared_context,
                    &candidates_table,
                    &result_table,
                    &target_field_names,
                    &state,
                    &mut budget,
                    &semaphore,
                    &emitter,
                )
                .await?;
            round_rejected += promo_rejected;
            state.total_spawns_used = budget.total_used;
            state.verified_count += round_verified;

            // Stage E — Refresh counters & Goal Convergence Judge.
            self.refresh_state_counters(&candidates_table, &mut state)
                .await?;
            state.current_round = round;

            let (judge_verdict, judge_summary, new_slices_added) = self
                .run_judge_stage(
                    round,
                    goal_cfg,
                    &topic,
                    &registry,
                    &base_options,
                    &mut state,
                    &mut budget,
                )
                .await;
            state.total_spawns_used = budget.total_used;

            if round_promoted == 0 && new_slices_added == 0 {
                consecutive_zero_yield_rounds += 1;
            } else {
                consecutive_zero_yield_rounds = 0;
            }

            let pending_after_judge = count_pending_slices(&state.slices);
            let round_spawns_used = state.total_spawns_used.saturating_sub(round_spawns_start);

            let round_summary = AutonomousRoundSummary {
                round,
                slices_processed,
                candidates_discovered: round_discovered,
                duplicates_merged: round_duplicates,
                candidates_evaluated: round_evaluated,
                candidates_enriched: round_enriched,
                records_verified: round_verified,
                records_promoted: round_promoted,
                records_rejected: round_rejected,
                spawns_used: round_spawns_used,
                judge_verdict: judge_verdict.clone(),
                judge_summary: judge_summary.clone(),
                duration_ms: round_started.elapsed().as_millis() as u64,
            };
            rounds_summary.push(round_summary.clone());

            state.updated_at = now_rfc3339();
            save_goal_state(&self.db, &state_table, &state)
                .await
                .map_err(db_err_to_agent)?;
            *active_state.lock().await = Some((state_table.clone(), state.clone()));

            emitter
                .emit(
                    "round_completed",
                    round,
                    format!(
                        "Round {round} complete: promoted={round_promoted}, rejected={round_rejected}, judge={judge_verdict}"
                    ),
                    None,
                    None,
                    None,
                    state.promoted_count,
                    state.total_spawns_used,
                    serde_json::to_value(&round_summary).unwrap_or_else(|_| json!({})),
                )
                .await;

            // Convergence / stop checks.
            let target_met = goal_cfg
                .min_records_target
                .is_none_or(|t| state.promoted_count >= t);

            if judge_verdict == "converged" && pending_after_judge == 0 && target_met {
                state.status = GoalStatus::Converged;
                state.stop_reason = format!("Judge converged after round {round}");
                break;
            }
            if pending_after_judge == 0 && round_promoted == 0 && new_slices_added == 0 {
                state.status = GoalStatus::Converged;
                state.stop_reason =
                    format!("All slices processed with no new promotions after round {round}");
                break;
            }
            if consecutive_zero_yield_rounds >= goal_cfg.max_zero_yield_rounds.max(1)
                && pending_after_judge == 0
            {
                state.status = GoalStatus::Converged;
                state.stop_reason = format!(
                    "Reached {consecutive_zero_yield_rounds} consecutive zero-yield rounds with no pending slices"
                );
                break;
            }
            if budget.total_exhausted() {
                state.status = GoalStatus::StoppedBudget;
                state.stop_reason = format!(
                    "Exhausted total spawn budget ({}/{})",
                    state.total_spawns_used, goal_cfg.max_total_spawns
                );
                break;
            }
        }

        // Finalize status.
        if state.status == GoalStatus::Running {
            if state.total_spawns_used >= goal_cfg.max_total_spawns {
                state.status = GoalStatus::StoppedBudget;
                state.stop_reason = format!(
                    "Exhausted total spawn budget ({}/{})",
                    state.total_spawns_used, goal_cfg.max_total_spawns
                );
            } else {
                state.status = GoalStatus::StoppedMaxRounds;
                state.stop_reason = format!("Reached max_rounds ({max_rounds})");
            }
        }

        self.refresh_state_counters(&candidates_table, &mut state)
            .await?;
        let (verified_sources, unverified_sources) = self
            .collect_source_summary(&candidates_table, &state.goal_id)
            .await?;

        state.updated_at = now_rfc3339();
        save_goal_state(&self.db, &state_table, &state)
            .await
            .map_err(db_err_to_agent)?;
        *active_state.lock().await = Some((state_table.clone(), state.clone()));

        if (stored_topic.is_some() || goal_cfg.save_topic)
            && let Some(ref topic_slug) = normalized_topic_slug
        {
            let covered_end_date = if state.status == GoalStatus::Converged {
                match non_empty_trimmed(goal_cfg.end_date.as_deref()) {
                    Some(raw_end) => parse_flexible_date(&raw_end, true)
                        .ok()
                        .map(|d| d.format("%Y-%m-%d").to_string()),
                    None => Some(
                        chrono::Utc::now()
                            .date_naive()
                            .format("%Y-%m-%d")
                            .to_string(),
                    ),
                }
            } else {
                None
            };
            if let Err(err) = update_research_topic_run_watermark(
                &self.db,
                &topics_table,
                topic_slug,
                &state.goal_id,
                state.status.as_str(),
                covered_end_date.as_deref(),
                state.promoted_count,
            )
            .await
            {
                tracing::warn!(
                    topic = %topic_slug,
                    goal_id = %state.goal_id,
                    error = %err,
                    "Failed to update research topic run watermark"
                );
            }
        }

        if goal_cfg.cleanup_temp_tables && state.status == GoalStatus::Converged {
            cleanup_goal_temp_data(&self.db, &candidates_table, &state_table, &state.goal_id)
                .await
                .map_err(db_err_to_agent)?;
        }

        let total_duration_ms = started_at.elapsed().as_millis() as u64;
        let ledger_run_id = if goal_cfg.ledger_enabled {
            let run_id = next_unique_id("auton");
            let entry = ResearchRunEntry {
                run_id: run_id.clone(),
                objective: goal.clone(),
                target_table: Some(result_table.clone()),
                manager_model: options
                    .model
                    .clone()
                    .unwrap_or_else(|| self.config.model.clone()),
                provider: options
                    .provider
                    .clone()
                    .unwrap_or_else(|| self.config.provider.to_string()),
                spawned_count: u64::from(state.total_spawns_used),
                records_count: state.promoted_count,
                verified_urls: verified_sources.clone(),
                dropped_urls: unverified_sources.clone(),
                fresh_eyes_verdict: rounds_summary.last().map(|r| r.judge_verdict.clone()),
                summary: state.stop_reason.clone(),
                success: state.status == GoalStatus::Converged,
                duration_ms: total_duration_ms,
                created_at: now_rfc3339(),
            };
            match record_research_run(&self.db, &entry)
                .await
                .map_err(|e| e.to_string())
            {
                Ok(()) => Some(run_id),
                Err(err) => {
                    tracing::warn!(goal_id = %state.goal_id, error = %err, "Failed to record research ledger run");
                    None
                }
            }
        } else {
            None
        };

        let preview_rows = fetch_result_rows_preview(&self.db, &result_table, RESULT_PREVIEW_LIMIT)
            .await
            .unwrap_or_default();
        let result_data_json =
            serde_json::to_string(&preview_rows).unwrap_or_else(|_| "[]".to_string());

        emitter
            .emit(
                "goal_completed",
                state.current_round,
                format!(
                    "Goal '{}' finished with status '{}': promoted={}, rejected={}",
                    state.goal_id,
                    state.status.as_str(),
                    state.promoted_count,
                    state.rejected_count
                ),
                None,
                None,
                None,
                state.promoted_count,
                state.total_spawns_used,
                json!({
                    "status": state.status.as_str(),
                    "stop_reason": state.stop_reason,
                    "promoted": state.promoted_count,
                    "rejected": state.rejected_count,
                }),
            )
            .await;

        Ok(AutonomousGoalReport {
            goal_id: state.goal_id,
            status: state.status.as_str().to_string(),
            result_table,
            candidates_table,
            state_table,
            topic: topic.canonical_name,
            rounds_completed: state.current_round,
            total_spawns_used: state.total_spawns_used,
            total_discovered: state.discovered_count,
            total_evaluated: state.evaluated_count,
            total_enriched: state.enriched_count,
            total_verified: state.verified_count,
            total_promoted: state.promoted_count,
            total_rejected: state.rejected_count,
            stop_reason: state.stop_reason,
            rounds: rounds_summary,
            verified_sources,
            unverified_sources,
            result_data_json,
            total_duration_ms,
            ledger_run_id,
        })
    }

    /// Re-verifies existing records in `verify_cfg.result_table`, appending a new verification
    /// timestamp and audit entry on every pass.
    pub async fn verify_entries(
        &self,
        verify_cfg: &VerifyEntriesConfig,
        options: &AgentRunOptions,
    ) -> Result<VerifyEntriesReport, AgentError> {
        let started_at = Instant::now();
        let result_table = verify_cfg.result_table.trim().to_string();
        if result_table.is_empty() {
            return Err(AgentError::Config("result_table must not be empty".into()));
        }
        format_surreal_ident(&result_table).map_err(AgentError::Config)?;

        if verify_cfg.auto_define_verification_fields {
            ensure_result_verification_fields(&self.db, &result_table, true)
                .await
                .map_err(db_err_to_agent)?;
        }

        let allowed_fields = match get_table_schema_summary(&*self.db, &result_table)
            .await
            .map_err(|e| e.to_string())
        {
            Ok(summary) => summary.field_names,
            Err(err) if err.contains("does not exist") => Vec::new(),
            Err(err) => return Err(AgentError::Execution(err)),
        };

        let records = query_result_entries_for_verification(
            &self.db,
            &result_table,
            &verify_cfg.record_ids,
            verify_cfg.unverified_only,
            verify_cfg.reverify_older_than_days,
            verify_cfg.status_filter.as_deref(),
            verify_cfg.limit,
        )
        .await
        .map_err(db_err_to_agent)?;

        let registry = build_autonomous_role_registry(
            &[],
            verify_cfg.audit_provider.as_deref(),
            verify_cfg.audit_model.as_deref(),
        );
        let verifier_spec = registry
            .get_by_name("record_verifier")
            .cloned()
            .ok_or_else(|| AgentError::RoleNotFound("record_verifier".into()))?;

        let shared_tracker = options.exhausted_models.clone().unwrap_or_default();
        let topic = match non_empty_trimmed(verify_cfg.topic.as_deref()) {
            Some(raw_topic) => {
                let stored = match normalize_and_validate_topic_name(&raw_topic) {
                    Ok(slug) => get_research_topic(&self.db, DEFAULT_TOPICS_TABLE, &slug)
                        .await
                        .ok()
                        .flatten(),
                    Err(_) => None,
                };
                Some(resolve_topic_profile_from_inputs(
                    Some(&raw_topic),
                    stored.as_ref(),
                    None,
                    None,
                    &verify_cfg.verification_criteria,
                    &[],
                    &[],
                ))
            }
            None => None,
        };
        let semaphore = Arc::new(Semaphore::new(verify_cfg.max_parallel.max(1) as usize));
        let total = records.len();

        let mut join_set = JoinSet::new();
        for (idx, record) in records.into_iter().enumerate() {
            let db = Arc::clone(&self.db);
            let executor = Arc::clone(&self.executor);
            let semaphore = Arc::clone(&semaphore);
            let spec = verifier_spec.clone();
            let table_name = result_table.clone();
            let allowed_fields = allowed_fields.clone();
            let allow_enrichment = verify_cfg.allow_record_enrichment;
            let verify_citations = verify_cfg.verify_citations && options.verify_citations;
            let goal_context = verify_cfg.goal_context.clone();
            let criteria = if !verify_cfg.verification_criteria.is_empty() {
                verify_cfg.verification_criteria.clone()
            } else {
                topic
                    .as_ref()
                    .map(|t| t.evaluation_criteria.clone())
                    .unwrap_or_default()
            };
            let topic_desc = topic
                .as_ref()
                .map(|t| t.canonical_name.clone())
                .unwrap_or_default();

            // Fresh EvidenceLedger per record so one record's URLs cannot validate another's.
            let record_ledger = EvidenceLedger::new();
            let mut rec_options = options.clone();
            rec_options.exhausted_models = Some(shared_tracker.clone());
            rec_options.evidence_ledger = Some(record_ledger.clone());
            rec_options.verify_citations = verify_citations;

            join_set.spawn(async move {
                let Ok(_permit) = semaphore.acquire_owned().await else {
                    return (
                        idx,
                        VerifiedEntryReport {
                            record_id: String::new(),
                            verdict: "unverifiable".to_string(),
                            credibility_score: 0.0,
                            verified_at: now_rfc3339(),
                            verification_count: 0,
                            verification_dates: Vec::new(),
                            explanation: String::new(),
                            sources: Vec::new(),
                            unverified_sources: Vec::new(),
                            db_updated: false,
                            success: false,
                            error: Some("Verification semaphore closed".to_string()),
                        },
                    );
                };

                let record_id = record
                    .get("id")
                    .and_then(extract_record_id_string)
                    .unwrap_or_default();
                if record_id.is_empty() {
                    return (
                        idx,
                        VerifiedEntryReport {
                            record_id,
                            verdict: "unverifiable".to_string(),
                            credibility_score: 0.0,
                            verified_at: now_rfc3339(),
                            verification_count: 0,
                            verification_dates: Vec::new(),
                            explanation: String::new(),
                            sources: Vec::new(),
                            unverified_sources: Vec::new(),
                            db_updated: false,
                            success: false,
                            error: Some("Record missing valid ID".to_string()),
                        },
                    );
                }

                let prompt = build_record_verifier_prompt(
                    &table_name,
                    &record,
                    goal_context.as_deref(),
                    &topic_desc,
                    &criteria,
                    allow_enrichment,
                );
                let req = RoleTaskRequest {
                    role: "record_verifier".to_string(),
                    task: prompt,
                    context: goal_context,
                    model_override: None,
                    provider_override: None,
                };

                let exec_out = match executor.execute_role(&spec, &req, &rec_options).await {
                    Ok(out) => out,
                    Err(err) => {
                        return (
                            idx,
                            VerifiedEntryReport {
                                record_id,
                                verdict: "unverifiable".to_string(),
                                credibility_score: 0.0,
                                verified_at: now_rfc3339(),
                                verification_count: 0,
                                verification_dates: Vec::new(),
                                explanation: String::new(),
                                sources: Vec::new(),
                                unverified_sources: Vec::new(),
                                db_updated: false,
                                success: false,
                                error: Some(err.to_string()),
                            },
                        );
                    }
                };

                let parsed = match parse_verifier_output(
                    &exec_out.output,
                    &exec_out.model_used,
                    &exec_out.provider,
                    &record_ledger,
                    verify_citations,
                    allow_enrichment,
                ) {
                    Ok(p) => p,
                    Err(err) => {
                        return (
                            idx,
                            VerifiedEntryReport {
                                record_id,
                                verdict: "unverifiable".to_string(),
                                credibility_score: 0.0,
                                verified_at: now_rfc3339(),
                                verification_count: 0,
                                verification_dates: Vec::new(),
                                explanation: String::new(),
                                sources: Vec::new(),
                                unverified_sources: Vec::new(),
                                db_updated: false,
                                success: false,
                                error: Some(err.to_string()),
                            },
                        );
                    }
                };

                let (entry, field_updates) = parsed;
                let db_res = record_verification_on_result_entry(
                    &db,
                    &table_name,
                    &record_id,
                    &entry,
                    field_updates.as_ref(),
                    &allowed_fields,
                )
                .await;

                match db_res {
                    Ok(updated_val) => {
                        let verification_dates = updated_val
                            .get("verification_dates")
                            .and_then(|v| v.as_array())
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(|item| {
                                        item.as_str()
                                            .map(str::to_string)
                                            .or_else(|| Some(item.to_string()))
                                    })
                                    .collect()
                            })
                            .unwrap_or_else(|| vec![entry.verified_at.clone()]);
                        let verification_count = updated_val
                            .get("verification_count")
                            .and_then(|v| v.as_u64())
                            .unwrap_or(verification_dates.len() as u64);

                        (
                            idx,
                            VerifiedEntryReport {
                                record_id,
                                verdict: entry.verdict,
                                credibility_score: entry.credibility_score,
                                verified_at: entry.verified_at,
                                verification_count,
                                verification_dates,
                                explanation: entry.notes,
                                sources: entry.sources,
                                unverified_sources: entry.unverified_sources,
                                db_updated: true,
                                success: true,
                                error: None,
                            },
                        )
                    }
                    Err(err) => (
                        idx,
                        VerifiedEntryReport {
                            record_id,
                            verdict: entry.verdict,
                            credibility_score: entry.credibility_score,
                            verified_at: entry.verified_at,
                            verification_count: 0,
                            verification_dates: Vec::new(),
                            explanation: entry.notes,
                            sources: entry.sources,
                            unverified_sources: entry.unverified_sources,
                            db_updated: false,
                            success: false,
                            error: Some(err.to_string()),
                        },
                    ),
                }
            });
        }

        let mut ordered: Vec<Option<VerifiedEntryReport>> = vec![None; total];
        while let Some(joined) = join_set.join_next().await {
            let (idx, report) =
                joined.map_err(|e| AgentError::Execution(format!("Verifier task failed: {e}")))?;
            ordered[idx] = Some(report);
        }

        let entries: Vec<VerifiedEntryReport> = ordered.into_iter().flatten().collect();
        let mut verified_count = 0u64;
        let mut partially_verified_count = 0u64;
        let mut disputed_count = 0u64;
        let mut unverifiable_count = 0u64;
        let mut failed_count = 0u64;

        for e in &entries {
            if !e.success {
                failed_count += 1;
                continue;
            }
            match e.verdict.as_str() {
                "verified" => verified_count += 1,
                "partially_verified" => partially_verified_count += 1,
                "disputed" => disputed_count += 1,
                _ => unverifiable_count += 1,
            }
        }

        Ok(VerifyEntriesReport {
            result_table,
            total_processed: entries.len() as u64,
            verified_count,
            partially_verified_count,
            disputed_count,
            unverifiable_count,
            failed_count,
            entries,
            total_duration_ms: started_at.elapsed().as_millis() as u64,
        })
    }

    /// Runs incremental updates for one or more DB-backed research topics.
    ///
    /// Independent topics targeting distinct `result_table`s execute concurrently up to
    /// `update_cfg.max_parallel_topics`, while topics sharing the same `result_table`
    /// are serialized automatically to avoid write races. Output entries preserve input order.
    pub async fn run_topic_update(
        &self,
        update_cfg: &TopicUpdateConfig,
        options: &AgentRunOptions,
    ) -> Result<TopicUpdateReport, AgentError> {
        let started_at = Instant::now();
        let topics_table = non_empty_trimmed(update_cfg.topics_table.as_deref())
            .unwrap_or_else(|| DEFAULT_TOPICS_TABLE.to_string());
        format_surreal_ident(&topics_table).map_err(AgentError::Config)?;

        let target_end_date = match non_empty_trimmed(update_cfg.target_end_date.as_deref()) {
            Some(raw_end) => parse_flexible_date(&raw_end, true)
                .map_err(AgentError::Config)?
                .format("%Y-%m-%d")
                .to_string(),
            None => chrono::Utc::now()
                .date_naive()
                .format("%Y-%m-%d")
                .to_string(),
        };

        let mut ordered_results: Vec<Option<TopicUpdateEntryReport>> = Vec::new();
        let mut target_topics: Vec<(usize, ResearchTopicRecord)> = Vec::new();
        let mut topics_updated = 0u32;
        let mut topics_skipped = 0u32;
        let mut topics_failed = 0u32;
        let mut total_promoted = 0u64;

        if !update_cfg.topics.is_empty() {
            ordered_results.resize(update_cfg.topics.len(), None);
            for (idx, raw_name) in update_cfg.topics.iter().enumerate() {
                let slug =
                    normalize_and_validate_topic_name(raw_name).map_err(AgentError::Config)?;
                match get_research_topic(&self.db, &topics_table, &slug)
                    .await
                    .map_err(db_err_to_agent)?
                {
                    Some(rec) => target_topics.push((idx, rec)),
                    None => {
                        topics_failed += 1;
                        ordered_results[idx] = Some(TopicUpdateEntryReport {
                            topic: slug.clone(),
                            result_table: String::new(),
                            window_start_date: None,
                            window_end_date: None,
                            previous_covered_date: None,
                            new_covered_date: None,
                            skipped: false,
                            success: false,
                            goal_id: None,
                            status: "not_found".to_string(),
                            records_promoted: 0,
                            records_rejected: 0,
                            duration_ms: 0,
                            message: format!(
                                "Research topic '{slug}' not found in '{topics_table}'"
                            ),
                        });
                    }
                }
            }
        } else if update_cfg.run_all_enabled {
            let found = list_research_topics(&self.db, &topics_table, true)
                .await
                .map_err(db_err_to_agent)?;
            ordered_results.resize(found.len(), None);
            target_topics = found.into_iter().enumerate().collect();
        } else {
            return Err(AgentError::Config(
                "Provide at least one topic or set run_all_enabled = true".into(),
            ));
        }

        let defaults = AutonomousGoalConfig::default();
        struct RunnableTopicJob {
            idx: usize,
            topic: String,
            result_table: String,
            win_start: String,
            win_end: String,
            previous_covered_date: Option<String>,
            goal_cfg: AutonomousGoalConfig,
        }

        let mut table_groups: std::collections::HashMap<String, Vec<RunnableTopicJob>> =
            std::collections::HashMap::new();
        let mut group_order: Vec<String> = Vec::new();

        for (idx, rec) in target_topics {
            let entry_started = Instant::now();
            let previous_covered_date = rec.last_covered_date.clone();

            if !rec.enabled && !update_cfg.force_rerun {
                topics_skipped += 1;
                ordered_results[idx] = Some(TopicUpdateEntryReport {
                    topic: rec.topic.clone(),
                    result_table: rec.result_table,
                    window_start_date: None,
                    window_end_date: None,
                    previous_covered_date: previous_covered_date.clone(),
                    new_covered_date: previous_covered_date,
                    skipped: true,
                    success: true,
                    goal_id: None,
                    status: "disabled".to_string(),
                    records_promoted: 0,
                    records_rejected: 0,
                    duration_ms: entry_started.elapsed().as_millis() as u64,
                    message: format!(
                        "Topic '{}' is disabled (set force_rerun = true to run anyway)",
                        rec.topic
                    ),
                });
                continue;
            }

            let window = match compute_incremental_update_window(
                &rec,
                &target_end_date,
                update_cfg.fallback_start_date.as_deref(),
                update_cfg.overlap_days,
                update_cfg.force_rerun,
            ) {
                Ok(w) => w,
                Err(err) => {
                    topics_failed += 1;
                    ordered_results[idx] = Some(TopicUpdateEntryReport {
                        topic: rec.topic,
                        result_table: rec.result_table,
                        window_start_date: None,
                        window_end_date: None,
                        previous_covered_date: previous_covered_date.clone(),
                        new_covered_date: previous_covered_date,
                        skipped: false,
                        success: false,
                        goal_id: None,
                        status: "failed".to_string(),
                        records_promoted: 0,
                        records_rejected: 0,
                        duration_ms: entry_started.elapsed().as_millis() as u64,
                        message: err,
                    });
                    continue;
                }
            };

            let Some((win_start, win_end)) = window else {
                topics_skipped += 1;
                ordered_results[idx] = Some(TopicUpdateEntryReport {
                    topic: rec.topic,
                    result_table: rec.result_table,
                    window_start_date: None,
                    window_end_date: None,
                    previous_covered_date: previous_covered_date.clone(),
                    new_covered_date: previous_covered_date,
                    skipped: true,
                    success: true,
                    goal_id: None,
                    status: "up_to_date".to_string(),
                    records_promoted: 0,
                    records_rejected: 0,
                    duration_ms: entry_started.elapsed().as_millis() as u64,
                    message: format!("Topic already covered through {target_end_date}"),
                });
                continue;
            };

            let incremental_goal = format!(
                "{}\n\nINCREMENTAL UPDATE WINDOW: Cover occurrences and updates from {win_start} through {win_end} (inclusive). Avoid duplicating records already stored in '{}'.",
                rec.goal.trim(),
                rec.result_table,
            );
            let goal_cfg = AutonomousGoalConfig {
                goal: incremental_goal,
                result_table: rec.result_table.clone(),
                candidates_table: Some(rec.candidates_table.clone()),
                state_table: Some(rec.state_table.clone()),
                topic: Some(rec.topic.clone()),
                topics_table: Some(topics_table.clone()),
                save_topic: false,
                topic_enabled: rec.enabled,
                description: non_empty_trimmed(Some(rec.description.as_str())),
                discovery_guidance: rec.discovery_guidance.clone(),
                recommended_result_fields: rec.recommended_result_fields.clone(),
                result_table_ddl: rec.result_table_ddl.clone(),
                candidates_table_ddl: rec.candidates_table_ddl.clone(),
                state_table_ddl: rec.state_table_ddl.clone(),
                omit_fields: rec.omit_fields.clone(),
                auto_define_verification_fields: rec
                    .auto_define_verification_fields
                    .unwrap_or(defaults.auto_define_verification_fields),
                cleanup_temp_tables: false,
                resume_goal_id: None,
                start_date: Some(win_start.clone()),
                end_date: Some(win_end.clone()),
                interval: non_empty_trimmed(update_cfg.interval_override.as_deref())
                    .or_else(|| rec.default_interval.clone()),
                region: rec.region.clone(),
                evaluation_criteria: rec.evaluation_criteria.clone(),
                enrichment_objectives: rec.enrichment_objectives.clone(),
                max_rounds: update_cfg.max_rounds,
                max_spawns_per_round: update_cfg.max_spawns_per_round,
                max_total_spawns: update_cfg.max_total_spawns,
                max_parallel: update_cfg.max_parallel,
                slices_per_round: update_cfg.slices_per_round,
                max_zero_yield_rounds: update_cfg.max_zero_yield_rounds,
                min_records_target: None,
                min_credibility_score: update_cfg
                    .min_credibility_score
                    .or(rec.min_credibility_score)
                    .unwrap_or(defaults.min_credibility_score),
                require_verification: update_cfg
                    .require_verification
                    .or(rec.require_verification)
                    .unwrap_or(defaults.require_verification),
                enable_enrichment: update_cfg
                    .enable_enrichment
                    .or(rec.enable_enrichment)
                    .unwrap_or(defaults.enable_enrichment),
                fresh_eyes_judge: update_cfg.fresh_eyes_judge,
                audit_provider: update_cfg.audit_provider.clone(),
                audit_model: update_cfg.audit_model.clone(),
                ledger_enabled: update_cfg.ledger_enabled,
                verify_citations: update_cfg.verify_citations,
                timeout_secs: update_cfg.timeout_secs,
                preload_skills: update_cfg.preload_skills.clone(),
                custom_roles: update_cfg.custom_roles.clone(),
            };

            let table_key = rec.result_table.trim().to_ascii_lowercase();
            if !table_groups.contains_key(&table_key) {
                group_order.push(table_key.clone());
            }
            table_groups
                .entry(table_key)
                .or_default()
                .push(RunnableTopicJob {
                    idx,
                    topic: rec.topic,
                    result_table: rec.result_table,
                    win_start,
                    win_end,
                    previous_covered_date,
                    goal_cfg,
                });
        }

        let topic_semaphore = Arc::new(Semaphore::new(
            update_cfg.max_parallel_topics.max(1) as usize
        ));
        let mut join_set = JoinSet::new();

        for table_key in group_order {
            let Some(jobs) = table_groups.remove(&table_key) else {
                continue;
            };
            let engine = self.clone();
            let options = options.clone();
            let topics_table = topics_table.clone();
            let semaphore = Arc::clone(&topic_semaphore);

            join_set.spawn(async move {
                let mut group_outcomes = Vec::with_capacity(jobs.len());
                for job in jobs {
                    let entry_started = Instant::now();
                    let permit = Arc::clone(&semaphore).acquire_owned().await;
                    if permit.is_err() {
                        group_outcomes.push((
                            job.idx,
                            TopicUpdateEntryReport {
                                topic: job.topic,
                                result_table: job.result_table,
                                window_start_date: Some(job.win_start),
                                window_end_date: Some(job.win_end),
                                previous_covered_date: job.previous_covered_date.clone(),
                                new_covered_date: job.previous_covered_date,
                                skipped: false,
                                success: false,
                                goal_id: None,
                                status: "failed".to_string(),
                                records_promoted: 0,
                                records_rejected: 0,
                                duration_ms: entry_started.elapsed().as_millis() as u64,
                                message: "Topic update semaphore closed".to_string(),
                            },
                            false,
                            false,
                            0u64,
                        ));
                        continue;
                    }
                    let _permit = permit.unwrap();

                    match engine.run(&job.goal_cfg, &options, None).await {
                        Ok(report) => {
                            let refreshed =
                                get_research_topic(&engine.db, &topics_table, &job.topic)
                                    .await
                                    .ok()
                                    .flatten();
                            let new_covered_date = refreshed
                                .and_then(|r| r.last_covered_date)
                                .or_else(|| job.previous_covered_date.clone());
                            let converged = report.status == "converged";
                            group_outcomes.push((
                                job.idx,
                                TopicUpdateEntryReport {
                                    topic: job.topic,
                                    result_table: job.result_table,
                                    window_start_date: Some(job.win_start),
                                    window_end_date: Some(job.win_end),
                                    previous_covered_date: job.previous_covered_date,
                                    new_covered_date,
                                    skipped: false,
                                    success: converged,
                                    goal_id: Some(report.goal_id),
                                    status: report.status,
                                    records_promoted: report.total_promoted,
                                    records_rejected: report.total_rejected,
                                    duration_ms: entry_started.elapsed().as_millis() as u64,
                                    message: report.stop_reason,
                                },
                                converged,
                                !converged,
                                report.total_promoted,
                            ));
                        }
                        Err(err) => {
                            group_outcomes.push((
                                job.idx,
                                TopicUpdateEntryReport {
                                    topic: job.topic,
                                    result_table: job.result_table,
                                    window_start_date: Some(job.win_start),
                                    window_end_date: Some(job.win_end),
                                    previous_covered_date: job.previous_covered_date.clone(),
                                    new_covered_date: job.previous_covered_date,
                                    skipped: false,
                                    success: false,
                                    goal_id: None,
                                    status: "failed".to_string(),
                                    records_promoted: 0,
                                    records_rejected: 0,
                                    duration_ms: entry_started.elapsed().as_millis() as u64,
                                    message: err.to_string(),
                                },
                                false,
                                true,
                                0u64,
                            ));
                        }
                    }
                }
                group_outcomes
            });
        }

        while let Some(joined) = join_set.join_next().await {
            let group_outcomes = joined
                .map_err(|e| AgentError::Execution(format!("Topic update task failed: {e}")))?;
            for (idx, entry, is_updated, is_failed, promoted) in group_outcomes {
                if is_updated {
                    topics_updated += 1;
                }
                if is_failed {
                    topics_failed += 1;
                }
                total_promoted = total_promoted.saturating_add(promoted);
                ordered_results[idx] = Some(entry);
            }
        }

        let results: Vec<TopicUpdateEntryReport> = ordered_results.into_iter().flatten().collect();
        let topics_processed = results.len() as u32;
        Ok(TopicUpdateReport {
            topics_table,
            target_end_date,
            topics_processed,
            topics_updated,
            topics_skipped,
            topics_failed,
            total_promoted,
            results,
            total_duration_ms: started_at.elapsed().as_millis() as u64,
        })
    }

    async fn prepare_result_table(
        &self,
        goal_cfg: &AutonomousGoalConfig,
        result_table: &str,
        goal: &str,
    ) -> Result<Vec<String>, AgentError> {
        if let Some(ddl) = non_empty_trimmed(goal_cfg.result_table_ddl.as_deref())
            && should_execute_ddl(&ddl, result_table)
        {
            execute_surrealql(&*self.db, &ddl)
                .await
                .map_err(|e| AgentError::Execution(e.to_string()))?;
        }

        if let Err(err) = set_table_comment(&*self.db, result_table, goal)
            .await
            .map_err(|e| e.to_string())
        {
            tracing::warn!(table = %result_table, error = %err, "Failed to set result table comment");
        }

        ensure_result_verification_fields(
            &self.db,
            result_table,
            goal_cfg.auto_define_verification_fields,
        )
        .await
        .map_err(db_err_to_agent)?;

        let summary = match get_table_schema_summary(&*self.db, result_table)
            .await
            .map_err(|e| e.to_string())
        {
            Ok(s) => s,
            Err(err) if err.contains("does not exist") => return Ok(Vec::new()),
            Err(err) => return Err(AgentError::Execution(err)),
        };

        let omit_set: HashSet<String> = goal_cfg
            .omit_fields
            .iter()
            .map(|f| f.trim().to_ascii_lowercase())
            .filter(|f| !f.is_empty())
            .collect();
        let verification_set: HashSet<&str> = VERIFICATION_FIELD_NAMES.iter().copied().collect();

        let target_fields: Vec<String> = summary
            .field_names
            .into_iter()
            .filter(|name| {
                verification_set.contains(name.as_str())
                    || !omit_set.contains(&name.to_ascii_lowercase())
            })
            .collect();

        Ok(target_fields)
    }

    #[allow(clippy::too_many_arguments)]
    async fn init_or_resume_state(
        &self,
        goal_cfg: &AutonomousGoalConfig,
        goal: &str,
        topic_name: &str,
        result_table: &str,
        candidates_table: &str,
        state_table: &str,
        max_rounds: u32,
    ) -> Result<GoalStateRecord, AgentError> {
        if let Some(resume_id) = non_empty_trimmed(goal_cfg.resume_goal_id.as_deref()) {
            let mut existing = load_goal_state(&self.db, state_table, &resume_id)
                .await
                .map_err(db_err_to_agent)?
                .ok_or_else(|| {
                    AgentError::Config(format!(
                        "Cannot resume: goal '{resume_id}' not found in '{state_table}'"
                    ))
                })?;
            existing.status = GoalStatus::Running;
            existing.stop_reason.clear();
            existing.max_rounds = max_rounds;
            existing.updated_at = now_rfc3339();
            for slice in &mut existing.slices {
                if slice.status == WorkSliceStatus::InProgress {
                    slice.status = WorkSliceStatus::Pending;
                    slice.updated_at = existing.updated_at.clone();
                }
            }
            return Ok(existing);
        }

        let now = now_rfc3339();
        Ok(GoalStateRecord {
            goal_id: next_unique_id("goal"),
            goal: goal.to_string(),
            topic: topic_name.to_string(),
            result_table: result_table.to_string(),
            candidates_table: candidates_table.to_string(),
            state_table: state_table.to_string(),
            status: GoalStatus::Running,
            current_round: 0,
            max_rounds,
            total_spawns_used: 0,
            slices: Vec::new(),
            coverage_notes: Vec::new(),
            dead_ends: Vec::new(),
            discovered_count: 0,
            evaluated_count: 0,
            enriched_count: 0,
            verified_count: 0,
            promoted_count: 0,
            rejected_count: 0,
            stop_reason: String::new(),
            created_at: now.clone(),
            updated_at: now,
        })
    }

    async fn load_past_dead_ends(&self, topic_name: &str, state: &mut GoalStateRecord) -> String {
        let entries = query_dead_ends(&self.db, Some(topic_name), 30)
            .await
            .map_err(|e| e.to_string())
            .unwrap_or_default();
        if entries.is_empty() {
            return String::new();
        }
        let mut lines = Vec::with_capacity(entries.len());
        for entry in entries {
            let line = format!("{} — {}", entry.query, entry.reason);
            lines.push(format!("- {line}"));
            if !state.dead_ends.contains(&line) {
                state.dead_ends.push(line);
            }
        }
        format!("\nPAST DEAD ENDS TO AVOID:\n{}", lines.join("\n"))
    }

    async fn load_preloaded_skills(&self, preload_skills: &[String]) -> Result<String, AgentError> {
        let mut sections = String::new();
        for skill_name in preload_skills {
            let trimmed = skill_name.trim();
            if trimmed.is_empty() {
                continue;
            }
            let skill = get_skill(&self.db, trimmed)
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
        Ok(sections)
    }

    async fn build_initial_plan(
        &self,
        goal_cfg: &AutonomousGoalConfig,
        topic: &TopicProfile,
        registry: &RoleRegistry,
        base_options: &AgentRunOptions,
        shared_context: &str,
        state: &mut GoalStateRecord,
    ) -> Result<Vec<WorkSlice>, AgentError> {
        let start = non_empty_trimmed(goal_cfg.start_date.as_deref());
        let end = non_empty_trimmed(goal_cfg.end_date.as_deref());
        let interval = non_empty_trimmed(goal_cfg.interval.as_deref());

        if let (Some(start_s), Some(end_s), Some(interval_s)) = (start, end, interval) {
            let interval_ty = parse_interval(&interval_s).map_err(AgentError::Config)?;
            let steps = generate_interval_steps(interval_ty, &start_s, &end_s)
                .map_err(AgentError::Config)?;
            let now = now_rfc3339();
            let region = non_empty_trimmed(goal_cfg.region.as_deref());
            let slices = steps
                .into_iter()
                .enumerate()
                .map(|(idx, step)| WorkSlice {
                    slice_id: format!("slice_{:03}", idx + 1),
                    label: step.timeframe_label.clone(),
                    query_focus: format!("{} [{}]", goal_cfg.goal.trim(), step.timeframe_label),
                    start_date: Some(step.start_date),
                    end_date: Some(step.end_date),
                    region_or_scope: region.clone(),
                    status: WorkSliceStatus::Pending,
                    attempts: 0,
                    candidates_found: 0,
                    last_error: None,
                    updated_at: now.clone(),
                })
                .collect();
            return Ok(slices);
        }

        if state.total_spawns_used < goal_cfg.max_total_spawns
            && let Some(spec) = registry.get_by_name("goal_planner")
        {
            state.total_spawns_used += 1;
            let prompt = format!(
                "Decompose this autonomous research goal into orthogonal, non-overlapping WorkSlice JSON objects.\n\
                 GOAL: {}\n\
                 TOPIC: {}\n\
                 DATE RANGE: {:?} to {:?}\n\
                 REGION: {:?}\n\
                 Return ONLY a JSON array where each element has: slice_id, label, query_focus, start_date, end_date, region_or_scope.",
                goal_cfg.goal.trim(),
                topic.canonical_name,
                goal_cfg.start_date,
                goal_cfg.end_date,
                goal_cfg.region,
            );
            let req = RoleTaskRequest {
                role: "goal_planner".to_string(),
                task: prompt,
                context: Some(shared_context.to_string()),
                model_override: None,
                provider_override: None,
            };
            match self.executor.execute_role(spec, &req, base_options).await {
                Ok(out) => {
                    let parsed = parse_work_slices(&out.output, goal_cfg, 1);
                    if !parsed.is_empty() {
                        return Ok(parsed);
                    }
                    tracing::warn!(
                        "goal_planner returned empty/malformed slices; using default single slice"
                    );
                }
                Err(err) => {
                    tracing::warn!(error = %err, "goal_planner failed; falling back to default single slice");
                }
            }
        }

        Ok(vec![WorkSlice {
            slice_id: "slice_001".to_string(),
            label: "full_goal".to_string(),
            query_focus: goal_cfg.goal.trim().to_string(),
            start_date: non_empty_trimmed(goal_cfg.start_date.as_deref()),
            end_date: non_empty_trimmed(goal_cfg.end_date.as_deref()),
            region_or_scope: non_empty_trimmed(goal_cfg.region.as_deref()),
            status: WorkSliceStatus::Pending,
            attempts: 0,
            candidates_found: 0,
            last_error: None,
            updated_at: now_rfc3339(),
        }])
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_discovery_stage(
        &self,
        round: u32,
        goal_cfg: &AutonomousGoalConfig,
        topic: &TopicProfile,
        registry: &RoleRegistry,
        base_options: &AgentRunOptions,
        evidence_ledger: &EvidenceLedger,
        shared_context: &str,
        candidates_table: &str,
        state_table: &str,
        state: &mut GoalStateRecord,
        budget: &mut SpawnBudget,
        semaphore: &Arc<Semaphore>,
        emitter: &EmitContext<'_>,
    ) -> Result<(u32, u64, u64), AgentError> {
        let Some(discoverer_spec) = registry.get_by_name("occurrence_discoverer").cloned() else {
            return Err(AgentError::RoleNotFound("occurrence_discoverer".into()));
        };

        let max_slices = goal_cfg.slices_per_round.max(1) as usize;
        let mut selected_indices = Vec::new();
        for (idx, slice) in state.slices.iter().enumerate() {
            if selected_indices.len() >= max_slices {
                break;
            }
            if slice.status == WorkSliceStatus::Pending {
                if !budget.try_consume() {
                    break;
                }
                selected_indices.push(idx);
            }
        }

        if selected_indices.is_empty() {
            return Ok((0, 0, 0));
        }

        let now = now_rfc3339();
        let mut selected_slices = Vec::with_capacity(selected_indices.len());
        for &idx in &selected_indices {
            let slice = &mut state.slices[idx];
            slice.status = WorkSliceStatus::InProgress;
            slice.attempts += 1;
            slice.updated_at = now.clone();
            selected_slices.push(slice.clone());
        }
        state.total_spawns_used = budget.total_used;
        save_goal_state(&self.db, state_table, state)
            .await
            .map_err(db_err_to_agent)?;

        let mut join_set = JoinSet::new();
        for slice in selected_slices {
            let executor = Arc::clone(&self.executor);
            let semaphore = Arc::clone(semaphore);
            let spec = discoverer_spec.clone();
            let options = base_options.clone();
            let context = shared_context.to_string();
            let topic_guidance = topic.discovery_guidance.clone();

            join_set.spawn(async move {
                let _permit = semaphore.acquire_owned().await.map_err(|e| {
                    AgentError::Execution(format!("Discovery semaphore closed: {e}"))
                })?;

                let prompt = format!(
                    "Discover all distinct real-world occurrences for this work slice.\n\
                     SLICE ID: {}\n\
                     LABEL: {}\n\
                     FOCUS: {}\n\
                     DATE WINDOW: {:?} to {:?}\n\
                     REGION/SCOPE: {:?}\n\
                     GUIDANCE: {}\n\
                     Return ONLY JSON: either an array of occurrence objects, or \
                     {{\"occurrences\": [...], \"dead_ends\": [{{\"query\":\"...\",\"reason\":\"...\"}}]}}. \
                     Each occurrence should include title, summary, occurrence_date, location, entities, source_urls, and any domain fields.",
                    slice.slice_id,
                    slice.label,
                    slice.query_focus,
                    slice.start_date,
                    slice.end_date,
                    slice.region_or_scope,
                    topic_guidance,
                );
                let req = RoleTaskRequest {
                    role: "occurrence_discoverer".to_string(),
                    task: prompt,
                    context: Some(context),
                    model_override: None,
                    provider_override: None,
                };
                let outcome = executor
                    .execute_role(&spec, &req, &options)
                    .await
                    .and_then(|out| parse_discovery_output(&out.output));

                Ok::<DiscoveryTaskResult, AgentError>(DiscoveryTaskResult {
                    slice_id: slice.slice_id,
                    slice_label: slice.label,
                    slice_query_focus: slice.query_focus,
                    outcome,
                })
            });
        }

        let mut slices_processed = 0u32;
        let mut total_inserted = 0u64;
        let mut total_duplicates = 0u64;

        while let Some(joined) = join_set.join_next().await {
            let task_res = joined
                .map_err(|e| AgentError::Execution(format!("Discovery task panicked: {e}")))??;
            slices_processed += 1;

            let mut slice_candidates_found = 0u64;
            let mut slice_inserted = 0usize;
            let mut slice_merged = 0usize;
            let mut slice_err: Option<String> = None;

            match task_res.outcome {
                Ok(parsed) => {
                    let ts = now_rfc3339();
                    let mut staged = Vec::new();
                    for raw in parsed.occurrences {
                        if let Some(cand) = build_candidate_from_json(
                            &state.goal_id,
                            &topic.canonical_name,
                            &task_res.slice_id,
                            &task_res.slice_query_focus,
                            raw,
                            evidence_ledger,
                            base_options.verify_citations,
                            &ts,
                        ) {
                            staged.push(cand);
                        }
                    }
                    slice_candidates_found = staged.len() as u64;

                    if !staged.is_empty() {
                        let (ins, mrg) = upsert_candidates(&self.db, candidates_table, &staged)
                            .await
                            .map_err(db_err_to_agent)?;
                        slice_inserted = ins;
                        slice_merged = mrg;
                        total_inserted += ins as u64;
                        total_duplicates += mrg as u64;
                    }

                    for (query, reason) in parsed.dead_ends {
                        let summary_line = format!("{query} — {reason}");
                        if !state.dead_ends.contains(&summary_line) {
                            state.dead_ends.push(summary_line);
                        }
                        if goal_cfg.ledger_enabled {
                            let de = ResearchDeadEnd {
                                run_id: Some(state.goal_id.clone()),
                                topic: topic.canonical_name.clone(),
                                query,
                                reason,
                                source: format!("slice:{}", task_res.slice_id),
                                created_at: now_rfc3339(),
                            };
                            if let Err(err) = record_dead_end(&self.db, &de)
                                .await
                                .map_err(|e| e.to_string())
                            {
                                tracing::warn!(error = %err, "Failed to record dead end");
                            }
                        }
                    }
                }
                Err(err) => {
                    slice_err = Some(err.to_string());
                }
            }

            if let Some(slice) = state
                .slices
                .iter_mut()
                .find(|s| s.slice_id == task_res.slice_id)
            {
                slice.updated_at = now_rfc3339();
                slice.candidates_found += slice_candidates_found;
                if let Some(ref err_msg) = slice_err {
                    slice.status = WorkSliceStatus::Failed;
                    slice.last_error = Some(err_msg.clone());
                } else if slice_candidates_found > 0 {
                    slice.status = WorkSliceStatus::Completed;
                    slice.last_error = None;
                } else {
                    slice.status = WorkSliceStatus::Exhausted;
                    slice.last_error = None;
                }
            }

            emitter
                .emit(
                    "slice_completed",
                    round,
                    format!(
                        "Slice '{}' finished: found={}, inserted={}, merged={}",
                        task_res.slice_label, slice_candidates_found, slice_inserted, slice_merged
                    ),
                    Some(task_res.slice_id.clone()),
                    None,
                    None,
                    state.promoted_count,
                    budget.total_used,
                    json!({
                        "found": slice_candidates_found,
                        "inserted": slice_inserted,
                        "merged": slice_merged,
                        "error": slice_err,
                    }),
                )
                .await;

            if slice_inserted > 0 || slice_merged > 0 {
                emitter
                    .emit(
                        "candidates_discovered",
                        round,
                        format!(
                            "Discovered {} new candidate(s) ({} duplicate(s) merged) in '{}'",
                            slice_inserted, slice_merged, task_res.slice_label
                        ),
                        Some(task_res.slice_id),
                        None,
                        None,
                        state.promoted_count,
                        budget.total_used,
                        json!({
                            "inserted": slice_inserted,
                            "merged": slice_merged,
                        }),
                    )
                    .await;
            }
        }

        Ok((slices_processed, total_inserted, total_duplicates))
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_evaluation_stage(
        &self,
        round: u32,
        goal_cfg: &AutonomousGoalConfig,
        topic: &TopicProfile,
        registry: &RoleRegistry,
        base_options: &AgentRunOptions,
        evidence_ledger: &EvidenceLedger,
        shared_context: &str,
        candidates_table: &str,
        state: &GoalStateRecord,
        budget: &mut SpawnBudget,
        semaphore: &Arc<Semaphore>,
        emitter: &EmitContext<'_>,
    ) -> Result<(u64, u64), AgentError> {
        let Some(eval_spec) = registry.get_by_name("credibility_evaluator").cloned() else {
            return Err(AgentError::RoleNotFound("credibility_evaluator".into()));
        };

        let discovered = list_candidates_for_goal(
            &self.db,
            candidates_table,
            &state.goal_id,
            Some(&[CandidateStageStatus::Discovered]),
        )
        .await
        .map_err(db_err_to_agent)?;

        if discovered.is_empty() {
            return Ok((0, 0));
        }

        let mut join_set = JoinSet::new();
        for mut cand in discovered {
            if !budget.try_consume() {
                break;
            }
            let db = Arc::clone(&self.db);
            let candidates_table = candidates_table.to_string();
            let evidence_ledger = evidence_ledger.clone();
            let verify_citations = base_options.verify_citations;
            let min_credibility_score = goal_cfg.min_credibility_score;
            let executor = Arc::clone(&self.executor);
            let semaphore = Arc::clone(semaphore);
            let spec = eval_spec.clone();
            let options = base_options.clone();
            let context = shared_context.to_string();
            let criteria = if goal_cfg.evaluation_criteria.is_empty() {
                topic.evaluation_criteria.clone()
            } else {
                goal_cfg.evaluation_criteria.clone()
            };

            join_set.spawn(async move {
                let _permit = semaphore.acquire_owned().await.map_err(|e| {
                    AgentError::Execution(format!("Evaluation semaphore closed: {e}"))
                })?;

                let cand_json = serde_json::to_string_pretty(&cand).unwrap_or_default();
                let prompt = format!(
                    "Evaluate the relevance and credibility of this candidate occurrence.\n\
                     CRITERIA:\n{}\n\n\
                     CANDIDATE:\n```json\n{cand_json}\n```\n\
                     Return ONLY JSON with keys: relevance, is_relevant (bool), credibility_score (0.0-1.0), \
                     verdict ('verified'|'partially_verified'|'disputed'|'unverifiable'), notes, \
                     follow_up_needed (bool), follow_up_questions ([string]), sources ([string]).",
                    criteria
                        .iter()
                        .map(|c| format!("- {c}"))
                        .collect::<Vec<_>>()
                        .join("\n"),
                );
                let req = RoleTaskRequest {
                    role: "credibility_evaluator".to_string(),
                    task: prompt,
                    context: Some(context),
                    model_override: None,
                    provider_override: None,
                };
                let outcome = executor
                    .execute_role(&spec, &req, &options)
                    .await
                    .and_then(|out| parse_eval_output(&out.output));

                match outcome {
                    Ok(parsed) => {
                        let (verified_urls, dropped_urls) =
                            check_urls(&evidence_ledger, parsed.sources, verify_citations);
                        merge_unique_strings(&mut cand.source_urls, &verified_urls);
                        merge_unique_strings(&mut cand.unverified_source_urls, &dropped_urls);

                        cand.credibility_score = Some(parsed.credibility_score);
                        cand.credibility_verdict = Some(parsed.verdict.clone());
                        cand.credibility_notes = Some(parsed.notes);
                        cand.follow_up_needed = parsed.follow_up_needed;
                        cand.follow_up_questions = parsed.follow_up_questions;
                        cand.updated_at = now_rfc3339();

                        let rejected = !parsed.is_relevant
                            || parsed.verdict == "disputed"
                            || parsed.credibility_score < min_credibility_score;

                        if rejected {
                            cand.stage_status = CandidateStageStatus::Rejected;
                        } else {
                            cand.stage_status = CandidateStageStatus::Evaluated;
                        }

                        let persistence_error =
                            update_candidate(&db, &candidates_table, &cand)
                                .await
                                .err()
                                .map(db_err_to_agent);

                        Ok::<EvalTaskResult, AgentError>(EvalTaskResult {
                            candidate_id: cand.candidate_id,
                            evaluated: true,
                            rejected,
                            error: None,
                            persistence_error,
                        })
                    }
                    Err(err) => Ok::<EvalTaskResult, AgentError>(EvalTaskResult {
                        candidate_id: cand.candidate_id,
                        evaluated: false,
                        rejected: false,
                        error: Some(err),
                        persistence_error: None,
                    }),
                }
            });
        }

        let mut evaluated_count = 0u64;
        let mut rejected_count = 0u64;

        while let Some(joined) = join_set.join_next().await {
            let task_res = joined
                .map_err(|e| AgentError::Execution(format!("Evaluation task panicked: {e}")))??;

            if let Some(err) = task_res.persistence_error {
                return Err(err);
            }
            if let Some(err) = task_res.error {
                tracing::warn!(
                    candidate_id = %task_res.candidate_id,
                    error = %err,
                    "Credibility evaluation failed; leaving candidate in Discovered state"
                );
                continue;
            }
            if task_res.evaluated {
                evaluated_count += 1;
            }
            if task_res.rejected {
                rejected_count += 1;
            }
        }

        if evaluated_count > 0 {
            emitter
                .emit(
                    "candidates_evaluated",
                    round,
                    format!("Evaluated {evaluated_count} candidate(s) ({rejected_count} rejected)"),
                    None,
                    None,
                    None,
                    state.promoted_count,
                    budget.total_used,
                    json!({
                        "evaluated": evaluated_count,
                        "rejected": rejected_count,
                    }),
                )
                .await;
        }

        Ok((evaluated_count, rejected_count))
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_enrichment_stage(
        &self,
        round: u32,
        goal_cfg: &AutonomousGoalConfig,
        topic: &TopicProfile,
        registry: &RoleRegistry,
        base_options: &AgentRunOptions,
        evidence_ledger: &EvidenceLedger,
        shared_context: &str,
        candidates_table: &str,
        state: &GoalStateRecord,
        budget: &mut SpawnBudget,
        semaphore: &Arc<Semaphore>,
        emitter: &EmitContext<'_>,
    ) -> Result<u64, AgentError> {
        let Some(enrich_spec) = registry.get_by_name("case_enricher").cloned() else {
            return Err(AgentError::RoleNotFound("case_enricher".into()));
        };

        let objectives = if goal_cfg.enrichment_objectives.is_empty() {
            &topic.enrichment_objectives
        } else {
            &goal_cfg.enrichment_objectives
        };
        let topic_has_enrichment = !objectives.is_empty();

        let evaluated = list_candidates_for_goal(
            &self.db,
            candidates_table,
            &state.goal_id,
            Some(&[CandidateStageStatus::Evaluated]),
        )
        .await
        .map_err(db_err_to_agent)?;

        let to_enrich: Vec<CandidateOccurrence> = evaluated
            .into_iter()
            .filter(|c| candidate_needs_enrichment(c, topic_has_enrichment))
            .collect();

        if to_enrich.is_empty() {
            return Ok(0);
        }

        let mut join_set = JoinSet::new();
        for mut cand in to_enrich {
            if !budget.try_consume() {
                break;
            }
            let db = Arc::clone(&self.db);
            let candidates_table = candidates_table.to_string();
            let evidence_ledger = evidence_ledger.clone();
            let verify_citations = base_options.verify_citations;
            let executor = Arc::clone(&self.executor);
            let semaphore = Arc::clone(semaphore);
            let spec = enrich_spec.clone();
            let options = base_options.clone();
            let context = shared_context.to_string();
            let objectives_text = objectives
                .iter()
                .map(|o| format!("- {o}"))
                .collect::<Vec<_>>()
                .join("\n");

            join_set.spawn(async move {
                let _permit = semaphore.acquire_owned().await.map_err(|e| {
                    AgentError::Execution(format!("Enrichment semaphore closed: {e}"))
                })?;

                let cand_json = serde_json::to_string_pretty(&cand).unwrap_or_default();
                let questions = if cand.follow_up_questions.is_empty() {
                    String::new()
                } else {
                    format!(
                        "\nSPECIFIC FOLLOW-UP QUESTIONS:\n{}\n",
                        cand.follow_up_questions
                            .iter()
                            .map(|q| format!("- {q}"))
                            .collect::<Vec<_>>()
                            .join("\n")
                    )
                };
                let prompt = format!(
                    "Research authoritative follow-up details to enrich this candidate.\n\
                     ENRICHMENT OBJECTIVES:\n{objectives_text}\n{questions}\n\
                     CANDIDATE:\n```json\n{cand_json}\n```\n\
                     Return ONLY a JSON object containing enriched factual fields and a `sources` array of exact observed URLs.",
                );
                let req = RoleTaskRequest {
                    role: "case_enricher".to_string(),
                    task: prompt,
                    context: Some(context),
                    model_override: None,
                    provider_override: None,
                };
                let outcome = executor
                    .execute_role(&spec, &req, &options)
                    .await
                    .and_then(|out| parse_enrichment_output(&out.output));

                match outcome {
                    Ok((enriched_fields, raw_sources)) => {
                        let (verified_urls, dropped_urls) =
                            check_urls(&evidence_ledger, raw_sources, verify_citations);
                        merge_unique_strings(&mut cand.source_urls, &verified_urls);
                        merge_unique_strings(&mut cand.unverified_source_urls, &dropped_urls);

                        let mut merged_obj = cand
                            .enrichment_data
                            .as_object()
                            .cloned()
                            .unwrap_or_default();
                        for (k, v) in enriched_fields {
                            if is_non_empty_value(&v) {
                                merged_obj.insert(k, v);
                            }
                        }
                        cand.enrichment_data = Value::Object(merged_obj);
                        cand.follow_up_needed = false;
                        cand.stage_status = CandidateStageStatus::Enriched;
                        cand.updated_at = now_rfc3339();

                        let persistence_error =
                            update_candidate(&db, &candidates_table, &cand)
                                .await
                                .err()
                                .map(db_err_to_agent);

                        Ok::<EnrichTaskResult, AgentError>(EnrichTaskResult {
                            candidate_id: cand.candidate_id,
                            enriched: true,
                            error: None,
                            persistence_error,
                        })
                    }
                    Err(err) => Ok::<EnrichTaskResult, AgentError>(EnrichTaskResult {
                        candidate_id: cand.candidate_id,
                        enriched: false,
                        error: Some(err),
                        persistence_error: None,
                    }),
                }
            });
        }

        let mut enriched_count = 0u64;
        while let Some(joined) = join_set.join_next().await {
            let task_res = joined
                .map_err(|e| AgentError::Execution(format!("Enrichment task panicked: {e}")))??;

            if let Some(err) = task_res.persistence_error {
                return Err(err);
            }
            if let Some(err) = task_res.error {
                tracing::warn!(
                    candidate_id = %task_res.candidate_id,
                    error = %err,
                    "Enrichment failed; leaving candidate in Evaluated state"
                );
                continue;
            }
            if task_res.enriched {
                enriched_count += 1;
            }
        }

        if enriched_count > 0 {
            emitter
                .emit(
                    "candidates_enriched",
                    round,
                    format!("Enriched {enriched_count} candidate(s)"),
                    None,
                    None,
                    None,
                    state.promoted_count,
                    budget.total_used,
                    json!({ "enriched": enriched_count }),
                )
                .await;
        }

        Ok(enriched_count)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_promotion_stage(
        &self,
        round: u32,
        goal_cfg: &AutonomousGoalConfig,
        topic: &TopicProfile,
        registry: &RoleRegistry,
        base_options: &AgentRunOptions,
        evidence_ledger: &EvidenceLedger,
        shared_context: &str,
        candidates_table: &str,
        result_table: &str,
        target_field_names: &[String],
        state: &GoalStateRecord,
        budget: &mut SpawnBudget,
        semaphore: &Arc<Semaphore>,
        emitter: &EmitContext<'_>,
    ) -> Result<(u64, u64, u64), AgentError> {
        let objectives = if goal_cfg.enrichment_objectives.is_empty() {
            &topic.enrichment_objectives
        } else {
            &goal_cfg.enrichment_objectives
        };
        let topic_has_enrichment = !objectives.is_empty();

        let candidates = list_candidates_for_goal(
            &self.db,
            candidates_table,
            &state.goal_id,
            Some(&[
                CandidateStageStatus::Enriched,
                CandidateStageStatus::Evaluated,
            ]),
        )
        .await
        .map_err(db_err_to_agent)?;

        let ready: Vec<CandidateOccurrence> = candidates
            .into_iter()
            .filter(|c| {
                let score_ok = c.credibility_score.unwrap_or(0.0) >= goal_cfg.min_credibility_score;
                let stage_ready = c.stage_status == CandidateStageStatus::Enriched
                    || !goal_cfg.enable_enrichment
                    || !candidate_needs_enrichment(c, topic_has_enrichment);
                score_ok && stage_ready
            })
            .collect();

        if ready.is_empty() {
            return Ok((0, 0, 0));
        }

        let verifier_spec = registry.get_by_name("record_verifier").cloned();
        let extractor_spec = registry.get_by_name("extractor").cloned();
        let verification_set: HashSet<&str> = VERIFICATION_FIELD_NAMES.iter().copied().collect();
        let omit_fields: HashSet<String> = goal_cfg
            .omit_fields
            .iter()
            .map(|f| f.trim().to_ascii_lowercase())
            .filter(|f| !f.is_empty())
            .collect();
        let require_verification = goal_cfg.require_verification;
        let min_credibility_score = goal_cfg.min_credibility_score;

        // Reserve verifier spawns upfront so concurrency cannot overshoot budget.
        let mut scheduled: Vec<(CandidateOccurrence, bool)> = Vec::new();
        for cand in ready {
            if goal_cfg.require_verification {
                if !budget.try_consume() {
                    break;
                }
                scheduled.push((cand, true));
            } else {
                scheduled.push((cand, false));
            }
        }

        let budget_shared = Arc::new(Mutex::new(budget.clone()));
        let mut join_set = JoinSet::new();

        for (cand, needs_verify) in scheduled {
            let db = Arc::clone(&self.db);
            let executor = Arc::clone(&self.executor);
            let semaphore = Arc::clone(semaphore);
            let options = base_options.clone();
            let ledger = evidence_ledger.clone();
            let verifier_spec = verifier_spec.clone();
            let extractor_spec = extractor_spec.clone();
            let budget_shared = Arc::clone(&budget_shared);
            let result_table = result_table.to_string();
            let candidates_table = candidates_table.to_string();
            let target_fields = target_field_names.to_vec();
            let goal_context = goal_cfg.goal.clone();
            let topic_name = topic.canonical_name.clone();
            let criteria = if goal_cfg.evaluation_criteria.is_empty() {
                topic.evaluation_criteria.clone()
            } else {
                goal_cfg.evaluation_criteria.clone()
            };
            let shared_context = shared_context.to_string();
            let verify_citations = base_options.verify_citations;
            let ver_set: HashSet<String> = verification_set.iter().map(|s| s.to_string()).collect();
            let omit_set = omit_fields.clone();

            join_set.spawn(async move {
                let Ok(_permit) = semaphore.acquire_owned().await else {
                    return PromoteTaskResult {
                        candidate: cand,
                        record_id: None,
                        verified: false,
                        verdict: None,
                        verification_entry: None,
                        promoted: false,
                        rejected: false,
                        error: Some("Promotion semaphore closed".to_string()),
                    };
                };

                let mut payload_map = build_merged_candidate_payload(&cand);

                // Optional schema mapping via extractor when custom SCHEMAFULL fields are missing.
                let missing_fields: Vec<String> = target_fields
                    .iter()
                    .filter(|f| !ver_set.contains(f.as_str()))
                    .filter(|f| !payload_map.get(f.as_str()).is_some_and(is_non_empty_value))
                    .cloned()
                    .collect();

                if !target_fields.is_empty()
                    && !missing_fields.is_empty()
                    && let Some(ref ext_spec) = extractor_spec
                {
                    let can_extract = budget_shared.lock().await.try_consume();
                    if can_extract {
                        let source_json = serde_json::to_string_pretty(&Value::Object(payload_map.clone()))
                            .unwrap_or_default();
                        let ext_prompt = format!(
                            "Map this verified occurrence into the exact target schema fields: {:?}.\n\
                             Missing fields to populate if supported by the data: {:?}.\n\
                             Return ONLY a single JSON object using only keys from the target schema.\n\n\
                             SOURCE DATA:\n```json\n{source_json}\n```",
                            target_fields, missing_fields
                        );
                        let req = RoleTaskRequest {
                            role: "extractor".to_string(),
                            task: ext_prompt,
                            context: Some(shared_context.clone()),
                            model_override: None,
                            provider_override: None,
                        };
                        if let Ok(out) = executor.execute_role(ext_spec, &req, &options).await
                            && let Ok(Value::Object(mapped)) = parse_json_value_flexible(&out.output)
                        {
                            for (k, v) in mapped {
                                if is_non_empty_value(&v) {
                                    payload_map.insert(k, v);
                                }
                            }
                        }
                    }
                }

                let (verification_entry, did_verify) = if needs_verify {
                    let Some(ref v_spec) = verifier_spec else {
                        return PromoteTaskResult {
                            candidate: cand,
                            record_id: None,
                            verified: false,
                            verdict: None,
                            verification_entry: None,
                            promoted: false,
                            rejected: false,
                            error: Some("Role 'record_verifier' not found".to_string()),
                        };
                    };

                    let record_val = Value::Object(payload_map.clone());
                    let prompt = build_record_verifier_prompt(
                        &result_table,
                        &record_val,
                        Some(&goal_context),
                        &topic_name,
                        &criteria,
                        true,
                    );
                    let req = RoleTaskRequest {
                        role: "record_verifier".to_string(),
                        task: prompt,
                        context: Some(shared_context),
                        model_override: None,
                        provider_override: None,
                    };
                    let exec_out = match executor.execute_role(v_spec, &req, &options).await {
                        Ok(o) => o,
                        Err(err) => {
                            return PromoteTaskResult {
                                candidate: cand,
                                record_id: None,
                                verified: false,
                                verdict: None,
                                verification_entry: None,
                                promoted: false,
                                rejected: false,
                                error: Some(err.to_string()),
                            };
                        }
                    };
                    let (entry, field_updates) = match parse_verifier_output(
                        &exec_out.output,
                        &exec_out.model_used,
                        &exec_out.provider,
                        &ledger,
                        verify_citations,
                        true,
                    ) {
                        Ok(p) => p,
                        Err(err) => {
                            return PromoteTaskResult {
                                candidate: cand,
                                record_id: None,
                                verified: false,
                                verdict: None,
                                verification_entry: None,
                                promoted: false,
                                rejected: false,
                                error: Some(err.to_string()),
                            };
                        }
                    };
                    if let Some(updates) = field_updates {
                        for (k, v) in updates {
                            if is_non_empty_value(&v) {
                                payload_map.insert(k, v);
                            }
                        }
                    }
                    (entry, true)
                } else {
                    let entry = VerificationEntry {
                        verified_at: now_rfc3339(),
                        verdict: cand
                            .credibility_verdict
                            .clone()
                            .unwrap_or_else(|| "verified".to_string()),
                        credibility_score: clamp_credibility_score(
                            cand.credibility_score.unwrap_or(0.0),
                        ),
                        verifier_role: "credibility_evaluator".to_string(),
                        verifier_model: String::new(),
                        verifier_provider: String::new(),
                        sources: cand.source_urls.clone(),
                        unverified_sources: cand.unverified_source_urls.clone(),
                        notes: cand.credibility_notes.clone().unwrap_or_default(),
                    };
                    (entry, false)
                };

                let verdict = verification_entry.verdict.clone();
                let reject_by_gate = verdict == "disputed"
                    || (require_verification
                        && (verdict == "unverifiable"
                            || verification_entry.credibility_score < min_credibility_score));
                if reject_by_gate {
                    let mut updated_cand = cand;
                    updated_cand.stage_status = CandidateStageStatus::Rejected;
                    updated_cand.credibility_verdict = Some(verdict.clone());
                    updated_cand.credibility_score = Some(verification_entry.credibility_score);
                    updated_cand.updated_at = now_rfc3339();
                    let update_err = match update_candidate(&db, &candidates_table, &updated_cand)
                        .await
                    {
                        Ok(()) => None,
                        Err(err) => {
                            tracing::error!(
                                candidate_id = %updated_cand.candidate_id,
                                table = %candidates_table,
                                error = %err,
                                "Failed to persist rejected candidate state"
                            );
                            Some(format!("Failed to persist rejected candidate state: {err}"))
                        }
                    };
                    return PromoteTaskResult {
                        candidate: updated_cand,
                        record_id: None,
                        verified: did_verify,
                        verdict: Some(verdict),
                        verification_entry: Some(verification_entry),
                        promoted: false,
                        rejected: true,
                        error: update_err,
                    };
                }

                let sanitized = if target_fields.is_empty() {
                    if !omit_set.is_empty() {
                        payload_map.retain(|k, _| {
                            ver_set.contains(k.as_str())
                                || !omit_set.contains(&k.to_ascii_lowercase())
                        });
                    }
                    Value::Object(payload_map)
                } else {
                    sanitize_and_map_records(vec![Value::Object(payload_map)], &target_fields)
                        .into_iter()
                        .next()
                        .unwrap_or_else(|| json!({}))
                };

                let promote_res = promote_verified_record(
                    &db,
                    &result_table,
                    sanitized,
                    &cand.dedup_key,
                    &verification_entry,
                    &target_fields,
                )
                .await;

                match promote_res {
                    Ok((record_id, _)) => {
                        let mut updated_cand = cand;
                        updated_cand.stage_status = CandidateStageStatus::Promoted;
                        updated_cand.promoted_record_id = Some(record_id.clone());
                        updated_cand.credibility_verdict = Some(verdict.clone());
                        updated_cand.credibility_score =
                            Some(verification_entry.credibility_score);
                        merge_unique_strings(
                            &mut updated_cand.source_urls,
                            &verification_entry.sources,
                        );
                        merge_unique_strings(
                            &mut updated_cand.unverified_source_urls,
                            &verification_entry.unverified_sources,
                        );
                        updated_cand.updated_at = now_rfc3339();
                        let update_err =
                            match update_candidate(&db, &candidates_table, &updated_cand).await {
                                Ok(()) => None,
                                Err(err) => {
                                    tracing::error!(
                                        candidate_id = %updated_cand.candidate_id,
                                        record_id = %record_id,
                                        table = %candidates_table,
                                        error = %err,
                                        "Failed to persist promoted candidate state"
                                    );
                                    Some(format!(
                                        "Failed to persist promoted candidate state for {record_id}: {err}"
                                    ))
                                }
                            };

                        PromoteTaskResult {
                            candidate: updated_cand,
                            record_id: Some(record_id),
                            verified: did_verify,
                            verdict: Some(verdict),
                            verification_entry: Some(verification_entry),
                            promoted: true,
                            rejected: false,
                            error: update_err,
                        }
                    }
                    Err(err) => PromoteTaskResult {
                        candidate: cand,
                        record_id: None,
                        verified: did_verify,
                        verdict: Some(verdict),
                        verification_entry: Some(verification_entry),
                        promoted: false,
                        rejected: false,
                        error: Some(err.to_string()),
                    },
                }
            });
        }

        let mut verified_count = 0u64;
        let mut promoted_count = 0u64;
        let mut rejected_count = 0u64;
        let mut persistence_err: Option<String> = None;

        while let Some(joined) = join_set.join_next().await {
            let res = joined
                .map_err(|e| AgentError::Execution(format!("Promotion task panicked: {e}")))?;

            if let Some(ref err) = res.error {
                tracing::warn!(
                    candidate_id = %res.candidate.candidate_id,
                    error = %err,
                    "Candidate verification/promotion failed"
                );
                if err.starts_with("Failed to persist ") && persistence_err.is_none() {
                    persistence_err = Some(err.clone());
                }
            }

            if res.verified {
                verified_count += 1;
                let verdict_str = res.verdict.clone().unwrap_or_else(|| "unverifiable".into());
                let score = res
                    .verification_entry
                    .as_ref()
                    .map(|v| v.credibility_score)
                    .unwrap_or(0.0);
                emitter
                    .emit(
                        "record_verified",
                        round,
                        format!(
                            "Verified candidate '{}' with verdict '{}' (score {:.2})",
                            res.candidate.title, verdict_str, score
                        ),
                        Some(res.candidate.slice_id.clone()),
                        Some(res.candidate.candidate_id.clone()),
                        res.record_id.clone(),
                        state.promoted_count + promoted_count,
                        budget.total_used,
                        json!({
                            "verdict": verdict_str,
                            "credibility_score": score,
                        }),
                    )
                    .await;
            }

            if res.rejected {
                rejected_count += 1;
            }

            if res.promoted {
                promoted_count += 1;
                emitter
                    .emit(
                        "record_promoted",
                        round,
                        format!(
                            "Promoted '{}' to {}",
                            res.candidate.title,
                            res.record_id.as_deref().unwrap_or(result_table)
                        ),
                        Some(res.candidate.slice_id.clone()),
                        Some(res.candidate.candidate_id.clone()),
                        res.record_id,
                        state.promoted_count + promoted_count,
                        budget.total_used,
                        json!({ "dedup_key": res.candidate.dedup_key }),
                    )
                    .await;
            }
        }

        // Sync any spawns consumed by optional extractor calls back into `budget`.
        let final_budget = budget_shared.lock().await;
        budget.round_used = final_budget.round_used;
        budget.total_used = final_budget.total_used;

        if let Some(err) = persistence_err {
            return Err(AgentError::Execution(err));
        }

        Ok((verified_count, promoted_count, rejected_count))
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_judge_stage(
        &self,
        round: u32,
        goal_cfg: &AutonomousGoalConfig,
        topic: &TopicProfile,
        registry: &RoleRegistry,
        base_options: &AgentRunOptions,
        state: &mut GoalStateRecord,
        budget: &mut SpawnBudget,
    ) -> (String, String, u32) {
        if !goal_cfg.fresh_eyes_judge {
            let pending = count_pending_slices(&state.slices);
            let verdict = if pending == 0 {
                "converged".to_string()
            } else {
                "continue".to_string()
            };
            return (verdict, "Fresh-eyes judge disabled".to_string(), 0);
        }

        let Some(judge_spec) = registry.get_by_name("goal_judge") else {
            return (
                "continue".to_string(),
                "goal_judge role unavailable".to_string(),
                0,
            );
        };

        if !budget.try_consume() {
            return (
                "continue".to_string(),
                "Spawn budget exhausted before judge".to_string(),
                0,
            );
        }

        let pending_slices: Vec<&WorkSlice> = state
            .slices
            .iter()
            .filter(|s| s.status == WorkSliceStatus::Pending)
            .collect();
        let completed_slices: Vec<&WorkSlice> = state
            .slices
            .iter()
            .filter(|s| s.status != WorkSliceStatus::Pending)
            .collect();

        let prompt = format!(
            "Assess convergence and coverage gaps after round {round}.\n\
             GOAL: {}\n\
             TOPIC: {}\n\
             COUNTS: discovered={}, evaluated={}, enriched={}, verified={}, promoted={}, rejected={}\n\
             COMPLETED/FAILED SLICES ({}): {}\n\
             PENDING SLICES ({}): {}\n\
             COVERAGE NOTES: {:?}\n\
             DEAD ENDS: {:?}\n\
             Return ONLY JSON: {{\"verdict\": \"converged\"|\"continue\"|\"expand_slices\", \
             \"summary\": \"...\", \"coverage_notes\": [...], \"new_slices\": [...]}}.",
            state.goal,
            topic.canonical_name,
            state.discovered_count,
            state.evaluated_count,
            state.enriched_count,
            state.verified_count,
            state.promoted_count,
            state.rejected_count,
            completed_slices.len(),
            completed_slices
                .iter()
                .map(|s| format!("{}({})", s.label, s.status.as_str()))
                .collect::<Vec<_>>()
                .join(", "),
            pending_slices.len(),
            pending_slices
                .iter()
                .map(|s| s.label.clone())
                .collect::<Vec<_>>()
                .join(", "),
            state.coverage_notes,
            state.dead_ends,
        );
        let req = RoleTaskRequest {
            role: "goal_judge".to_string(),
            task: prompt,
            context: None,
            model_override: None,
            provider_override: None,
        };

        let out = match self
            .executor
            .execute_role(judge_spec, &req, base_options)
            .await
        {
            Ok(o) => o,
            Err(err) => {
                tracing::warn!(round, error = %err, "goal_judge failed; defaulting to continue");
                return ("continue".to_string(), format!("Judge error: {err}"), 0);
            }
        };

        let parsed = parse_judge_output(&out.output, goal_cfg, state.slices.len() + 1);
        merge_unique_strings(&mut state.coverage_notes, &parsed.coverage_notes);

        let mut added = 0u32;
        if parsed.verdict == "expand_slices" {
            for new_slice in parsed.new_slices {
                if !slice_already_exists(&state.slices, &new_slice) {
                    state.slices.push(new_slice);
                    added += 1;
                }
            }
        }

        (parsed.verdict, parsed.summary, added)
    }

    async fn refresh_state_counters(
        &self,
        candidates_table: &str,
        state: &mut GoalStateRecord,
    ) -> Result<(), AgentError> {
        let all = list_candidates_for_goal(&self.db, candidates_table, &state.goal_id, None)
            .await
            .map_err(db_err_to_agent)?;

        let mut discovered = 0u64;
        let mut evaluated = 0u64;
        let mut enriched = 0u64;
        let mut promoted = 0u64;
        let mut rejected = 0u64;

        for c in all {
            discovered += 1;
            if c.stage_status != CandidateStageStatus::Discovered {
                evaluated += 1;
            }
            if c.stage_status == CandidateStageStatus::Enriched
                || !is_empty_object(&c.enrichment_data)
            {
                enriched += 1;
            }
            match c.stage_status {
                CandidateStageStatus::Promoted => promoted += 1,
                CandidateStageStatus::Rejected => rejected += 1,
                _ => {}
            }
        }

        state.discovered_count = discovered;
        state.evaluated_count = evaluated;
        state.enriched_count = enriched;
        state.promoted_count = promoted;
        state.rejected_count = rejected;
        Ok(())
    }

    async fn collect_source_summary(
        &self,
        candidates_table: &str,
        goal_id: &str,
    ) -> Result<(Vec<String>, Vec<String>), AgentError> {
        let all = list_candidates_for_goal(&self.db, candidates_table, goal_id, None)
            .await
            .map_err(db_err_to_agent)?;
        let mut verified = Vec::new();
        let mut unverified = Vec::new();
        for c in all {
            merge_unique_strings(&mut verified, &c.source_urls);
            merge_unique_strings(&mut unverified, &c.unverified_source_urls);
        }
        Ok((verified, unverified))
    }
}

fn count_pending_slices(slices: &[WorkSlice]) -> usize {
    slices
        .iter()
        .filter(|s| s.status == WorkSliceStatus::Pending)
        .count()
}

fn candidate_needs_enrichment(cand: &CandidateOccurrence, topic_has_enrichment: bool) -> bool {
    cand.follow_up_needed || (topic_has_enrichment && is_empty_object(&cand.enrichment_data))
}

fn build_shared_context(
    topic: &TopicProfile,
    goal_cfg: &AutonomousGoalConfig,
    dead_ends_context: &str,
    skills_context: &str,
) -> String {
    let mut parts = vec![
        format!("GOAL: {}", goal_cfg.goal.trim()),
        format!("TOPIC: {} — {}", topic.canonical_name, topic.description),
    ];
    if let Some(region) = non_empty_trimmed(goal_cfg.region.as_deref()) {
        parts.push(format!("REGION: {region}"));
    }
    if goal_cfg.start_date.is_some() || goal_cfg.end_date.is_some() {
        parts.push(format!(
            "DATE RANGE: {} to {}",
            goal_cfg.start_date.as_deref().unwrap_or("open"),
            goal_cfg.end_date.as_deref().unwrap_or("open"),
        ));
    }
    let mut out = parts.join("\n");
    if !dead_ends_context.is_empty() {
        out.push_str(dead_ends_context);
    }
    if !skills_context.is_empty() {
        out.push_str(skills_context);
    }
    out
}

fn parse_work_slices(
    raw: &str,
    goal_cfg: &AutonomousGoalConfig,
    start_index: usize,
) -> Vec<WorkSlice> {
    let Ok(val) = parse_json_value_flexible(raw) else {
        return Vec::new();
    };
    let arr = match val {
        Value::Array(a) => a,
        Value::Object(map) => match map.get("slices").or_else(|| map.get("new_slices")) {
            Some(Value::Array(a)) => a.clone(),
            _ => return Vec::new(),
        },
        _ => return Vec::new(),
    };
    parse_work_slice_array(&arr, goal_cfg, start_index)
}

fn parse_work_slice_array(
    arr: &[Value],
    goal_cfg: &AutonomousGoalConfig,
    start_index: usize,
) -> Vec<WorkSlice> {
    let now = now_rfc3339();
    let default_region = non_empty_trimmed(goal_cfg.region.as_deref());
    let mut slices = Vec::new();

    for (offset, item) in arr.iter().enumerate() {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let label = extract_first_string(obj, &["label", "name", "timeframe", "slice_id"])
            .unwrap_or_else(|| format!("slice_{:03}", start_index + offset));
        let query_focus =
            extract_first_string(obj, &["query_focus", "focus", "query", "description"])
                .unwrap_or_else(|| format!("{} [{label}]", goal_cfg.goal.trim()));
        let slice_id = extract_first_string(obj, &["slice_id", "id"])
            .unwrap_or_else(|| format!("slice_{:03}", start_index + offset));
        let start_date = extract_first_string(obj, &["start_date", "from"])
            .or_else(|| non_empty_trimmed(goal_cfg.start_date.as_deref()));
        let end_date = extract_first_string(obj, &["end_date", "to"])
            .or_else(|| non_empty_trimmed(goal_cfg.end_date.as_deref()));
        let region_or_scope = extract_first_string(obj, &["region_or_scope", "region", "scope"])
            .or_else(|| default_region.clone());

        slices.push(WorkSlice {
            slice_id,
            label,
            query_focus,
            start_date,
            end_date,
            region_or_scope,
            status: WorkSliceStatus::Pending,
            attempts: 0,
            candidates_found: 0,
            last_error: None,
            updated_at: now.clone(),
        });
    }

    slices
}

fn slice_already_exists(existing: &[WorkSlice], candidate: &WorkSlice) -> bool {
    let cand_label = candidate.label.trim().to_ascii_lowercase();
    let cand_tuple = (
        candidate
            .start_date
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase()),
        candidate
            .end_date
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase()),
        candidate.query_focus.trim().to_ascii_lowercase(),
    );
    existing.iter().any(|s| {
        s.label.trim().to_ascii_lowercase() == cand_label
            || (
                s.start_date
                    .as_deref()
                    .map(|v| v.trim().to_ascii_lowercase()),
                s.end_date.as_deref().map(|v| v.trim().to_ascii_lowercase()),
                s.query_focus.trim().to_ascii_lowercase(),
            ) == cand_tuple
    })
}

fn parse_discovery_output(raw: &str) -> Result<ParsedDiscoveryOutput, AgentError> {
    let val = parse_json_value_flexible(raw)?;
    match val {
        Value::Array(items) => Ok(ParsedDiscoveryOutput {
            occurrences: items,
            dead_ends: Vec::new(),
        }),
        Value::Object(map) => {
            let occurrences = ["occurrences", "candidates", "records", "results", "items"]
                .iter()
                .find_map(|k| map.get(*k).and_then(|v| v.as_array()).cloned())
                .unwrap_or_default();

            let mut dead_ends = Vec::new();
            if let Some(Value::Array(arr)) = map.get("dead_ends") {
                for item in arr {
                    match item {
                        Value::String(s) => {
                            let t = s.trim();
                            if !t.is_empty() {
                                dead_ends.push((t.to_string(), "no relevant results".to_string()));
                            }
                        }
                        Value::Object(obj) => {
                            if let Some(q) =
                                extract_first_string(obj, &["query", "description", "term"])
                            {
                                let r = extract_first_string(obj, &["reason", "note"])
                                    .unwrap_or_else(|| "no relevant results".to_string());
                                dead_ends.push((q, r));
                            }
                        }
                        _ => {}
                    }
                }
            }

            Ok(ParsedDiscoveryOutput {
                occurrences,
                dead_ends,
            })
        }
        _ => Err(AgentError::JsonParse(
            "Discovery output must be a JSON array or object".into(),
        )),
    }
}

fn check_urls(
    ledger: &EvidenceLedger,
    raw_urls: Vec<String>,
    verify_citations: bool,
) -> (Vec<String>, Vec<String>) {
    if verify_citations {
        let checked = ledger.verify_sources(raw_urls);
        (checked.verified, checked.dropped)
    } else {
        (raw_urls, Vec::new())
    }
}

#[allow(clippy::too_many_arguments)]
fn build_candidate_from_json(
    goal_id: &str,
    topic_name: &str,
    slice_id: &str,
    discovery_query: &str,
    raw: Value,
    evidence_ledger: &EvidenceLedger,
    verify_citations: bool,
    timestamp: &str,
) -> Option<CandidateOccurrence> {
    let map = raw.as_object()?;
    let title = extract_first_string(map, &["title", "headline", "name", "case_title"])
        .or_else(|| extract_first_string(map, &["summary", "description"]))
        .unwrap_or_else(|| "Untitled occurrence".to_string());
    let summary = extract_first_string(map, &["summary", "description", "raw_text", "details"])
        .unwrap_or_else(|| title.clone());
    let occurrence_date = extract_first_string(
        map,
        &["occurrence_date", "incident_date", "event_date", "date"],
    );
    let location = extract_first_string(map, &["location", "region", "city", "country"]);
    let entities = extract_string_array(map, &["entities", "parties", "involved", "actors"]);
    let raw_sources = extract_string_array(map, &["source_urls", "sources", "url", "source_url"]);

    let (source_urls, unverified_source_urls) =
        check_urls(evidence_ledger, raw_sources, verify_citations);

    let dedup_key = compute_candidate_dedup_key(
        topic_name,
        &title,
        occurrence_date.as_deref(),
        location.as_deref(),
    );

    let candidate_id = next_unique_id("cand");

    Some(CandidateOccurrence {
        candidate_id,
        goal_id: goal_id.to_string(),
        dedup_key,
        topic: topic_name.to_string(),
        title,
        summary,
        occurrence_date,
        location,
        entities,
        raw_data: raw,
        enrichment_data: json!({}),
        source_urls,
        unverified_source_urls,
        discovery_query: discovery_query.to_string(),
        slice_id: slice_id.to_string(),
        stage_status: CandidateStageStatus::Discovered,
        credibility_score: None,
        credibility_verdict: None,
        credibility_notes: None,
        follow_up_needed: false,
        follow_up_questions: Vec::new(),
        promoted_record_id: None,
        created_at: timestamp.to_string(),
        updated_at: timestamp.to_string(),
    })
}

fn parse_eval_output(raw: &str) -> Result<ParsedEvalOutput, AgentError> {
    let val = parse_json_value_flexible(raw)?;
    let obj = match val {
        Value::Object(m) => m,
        Value::Array(mut a) if !a.is_empty() => {
            a.remove(0).as_object().cloned().ok_or_else(|| {
                AgentError::JsonParse("Evaluation output must be a JSON object".into())
            })?
        }
        _ => {
            return Err(AgentError::JsonParse(
                "Evaluation output must be a JSON object".into(),
            ));
        }
    };

    let verdict = obj
        .get("verdict")
        .and_then(|v| v.as_str())
        .map(normalize_verification_verdict)
        .unwrap_or("unverifiable")
        .to_string();
    let credibility_score = parse_credibility_score(obj.get("credibility_score"), 0.0);
    let is_relevant = obj
        .get("is_relevant")
        .and_then(|v| v.as_bool())
        .unwrap_or_else(|| {
            let rel = obj
                .get("relevance")
                .and_then(|v| v.as_str())
                .unwrap_or("relevant")
                .to_ascii_lowercase();
            !matches!(
                rel.as_str(),
                "irrelevant" | "low" | "false" | "none" | "unrelated"
            )
        });
    let notes = extract_first_string(&obj, &["notes", "explanation", "reason"]).unwrap_or_default();
    let follow_up_needed = obj
        .get("follow_up_needed")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let follow_up_questions = extract_string_array(&obj, &["follow_up_questions", "questions"]);
    let sources = extract_string_array(&obj, &["sources", "source_urls"]);

    Ok(ParsedEvalOutput {
        is_relevant,
        credibility_score,
        verdict,
        notes,
        follow_up_needed,
        follow_up_questions,
        sources,
    })
}

fn parse_enrichment_output(raw: &str) -> Result<(Map<String, Value>, Vec<String>), AgentError> {
    let val = parse_json_value_flexible(raw)?;
    let obj = match val {
        Value::Object(m) => m,
        Value::Array(mut a) if !a.is_empty() => {
            a.remove(0).as_object().cloned().ok_or_else(|| {
                AgentError::JsonParse("Enrichment output must be a JSON object".into())
            })?
        }
        _ => {
            return Err(AgentError::JsonParse(
                "Enrichment output must be a JSON object".into(),
            ));
        }
    };

    let sources = extract_string_array(&obj, &["sources", "source_urls"]);

    let nested = ["enrichment_data", "enriched_fields", "fields"]
        .iter()
        .find_map(|k| obj.get(*k).and_then(|v| v.as_object()).cloned());

    let fields = if let Some(inner) = nested {
        inner
    } else {
        obj.into_iter()
            .filter(|(k, _)| !matches!(k.as_str(), "sources" | "source_urls"))
            .collect()
    };

    Ok((fields, sources))
}

fn parse_judge_output(
    raw: &str,
    goal_cfg: &AutonomousGoalConfig,
    next_slice_idx: usize,
) -> ParsedJudgeOutput {
    let Ok(val) = parse_json_value_flexible(raw) else {
        return ParsedJudgeOutput {
            verdict: "continue".to_string(),
            summary: "Malformed judge output; continuing".to_string(),
            coverage_notes: Vec::new(),
            new_slices: Vec::new(),
        };
    };
    let Some(obj) = val.as_object() else {
        return ParsedJudgeOutput {
            verdict: "continue".to_string(),
            summary: "Non-object judge output; continuing".to_string(),
            coverage_notes: Vec::new(),
            new_slices: Vec::new(),
        };
    };

    let raw_verdict = obj
        .get("verdict")
        .and_then(|v| v.as_str())
        .unwrap_or("continue")
        .trim()
        .to_ascii_lowercase();
    let verdict = match raw_verdict.as_str() {
        "converged" | "done" | "complete" => "converged".to_string(),
        "expand_slices" | "expand" => "expand_slices".to_string(),
        _ => "continue".to_string(),
    };
    let summary =
        extract_first_string(obj, &["summary", "rationale", "reason"]).unwrap_or_default();
    let coverage_notes = extract_string_array(obj, &["coverage_notes", "notes"]);
    let new_slices = obj
        .get("new_slices")
        .and_then(|v| v.as_array())
        .map(|arr| parse_work_slice_array(arr, goal_cfg, next_slice_idx))
        .unwrap_or_default();

    ParsedJudgeOutput {
        verdict,
        summary,
        coverage_notes,
        new_slices,
    }
}

fn build_merged_candidate_payload(cand: &CandidateOccurrence) -> Map<String, Value> {
    let mut map = cand.raw_data.as_object().cloned().unwrap_or_default();
    if let Some(enrich_obj) = cand.enrichment_data.as_object() {
        for (k, v) in enrich_obj {
            if is_non_empty_value(v) {
                map.insert(k.clone(), v.clone());
            }
        }
    }

    map.entry("title".to_string())
        .or_insert_with(|| Value::String(cand.title.clone()));
    map.entry("summary".to_string())
        .or_insert_with(|| Value::String(cand.summary.clone()));
    if let Some(ref d) = cand.occurrence_date {
        map.entry("occurrence_date".to_string())
            .or_insert_with(|| Value::String(d.clone()));
        map.entry("incident_date".to_string())
            .or_insert_with(|| Value::String(d.clone()));
    }
    if let Some(ref loc) = cand.location {
        map.entry("location".to_string())
            .or_insert_with(|| Value::String(loc.clone()));
    }
    map.insert("topic".to_string(), Value::String(cand.topic.clone()));
    map.insert(
        "dedup_key".to_string(),
        Value::String(cand.dedup_key.clone()),
    );
    if !cand.entities.is_empty() {
        map.entry("entities".to_string()).or_insert_with(|| {
            Value::Array(cand.entities.iter().cloned().map(Value::String).collect())
        });
    }
    let sources_val = Value::Array(
        cand.source_urls
            .iter()
            .cloned()
            .map(Value::String)
            .collect(),
    );
    map.insert("source_urls".to_string(), sources_val.clone());
    map.insert("sources".to_string(), sources_val);
    if let Some(score) = cand.credibility_score {
        map.insert("credibility_score".to_string(), json!(score));
    }

    map
}

fn build_record_verifier_prompt(
    table_name: &str,
    record: &Value,
    goal_context: Option<&str>,
    topic_name: &str,
    criteria: &[String],
    allow_enrichment: bool,
) -> String {
    let rec_json = serde_json::to_string_pretty(record).unwrap_or_default();
    let goal_line = goal_context
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|g| format!("GOAL: {g}\n"))
        .unwrap_or_default();
    let topic_line = if topic_name.is_empty() {
        String::new()
    } else {
        format!("TOPIC: {topic_name}\n")
    };
    let criteria_section = if criteria.is_empty() {
        String::new()
    } else {
        format!(
            "CRITERIA:\n{}\n",
            criteria
                .iter()
                .map(|c| format!("- {c}"))
                .collect::<Vec<_>>()
                .join("\n")
        )
    };
    let enrich_note = if allow_enrichment {
        "You may include an optional `field_updates` object with newly verified missing/updated fields."
    } else {
        "Do NOT include `field_updates`."
    };
    format!(
        "Independently verify this record from table '{table_name}'.\n\
         {goal_line}{topic_line}{criteria_section}{enrich_note}\n\n\
         RECORD:\n```json\n{rec_json}\n```\n\n\
         Return ONLY JSON: {{\"verdict\": \"verified\"|\"partially_verified\"|\"disputed\"|\"unverifiable\", \
         \"credibility_score\": 0.0, \"explanation\": \"...\", \"sources\": [...]{}}}.",
        if allow_enrichment {
            ", \"field_updates\": {}"
        } else {
            ""
        }
    )
}

fn parse_verifier_output(
    raw: &str,
    model_used: &str,
    provider: &str,
    evidence_ledger: &EvidenceLedger,
    verify_citations: bool,
    allow_enrichment: bool,
) -> Result<(VerificationEntry, Option<Map<String, Value>>), AgentError> {
    let val = parse_json_value_flexible(raw)?;
    let obj = match val {
        Value::Object(m) => m,
        Value::Array(mut a) if !a.is_empty() => {
            a.remove(0).as_object().cloned().ok_or_else(|| {
                AgentError::JsonParse("Verifier output must be a JSON object".into())
            })?
        }
        _ => {
            return Err(AgentError::JsonParse(
                "Verifier output must be a JSON object".into(),
            ));
        }
    };

    let verdict = obj
        .get("verdict")
        .and_then(|v| v.as_str())
        .map(normalize_verification_verdict)
        .unwrap_or("unverifiable")
        .to_string();
    let credibility_score = parse_credibility_score(obj.get("credibility_score"), 0.0);
    let notes =
        extract_first_string(&obj, &["explanation", "notes", "summary"]).unwrap_or_default();
    let raw_sources = extract_string_array(&obj, &["sources", "source_urls"]);
    let (sources, unverified_sources) = check_urls(evidence_ledger, raw_sources, verify_citations);

    let field_updates = if allow_enrichment {
        obj.get("field_updates")
            .and_then(|v| v.as_object())
            .filter(|m| !m.is_empty())
            .cloned()
    } else {
        None
    };

    let entry = VerificationEntry {
        verified_at: now_rfc3339(),
        verdict,
        credibility_score,
        verifier_role: "record_verifier".to_string(),
        verifier_model: model_used.to_string(),
        verifier_provider: provider.to_string(),
        sources,
        unverified_sources,
        notes,
    };

    Ok((entry, field_updates))
}

async fn fetch_result_rows_preview(
    db: &AppDb,
    result_table: &str,
    limit: usize,
) -> Result<Vec<Value>, AgentError> {
    let safe_table = format_surreal_ident(result_table).map_err(AgentError::Config)?;
    let sql = format!("SELECT * FROM {safe_table} LIMIT {limit}");
    match db {
        AppDb::Local(local) => {
            let mut resp = local
                .query(sql)
                .await
                .map_err(|e| AgentError::Execution(e.to_string()))?;
            match resp.take::<Vec<Value>>(0) {
                Ok(rows) => Ok(rows),
                Err(e) if e.to_string().contains("does not exist") => Ok(Vec::new()),
                Err(e) => Err(AgentError::Execution(e.to_string())),
            }
        }
        AppDb::Remote(remote) => {
            let res = match remote.query_raw(&format!("{sql};")).await {
                Ok(v) => v,
                Err(e) if e.to_string().contains("does not exist") => return Ok(Vec::new()),
                Err(e) => return Err(AgentError::Execution(e.to_string())),
            };
            match res {
                Value::Null => Ok(Vec::new()),
                Value::Array(arr) => Ok(arr),
                other => Err(AgentError::Execution(format!(
                    "Unexpected preview query response: {other}"
                ))),
            }
        }
    }
}
