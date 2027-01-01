use crate::agents::{
    AgentError, AgentRole, AgentRunOptions, AutonomousGoalConfig, AutonomousGoalReport,
    AutonomousProgressEvent as RustAutonomousProgressEvent, AutonomousResearchEngine,
    EvidenceLedger, ExhaustedModelTracker, FactCheckerAgent, ManagerAgent, ManagerConfig,
    McpSelection, ResolvedMcpTools, RoleExecutionRecord, RoleRegistry, RoleSpec,
    SearchToolsSelection, TableExtractorAgent, TopicUpdateConfig, TopicUpdateReport,
    VerifyEntriesConfig, VerifyEntriesReport, build_llm_http_client, build_shared_tool_http_client,
    normalize_thinking_level, resolve_mcp_tools, resolve_provider_and_model,
};
use crate::config::{AppConfig, DatabaseConfig, ModelProvider};
use crate::db::{
    AgentSkill, AppDb, DEFAULT_TOPICS_TABLE, ResearchTopicRecord, TableSchemaSummary,
    default_candidates_table, default_state_table, delete_research_topic, delete_skill,
    ensure_topics_table, escape_surreal_str, execute_surrealql, format_surreal_ident,
    get_defined_tables, get_research_topic, get_skill, get_table_schema_summary,
    init_db_from_config, insert_dynamic_records, list_research_topics, list_skills,
    normalize_and_validate_topic_name, parse_skill_markdown, query_dead_ends, query_recent_runs,
    set_table_comment, upsert_research_topic, upsert_skill,
};
use crate::grpc::file_attachment::DocumentAttachment;
use crate::grpc::intervals::{
    DateIntervalStep, generate_interval_steps, inject_timeframe_into_prompt, parse_flexible_date,
    parse_interval,
};
use crate::grpc::pb::table_populator_service_server::TablePopulatorService;
use crate::grpc::pb::{
    AgentRoleSpec, AgentSkillMessage, AutonomousProgressEvent, AutonomousResearchRequest,
    AutonomousResearchResponse, AutonomousRoundSummaryMsg, DeleteResearchTopicRequest,
    DeleteResearchTopicResponse, DeleteSkillRequest, DeleteSkillResponse, ExecuteSurrealQlRequest,
    ExecuteSurrealQlResponse, FactCheckEntriesRequest, FactCheckEntriesResponse, FactCheckResult,
    GetAutonomousResearchStatusRequest, GetAutonomousResearchStatusResponse,
    GetResearchTopicRequest, GetResearchTopicResponse, GetSkillRequest, GetSkillResponse,
    GetTableInfoRequest, GetTableInfoResponse, IntervalIterationResult, ListResearchRunsRequest,
    ListResearchRunsResponse, ListResearchTopicsRequest, ListResearchTopicsResponse,
    ListSkillsRequest, ListSkillsResponse, ListTablesRequest, ListTablesResponse,
    PopulateTableIntervalRequest, PopulateTableIntervalResponse, PopulateTableRequest,
    PopulateTableResponse, ResearchDatasetRequest, ResearchDatasetResponse, ResearchDeadEndMessage,
    ResearchRunMessage, ResearchTopicMessage, RunManagerAgentRequest, RunManagerAgentResponse,
    RunResearchTopicUpdateRequest, RunResearchTopicUpdateResponse, SpawnedRoleRun,
    StartAutonomousResearchResponse, TopicUpdateEntryMsg, UploadSkillRequest, UploadSkillResponse,
    UpsertResearchTopicRequest, UpsertResearchTopicResponse, VerifiedEntryResult,
    VerifyResearchEntriesRequest, VerifyResearchEntriesResponse, WorkSliceStatusMsg,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{RwLock, Semaphore};
use tokio::task::JoinSet;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

/// Checks whether `ddl` looks like an actual SurrealQL DDL/DML statement rather than
/// an empty string or a bare table name accidentally passed in `define_table_sql`.
pub fn should_execute_ddl(ddl: &str, table_name: &str) -> bool {
    let trimmed = ddl.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case(table_name.trim()) {
        return false;
    }

    const SURREAL_KEYWORDS: &[&str] = &[
        "DEFINE",
        "ALTER",
        "REMOVE",
        "OVERWRITE",
        "CREATE",
        "INSERT",
        "UPDATE",
        "DELETE",
    ];

    trimmed
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|token| {
            !token.is_empty()
                && SURREAL_KEYWORDS
                    .iter()
                    .any(|kw| token.eq_ignore_ascii_case(kw))
        })
}

/// Logs a warning if a unary gRPC handler future is dropped/cancelled by the caller
/// or an upstream proxy before the spawned background extraction task finishes.
struct CallerDisconnectGuard {
    rpc_name: &'static str,
    table_name: String,
    completed: bool,
}

impl CallerDisconnectGuard {
    fn new(rpc_name: &'static str, table_name: String) -> Self {
        Self {
            rpc_name,
            table_name,
            completed: false,
        }
    }

    fn mark_completed(&mut self) {
        self.completed = true;
    }
}

impl Drop for CallerDisconnectGuard {
    fn drop(&mut self) {
        if !self.completed {
            tracing::warn!(
                rpc = self.rpc_name,
                table = %self.table_name,
                "Unary gRPC caller disconnected before completion; background task will finish extraction and DB persistence"
            );
        }
    }
}

struct PreparedTableSchema {
    schema_summary: TableSchemaSummary,
    model_fields: Vec<String>,
    target_field_names: Vec<String>,
}

struct PreparedIntervalRun {
    db: AppDb,
    steps: Vec<DateIntervalStep>,
    model_fields: Vec<String>,
    target_field_names: Vec<String>,
    effective_ns: String,
    effective_db: String,
}

trait HasSearchToolFields {
    fn tool_search(&self) -> Option<&str>;
    fn tool_search_api_key(&self) -> Option<&str>;
    fn enable_exa(&self) -> Option<bool>;
    fn exa_api_key(&self) -> Option<&str>;
    fn enable_octen(&self) -> Option<bool>;
    fn octen_api_key(&self) -> Option<&str>;
    fn enable_literature(&self) -> Option<bool>;
}

macro_rules! impl_has_search_tool_fields {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl HasSearchToolFields for $ty {
                fn tool_search(&self) -> Option<&str> {
                    self.tool_search.as_deref()
                }
                fn tool_search_api_key(&self) -> Option<&str> {
                    self.tool_search_api_key.as_deref()
                }
                fn enable_exa(&self) -> Option<bool> {
                    self.enable_exa
                }
                fn exa_api_key(&self) -> Option<&str> {
                    self.exa_api_key.as_deref()
                }
                fn enable_octen(&self) -> Option<bool> {
                    self.enable_octen
                }
                fn octen_api_key(&self) -> Option<&str> {
                    self.octen_api_key.as_deref()
                }
                fn enable_literature(&self) -> Option<bool> {
                    self.enable_literature
                }
            }
        )+
    };
}

impl_has_search_tool_fields!(
    PopulateTableRequest,
    PopulateTableIntervalRequest,
    FactCheckEntriesRequest,
    RunManagerAgentRequest,
    AutonomousResearchRequest,
    VerifyResearchEntriesRequest,
    RunResearchTopicUpdateRequest,
);

fn non_empty_trimmed(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn unwrap_surreal_delimiters(value: &str) -> (&str, bool) {
    let trimmed = value.trim();
    if let Some(inner) = trimmed.strip_prefix('`').and_then(|r| r.strip_suffix('`')) {
        (inner, true)
    } else if let Some(inner) = trimmed.strip_prefix('⟨').and_then(|r| r.strip_suffix('⟩')) {
        (inner, true)
    } else {
        (trimmed, false)
    }
}

/// Validates and safely quotes a SurrealDB record ID (`table:id` or bare `id` paired with `default_table`).
fn format_surreal_record_id(raw_id: &str, default_table: &str) -> Result<String, String> {
    let trimmed = raw_id.trim();
    if trimmed.is_empty() {
        return Err("Record ID must not be empty".to_string());
    }

    let (raw_table, raw_key) = match trimmed.split_once(':') {
        Some((tb, id)) => (tb, id),
        None => (default_table, trimmed),
    };

    let (table_inner, _) = unwrap_surreal_delimiters(raw_table);
    let safe_table = format_surreal_ident(table_inner)?;

    let (key_inner, key_was_delimited) = unwrap_surreal_delimiters(raw_key);
    if !key_was_delimited && !key_inner.is_empty() && key_inner.chars().all(|c| c.is_ascii_digit())
    {
        // Preserve bare integer record IDs (e.g. `table:123`), since backticks denote string IDs.
        return Ok(format!("{safe_table}:{key_inner}"));
    }

    let safe_key = format_surreal_ident(key_inner)?;
    Ok(format!("{safe_table}:{safe_key}"))
}

fn build_table_comment(
    base_prompt: &str,
    s3_connection: Option<&str>,
    attachments: &[DocumentAttachment],
) -> String {
    if attachments.is_empty() {
        return base_prompt.to_string();
    }
    let files_summary = attachments
        .iter()
        .filter_map(|a| a.filename())
        .collect::<Vec<_>>()
        .join(", ");
    let conn = s3_connection.unwrap_or("default");
    if base_prompt.is_empty() {
        format!("Extracted from S3 [{conn}]: {files_summary}")
    } else {
        format!("{base_prompt} [Source: S3 ({conn}) {files_summary}]")
    }
}

fn convert_custom_roles(custom_roles: &[AgentRoleSpec]) -> Result<Vec<RoleSpec>, Status> {
    let mut specs = Vec::with_capacity(custom_roles.len());
    for custom in custom_roles {
        let role = custom.role.parse::<AgentRole>().map_err(|e| {
            Status::invalid_argument(format!("Invalid custom role '{}': {e}", custom.role))
        })?;
        let mut spec = RoleSpec::new(
            role,
            custom.description.clone(),
            custom.system_preamble.clone(),
        );

        if let Some(provider) = non_empty_trimmed(custom.provider.as_deref()) {
            provider
                .parse::<ModelProvider>()
                .map_err(Status::invalid_argument)?;
            spec = spec.with_provider(provider);
        }
        if let Some(model) = non_empty_trimmed(custom.model.as_deref()) {
            spec = spec.with_model(model);
        }
        if let Some(temp) = custom.temperature {
            spec = spec.with_temperature(temp);
        }
        if let Some(thinking_level) = non_empty_trimmed(custom.thinking_level.as_deref()) {
            let normalized = normalize_thinking_level(Some(&thinking_level))
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            if let Some(level) = normalized {
                spec = spec.with_thinking_level(level);
            }
        }
        if let Some(enable_grounding) = custom.enable_grounding {
            spec = spec.with_enable_grounding(enable_grounding);
        }
        if let Some(allow_search_tools) = custom.allow_search_tools {
            spec = spec.with_allow_search_tools(allow_search_tools);
        }
        if let Some(allow_mcp_tools) = custom.allow_mcp_tools {
            spec = spec.with_allow_mcp_tools(allow_mcp_tools);
        }
        if let Some(max_turns) = custom.max_turns {
            if max_turns == 0 {
                return Err(Status::invalid_argument(format!(
                    "custom_roles['{}'].max_turns must be greater than 0",
                    custom.role.trim()
                )));
            }
            spec = spec.with_max_turns(max_turns as usize);
        }

        specs.push(spec);
    }
    Ok(specs)
}

fn build_role_registry(
    custom_roles: &[AgentRoleSpec],
    enabled_roles: &[String],
) -> Result<RoleRegistry, Status> {
    let mut registry = RoleRegistry::with_defaults();

    for spec in convert_custom_roles(custom_roles)? {
        registry.register(spec);
    }

    if enabled_roles.is_empty() {
        return Ok(registry);
    }

    let mut filtered = RoleRegistry::empty();
    for role_name in enabled_roles {
        let trimmed = role_name.trim();
        if trimmed.is_empty() {
            return Err(Status::invalid_argument(
                "enabled_roles must not contain empty role names",
            ));
        }
        let spec = registry.get_by_name(trimmed).cloned().ok_or_else(|| {
            Status::invalid_argument(format!(
                "Requested role '{trimmed}' in enabled_roles is not registered"
            ))
        })?;
        filtered.register(spec);
    }

    Ok(filtered)
}

fn map_spawned_runs(records: Vec<RoleExecutionRecord>) -> Vec<SpawnedRoleRun> {
    records
        .into_iter()
        .map(|rec| SpawnedRoleRun {
            spawn_id: u32::try_from(rec.spawn_id).unwrap_or(u32::MAX),
            role: rec.role,
            task: rec.task,
            output: rec.output,
            model_used: rec.model_used,
            provider: rec.provider,
            duration_ms: rec.duration_ms,
            success: rec.success,
            error: rec.error,
        })
        .collect()
}

#[derive(Clone)]
pub struct TablePopulatorServiceImpl {
    pub config: Arc<AppConfig>,
    pub db: Arc<AppDb>,
    llm_http_client: rig::http_client::ReqwestClient,
    tool_http_client: reqwest::Client,
    db_cache: Arc<RwLock<HashMap<(String, String), AppDb>>>,
}

impl TablePopulatorServiceImpl {
    pub fn new(config: Arc<AppConfig>, db: Arc<AppDb>) -> Self {
        let llm_http_client = build_llm_http_client().unwrap_or_else(|err| {
            tracing::warn!(
                error = %err,
                "Failed to build shared LLM HTTP client; falling back to default reqwest client"
            );
            rig::http_client::ReqwestClient::new()
        });
        let tool_http_client = build_shared_tool_http_client();
        Self {
            config,
            db,
            llm_http_client,
            tool_http_client,
            db_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    fn default_tool_concurrency(&self) -> usize {
        self.config.research.tool_concurrency.max(1)
    }

    fn resolve_interval_max_parallel(
        &self,
        req_max_parallel: Option<u32>,
    ) -> Result<usize, Status> {
        if req_max_parallel == Some(0) {
            return Err(Status::invalid_argument(
                "max_parallel must be greater than 0",
            ));
        }
        Ok(req_max_parallel
            .unwrap_or(self.config.research.interval_max_parallel)
            .max(1) as usize)
    }

    fn resolve_fact_check_max_parallel(
        &self,
        req_max_parallel: Option<u32>,
    ) -> Result<usize, Status> {
        if req_max_parallel == Some(0) {
            return Err(Status::invalid_argument(
                "max_parallel must be greater than 0",
            ));
        }
        Ok(req_max_parallel
            .unwrap_or(self.config.research.fact_check_max_parallel)
            .max(1) as usize)
    }

    fn build_interval_run_options(
        &self,
        req: &PopulateTableIntervalRequest,
        search_tools: SearchToolsSelection,
    ) -> AgentRunOptions {
        AgentRunOptions {
            provider: req.provider.clone(),
            model: req.model.clone(),
            temperature: req.temperature,
            preamble: req.preamble.clone(),
            enable_grounding: req.enable_grounding.unwrap_or(true),
            thinking_level: req.thinking_level.clone(),
            base_url: req.base_url.clone(),
            attachments: Vec::new(),
            search_tools,
            mcp_tools: ResolvedMcpTools::empty(),
            fallback_models: req.fallback_models.clone(),
            exhausted_models: Some(ExhaustedModelTracker::new()),
            max_turns: None,
            evidence_ledger: None,
            verify_citations: self.config.research.verify_citations,
            tool_concurrency: Some(self.default_tool_concurrency()),
            llm_http_client: Some(self.llm_http_client.clone()),
            tool_http_client: Some(self.tool_http_client.clone()),
        }
    }

    fn build_fact_check_run_options(
        &self,
        req: &FactCheckEntriesRequest,
        search_tools: SearchToolsSelection,
    ) -> AgentRunOptions {
        AgentRunOptions {
            provider: req.provider.clone(),
            model: req.model.clone(),
            temperature: req.temperature,
            preamble: req.preamble.clone(),
            enable_grounding: true,
            thinking_level: req.thinking_level.clone(),
            base_url: req.base_url.clone(),
            attachments: Vec::new(),
            search_tools,
            mcp_tools: ResolvedMcpTools::empty(),
            fallback_models: req.fallback_models.clone(),
            exhausted_models: Some(ExhaustedModelTracker::new()),
            max_turns: None,
            evidence_ledger: None,
            verify_citations: self.config.research.verify_citations,
            tool_concurrency: Some(self.default_tool_concurrency()),
            llm_http_client: Some(self.llm_http_client.clone()),
            tool_http_client: Some(self.tool_http_client.clone()),
        }
    }

    fn resolve_request_search_tools<R: HasSearchToolFields>(
        &self,
        req: &R,
    ) -> Result<SearchToolsSelection, Status> {
        let (enable_exa, exa_api_key, enable_octen, octen_api_key, enable_literature) = self
            .config
            .resolve_search_tools_with_literature(
                req.tool_search(),
                req.tool_search_api_key(),
                req.enable_exa(),
                req.exa_api_key(),
                req.enable_octen(),
                req.octen_api_key(),
                req.enable_literature(),
            )
            .map_err(Status::invalid_argument)?;

        Ok(SearchToolsSelection {
            enable_exa,
            exa_api_key,
            enable_octen,
            octen_api_key,
            enable_literature,
        })
    }

    async fn fetch_request_attachments(
        &self,
        s3_connection: Option<&str>,
        s3_bucket: Option<&str>,
        file_names: &[String],
        rpc_name: &str,
    ) -> Result<Vec<DocumentAttachment>, Status> {
        if file_names.is_empty() {
            return Ok(Vec::new());
        }

        let (conn_name, s3_cfg) =
            self.config
                .get_s3_connection(s3_connection)
                .ok_or_else(|| {
                    Status::invalid_argument(format!(
                        "S3 connection '{}' not found in configuration",
                        s3_connection.unwrap_or("default")
                    ))
                })?;

        tracing::info!(
            rpc = rpc_name,
            connection = %conn_name,
            files_count = file_names.len(),
            "Fetching documents from S3 storage"
        );

        crate::grpc::s3_fetcher::fetch_s3_documents(s3_cfg, s3_bucket, file_names)
            .await
            .map_err(|e| Status::invalid_argument(format!("Failed to retrieve S3 documents: {e}")))
    }

    /// Executes optional DDL, sets the table provenance comment, introspects schema,
    /// and applies `omit_fields` filtering.
    async fn prepare_table_and_schema(
        &self,
        db: &AppDb,
        table_name: &str,
        define_table_sql: Option<&str>,
        comment_str: &str,
        omit_fields: &[String],
    ) -> Result<PreparedTableSchema, Status> {
        if let Some(ddl) = define_table_sql {
            let trimmed_ddl = ddl.trim();
            if !trimmed_ddl.is_empty() {
                if !should_execute_ddl(trimmed_ddl, table_name) {
                    tracing::warn!(
                        table = %table_name,
                        ddl = %trimmed_ddl,
                        "Ignoring invalid or bare table name in define_table_sql; skipping SurrealQL execution"
                    );
                } else {
                    tracing::info!(table = %table_name, ddl = %trimmed_ddl, "Executing provided DDL in SurrealDB");
                    if let Err(e) = execute_surrealql(db, trimmed_ddl).await {
                        tracing::error!(table = %table_name, error = %e, "Failed to execute DDL in SurrealDB");
                        return Err(Status::invalid_argument(format!(
                            "Failed to execute DDL in SurrealDB: {e}"
                        )));
                    }
                }
            }
        }

        if let Err(e) = set_table_comment(db, table_name, comment_str).await {
            tracing::warn!(table = %table_name, error = %e, "Failed to set table comment");
        }

        let schema_summary = match get_table_schema_summary(db, table_name).await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(table = %table_name, error = %e, "Could not introspect table schema");
                TableSchemaSummary {
                    table_name: table_name.to_string(),
                    comment: comment_str.to_string(),
                    fields: Vec::new(),
                    field_names: Vec::new(),
                    raw_info: serde_json::Value::Null,
                }
            }
        };

        let omit_set: HashSet<&str> = omit_fields
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();

        if !omit_set.is_empty() {
            tracing::info!(
                table = %table_name,
                omitted_fields = ?omit_fields,
                "Omitting requested fields from LLM schema prompt and insertion payload"
            );
        }

        let model_fields: Vec<String> = if omit_set.is_empty() {
            schema_summary.fields.clone()
        } else {
            schema_summary
                .fields
                .iter()
                .filter(|f| {
                    let (name, _, _) = crate::agents::schema::parse_field_info(f);
                    !omit_set.contains(name.as_str())
                })
                .cloned()
                .collect()
        };

        tracing::info!(
            table = %table_name,
            fields_count = model_fields.len(),
            fields = ?model_fields,
            "Introspected table schema for extraction"
        );
        if model_fields.is_empty() {
            tracing::warn!(
                table = %table_name,
                "Introspected table schema has no fields; extraction will proceed without SCHEMAFULL field definitions"
            );
        }

        let target_field_names: Vec<String> = if omit_set.is_empty() {
            schema_summary.field_names.clone()
        } else {
            schema_summary
                .field_names
                .iter()
                .filter(|name| !omit_set.contains(name.as_str()))
                .cloned()
                .collect()
        };

        Ok(PreparedTableSchema {
            schema_summary,
            model_fields,
            target_field_names,
        })
    }

    /// Resolves the database instance to use based on optional request overrides for namespace/database.
    /// Caches authenticated connections per `(namespace, database)` pair so concurrent requests reuse
    /// the same HTTP client pool and auth token without re-running startup `signin()`.
    async fn get_db_for_request(
        &self,
        ns_override: Option<&str>,
        db_override: Option<&str>,
    ) -> Result<AppDb, Status> {
        let ns = ns_override
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.config.db.namespace);
        let db = db_override
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.config.db.database);

        if ns == self.config.db.namespace && db == self.config.db.database {
            return Ok((*self.db).clone());
        }

        let cache_key = (ns.to_string(), db.to_string());
        if let Some(cached) = self.db_cache.read().await.get(&cache_key).cloned() {
            return Ok(cached);
        }

        let custom_cfg = DatabaseConfig {
            endpoint: self.config.db.endpoint.clone(),
            namespace: ns.to_string(),
            database: db.to_string(),
            username: self.config.db.username.clone(),
            password: self.config.db.password.clone(),
            auth_level: self.config.db.auth_level.clone(),
        };
        let connected = init_db_from_config(&custom_cfg).await.map_err(|e| {
            Status::internal(format!(
                "Failed to connect to target SurrealDB {ns}/{db}: {e}"
            ))
        })?;
        let mut cache = self.db_cache.write().await;
        let entry = cache.entry(cache_key).or_insert_with(|| connected);
        Ok(entry.clone())
    }

    /// Prepares database, interval date steps, and filtered schema for an interval run.
    async fn prepare_interval_run(
        &self,
        req: &PopulateTableIntervalRequest,
        prompt: &str,
        table_name: &str,
    ) -> Result<PreparedIntervalRun, Status> {
        if prompt.is_empty() {
            return Err(Status::invalid_argument(
                "Prompt template must not be empty",
            ));
        }
        if table_name.is_empty() {
            return Err(Status::invalid_argument("Table name must not be empty"));
        }
        if req.start_date.is_empty() {
            return Err(Status::invalid_argument("start_date must not be empty"));
        }
        if req.end_date.is_empty() {
            return Err(Status::invalid_argument("end_date must not be empty"));
        }

        let interval_type = parse_interval(&req.interval).map_err(Status::invalid_argument)?;

        let steps = generate_interval_steps(interval_type, &req.start_date, &req.end_date)
            .map_err(Status::invalid_argument)?;

        let ns_override = req.namespace.as_deref();
        let db_override = req.database.as_deref();
        let db = self.get_db_for_request(ns_override, db_override).await?;

        let comment_str = format!(
            "{prompt} (Interval: {}, {} to {})",
            req.interval, req.start_date, req.end_date
        );
        let prepared = self
            .prepare_table_and_schema(
                &db,
                table_name,
                req.define_table_sql.as_deref(),
                &comment_str,
                &req.omit_fields,
            )
            .await?;

        let effective_ns = ns_override.unwrap_or(&self.config.db.namespace).to_string();
        let effective_db = db_override.unwrap_or(&self.config.db.database).to_string();

        Ok(PreparedIntervalRun {
            db,
            steps,
            model_fields: prepared.model_fields,
            target_field_names: prepared.target_field_names,
            effective_ns,
            effective_db,
        })
    }

    /// Executes extraction and insertion for a single interval step.
    async fn execute_single_interval_step(
        &self,
        step: &DateIntervalStep,
        template_prompt: &str,
        table_name: &str,
        prepared: &PreparedIntervalRun,
        options: &AgentRunOptions,
    ) -> IntervalIterationResult {
        let step_start = std::time::Instant::now();
        let prompt = inject_timeframe_into_prompt(template_prompt, &step.timeframe_label);
        tracing::info!(
            table = %table_name,
            timeframe = %step.timeframe_label,
            "PopulateTableInterval starting step"
        );

        let records = match TableExtractorAgent::new(&self.config)
            .extract(table_name, &prompt, &prepared.model_fields, options)
            .await
        {
            Ok(r) => {
                tracing::info!(
                    table = %table_name,
                    timeframe = %step.timeframe_label,
                    extracted_count = r.len(),
                    duration_secs = step_start.elapsed().as_secs_f64(),
                    "PopulateTableInterval step extraction completed"
                );
                r
            }
            Err(e) => {
                tracing::error!(
                    table = %table_name,
                    timeframe = %step.timeframe_label,
                    error = %e,
                    duration_secs = step_start.elapsed().as_secs_f64(),
                    "PopulateTableInterval step extraction failed"
                );
                return IntervalIterationResult {
                    timeframe: step.timeframe_label.clone(),
                    start_date: step.start_date.clone(),
                    end_date: step.end_date.clone(),
                    success: false,
                    records_count: 0,
                    message: format!("Extraction failed: {e}"),
                    data_json: "[]".to_string(),
                };
            }
        };

        let sanitized_records = sanitize_and_map_records(records, &prepared.target_field_names);

        let inserted =
            match insert_dynamic_records(&prepared.db, table_name, &sanitized_records).await {
                Ok(ins) => ins,
                Err(e) => {
                    tracing::error!(
                        table = %table_name,
                        timeframe = %step.timeframe_label,
                        error = %e,
                        duration_secs = step_start.elapsed().as_secs_f64(),
                        "PopulateTableInterval step insertion failed"
                    );
                    return IntervalIterationResult {
                        timeframe: step.timeframe_label.clone(),
                        start_date: step.start_date.clone(),
                        end_date: step.end_date.clone(),
                        success: false,
                        records_count: 0,
                        message: format!("Insertion failed: {e}"),
                        data_json: "[]".to_string(),
                    };
                }
            };

        let records_count = inserted.len() as u64;
        let data_json =
            serde_json::to_string_pretty(&inserted).unwrap_or_else(|_| "[]".to_string());

        tracing::info!(
            table = %table_name,
            timeframe = %step.timeframe_label,
            inserted_count = records_count,
            duration_secs = step_start.elapsed().as_secs_f64(),
            "PopulateTableInterval step completed successfully"
        );

        IntervalIterationResult {
            timeframe: step.timeframe_label.clone(),
            start_date: step.start_date.clone(),
            end_date: step.end_date.clone(),
            success: true,
            records_count,
            message: format!(
                "Successfully populated table '{table_name}' with {records_count} records for timeframe '{}'.",
                step.timeframe_label
            ),
            data_json,
        }
    }

    /// Builds the query to fetch records for fact-checking and returns (AppDb, Vec<serde_json::Value>).
    async fn fetch_records_for_fact_check(
        &self,
        req: &FactCheckEntriesRequest,
    ) -> Result<(AppDb, Vec<serde_json::Value>), Status> {
        let table_name = req.table_name.trim();
        if table_name.is_empty() {
            return Err(Status::invalid_argument("Table name must not be empty"));
        }
        let safe_table = format_surreal_ident(table_name).map_err(Status::invalid_argument)?;

        let has_ids = !req.record_ids.is_empty();
        let has_date = non_empty_trimmed(req.start_date.as_deref()).is_some()
            || non_empty_trimmed(req.end_date.as_deref()).is_some();
        let status_filter = non_empty_trimmed(req.status_filter.as_deref());
        let has_status = status_filter.is_some();

        if !has_ids && !has_date && !has_status {
            return Err(Status::invalid_argument(
                "At least one filter must be provided: 'record_ids', 'start_date'/'end_date', or 'status_filter'.",
            ));
        }

        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;

        let mut where_clauses = Vec::new();

        // 1. Record IDs filter
        if has_ids {
            let mut normalized_ids = Vec::with_capacity(req.record_ids.len());
            for id in &req.record_ids {
                let formatted =
                    format_surreal_record_id(id, table_name).map_err(Status::invalid_argument)?;
                normalized_ids.push(formatted);
            }
            where_clauses.push(format!("id IN [{}]", normalized_ids.join(", ")));
        }

        // 2. Date range filter
        if has_date {
            let date_field = non_empty_trimmed(req.date_field.as_deref())
                .unwrap_or_else(|| "incident_date".to_string());
            let safe_date_field =
                format_surreal_ident(&date_field).map_err(Status::invalid_argument)?;

            let start_opt = match non_empty_trimmed(req.start_date.as_deref()) {
                Some(trimmed) => {
                    Some(parse_flexible_date(&trimmed, false).map_err(Status::invalid_argument)?)
                }
                None => None,
            };

            let end_opt = match non_empty_trimmed(req.end_date.as_deref()) {
                Some(trimmed) => {
                    Some(parse_flexible_date(&trimmed, true).map_err(Status::invalid_argument)?)
                }
                None => None,
            };

            match (start_opt, end_opt) {
                (Some(start_d), Some(end_d)) => {
                    let start_str = start_d.format("%Y-%m-%d").to_string();
                    let end_str = end_d.format("%Y-%m-%d").to_string();
                    where_clauses.push(format!(
                        "(({safe_date_field} >= <datetime>'{start_str}T00:00:00Z' AND {safe_date_field} <= <datetime>'{end_str}T23:59:59Z') OR ({safe_date_field} >= '{start_str}' AND {safe_date_field} <= '{end_str}'))"
                    ));
                }
                (Some(start_d), None) => {
                    let start_str = start_d.format("%Y-%m-%d").to_string();
                    where_clauses.push(format!(
                        "({safe_date_field} >= <datetime>'{start_str}T00:00:00Z' OR {safe_date_field} >= '{start_str}')"
                    ));
                }
                (None, Some(end_d)) => {
                    let end_str = end_d.format("%Y-%m-%d").to_string();
                    where_clauses.push(format!(
                        "({safe_date_field} <= <datetime>'{end_str}T23:59:59Z' OR {safe_date_field} <= '{end_str}')"
                    ));
                }
                (None, None) => {}
            }
        }

        // 3. Status filter
        if let Some(trimmed) = status_filter {
            let escaped = escape_surreal_str(&trimmed);
            where_clauses.push(format!("status = '{escaped}'"));
        }

        let mut query = format!("SELECT * FROM {safe_table}");
        if !where_clauses.is_empty() {
            query.push_str(" WHERE ");
            query.push_str(&where_clauses.join(" AND "));
        }

        if let Some(lim) = req.limit
            && lim > 0
        {
            query.push_str(&format!(" LIMIT {lim}"));
        }
        query.push(';');

        tracing::info!(table = %table_name, sql = %query, "Executing query to fetch records for fact-checking");

        let raw_val = execute_surrealql(&db, &query).await.map_err(|e| {
            tracing::error!(table = %table_name, error = %e, "Failed to query records for fact-checking");
            Status::internal(format!("Failed to query records for fact-checking: {e}"))
        })?;

        let records: Vec<serde_json::Value> = match raw_val {
            serde_json::Value::Array(arr) => {
                if let Some(first) = arr.first()
                    && let Some(inner_arr) = first.get("result").and_then(|r| r.as_array())
                {
                    inner_arr.clone()
                } else {
                    arr
                }
            }
            serde_json::Value::Object(map) => {
                if let Some(serde_json::Value::Array(arr)) = map.get("result") {
                    arr.clone()
                } else {
                    vec![serde_json::Value::Object(map)]
                }
            }
            _ => Vec::new(),
        };

        Ok((db, records))
    }

    /// Executes a fact-check on a single record and optionally updates its status in SurrealDB.
    async fn execute_single_fact_check(
        &self,
        db: &AppDb,
        table_name: &str,
        record: &serde_json::Value,
        update_db_status: bool,
        options: &AgentRunOptions,
    ) -> FactCheckResult {
        let record_id = match record.get("id") {
            Some(serde_json::Value::String(s)) => s.clone(),
            Some(serde_json::Value::Object(o)) => {
                if let (Some(tb), Some(id)) = (o.get("tb"), o.get("id")) {
                    let tb_str = tb.as_str().unwrap_or_default();
                    let id_str = match id {
                        serde_json::Value::String(s) => s.clone(),
                        serde_json::Value::Number(n) => n.to_string(),
                        other => other.to_string().trim_matches('"').to_string(),
                    };
                    format!("{tb_str}:{id_str}")
                } else {
                    serde_json::to_string(o).unwrap_or_default()
                }
            }
            Some(other) => other.to_string().trim_matches('"').to_string(),
            None => String::new(),
        };

        let record_json =
            serde_json::to_string_pretty(record).unwrap_or_else(|_| record.to_string());

        let outcome = match FactCheckerAgent::new(&self.config)
            .check_record(table_name, &record_json, options)
            .await
        {
            Ok(out) => out,
            Err(e) => {
                tracing::error!(
                    table = %table_name,
                    record_id = %record_id,
                    error = %e,
                    "Fact-check LLM call failed"
                );
                return FactCheckResult {
                    record_id,
                    record_json,
                    verdict: "unverifiable".to_string(),
                    status: "Discarded_Irrelevant".to_string(),
                    explanation: format!("Fact check failed: {e}"),
                    sources: Vec::new(),
                    success: false,
                    message: format!("LLM verification error: {e}"),
                    db_updated: false,
                    unverified_sources: Vec::new(),
                };
            }
        };

        let mut db_updated = false;
        if update_db_status && !record_id.is_empty() {
            match format_surreal_record_id(&record_id, table_name) {
                Ok(safe_record_id) => {
                    let escaped_status = escape_surreal_str(&outcome.status);
                    let update_sql =
                        format!("UPDATE {safe_record_id} SET status = '{escaped_status}';");
                    match execute_surrealql(db, &update_sql).await {
                        Ok(_) => {
                            tracing::info!(
                                table = %table_name,
                                record_id = %safe_record_id,
                                status = %outcome.status,
                                "Record status updated in SurrealDB"
                            );
                            db_updated = true;
                        }
                        Err(e) => {
                            tracing::warn!(
                                table = %table_name,
                                record_id = %safe_record_id,
                                error = %e,
                                "Failed to update record status in SurrealDB"
                            );
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        table = %table_name,
                        record_id = %record_id,
                        error = %e,
                        "Skipping SurrealDB status update due to invalid record ID"
                    );
                }
            }
        }

        FactCheckResult {
            record_id,
            record_json,
            verdict: outcome.verdict,
            status: outcome.status,
            explanation: outcome.explanation,
            sources: outcome.sources,
            success: true,
            message: "Fact check completed successfully.".to_string(),
            db_updated,
            unverified_sources: outcome.unverified_sources,
        }
    }

    async fn run_interval_iterations<F, Fut>(
        &self,
        prepared: Arc<PreparedIntervalRun>,
        prompt: &str,
        table_name: &str,
        options: &AgentRunOptions,
        max_parallel: usize,
        mut on_result: F,
    ) where
        F: FnMut(usize, DateIntervalStep, IntervalIterationResult) -> Fut,
        Fut: Future<Output = bool>,
    {
        let concurrency = max_parallel.max(1);
        if concurrency <= 1 || prepared.steps.len() <= 1 {
            for (i, step) in prepared.steps.iter().enumerate() {
                let res = self
                    .execute_single_interval_step(step, prompt, table_name, &prepared, options)
                    .await;
                if !on_result(i, step.clone(), res).await {
                    break;
                }
            }
            return;
        }

        let semaphore = Arc::new(Semaphore::new(concurrency));
        let mut join_set = JoinSet::new();
        for (idx, step) in prepared.steps.iter().cloned().enumerate() {
            let this = self.clone();
            let prepared = Arc::clone(&prepared);
            let prompt = prompt.to_string();
            let table_name = table_name.to_string();
            let options = options.clone();
            let semaphore = Arc::clone(&semaphore);
            join_set.spawn(async move {
                let Ok(_permit) = semaphore.acquire_owned().await else {
                    let failed = IntervalIterationResult {
                        timeframe: step.timeframe_label.clone(),
                        start_date: step.start_date.clone(),
                        end_date: step.end_date.clone(),
                        success: false,
                        records_count: 0,
                        message: "Interval semaphore closed".to_string(),
                        data_json: "[]".to_string(),
                    };
                    return (idx, step, failed);
                };
                let res = this
                    .execute_single_interval_step(&step, &prompt, &table_name, &prepared, &options)
                    .await;
                (idx, step, res)
            });
        }

        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok((idx, step, res)) => {
                    if !on_result(idx, step, res).await {
                        join_set.abort_all();
                        break;
                    }
                }
                Err(err) => {
                    tracing::error!(
                        table = %table_name,
                        error = %err,
                        "PopulateTableInterval worker task failed"
                    );
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_fact_check_iterations<F, Fut>(
        &self,
        db: AppDb,
        table_name: &str,
        records: Arc<Vec<serde_json::Value>>,
        update_db_status: bool,
        options: &AgentRunOptions,
        max_parallel: usize,
        mut on_result: F,
    ) where
        F: FnMut(usize, FactCheckResult) -> Fut,
        Fut: Future<Output = bool>,
    {
        let concurrency = max_parallel.max(1);
        if concurrency <= 1 || records.len() <= 1 {
            for (i, record) in records.iter().enumerate() {
                let res = self
                    .execute_single_fact_check(&db, table_name, record, update_db_status, options)
                    .await;
                if !on_result(i, res).await {
                    break;
                }
            }
            return;
        }

        let semaphore = Arc::new(Semaphore::new(concurrency));
        let mut join_set = JoinSet::new();
        for (idx, record) in records.iter().cloned().enumerate() {
            let this = self.clone();
            let db = db.clone();
            let table_name = table_name.to_string();
            let options = options.clone();
            let semaphore = Arc::clone(&semaphore);
            join_set.spawn(async move {
                let Ok(_permit) = semaphore.acquire_owned().await else {
                    let failed = FactCheckResult {
                        record_id: String::new(),
                        record_json: serde_json::to_string_pretty(&record)
                            .unwrap_or_else(|_| record.to_string()),
                        verdict: "unverifiable".to_string(),
                        status: "Discarded_Irrelevant".to_string(),
                        explanation: "Fact check semaphore closed".to_string(),
                        sources: Vec::new(),
                        success: false,
                        message: "Fact check semaphore closed".to_string(),
                        db_updated: false,
                        unverified_sources: Vec::new(),
                    };
                    return (idx, failed);
                };
                let res = this
                    .execute_single_fact_check(
                        &db,
                        &table_name,
                        &record,
                        update_db_status,
                        &options,
                    )
                    .await;
                (idx, res)
            });
        }

        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok((idx, res)) => {
                    if !on_result(idx, res).await {
                        join_set.abort_all();
                        break;
                    }
                }
                Err(err) => {
                    tracing::error!(
                        table = %table_name,
                        error = %err,
                        "FactCheckEntries worker task failed"
                    );
                }
            }
        }
    }
}

#[tonic::async_trait]
impl TablePopulatorService for TablePopulatorServiceImpl {
    async fn populate_table(
        &self,
        request: Request<PopulateTableRequest>,
    ) -> Result<Response<PopulateTableResponse>, Status> {
        let req = request.into_inner();
        let prompt = req.prompt.trim().to_string();
        let table_name = req.table_name.trim().to_string();

        if prompt.is_empty() && req.file_names.is_empty() {
            tracing::warn!("PopulateTable request rejected: prompt or S3 files must be provided");
            return Err(Status::invalid_argument(
                "Either prompt or S3 file_names must be provided",
            ));
        }
        if table_name.is_empty() {
            tracing::warn!("PopulateTable request rejected: table name must not be empty");
            return Err(Status::invalid_argument("Table name must not be empty"));
        }

        let (resolved_provider, effective_model) =
            resolve_provider_and_model(&self.config, req.provider.as_deref(), req.model.as_deref())
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let effective_provider = resolved_provider.to_string();

        let attachments = self
            .fetch_request_attachments(
                req.s3_connection.as_deref(),
                req.s3_bucket.as_deref(),
                &req.file_names,
                "PopulateTable",
            )
            .await?;

        tracing::info!(
            table = %table_name,
            provider = %effective_provider,
            model = %effective_model,
            has_attachments = !attachments.is_empty(),
            namespace = ?req.namespace,
            database = ?req.database,
            "Received request on server: PopulateTable"
        );

        let effective_prompt = if prompt.is_empty() {
            "Extract all relevant records matching the table schema from the attached S3 document(s)."
                .to_string()
        } else {
            prompt.clone()
        };

        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;

        let comment_str = build_table_comment(&prompt, req.s3_connection.as_deref(), &attachments);
        let prepared = self
            .prepare_table_and_schema(
                &db,
                &table_name,
                req.define_table_sql.as_deref(),
                &comment_str,
                &req.omit_fields,
            )
            .await?;

        // Grounding defaults to false if S3 attachments were provided (unless explicitly requested), else true
        let enable_grounding = req.enable_grounding.unwrap_or(attachments.is_empty());
        let search_tools = self.resolve_request_search_tools(&req)?;

        tracing::info!(
            table = %table_name,
            provider = %effective_provider,
            model = %effective_model,
            grounding = enable_grounding,
            exa = search_tools.enable_exa,
            octen = search_tools.enable_octen,
            has_attachments = !attachments.is_empty(),
            "PopulateTable-Agent starting data extraction"
        );

        let mut disconnect_guard = CallerDisconnectGuard::new("PopulateTable", table_name.clone());
        let this = self.clone();
        let options = AgentRunOptions {
            provider: req.provider.clone(),
            model: req.model.clone(),
            temperature: req.temperature,
            preamble: req.preamble.clone(),
            enable_grounding,
            thinking_level: req.thinking_level.clone(),
            base_url: req.base_url.clone(),
            attachments,
            search_tools,
            mcp_tools: ResolvedMcpTools::empty(),
            fallback_models: req.fallback_models.clone(),
            exhausted_models: None,
            max_turns: None,
            evidence_ledger: None,
            verify_citations: self.config.research.verify_citations,
            tool_concurrency: Some(self.default_tool_concurrency()),
            llm_http_client: Some(self.llm_http_client.clone()),
            tool_http_client: Some(self.tool_http_client.clone()),
        };

        let handle = tokio::spawn(async move {
            let records = match TableExtractorAgent::new(&this.config)
                .extract(
                    &table_name,
                    &effective_prompt,
                    &prepared.model_fields,
                    &options,
                )
                .await
            {
                Ok(r) => {
                    tracing::info!(
                        table = %table_name,
                        records_count = r.len(),
                        "PopulateTable-Agent completed data extraction"
                    );
                    r
                }
                Err(e) => {
                    tracing::error!(
                        table = %table_name,
                        error = %e,
                        "PopulateTable-Agent data extraction failed"
                    );
                    return Err(Status::internal(format!("Agent extraction failed: {e}")));
                }
            };

            let sanitized_records = sanitize_and_map_records(records, &prepared.target_field_names);

            tracing::info!(
                table = %table_name,
                records_count = sanitized_records.len(),
                "PopulateTable-Agent inserting records into SurrealDB"
            );
            let inserted = match insert_dynamic_records(&db, &table_name, &sanitized_records).await
            {
                Ok(ins) => {
                    tracing::info!(
                        table = %table_name,
                        inserted_count = ins.len(),
                        "PopulateTable-Agent successfully inserted records into SurrealDB"
                    );
                    ins
                }
                Err(e) => {
                    tracing::error!(
                        table = %table_name,
                        error = %e,
                        "PopulateTable-Agent failed to insert records into SurrealDB"
                    );
                    return Err(Status::internal(format!(
                        "Failed to insert records into SurrealDB table '{table_name}': {e}"
                    )));
                }
            };

            let records_count = inserted.len() as u64;
            let data_json =
                serde_json::to_string_pretty(&inserted).unwrap_or_else(|_| "[]".to_string());
            let table_schema_json = serde_json::to_string_pretty(&prepared.schema_summary.raw_info)
                .unwrap_or_else(|_| "{}".to_string());

            let effective_ns = req
                .namespace
                .as_deref()
                .unwrap_or(&this.config.db.namespace);
            let effective_db = req.database.as_deref().unwrap_or(&this.config.db.database);

            let reply = PopulateTableResponse {
                success: true,
                table_name: table_name.clone(),
                records_count,
                data_json,
                table_comment: prepared.schema_summary.comment,
                table_schema_json,
                message: format!(
                    "Successfully populated table '{table_name}' in namespace '{effective_ns}', database '{effective_db}' with {records_count} records."
                ),
            };

            tracing::info!(
                table = %table_name,
                records_count,
                "PopulateTable-Agent completed successfully"
            );

            Ok(Response::new(reply))
        });

        let result = handle
            .await
            .map_err(|e| Status::internal(format!("PopulateTable background task failed: {e}")))?;
        disconnect_guard.mark_completed();
        result
    }

    async fn get_table_info(
        &self,
        request: Request<GetTableInfoRequest>,
    ) -> Result<Response<GetTableInfoResponse>, Status> {
        let req = request.into_inner();
        let table_name = req.table_name.trim();

        tracing::info!(
            table = %table_name,
            namespace = ?req.namespace,
            database = ?req.database,
            "Received request on server: GetTableInfo"
        );

        if table_name.is_empty() {
            tracing::warn!("GetTableInfo request rejected: table name must not be empty");
            return Err(Status::invalid_argument("Table name must not be empty"));
        }

        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;

        let summary = get_table_schema_summary(&db, table_name)
            .await
            .map_err(|e| {
                tracing::error!(table = %table_name, error = %e, "Failed to query table info");
                Status::internal(format!(
                    "Failed to query table info for '{table_name}': {e}"
                ))
            })?;

        let schema_json = serde_json::to_string_pretty(&summary.raw_info).unwrap_or_default();

        let reply = GetTableInfoResponse {
            table_name: summary.table_name,
            comment: summary.comment,
            schema_json,
            fields: summary.fields,
        };

        tracing::info!(table = %table_name, "GetTableInfo request completed successfully");
        Ok(Response::new(reply))
    }

    async fn list_tables(
        &self,
        request: Request<ListTablesRequest>,
    ) -> Result<Response<ListTablesResponse>, Status> {
        let req = request.into_inner();
        tracing::info!(
            namespace = ?req.namespace,
            database = ?req.database,
            "Received request on server: ListTables"
        );

        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;

        let tables = get_defined_tables(&db).await.map_err(|e| {
            tracing::error!(error = %e, "Failed to list tables");
            Status::internal(format!("Failed to list tables: {e}"))
        })?;

        tracing::info!(
            tables_count = tables.len(),
            "ListTables request completed successfully"
        );
        Ok(Response::new(ListTablesResponse { tables }))
    }

    async fn execute_surreal_ql(
        &self,
        request: Request<ExecuteSurrealQlRequest>,
    ) -> Result<Response<ExecuteSurrealQlResponse>, Status> {
        let req = request.into_inner();
        let sql = req.sql.trim();

        tracing::info!(
            sql = %sql,
            namespace = ?req.namespace,
            database = ?req.database,
            "Received request on server: ExecuteSurrealQl"
        );

        if sql.is_empty() {
            tracing::warn!("ExecuteSurrealQl request rejected: SQL query must not be empty");
            return Err(Status::invalid_argument("SQL query must not be empty"));
        }

        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;

        match execute_surrealql(&db, sql).await {
            Ok(result) => {
                let result_json = serde_json::to_string_pretty(&result).unwrap_or_default();
                tracing::info!("ExecuteSurrealQl request completed successfully");
                Ok(Response::new(ExecuteSurrealQlResponse {
                    success: true,
                    result_json,
                    message: "Query executed successfully".to_string(),
                }))
            }
            Err(e) => {
                tracing::error!(error = %e, "ExecuteSurrealQl query failed");
                Ok(Response::new(ExecuteSurrealQlResponse {
                    success: false,
                    result_json: "{}".to_string(),
                    message: format!("Query failed: {e}"),
                }))
            }
        }
    }

    async fn populate_table_interval(
        &self,
        request: Request<PopulateTableIntervalRequest>,
    ) -> Result<Response<PopulateTableIntervalResponse>, Status> {
        let req = request.into_inner();
        let prompt = req.prompt.trim().to_string();
        let table_name = req.table_name.trim().to_string();
        let max_parallel = self.resolve_interval_max_parallel(req.max_parallel)?;

        tracing::info!(
            table = %table_name,
            interval = %req.interval,
            start_date = %req.start_date,
            end_date = %req.end_date,
            max_parallel = max_parallel,
            provider = ?req.provider,
            model = ?req.model,
            namespace = ?req.namespace,
            database = ?req.database,
            "Received request on server: PopulateTableInterval"
        );

        let search_tools = self.resolve_request_search_tools(&req)?;

        let prepared = Arc::new(
            self.prepare_interval_run(&req, &prompt, &table_name)
                .await?,
        );
        tracing::info!(
            table = %table_name,
            total_steps = prepared.steps.len(),
            max_parallel = max_parallel,
            "PopulateTableInterval prepared steps; starting execution"
        );

        let mut disconnect_guard =
            CallerDisconnectGuard::new("PopulateTableInterval", table_name.clone());
        let this = self.clone();

        let options = self.build_interval_run_options(&req, search_tools);

        let handle = tokio::spawn(async move {
            let total_steps = prepared.steps.len();
            let mut ordered_slots: Vec<Option<IntervalIterationResult>> = vec![None; total_steps];
            let mut total_records_count = 0u64;
            let mut completed_iterations = 0u32;
            let mut failed_iterations = 0u32;

            this.run_interval_iterations(
                Arc::clone(&prepared),
                &prompt,
                &table_name,
                &options,
                max_parallel,
                |i, step, res| {
                    if res.success {
                        completed_iterations += 1;
                        total_records_count += res.records_count;
                    } else {
                        failed_iterations += 1;
                    }

                    tracing::info!(
                        table = %table_name,
                        step = i + 1,
                        total_steps = total_steps,
                        timeframe = %step.timeframe_label,
                        success = res.success,
                        records = res.records_count,
                        total_records_so_far = total_records_count,
                        "PopulateTableInterval step iteration finished"
                    );

                    if let Some(slot) = ordered_slots.get_mut(i) {
                        *slot = Some(res);
                    }
                    std::future::ready(true)
                },
            )
            .await;

            let iterations: Vec<IntervalIterationResult> =
                ordered_slots.into_iter().flatten().collect();
            let effective_ns = &prepared.effective_ns;
            let effective_db = &prepared.effective_db;
            let reply = PopulateTableIntervalResponse {
                success: failed_iterations == 0,
                table_name: table_name.clone(),
                total_records_count,
                completed_iterations,
                failed_iterations,
                iterations,
                message: format!(
                    "PopulateTableInterval for table '{table_name}' in namespace '{effective_ns}', database '{effective_db}': {completed_iterations}/{total_steps} iterations successful, {total_records_count} records inserted."
                ),
            };

            Ok::<Response<PopulateTableIntervalResponse>, Status>(Response::new(reply))
        });

        let result = handle.await.map_err(|e| {
            Status::internal(format!("PopulateTableInterval background task failed: {e}"))
        })?;
        disconnect_guard.mark_completed();
        result
    }

    type PopulateTableIntervalStreamStream =
        ReceiverStream<Result<IntervalIterationResult, Status>>;

    async fn populate_table_interval_stream(
        &self,
        request: Request<PopulateTableIntervalRequest>,
    ) -> Result<Response<Self::PopulateTableIntervalStreamStream>, Status> {
        let req = request.into_inner();
        let prompt = req.prompt.trim().to_string();
        let table_name = req.table_name.trim().to_string();
        let max_parallel = self.resolve_interval_max_parallel(req.max_parallel)?;

        tracing::info!(
            table = %table_name,
            interval = %req.interval,
            start_date = %req.start_date,
            end_date = %req.end_date,
            max_parallel = max_parallel,
            provider = ?req.provider,
            model = ?req.model,
            namespace = ?req.namespace,
            database = ?req.database,
            "Received request on server: PopulateTableIntervalStream"
        );

        let search_tools = self.resolve_request_search_tools(&req)?;

        let prepared = Arc::new(
            self.prepare_interval_run(&req, &prompt, &table_name)
                .await?,
        );
        tracing::info!(
            table = %table_name,
            total_steps = prepared.steps.len(),
            max_parallel = max_parallel,
            "PopulateTableIntervalStream prepared steps; starting streaming execution"
        );

        let (tx, rx) = tokio::sync::mpsc::channel(16.max(max_parallel * 2));
        let this = self.clone();
        let options = self.build_interval_run_options(&req, search_tools);

        tokio::spawn(async move {
            this.run_interval_iterations(
                prepared,
                &prompt,
                &table_name,
                &options,
                max_parallel,
                |_, _, res| {
                    let tx = tx.clone();
                    async move { tx.send(Ok(res)).await.is_ok() }
                },
            )
            .await;
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn fact_check_entries(
        &self,
        request: Request<FactCheckEntriesRequest>,
    ) -> Result<Response<FactCheckEntriesResponse>, Status> {
        let req = request.into_inner();
        let table_name = req.table_name.trim().to_string();
        let max_parallel = self.resolve_fact_check_max_parallel(req.max_parallel)?;

        tracing::info!(
            table = %table_name,
            max_parallel = max_parallel,
            provider = ?req.provider,
            model = ?req.model,
            namespace = ?req.namespace,
            database = ?req.database,
            "Received request on server: FactCheckEntries"
        );

        let search_tools = self.resolve_request_search_tools(&req)?;

        let (db, records) = self.fetch_records_for_fact_check(&req).await?;
        let total_found = records.len();
        tracing::info!(
            table = %table_name,
            count = total_found,
            max_parallel = max_parallel,
            exa = search_tools.enable_exa,
            octen = search_tools.enable_octen,
            "Starting batch fact-check"
        );

        let update_db_status = req.update_db_status.unwrap_or(true);
        let options = self.build_fact_check_run_options(&req, search_tools);
        let records = Arc::new(records);
        let mut disconnect_guard =
            CallerDisconnectGuard::new("FactCheckEntries", table_name.clone());
        let this = self.clone();

        let handle = tokio::spawn(async move {
            let mut ordered_slots: Vec<Option<FactCheckResult>> = vec![None; total_found];
            let mut confirmed_count = 0u64;
            let mut disputed_count = 0u64;
            let mut unverifiable_count = 0u64;
            let mut failed_count = 0u64;
            let mut checked_status_count = 0u64;
            let mut discarded_status_count = 0u64;

            this.run_fact_check_iterations(
                db,
                &table_name,
                records,
                update_db_status,
                &options,
                max_parallel,
                |idx, res| {
                    if res.success {
                        match res.verdict.as_str() {
                            "confirmed" => confirmed_count += 1,
                            "disputed" => disputed_count += 1,
                            _ => unverifiable_count += 1,
                        }
                        match res.status.as_str() {
                            "Checked" => checked_status_count += 1,
                            _ => discarded_status_count += 1,
                        }
                    } else {
                        failed_count += 1;
                    }

                    if let Some(slot) = ordered_slots.get_mut(idx) {
                        *slot = Some(res);
                    }
                    std::future::ready(true)
                },
            )
            .await;

            let results: Vec<FactCheckResult> = ordered_slots.into_iter().flatten().collect();
            let total_checked = results.len() as u64;
            let response = FactCheckEntriesResponse {
                success: failed_count == 0,
                table_name: table_name.clone(),
                total_checked,
                confirmed_count,
                disputed_count,
                unverifiable_count,
                failed_count,
                checked_status_count,
                discarded_status_count,
                results,
                message: format!(
                    "Fact-checked {total_checked} records from table '{table_name}': {confirmed_count} confirmed (status: Checked), {disputed_count} disputed, {unverifiable_count} unverifiable (status: Discarded_Irrelevant), {failed_count} failed."
                ),
            };

            Ok::<Response<FactCheckEntriesResponse>, Status>(Response::new(response))
        });

        let result = handle.await.map_err(|e| {
            Status::internal(format!("FactCheckEntries background task failed: {e}"))
        })?;
        disconnect_guard.mark_completed();
        result
    }

    type FactCheckEntriesStreamStream = ReceiverStream<Result<FactCheckResult, Status>>;

    async fn fact_check_entries_stream(
        &self,
        request: Request<FactCheckEntriesRequest>,
    ) -> Result<Response<Self::FactCheckEntriesStreamStream>, Status> {
        let req = request.into_inner();
        let table_name = req.table_name.trim().to_string();
        let max_parallel = self.resolve_fact_check_max_parallel(req.max_parallel)?;

        tracing::info!(
            table = %table_name,
            max_parallel = max_parallel,
            provider = ?req.provider,
            model = ?req.model,
            namespace = ?req.namespace,
            database = ?req.database,
            "Received request on server: FactCheckEntriesStream"
        );

        let search_tools = self.resolve_request_search_tools(&req)?;

        let (db, records) = self.fetch_records_for_fact_check(&req).await?;
        tracing::info!(
            table = %table_name,
            count = records.len(),
            max_parallel = max_parallel,
            "FactCheckEntriesStream starting streaming execution"
        );

        let (tx, rx) = tokio::sync::mpsc::channel(16.max(max_parallel * 2));

        let this = self.clone();
        let update_db_status = req.update_db_status.unwrap_or(true);
        let options = self.build_fact_check_run_options(&req, search_tools);
        let records = Arc::new(records);

        tokio::spawn(async move {
            this.run_fact_check_iterations(
                db,
                &table_name,
                records,
                update_db_status,
                &options,
                max_parallel,
                |_, res| {
                    let tx = tx.clone();
                    async move { tx.send(Ok(res)).await.is_ok() }
                },
            )
            .await;
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn populate_table_exa(
        &self,
        request: Request<PopulateTableRequest>,
    ) -> Result<Response<PopulateTableResponse>, Status> {
        let mut req = request.into_inner();
        req.enable_exa = Some(true);
        self.populate_table(Request::new(req)).await
    }

    async fn populate_table_interval_exa(
        &self,
        request: Request<PopulateTableIntervalRequest>,
    ) -> Result<Response<PopulateTableIntervalResponse>, Status> {
        let mut req = request.into_inner();
        req.enable_exa = Some(true);
        self.populate_table_interval(Request::new(req)).await
    }

    type PopulateTableIntervalExaStreamStream =
        ReceiverStream<Result<IntervalIterationResult, Status>>;

    async fn populate_table_interval_exa_stream(
        &self,
        request: Request<PopulateTableIntervalRequest>,
    ) -> Result<Response<Self::PopulateTableIntervalExaStreamStream>, Status> {
        let mut req = request.into_inner();
        req.enable_exa = Some(true);
        self.populate_table_interval_stream(Request::new(req)).await
    }

    async fn populate_table_octen(
        &self,
        request: Request<PopulateTableRequest>,
    ) -> Result<Response<PopulateTableResponse>, Status> {
        let mut req = request.into_inner();
        req.enable_octen = Some(true);
        self.populate_table(Request::new(req)).await
    }

    async fn populate_table_interval_octen(
        &self,
        request: Request<PopulateTableIntervalRequest>,
    ) -> Result<Response<PopulateTableIntervalResponse>, Status> {
        let mut req = request.into_inner();
        req.enable_octen = Some(true);
        self.populate_table_interval(Request::new(req)).await
    }

    type PopulateTableIntervalOctenStreamStream =
        ReceiverStream<Result<IntervalIterationResult, Status>>;

    async fn populate_table_interval_octen_stream(
        &self,
        request: Request<PopulateTableIntervalRequest>,
    ) -> Result<Response<Self::PopulateTableIntervalOctenStreamStream>, Status> {
        let mut req = request.into_inner();
        req.enable_octen = Some(true);
        self.populate_table_interval_stream(Request::new(req)).await
    }

    async fn run_manager_agent(
        &self,
        request: Request<RunManagerAgentRequest>,
    ) -> Result<Response<RunManagerAgentResponse>, Status> {
        let req = request.into_inner();
        let objective = req.objective.trim().to_string();

        if objective.is_empty() && req.file_names.is_empty() {
            return Err(Status::invalid_argument(
                "Either objective or S3 file_names must be provided",
            ));
        }
        if req.max_spawns == Some(0) {
            return Err(Status::invalid_argument(
                "max_spawns must be greater than 0",
            ));
        }
        if req.max_parallel == Some(0) {
            return Err(Status::invalid_argument(
                "max_parallel must be greater than 0",
            ));
        }
        if req.max_manager_turns == Some(0) {
            return Err(Status::invalid_argument(
                "max_manager_turns must be greater than 0",
            ));
        }

        let (resolved_provider, effective_model) =
            resolve_provider_and_model(&self.config, req.provider.as_deref(), req.model.as_deref())
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let effective_provider = resolved_provider.to_string();

        normalize_thinking_level(req.thinking_level.as_deref())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let roles = build_role_registry(&req.custom_roles, &req.enabled_roles)?;
        let mut manager_config = ManagerConfig::new().with_roles(roles);
        if let Some(max_spawns) = req.max_spawns {
            manager_config = manager_config.with_max_spawns(max_spawns as usize);
        }
        if let Some(max_parallel) = req.max_parallel {
            manager_config = manager_config.with_max_parallel(max_parallel as usize);
        }
        if let Some(max_turns) = req.max_manager_turns {
            manager_config = manager_config.with_max_manager_turns(max_turns as usize);
        }
        if let Some(preamble) = non_empty_trimmed(req.preamble.as_deref()) {
            manager_config = manager_config.with_manager_preamble(preamble);
        }

        let ledger_enabled = req
            .enable_ledger
            .unwrap_or(self.config.research.ledger_enabled);
        let verify_citations = req
            .verify_citations
            .unwrap_or(self.config.research.verify_citations);
        let fresh_eyes_review = req
            .fresh_eyes_review
            .unwrap_or(self.config.research.fresh_eyes_review);
        let skills_enabled = self.config.research.skills_enabled || !req.skills.is_empty();
        let max_spawn_output_bytes = req
            .max_spawn_output_bytes
            .map(|b| b as usize)
            .unwrap_or(self.config.research.max_spawn_output_bytes);
        manager_config = manager_config
            .with_ledger_enabled(ledger_enabled)
            .with_verify_citations(verify_citations)
            .with_fresh_eyes_review(fresh_eyes_review)
            .with_skills_enabled(skills_enabled)
            .with_max_spawn_output_bytes(max_spawn_output_bytes)
            .with_preload_skills(
                req.skills
                    .iter()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect(),
            );
        if let Some(ap) = non_empty_trimmed(req.audit_provider.as_deref())
            .or_else(|| non_empty_trimmed(self.config.research.audit_provider.as_deref()))
        {
            manager_config = manager_config.with_audit_provider(ap);
        }
        if let Some(am) = non_empty_trimmed(req.audit_model.as_deref())
            .or_else(|| non_empty_trimmed(self.config.research.audit_model.as_deref()))
        {
            manager_config = manager_config.with_audit_model(am);
        }
        if let Some(t) = req
            .timeout_secs
            .or(self.config.research.default_timeout_secs)
            .filter(|&s| s > 0)
        {
            manager_config = manager_config.with_timeout_secs(t);
        }

        let search_tools = self.resolve_request_search_tools(&req)?;
        let mcp_selection = McpSelection {
            enabled: req.enable_mcp,
            server_url: req.mcp_server_url.clone(),
            auth_username: req.mcp_auth_username.clone(),
            auth_password: req.mcp_auth_password.clone(),
            bearer_token: req.mcp_bearer_token.clone(),
            allowed_tools: req.mcp_allowed_tools.clone(),
            target_database: req.target_database.clone(),
        };
        let mcp_tools = resolve_mcp_tools(&self.config, &mcp_selection)
            .await
            .map_err(|e| match e {
                crate::agents::AgentError::Config(msg) => Status::invalid_argument(msg),
                other => Status::internal(format!("Failed to initialize MCP tools: {other}")),
            })?;

        let attachments = self
            .fetch_request_attachments(
                req.s3_connection.as_deref(),
                req.s3_bucket.as_deref(),
                &req.file_names,
                "RunManagerAgent",
            )
            .await?;

        let target_table = non_empty_trimmed(req.table_name.as_deref());
        let base_objective = if !objective.is_empty() {
            objective.clone()
        } else if target_table.is_some() {
            "Extract all relevant records matching the table schema from the attached S3 document(s)."
                .to_string()
        } else {
            "Analyze the attached S3 document(s) and fulfill the requested objective.".to_string()
        };
        let target_database = non_empty_trimmed(req.target_database.as_deref());
        let effective_objective = if let Some(ref db_name) = target_database {
            format!(
                "{base_objective}\n\nTARGET SURREALDB DATABASE: '{db_name}'. Use or create this database via the MCP tools (NEVER target 'main')."
            )
        } else {
            base_objective
        };

        let table_ctx = if let Some(ref table_name) = target_table {
            let db = self
                .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
                .await?;
            manager_config = manager_config.with_db(Arc::new(db.clone()));
            let comment_str =
                build_table_comment(&objective, req.s3_connection.as_deref(), &attachments);
            let prepared = self
                .prepare_table_and_schema(
                    &db,
                    table_name,
                    req.define_table_sql.as_deref(),
                    &comment_str,
                    &req.omit_fields,
                )
                .await?;
            Some((table_name.clone(), db, prepared))
        } else {
            if (ledger_enabled || skills_enabled)
                && let Ok(db) = self
                    .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
                    .await
            {
                manager_config = manager_config.with_db(Arc::new(db));
            }
            None
        };

        let enable_grounding = req.enable_grounding.unwrap_or(attachments.is_empty());
        tracing::info!(
            provider = %effective_provider,
            model = %effective_model,
            table = ?target_table,
            max_spawns = manager_config.max_spawns,
            max_parallel = manager_config.max_parallel,
            max_manager_turns = manager_config.max_manager_turns,
            roles_count = manager_config.roles.list().len(),
            grounding = enable_grounding,
            exa = search_tools.enable_exa,
            octen = search_tools.enable_octen,
            mcp_tools_count = mcp_tools.tool_names().len(),
            target_database = ?target_database,
            has_attachments = !attachments.is_empty(),
            "RunManagerAgent starting orchestration"
        );

        let guard_label = target_table.unwrap_or_else(|| "<manager>".to_string());
        let mut disconnect_guard = CallerDisconnectGuard::new("RunManagerAgent", guard_label);
        let this = self.clone();
        let mcp_tools_cleanup = mcp_tools.clone();
        let options = AgentRunOptions {
            provider: req.provider,
            model: req.model,
            temperature: req.temperature,
            preamble: req.preamble,
            enable_grounding,
            thinking_level: req.thinking_level,
            base_url: req.base_url,
            attachments,
            search_tools,
            mcp_tools,
            fallback_models: req.fallback_models,
            exhausted_models: Some(ExhaustedModelTracker::new()),
            max_turns: None,
            evidence_ledger: None,
            verify_citations,
            tool_concurrency: Some(self.default_tool_concurrency()),
            llm_http_client: Some(self.llm_http_client.clone()),
            tool_http_client: Some(self.tool_http_client.clone()),
        };

        let handle = tokio::spawn(async move {
            let manager = ManagerAgent::with_config(Arc::clone(&this.config), manager_config);

            let outcome = if let Some((table_name, db, prepared)) = table_ctx {
                let (records, run_result) = manager
                    .run_for_table_extraction(
                        &table_name,
                        &effective_objective,
                        &prepared.model_fields,
                        &options,
                    )
                    .await
                    .map_err(|e| {
                        tracing::error!(table = %table_name, error = %e, "RunManagerAgent table extraction failed");
                        match e {
                            AgentError::Timeout(_) => Status::deadline_exceeded(e.to_string()),
                            AgentError::Config(_) => Status::invalid_argument(e.to_string()),
                            _ => Status::internal(format!("ManagerAgent table extraction failed: {e}")),
                        }
                    })?;

                let sanitized_records =
                    sanitize_and_map_records(records, &prepared.target_field_names);
                let inserted = insert_dynamic_records(&db, &table_name, &sanitized_records)
                    .await
                    .map_err(|e| {
                        tracing::error!(table = %table_name, error = %e, "RunManagerAgent DB insertion failed");
                        Status::internal(format!(
                            "Failed to insert records into SurrealDB table '{table_name}': {e}"
                        ))
                    })?;

                let records_count = inserted.len() as u64;
                let data_json =
                    serde_json::to_string_pretty(&inserted).unwrap_or_else(|_| "[]".to_string());
                let spawned_runs = map_spawned_runs(run_result.spawned_runs);
                let spawned_count = spawned_runs.len();

                Ok(Response::new(RunManagerAgentResponse {
                    success: true,
                    final_response: run_result.final_response,
                    manager_model: run_result.manager_model,
                    spawned_runs,
                    total_duration_ms: run_result.total_duration_ms,
                    message: format!(
                        "ManagerAgent populated table '{table_name}' with {records_count} records across {spawned_count} spawned role runs."
                    ),
                    table_name: Some(table_name),
                    records_count,
                    data_json,
                    verified_sources: run_result.verified_sources,
                    unverified_sources: run_result.unverified_sources,
                    fresh_eyes_verdict: run_result
                        .fresh_eyes_review
                        .as_ref()
                        .map(|r| r.verdict.clone()),
                    fresh_eyes_summary: run_result
                        .fresh_eyes_review
                        .as_ref()
                        .map(|r| r.summary.clone()),
                    ledger_run_id: run_result.ledger_run_id,
                }))
            } else {
                let run_result =
                    manager
                        .run(&effective_objective, &options)
                        .await
                        .map_err(|e| {
                            tracing::error!(error = %e, "RunManagerAgent failed");
                            match e {
                                AgentError::Timeout(_) => Status::deadline_exceeded(e.to_string()),
                                AgentError::Config(_) => Status::invalid_argument(e.to_string()),
                                _ => {
                                    Status::internal(format!("ManagerAgent execution failed: {e}"))
                                }
                            }
                        })?;

                let spawned_runs = map_spawned_runs(run_result.spawned_runs);
                let spawned_count = spawned_runs.len();

                Ok(Response::new(RunManagerAgentResponse {
                    success: true,
                    final_response: run_result.final_response,
                    manager_model: run_result.manager_model,
                    spawned_runs,
                    total_duration_ms: run_result.total_duration_ms,
                    message: format!(
                        "ManagerAgent completed successfully with {spawned_count} spawned role runs."
                    ),
                    table_name: None,
                    records_count: 0,
                    data_json: String::new(),
                    verified_sources: run_result.verified_sources,
                    unverified_sources: run_result.unverified_sources,
                    fresh_eyes_verdict: run_result
                        .fresh_eyes_review
                        .as_ref()
                        .map(|r| r.verdict.clone()),
                    fresh_eyes_summary: run_result
                        .fresh_eyes_review
                        .as_ref()
                        .map(|r| r.summary.clone()),
                    ledger_run_id: run_result.ledger_run_id,
                }))
            };

            if mcp_tools_cleanup.has_any() {
                mcp_tools_cleanup.close_all().await;
            }
            outcome
        });

        let result = handle.await.map_err(|e| {
            Status::internal(format!("RunManagerAgent background task failed: {e}"))
        })?;
        disconnect_guard.mark_completed();
        result
    }

    async fn upload_skill(
        &self,
        request: Request<UploadSkillRequest>,
    ) -> Result<Response<UploadSkillResponse>, Status> {
        let req = request.into_inner();
        if req.content.trim().is_empty() {
            return Err(Status::invalid_argument("Skill content must not be empty"));
        }

        let parsed = parse_skill_markdown(&req.content);
        let raw_name = non_empty_trimmed(req.name.as_deref())
            .or(parsed.name)
            .ok_or_else(|| {
                Status::invalid_argument(
                    "Skill name is required (provide `name` field or YAML frontmatter `name:` in SKILL.md)",
                )
            })?;
        let description = non_empty_trimmed(req.description.as_deref())
            .or(parsed.description)
            .unwrap_or_default();

        let body = if parsed.body.is_empty() {
            req.content.trim().to_string()
        } else {
            parsed.body
        };

        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;

        let stored = upsert_skill(
            &db,
            &AgentSkill {
                name: raw_name,
                description,
                content: body,
                tags: req.tags,
                source_url: req.source_url,
                enabled: req.enabled.unwrap_or(true),
                updated_at: chrono::Utc::now().to_rfc3339(),
            },
        )
        .await
        .map_err(|e| Status::invalid_argument(format!("Failed to upload skill: {e}")))?;

        let msg = format!("Uploaded skill '{}'", stored.name);
        Ok(Response::new(UploadSkillResponse {
            success: true,
            skill: Some(map_agent_skill_msg(stored)),
            message: msg,
        }))
    }

    async fn list_skills(
        &self,
        request: Request<ListSkillsRequest>,
    ) -> Result<Response<ListSkillsResponse>, Status> {
        let req = request.into_inner();
        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;
        let skills = list_skills(&db, req.enabled_only.unwrap_or(false), req.tag.as_deref())
            .await
            .map_err(|e| Status::internal(format!("Failed to list skills: {e}")))?;
        Ok(Response::new(ListSkillsResponse {
            skills: skills.into_iter().map(map_agent_skill_msg).collect(),
        }))
    }

    async fn get_skill(
        &self,
        request: Request<GetSkillRequest>,
    ) -> Result<Response<GetSkillResponse>, Status> {
        let req = request.into_inner();
        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;
        let skill = get_skill(&db, &req.name)
            .await
            .map_err(|e| Status::invalid_argument(format!("Failed to get skill: {e}")))?;
        Ok(Response::new(GetSkillResponse {
            found: skill.is_some(),
            skill: skill.map(map_agent_skill_msg),
        }))
    }

    async fn delete_skill(
        &self,
        request: Request<DeleteSkillRequest>,
    ) -> Result<Response<DeleteSkillResponse>, Status> {
        let req = request.into_inner();
        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;
        let deleted = delete_skill(&db, &req.name)
            .await
            .map_err(|e| Status::invalid_argument(format!("Failed to delete skill: {e}")))?;
        let message = if deleted {
            format!("Deleted skill '{}'", req.name.trim())
        } else {
            format!("Skill '{}' was not found", req.name.trim())
        };
        Ok(Response::new(DeleteSkillResponse {
            success: true,
            deleted,
            message,
        }))
    }

    async fn list_research_runs(
        &self,
        request: Request<ListResearchRunsRequest>,
    ) -> Result<Response<ListResearchRunsResponse>, Status> {
        let req = request.into_inner();
        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;
        let limit = req.limit.unwrap_or(20) as usize;
        let runs = query_recent_runs(&db, req.topic_filter.as_deref(), limit)
            .await
            .map_err(|e| Status::internal(format!("Failed to query research runs: {e}")))?;
        let dead_ends = query_dead_ends(&db, req.topic_filter.as_deref(), limit)
            .await
            .map_err(|e| Status::internal(format!("Failed to query research dead ends: {e}")))?;

        Ok(Response::new(ListResearchRunsResponse {
            runs: runs
                .into_iter()
                .map(|r| ResearchRunMessage {
                    run_id: r.run_id,
                    objective: r.objective,
                    target_table: r.target_table,
                    manager_model: r.manager_model,
                    provider: r.provider,
                    spawned_count: r.spawned_count,
                    records_count: r.records_count,
                    verified_sources: r.verified_urls,
                    dropped_urls: r.dropped_urls,
                    fresh_eyes_verdict: r.fresh_eyes_verdict,
                    summary: r.summary,
                    success: r.success,
                    duration_ms: r.duration_ms,
                    created_at: r.created_at,
                })
                .collect(),
            dead_ends: dead_ends
                .into_iter()
                .map(|d| ResearchDeadEndMessage {
                    run_id: d.run_id,
                    topic: d.topic,
                    query: d.query,
                    reason: d.reason,
                    source: d.source,
                    created_at: d.created_at,
                })
                .collect(),
        }))
    }

    async fn run_autonomous_research(
        &self,
        request: Request<AutonomousResearchRequest>,
    ) -> Result<Response<AutonomousResearchResponse>, Status> {
        let prepared = self
            .prepare_autonomous_run(request.into_inner(), "RunAutonomousResearch")
            .await?;
        let mut disconnect_guard = CallerDisconnectGuard::new(
            "RunAutonomousResearch",
            prepared.goal_cfg.result_table.clone(),
        );

        let handle = tokio::spawn(async move {
            let outcome = prepared
                .engine
                .run(&prepared.goal_cfg, &prepared.options, None)
                .await
                .map_err(|e| map_agent_error(e, "Autonomous research failed"))
                .map(|report| Response::new(map_autonomous_report(report)));

            if prepared.mcp_tools_cleanup.has_any() {
                prepared.mcp_tools_cleanup.close_all().await;
            }
            outcome
        });

        let result = handle.await.map_err(|e| {
            Status::internal(format!("RunAutonomousResearch background task failed: {e}"))
        })?;
        disconnect_guard.mark_completed();
        result
    }

    type RunAutonomousResearchStreamStream =
        ReceiverStream<Result<AutonomousProgressEvent, Status>>;

    async fn run_autonomous_research_stream(
        &self,
        request: Request<AutonomousResearchRequest>,
    ) -> Result<Response<Self::RunAutonomousResearchStreamStream>, Status> {
        let prepared = self
            .prepare_autonomous_run(request.into_inner(), "RunAutonomousResearchStream")
            .await?;

        let (out_tx, out_rx) =
            tokio::sync::mpsc::channel::<Result<AutonomousProgressEvent, Status>>(64);
        let (evt_tx, mut evt_rx) = tokio::sync::mpsc::channel::<RustAutonomousProgressEvent>(64);

        let fwd_tx = out_tx.clone();
        let forwarder = tokio::spawn(async move {
            while let Some(evt) = evt_rx.recv().await {
                if fwd_tx.send(Ok(map_autonomous_event(evt))).await.is_err() {
                    break;
                }
            }
        });

        tokio::spawn(async move {
            let outcome = prepared
                .engine
                .run(&prepared.goal_cfg, &prepared.options, Some(evt_tx))
                .await;
            if prepared.mcp_tools_cleanup.has_any() {
                prepared.mcp_tools_cleanup.close_all().await;
            }
            let _ = forwarder.await;
            if let Err(err) = outcome {
                let status = map_agent_error(err, "Autonomous research failed");
                let _ = out_tx.send(Err(status)).await;
            }
        });

        Ok(Response::new(ReceiverStream::new(out_rx)))
    }

    async fn get_autonomous_research_status(
        &self,
        request: Request<GetAutonomousResearchStatusRequest>,
    ) -> Result<Response<GetAutonomousResearchStatusResponse>, Status> {
        let req = request.into_inner();
        let goal_id = req.goal_id.trim().to_string();
        if goal_id.is_empty() {
            return Err(Status::invalid_argument("goal_id must not be empty"));
        }

        let state_table = if !req.state_table.trim().is_empty() {
            req.state_table.trim().to_string()
        } else if let Some(rt) = non_empty_trimmed(req.result_table.as_deref()) {
            default_state_table(&rt)
        } else {
            return Err(Status::invalid_argument(
                "Either state_table or result_table must be provided",
            ));
        };

        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;
        let engine = AutonomousResearchEngine::new(Arc::clone(&self.config), Arc::new(db));
        let state_opt = engine
            .get_status(&state_table, &goal_id)
            .await
            .map_err(|e| map_agent_error(e, "Failed to get autonomous research status"))?;

        let Some(state) = state_opt else {
            return Ok(Response::new(GetAutonomousResearchStatusResponse {
                found: false,
                goal_id,
                state_table: state_table.clone(),
                message: format!("Goal not found in state table '{state_table}'"),
                ..Default::default()
            }));
        };

        let slices = state
            .slices
            .into_iter()
            .map(|s| WorkSliceStatusMsg {
                slice_id: s.slice_id,
                label: s.label,
                query_focus: s.query_focus,
                start_date: s.start_date,
                end_date: s.end_date,
                region_or_scope: s.region_or_scope,
                status: s.status.as_str().to_string(),
                attempts: s.attempts,
                candidates_found: s.candidates_found,
                last_error: s.last_error,
                updated_at: s.updated_at,
            })
            .collect();

        Ok(Response::new(GetAutonomousResearchStatusResponse {
            found: true,
            goal_id: state.goal_id,
            goal: state.goal,
            topic: state.topic,
            result_table: state.result_table,
            candidates_table: state.candidates_table,
            state_table: state.state_table,
            status: state.status.as_str().to_string(),
            current_round: state.current_round,
            max_rounds: state.max_rounds,
            total_spawns_used: state.total_spawns_used,
            slices,
            coverage_notes: state.coverage_notes,
            dead_ends: state.dead_ends,
            discovered_count: state.discovered_count,
            evaluated_count: state.evaluated_count,
            enriched_count: state.enriched_count,
            verified_count: state.verified_count,
            promoted_count: state.promoted_count,
            rejected_count: state.rejected_count,
            stop_reason: state.stop_reason,
            created_at: state.created_at,
            updated_at: state.updated_at,
            message: "Goal status retrieved successfully".to_string(),
        }))
    }

    async fn verify_research_entries(
        &self,
        request: Request<VerifyResearchEntriesRequest>,
    ) -> Result<Response<VerifyResearchEntriesResponse>, Status> {
        let req = request.into_inner();
        let result_table = req.result_table.trim().to_string();
        if result_table.is_empty() {
            return Err(Status::invalid_argument("result_table must not be empty"));
        }
        if req.max_parallel == Some(0) {
            return Err(Status::invalid_argument(
                "max_parallel must be greater than 0",
            ));
        }

        let (resolved_provider, effective_model) =
            resolve_provider_and_model(&self.config, req.provider.as_deref(), req.model.as_deref())
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
        normalize_thinking_level(req.thinking_level.as_deref())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let search_tools = self.resolve_request_search_tools(&req)?;
        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;

        let verify_citations = req
            .verify_citations
            .unwrap_or(self.config.research.verify_citations);
        let audit_provider = non_empty_trimmed(req.audit_provider.as_deref())
            .or_else(|| non_empty_trimmed(self.config.research.audit_provider.as_deref()));
        let audit_model = non_empty_trimmed(req.audit_model.as_deref())
            .or_else(|| non_empty_trimmed(self.config.research.audit_model.as_deref()));

        let verify_cfg = VerifyEntriesConfig {
            result_table: result_table.clone(),
            record_ids: req.record_ids,
            unverified_only: req.unverified_only.unwrap_or(false),
            reverify_older_than_days: req.reverify_older_than_days,
            status_filter: non_empty_trimmed(req.status_filter.as_deref()),
            limit: req.limit,
            max_parallel: req
                .max_parallel
                .unwrap_or(self.config.research.autonomous_max_parallel),
            auto_define_verification_fields: req.auto_define_verification_fields.unwrap_or(true),
            allow_record_enrichment: req.allow_record_enrichment.unwrap_or(false),
            goal_context: non_empty_trimmed(req.goal_context.as_deref()),
            topic: non_empty_trimmed(req.topic.as_deref()),
            verification_criteria: req.verification_criteria,
            audit_provider,
            audit_model,
            verify_citations,
        };

        tracing::info!(
            provider = %resolved_provider,
            model = %effective_model,
            result_table = %result_table,
            unverified_only = verify_cfg.unverified_only,
            reverify_older_than_days = ?verify_cfg.reverify_older_than_days,
            max_parallel = verify_cfg.max_parallel,
            allow_record_enrichment = verify_cfg.allow_record_enrichment,
            exa = search_tools.enable_exa,
            octen = search_tools.enable_octen,
            "VerifyResearchEntries starting batch verification"
        );

        let options = AgentRunOptions {
            provider: req.provider,
            model: req.model,
            temperature: req.temperature,
            preamble: req.preamble,
            enable_grounding: req.enable_grounding.unwrap_or(true),
            thinking_level: req.thinking_level,
            base_url: req.base_url,
            attachments: Vec::new(),
            search_tools,
            mcp_tools: ResolvedMcpTools::empty(),
            fallback_models: req.fallback_models,
            exhausted_models: Some(ExhaustedModelTracker::new()),
            max_turns: None,
            evidence_ledger: None,
            verify_citations,
            tool_concurrency: Some(self.default_tool_concurrency()),
            llm_http_client: Some(self.llm_http_client.clone()),
            tool_http_client: Some(self.tool_http_client.clone()),
        };

        let mut disconnect_guard =
            CallerDisconnectGuard::new("VerifyResearchEntries", result_table);
        let config = Arc::clone(&self.config);
        let handle = tokio::spawn(async move {
            let engine = AutonomousResearchEngine::new(config, Arc::new(db));
            engine
                .verify_entries(&verify_cfg, &options)
                .await
                .map_err(|e| map_agent_error(e, "VerifyResearchEntries failed"))
                .map(|report| Response::new(map_verify_report(report)))
        });

        let result = handle.await.map_err(|e| {
            Status::internal(format!("VerifyResearchEntries background task failed: {e}"))
        })?;
        disconnect_guard.mark_completed();
        result
    }

    async fn upsert_research_topic(
        &self,
        request: Request<UpsertResearchTopicRequest>,
    ) -> Result<Response<UpsertResearchTopicResponse>, Status> {
        let req = request.into_inner();
        let topic =
            normalize_and_validate_topic_name(&req.topic).map_err(Status::invalid_argument)?;
        let goal = req.goal.trim().to_string();
        if goal.is_empty() {
            return Err(Status::invalid_argument("goal must not be empty"));
        }
        let result_table = req.result_table.trim().to_string();
        if result_table.is_empty() {
            return Err(Status::invalid_argument("result_table must not be empty"));
        }
        format_surreal_ident(&result_table).map_err(Status::invalid_argument)?;

        let topics_table = resolve_topics_table(req.topics_table.as_deref())?;
        let candidates_table = non_empty_trimmed(req.candidates_table.as_deref())
            .unwrap_or_else(|| default_candidates_table(&result_table));
        let state_table = non_empty_trimmed(req.state_table.as_deref())
            .unwrap_or_else(|| default_state_table(&result_table));
        format_surreal_ident(&candidates_table).map_err(Status::invalid_argument)?;
        format_surreal_ident(&state_table).map_err(Status::invalid_argument)?;

        validate_min_credibility_score(req.min_credibility_score)?;
        if let Some(raw_init) = non_empty_trimmed(req.initial_start_date.as_deref()) {
            parse_flexible_date(&raw_init, false).map_err(Status::invalid_argument)?;
        }
        if let Some(raw_cov) = non_empty_trimmed(req.last_covered_date.as_deref()) {
            parse_flexible_date(&raw_cov, true).map_err(Status::invalid_argument)?;
        }
        if let Some(raw_interval) = non_empty_trimmed(req.default_interval.as_deref()) {
            parse_interval(&raw_interval).map_err(Status::invalid_argument)?;
        }

        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;
        ensure_topics_table(&db, &topics_table).await.map_err(|e| {
            Status::internal(format!(
                "Failed to ensure topics table '{topics_table}': {e}"
            ))
        })?;

        let now = chrono::Utc::now().to_rfc3339();
        let record = ResearchTopicRecord {
            topic: topic.clone(),
            goal,
            description: non_empty_trimmed(req.description.as_deref()).unwrap_or_default(),
            result_table,
            candidates_table,
            state_table,
            result_table_ddl: non_empty_trimmed(req.result_table_ddl.as_deref()),
            candidates_table_ddl: non_empty_trimmed(req.candidates_table_ddl.as_deref()),
            state_table_ddl: non_empty_trimmed(req.state_table_ddl.as_deref()),
            omit_fields: clean_string_list(req.omit_fields),
            discovery_guidance: non_empty_trimmed(req.discovery_guidance.as_deref()),
            evaluation_criteria: clean_string_list(req.evaluation_criteria),
            enrichment_objectives: clean_string_list(req.enrichment_objectives),
            recommended_result_fields: clean_string_list(req.recommended_result_fields),
            region: non_empty_trimmed(req.region.as_deref()),
            default_interval: non_empty_trimmed(req.default_interval.as_deref()),
            min_credibility_score: req.min_credibility_score,
            require_verification: req.require_verification,
            enable_enrichment: req.enable_enrichment,
            auto_define_verification_fields: req.auto_define_verification_fields,
            enabled: req.enabled.unwrap_or(true),
            initial_start_date: non_empty_trimmed(req.initial_start_date.as_deref()),
            last_covered_date: non_empty_trimmed(req.last_covered_date.as_deref()),
            last_run_at: None,
            last_goal_id: None,
            last_run_status: None,
            total_runs: 0,
            total_promoted_records: 0,
            created_at: now.clone(),
            updated_at: now,
        };

        let stored = upsert_research_topic(&db, &topics_table, &record)
            .await
            .map_err(|e| {
                Status::invalid_argument(format!("Failed to upsert research topic: {e}"))
            })?;
        let message = format!(
            "Upserted research topic '{}' in '{topics_table}'",
            stored.topic
        );
        Ok(Response::new(UpsertResearchTopicResponse {
            success: true,
            topic: Some(map_research_topic_msg(stored)),
            message,
        }))
    }

    async fn list_research_topics(
        &self,
        request: Request<ListResearchTopicsRequest>,
    ) -> Result<Response<ListResearchTopicsResponse>, Status> {
        let req = request.into_inner();
        let topics_table = resolve_topics_table(req.topics_table.as_deref())?;
        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;
        let topics = list_research_topics(&db, &topics_table, req.enabled_only.unwrap_or(false))
            .await
            .map_err(|e| Status::internal(format!("Failed to list research topics: {e}")))?;
        Ok(Response::new(ListResearchTopicsResponse {
            topics_table,
            topics: topics.into_iter().map(map_research_topic_msg).collect(),
        }))
    }

    async fn get_research_topic(
        &self,
        request: Request<GetResearchTopicRequest>,
    ) -> Result<Response<GetResearchTopicResponse>, Status> {
        let req = request.into_inner();
        let topic_slug =
            normalize_and_validate_topic_name(&req.topic).map_err(Status::invalid_argument)?;
        let topics_table = resolve_topics_table(req.topics_table.as_deref())?;
        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;
        let found = get_research_topic(&db, &topics_table, &topic_slug)
            .await
            .map_err(|e| Status::invalid_argument(format!("Failed to get research topic: {e}")))?;
        Ok(Response::new(GetResearchTopicResponse {
            found: found.is_some(),
            topic: found.map(map_research_topic_msg),
        }))
    }

    async fn delete_research_topic(
        &self,
        request: Request<DeleteResearchTopicRequest>,
    ) -> Result<Response<DeleteResearchTopicResponse>, Status> {
        let req = request.into_inner();
        let topic_slug =
            normalize_and_validate_topic_name(&req.topic).map_err(Status::invalid_argument)?;
        let topics_table = resolve_topics_table(req.topics_table.as_deref())?;
        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;
        let deleted = delete_research_topic(&db, &topics_table, &topic_slug)
            .await
            .map_err(|e| {
                Status::invalid_argument(format!("Failed to delete research topic: {e}"))
            })?;
        let message = if deleted {
            format!("Deleted research topic '{topic_slug}' from '{topics_table}'")
        } else {
            format!("Research topic '{topic_slug}' was not found in '{topics_table}'")
        };
        Ok(Response::new(DeleteResearchTopicResponse {
            success: true,
            deleted,
            message,
        }))
    }

    async fn run_research_topic_update(
        &self,
        request: Request<RunResearchTopicUpdateRequest>,
    ) -> Result<Response<RunResearchTopicUpdateResponse>, Status> {
        let req = request.into_inner();
        let topics_table = resolve_topics_table(req.topics_table.as_deref())?;
        let topics = clean_string_list(req.topics.clone());
        let run_all_enabled = req.run_all_enabled.unwrap_or(false);
        if topics.is_empty() && !run_all_enabled {
            return Err(Status::invalid_argument(
                "Provide at least one topic in `topics` or set `run_all_enabled = true`",
            ));
        }

        validate_autonomous_limits(
            req.max_rounds,
            req.max_spawns_per_round,
            req.max_total_spawns,
            req.max_parallel,
            req.slices_per_round,
        )?;
        if req.max_parallel_topics == Some(0) {
            return Err(Status::invalid_argument(
                "max_parallel_topics must be greater than 0",
            ));
        }
        validate_min_credibility_score(req.min_credibility_score)?;

        if let Some(raw_end) = non_empty_trimmed(req.target_end_date.as_deref()) {
            parse_flexible_date(&raw_end, true).map_err(Status::invalid_argument)?;
        }
        if let Some(raw_start) = non_empty_trimmed(req.fallback_start_date.as_deref()) {
            parse_flexible_date(&raw_start, false).map_err(Status::invalid_argument)?;
        }
        if let Some(raw_interval) = non_empty_trimmed(req.interval.as_deref()) {
            parse_interval(&raw_interval).map_err(Status::invalid_argument)?;
        }

        let (resolved_provider, effective_model) =
            resolve_provider_and_model(&self.config, req.provider.as_deref(), req.model.as_deref())
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
        normalize_thinking_level(req.thinking_level.as_deref())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let custom_roles = convert_custom_roles(&req.custom_roles)?;
        let search_tools = self.resolve_request_search_tools(&req)?;
        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;

        let defaults = AutonomousGoalConfig::default();
        let verify_citations = req
            .verify_citations
            .unwrap_or(self.config.research.verify_citations);
        let ledger_enabled = req
            .enable_ledger
            .unwrap_or(self.config.research.ledger_enabled);
        let audit_provider = non_empty_trimmed(req.audit_provider.as_deref())
            .or_else(|| non_empty_trimmed(self.config.research.audit_provider.as_deref()));
        let audit_model = non_empty_trimmed(req.audit_model.as_deref())
            .or_else(|| non_empty_trimmed(self.config.research.audit_model.as_deref()));
        let timeout_secs = req
            .timeout_secs
            .or(self.config.research.default_timeout_secs)
            .filter(|&s| s > 0);

        let update_cfg = TopicUpdateConfig {
            topics: topics.clone(),
            run_all_enabled,
            topics_table: Some(topics_table.clone()),
            target_end_date: non_empty_trimmed(req.target_end_date.as_deref()),
            fallback_start_date: non_empty_trimmed(req.fallback_start_date.as_deref()),
            overlap_days: req.overlap_days.unwrap_or(0),
            force_rerun: req.force_rerun.unwrap_or(false),
            interval_override: non_empty_trimmed(req.interval.as_deref()),
            max_rounds: req
                .max_rounds
                .unwrap_or(self.config.research.autonomous_max_rounds),
            max_spawns_per_round: req
                .max_spawns_per_round
                .unwrap_or(self.config.research.autonomous_max_spawns_per_round),
            max_total_spawns: req
                .max_total_spawns
                .unwrap_or(self.config.research.autonomous_max_total_spawns),
            max_parallel: req
                .max_parallel
                .unwrap_or(self.config.research.autonomous_max_parallel),
            max_parallel_topics: req
                .max_parallel_topics
                .unwrap_or(self.config.research.max_parallel_topics)
                .max(1),
            slices_per_round: req
                .slices_per_round
                .unwrap_or(self.config.research.autonomous_slices_per_round),
            max_zero_yield_rounds: req
                .max_zero_yield_rounds
                .unwrap_or(defaults.max_zero_yield_rounds),
            min_credibility_score: req.min_credibility_score,
            require_verification: req.require_verification,
            enable_enrichment: req.enable_enrichment,
            fresh_eyes_judge: req.fresh_eyes_judge.unwrap_or(defaults.fresh_eyes_judge),
            audit_provider,
            audit_model,
            ledger_enabled,
            verify_citations,
            timeout_secs,
            preload_skills: clean_string_list(req.skills),
            custom_roles,
        };

        tracing::info!(
            provider = %resolved_provider,
            model = %effective_model,
            topics_table = %topics_table,
            topics = ?topics,
            run_all_enabled,
            target_end_date = ?update_cfg.target_end_date,
            overlap_days = update_cfg.overlap_days,
            force_rerun = update_cfg.force_rerun,
            "RunResearchTopicUpdate starting incremental update job"
        );

        let options = AgentRunOptions {
            provider: req.provider,
            model: req.model,
            temperature: req.temperature,
            preamble: req.preamble,
            enable_grounding: req.enable_grounding.unwrap_or(true),
            thinking_level: req.thinking_level,
            base_url: req.base_url,
            attachments: Vec::new(),
            search_tools,
            mcp_tools: ResolvedMcpTools::empty(),
            fallback_models: req.fallback_models,
            exhausted_models: Some(ExhaustedModelTracker::new()),
            max_turns: None,
            evidence_ledger: None,
            verify_citations,
            tool_concurrency: Some(self.default_tool_concurrency()),
            llm_http_client: Some(self.llm_http_client.clone()),
            tool_http_client: Some(self.tool_http_client.clone()),
        };

        let guard_label = if !topics.is_empty() {
            topics.join(",")
        } else {
            format!("{topics_table}:all_enabled")
        };
        let mut disconnect_guard =
            CallerDisconnectGuard::new("RunResearchTopicUpdate", guard_label);
        let config = Arc::clone(&self.config);
        let handle = tokio::spawn(async move {
            let engine = AutonomousResearchEngine::new(config, Arc::new(db));
            engine
                .run_topic_update(&update_cfg, &options)
                .await
                .map_err(|e| map_agent_error(e, "RunResearchTopicUpdate failed"))
                .map(|report| Response::new(map_topic_update_report(report)))
        });

        let result = handle.await.map_err(|e| {
            Status::internal(format!(
                "RunResearchTopicUpdate background task failed: {e}"
            ))
        })?;
        disconnect_guard.mark_completed();
        result
    }

    async fn research_dataset(
        &self,
        request: Request<ResearchDatasetRequest>,
    ) -> Result<Response<ResearchDatasetResponse>, Status> {
        const DEFAULT_MAX_RECORDS: u32 = 50;

        let req = request.into_inner();
        let query = req.query.trim().to_string();
        if query.is_empty() {
            return Err(Status::invalid_argument("query must not be empty"));
        }

        let table_name = match non_empty_trimmed(req.table_name.as_deref()) {
            Some(explicit) => {
                format_surreal_ident(&explicit).map_err(Status::invalid_argument)?;
                explicit
            }
            None => derive_research_table_name(&query),
        };
        let safe_table = format_surreal_ident(&table_name).map_err(Status::invalid_argument)?;

        let depth = non_empty_trimmed(req.depth.as_deref())
            .map(|d| d.to_ascii_lowercase())
            .unwrap_or_else(|| "fast".to_string());
        if !matches!(depth.as_str(), "fast" | "thorough") {
            return Err(Status::invalid_argument(format!(
                "Unsupported depth '{depth}': allowed values are 'fast' or 'thorough'."
            )));
        }

        let max_records = match req.max_records {
            Some(0) => {
                return Err(Status::invalid_argument(
                    "max_records must be greater than 0",
                ));
            }
            Some(n) => n,
            None => DEFAULT_MAX_RECORDS,
        };

        let (resolved_provider, effective_model) =
            resolve_provider_and_model(&self.config, req.provider.as_deref(), req.model.as_deref())
                .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let (enable_exa, exa_api_key, enable_octen, octen_api_key, enable_literature) = self
            .config
            .resolve_search_tools_with_literature(
                req.tool_search.as_deref(),
                None,
                None,
                None,
                None,
                None,
                None,
            )
            .map_err(Status::invalid_argument)?;
        let search_tools = SearchToolsSelection {
            enable_exa,
            exa_api_key,
            enable_octen,
            octen_api_key,
            enable_literature,
        };

        let effective_ns = non_empty_trimmed(req.namespace.as_deref())
            .unwrap_or_else(|| self.config.db.namespace.clone());
        let effective_db = non_empty_trimmed(req.database.as_deref())
            .unwrap_or_else(|| self.config.db.database.clone());
        let requested_fields = clean_string_list(req.fields);
        let define_table_sql = non_empty_trimmed(req.define_table_sql.as_deref());

        tracing::info!(
            table = %table_name,
            namespace = %effective_ns,
            database = %effective_db,
            depth = %depth,
            max_records,
            provider = %resolved_provider,
            model = %effective_model,
            requested_fields = ?requested_fields,
            exa = search_tools.enable_exa,
            octen = search_tools.enable_octen,
            literature = search_tools.enable_literature,
            "Received request on server: ResearchDataset"
        );

        let mut persistence_error: Option<String> = None;
        let mut db_opt: Option<AppDb> = match self
            .get_db_for_request(Some(&effective_ns), Some(&effective_db))
            .await
        {
            Ok(db) => Some(db),
            Err(status) => {
                tracing::warn!(
                    table = %table_name,
                    namespace = %effective_ns,
                    database = %effective_db,
                    error = %status.message(),
                    "ResearchDataset: SurrealDB unavailable; proceeding with extraction-only fallback"
                );
                persistence_error = Some(status.message().to_string());
                None
            }
        };

        let mut model_fields: Vec<String> = Vec::new();
        let mut target_field_names: Vec<String> = Vec::new();

        if let Some(ref db) = db_opt {
            if let Some(ref ddl) = define_table_sql {
                if should_execute_ddl(ddl, &table_name) {
                    if let Err(e) = execute_surrealql(db, ddl).await {
                        tracing::warn!(
                            table = %table_name,
                            error = %e,
                            "ResearchDataset: DDL execution failed; falling back to extraction-only result"
                        );
                        persistence_error = Some(format!("Failed to execute DDL: {e}"));
                    }
                } else {
                    tracing::warn!(
                        table = %table_name,
                        ddl = %ddl,
                        "ResearchDataset: ignoring non-DDL define_table_sql"
                    );
                }
            } else {
                let create_sql = format!("DEFINE TABLE IF NOT EXISTS {safe_table} SCHEMALESS;");
                if let Err(e) = execute_surrealql(db, &create_sql).await {
                    tracing::warn!(
                        table = %table_name,
                        error = %e,
                        "ResearchDataset: failed to ensure SCHEMALESS table; falling back to extraction-only result"
                    );
                    persistence_error = Some(format!("Failed to ensure table '{table_name}': {e}"));
                }
            }

            if persistence_error.is_none() {
                if let Err(e) = set_table_comment(db, &table_name, &query).await {
                    tracing::warn!(table = %table_name, error = %e, "ResearchDataset: failed to set table comment");
                }
                if let Ok(summary) = get_table_schema_summary(db, &table_name).await {
                    model_fields = summary.fields;
                    target_field_names = summary.field_names;
                }
            } else {
                db_opt = None;
            }
        }

        let effective_prompt = build_research_dataset_prompt(
            &query,
            &requested_fields,
            !model_fields.is_empty(),
            max_records,
        );

        let ledger = EvidenceLedger::new();
        let options = AgentRunOptions {
            provider: req.provider,
            model: req.model,
            temperature: None,
            preamble: None,
            enable_grounding: true,
            thinking_level: None,
            base_url: None,
            attachments: Vec::new(),
            search_tools,
            mcp_tools: ResolvedMcpTools::empty(),
            fallback_models: Vec::new(),
            exhausted_models: Some(ExhaustedModelTracker::new()),
            max_turns: None,
            evidence_ledger: Some(ledger.clone()),
            verify_citations: self.config.research.verify_citations,
            tool_concurrency: Some(self.default_tool_concurrency()),
            llm_http_client: Some(self.llm_http_client.clone()),
            tool_http_client: Some(self.tool_http_client.clone()),
        };

        let mut disconnect_guard =
            CallerDisconnectGuard::new("ResearchDataset", table_name.clone());
        let this = self.clone();

        let handle = tokio::spawn(async move {
            let (raw_records, extra_sources) = if depth == "thorough" {
                let mut manager_config = ManagerConfig::new()
                    .with_ledger_enabled(this.config.research.ledger_enabled)
                    .with_verify_citations(this.config.research.verify_citations)
                    .with_fresh_eyes_review(this.config.research.fresh_eyes_review)
                    .with_skills_enabled(this.config.research.skills_enabled)
                    .with_max_spawn_output_bytes(this.config.research.max_spawn_output_bytes);
                if let Some(ref db) = db_opt {
                    manager_config = manager_config.with_db(Arc::new(db.clone()));
                }
                if let Some(ap) = non_empty_trimmed(this.config.research.audit_provider.as_deref())
                {
                    manager_config = manager_config.with_audit_provider(ap);
                }
                if let Some(am) = non_empty_trimmed(this.config.research.audit_model.as_deref()) {
                    manager_config = manager_config.with_audit_model(am);
                }
                if let Some(t) = this.config.research.default_timeout_secs.filter(|&s| s > 0) {
                    manager_config = manager_config.with_timeout_secs(t);
                }

                let manager = ManagerAgent::with_config(Arc::clone(&this.config), manager_config);
                let (records, run_result) = manager
                    .run_for_table_extraction(
                        &table_name,
                        &effective_prompt,
                        &model_fields,
                        &options,
                    )
                    .await
                    .map_err(|e| {
                        map_agent_error(e, "ResearchDataset thorough extraction failed")
                    })?;

                let mut extra = run_result.verified_sources;
                extra.extend(ledger.observed_urls_snapshot());
                (records, extra)
            } else {
                let records = TableExtractorAgent::new(&this.config)
                    .extract(&table_name, &effective_prompt, &model_fields, &options)
                    .await
                    .map_err(|e| map_agent_error(e, "ResearchDataset extraction failed"))?;
                (records, ledger.observed_urls_snapshot())
            };

            let mut sanitized_records = sanitize_and_map_records(raw_records, &target_field_names);
            sanitized_records.truncate(max_records as usize);

            let mut persisted = false;
            let final_rows = if let Some(ref db) = db_opt {
                match insert_dynamic_records(db, &table_name, &sanitized_records).await {
                    Ok(mut inserted) => {
                        inserted.truncate(max_records as usize);
                        persisted = true;
                        inserted
                    }
                    Err(e) => {
                        tracing::warn!(
                            table = %table_name,
                            error = %e,
                            "ResearchDataset: SurrealDB insert failed; returning extracted static rows"
                        );
                        persistence_error = Some(format!(
                            "Failed to insert records into SurrealDB table '{table_name}': {e}"
                        ));
                        sanitized_records
                    }
                }
            } else {
                sanitized_records
            };

            let columns = extract_dataset_columns(&final_rows, &requested_fields);
            let sources = extract_dataset_sources(&final_rows, &extra_sources);
            let records_count = u32::try_from(final_rows.len()).unwrap_or(u32::MAX);
            let records_json =
                serde_json::to_string(&final_rows).unwrap_or_else(|_| "[]".to_string());
            let suggested_query = if persisted {
                format!("SELECT * FROM {safe_table};")
            } else {
                String::new()
            };

            let message = if persisted {
                format!(
                    "Extracted and persisted {records_count} record(s) into '{effective_ns}.{effective_db}.{table_name}' (depth={depth})."
                )
            } else {
                let reason = persistence_error
                    .as_deref()
                    .unwrap_or("unknown database error");
                format!(
                    "Extracted {records_count} record(s) (depth={depth}), but SurrealDB persistence failed ({reason}). Use records_json directly as static data."
                )
            };

            tracing::info!(
                table = %table_name,
                namespace = %effective_ns,
                database = %effective_db,
                persisted,
                records_count,
                columns_count = columns.len(),
                sources_count = sources.len(),
                "ResearchDataset completed"
            );

            Ok(Response::new(ResearchDatasetResponse {
                success: true,
                message,
                namespace: effective_ns,
                database: effective_db,
                table_name,
                records_count,
                columns,
                suggested_query,
                records_json,
                sources,
            }))
        });

        let result = handle.await.map_err(|e| {
            Status::internal(format!("ResearchDataset background task failed: {e}"))
        })?;
        disconnect_guard.mark_completed();
        result
    }

    async fn start_autonomous_research(
        &self,
        request: Request<AutonomousResearchRequest>,
    ) -> Result<Response<StartAutonomousResearchResponse>, Status> {
        let prepared = self
            .prepare_autonomous_run(request.into_inner(), "StartAutonomousResearch")
            .await?;

        let initialized = match prepared.engine.initialize_goal(&prepared.goal_cfg).await {
            Ok(init) => init,
            Err(e) => {
                if prepared.mcp_tools_cleanup.has_any() {
                    prepared.mcp_tools_cleanup.close_all().await;
                }
                return Err(map_agent_error(
                    e,
                    "Failed to initialize autonomous research goal",
                ));
            }
        };

        let response = StartAutonomousResearchResponse {
            success: true,
            goal_id: initialized.goal_id.clone(),
            status: initialized.status.clone(),
            message: format!(
                "Started autonomous research goal '{}' in background (state_table='{}', result_table='{}'). Poll GetAutonomousResearchStatus for progress.",
                initialized.goal_id, initialized.state_table, initialized.result_table
            ),
            namespace: prepared.effective_ns,
            database: prepared.effective_db,
            result_table: initialized.result_table,
            state_table: initialized.state_table.clone(),
            candidates_table: initialized.candidates_table,
        };

        let engine = prepared.engine;
        let options = prepared.options;
        let mcp_tools_cleanup = prepared.mcp_tools_cleanup;
        let run_cfg = initialized.merged_cfg;
        let goal_id = initialized.goal_id;
        let state_table = initialized.state_table;

        // Spawn in a detached task so returning from StartAutonomousResearch does not cancel execution.
        tokio::spawn(async move {
            let outcome = engine.run(&run_cfg, &options, None).await;
            if mcp_tools_cleanup.has_any() {
                mcp_tools_cleanup.close_all().await;
            }
            match outcome {
                Ok(report) => {
                    tracing::info!(
                        goal_id = %report.goal_id,
                        status = %report.status,
                        promoted = report.total_promoted,
                        rounds = report.rounds_completed,
                        "Detached StartAutonomousResearch background task completed"
                    );
                }
                Err(err) => {
                    tracing::error!(
                        goal_id = %goal_id,
                        error = %err,
                        "Detached StartAutonomousResearch background task failed"
                    );
                    engine
                        .mark_goal_failed_if_running(&state_table, &goal_id, &err.to_string())
                        .await;
                }
            }
        });

        Ok(Response::new(response))
    }
}

fn map_agent_error(err: AgentError, context: &str) -> Status {
    match err {
        AgentError::Timeout(_) => Status::deadline_exceeded(err.to_string()),
        AgentError::Config(_) | AgentError::InvalidThinkingLevel(_) => {
            Status::invalid_argument(err.to_string())
        }
        other => Status::internal(format!("{context}: {other}")),
    }
}

fn map_autonomous_report(report: AutonomousGoalReport) -> AutonomousResearchResponse {
    let success = report.status == "converged";
    let message = format!(
        "Autonomous research goal '{}' finished with status '{}' ({} round(s), {} promoted, {} rejected): {}",
        report.goal_id,
        report.status,
        report.rounds_completed,
        report.total_promoted,
        report.total_rejected,
        report.stop_reason
    );
    let rounds = report
        .rounds
        .into_iter()
        .map(|r| AutonomousRoundSummaryMsg {
            round: r.round,
            slices_processed: r.slices_processed,
            candidates_discovered: r.candidates_discovered,
            duplicates_merged: r.duplicates_merged,
            candidates_evaluated: r.candidates_evaluated,
            candidates_enriched: r.candidates_enriched,
            records_verified: r.records_verified,
            records_promoted: r.records_promoted,
            records_rejected: r.records_rejected,
            spawns_used: r.spawns_used,
            judge_verdict: r.judge_verdict,
            judge_summary: r.judge_summary,
            duration_ms: r.duration_ms,
        })
        .collect();

    AutonomousResearchResponse {
        success,
        goal_id: report.goal_id,
        status: report.status,
        result_table: report.result_table,
        candidates_table: report.candidates_table,
        state_table: report.state_table,
        topic: report.topic,
        rounds_completed: report.rounds_completed,
        total_spawns_used: report.total_spawns_used,
        total_discovered: report.total_discovered,
        total_evaluated: report.total_evaluated,
        total_enriched: report.total_enriched,
        total_verified: report.total_verified,
        total_promoted: report.total_promoted,
        total_rejected: report.total_rejected,
        stop_reason: report.stop_reason,
        rounds,
        verified_sources: report.verified_sources,
        unverified_sources: report.unverified_sources,
        result_data_json: report.result_data_json,
        total_duration_ms: report.total_duration_ms,
        ledger_run_id: report.ledger_run_id,
        message,
    }
}

fn map_autonomous_event(evt: RustAutonomousProgressEvent) -> AutonomousProgressEvent {
    AutonomousProgressEvent {
        goal_id: evt.goal_id,
        event_type: evt.event_type,
        round: evt.round,
        message: evt.message,
        slice_id: evt.slice_id,
        candidate_id: evt.candidate_id,
        result_record_id: evt.result_record_id,
        promoted_so_far: evt.promoted_so_far,
        spawns_used: evt.spawns_used,
        payload_json: evt.payload_json,
        timestamp: evt.timestamp,
    }
}

fn map_verify_report(report: VerifyEntriesReport) -> VerifyResearchEntriesResponse {
    let success = report.failed_count == 0;
    let message = format!(
        "Processed {} record(s) in '{}': verified={}, partially_verified={}, disputed={}, unverifiable={}, failed={}",
        report.total_processed,
        report.result_table,
        report.verified_count,
        report.partially_verified_count,
        report.disputed_count,
        report.unverifiable_count,
        report.failed_count
    );
    let entries = report
        .entries
        .into_iter()
        .map(|e| VerifiedEntryResult {
            record_id: e.record_id,
            verdict: e.verdict,
            credibility_score: e.credibility_score,
            verified_at: e.verified_at,
            verification_count: e.verification_count,
            verification_dates: e.verification_dates,
            explanation: e.explanation,
            sources: e.sources,
            unverified_sources: e.unverified_sources,
            db_updated: e.db_updated,
            success: e.success,
            error: e.error,
        })
        .collect();

    VerifyResearchEntriesResponse {
        success,
        result_table: report.result_table,
        total_processed: report.total_processed,
        verified_count: report.verified_count,
        partially_verified_count: report.partially_verified_count,
        disputed_count: report.disputed_count,
        unverifiable_count: report.unverifiable_count,
        failed_count: report.failed_count,
        entries,
        total_duration_ms: report.total_duration_ms,
        message,
    }
}

struct PreparedAutonomousRun {
    engine: AutonomousResearchEngine,
    goal_cfg: AutonomousGoalConfig,
    options: AgentRunOptions,
    mcp_tools_cleanup: ResolvedMcpTools,
    effective_ns: String,
    effective_db: String,
}

impl TablePopulatorServiceImpl {
    async fn prepare_autonomous_run(
        &self,
        req: AutonomousResearchRequest,
        rpc_name: &'static str,
    ) -> Result<PreparedAutonomousRun, Status> {
        let topic = non_empty_trimmed(req.topic.as_deref());
        let topics_table = resolve_topics_table(req.topics_table.as_deref())?;
        let result_table = req.result_table.trim().to_string();
        if result_table.is_empty() && topic.is_none() {
            return Err(Status::invalid_argument(
                "result_table must not be empty unless topic is provided",
            ));
        }
        let goal = req.goal.trim().to_string();
        let resume_goal_id = non_empty_trimmed(req.resume_goal_id.as_deref());
        if goal.is_empty()
            && topic.is_none()
            && resume_goal_id.is_none()
            && req.file_names.is_empty()
        {
            return Err(Status::invalid_argument(
                "goal must not be empty unless topic, resume_goal_id, or file_names are provided",
            ));
        }

        validate_autonomous_limits(
            req.max_rounds,
            req.max_spawns_per_round,
            req.max_total_spawns,
            req.max_parallel,
            req.slices_per_round,
        )?;
        validate_min_credibility_score(req.min_credibility_score)?;

        let (resolved_provider, effective_model) =
            resolve_provider_and_model(&self.config, req.provider.as_deref(), req.model.as_deref())
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
        normalize_thinking_level(req.thinking_level.as_deref())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;

        let custom_roles = convert_custom_roles(&req.custom_roles)?;
        let search_tools = self.resolve_request_search_tools(&req)?;

        let mcp_selection = McpSelection {
            enabled: req.enable_mcp,
            server_url: req.mcp_server_url.clone(),
            auth_username: req.mcp_auth_username.clone(),
            auth_password: req.mcp_auth_password.clone(),
            bearer_token: req.mcp_bearer_token.clone(),
            allowed_tools: req.mcp_allowed_tools.clone(),
            target_database: req.target_database.clone(),
        };
        let mcp_tools = resolve_mcp_tools(&self.config, &mcp_selection)
            .await
            .map_err(|e| map_agent_error(e, "Failed to initialize MCP tools"))?;

        let attachments = self
            .fetch_request_attachments(
                req.s3_connection.as_deref(),
                req.s3_bucket.as_deref(),
                &req.file_names,
                rpc_name,
            )
            .await?;

        let effective_ns = non_empty_trimmed(req.namespace.as_deref())
            .unwrap_or_else(|| self.config.db.namespace.clone());
        let effective_db = non_empty_trimmed(req.database.as_deref())
            .unwrap_or_else(|| self.config.db.database.clone());
        let db = self
            .get_db_for_request(Some(&effective_ns), Some(&effective_db))
            .await?;

        let stored_topic = if let Some(ref topic_slug) = topic {
            let normalized =
                normalize_and_validate_topic_name(topic_slug).map_err(Status::invalid_argument)?;
            get_research_topic(&db, &topics_table, &normalized)
                .await
                .map_err(|e| Status::internal(format!("Failed to load research topic: {e}")))?
        } else {
            None
        };

        let base_goal = if !goal.is_empty() {
            goal.clone()
        } else if let Some(ref st) = stored_topic {
            st.goal.trim().to_string()
        } else if topic.is_some() {
            String::new()
        } else if let Some(ref rid) = resume_goal_id {
            format!("Resume autonomous research goal '{rid}'")
        } else {
            "Extract and verify all relevant records matching the research scope from the attached S3 document(s)."
                .to_string()
        };
        let target_database = non_empty_trimmed(req.target_database.as_deref());
        let effective_goal = if let Some(ref db_name) = target_database {
            if base_goal.is_empty() {
                String::new()
            } else {
                format!(
                    "{base_goal}\n\nTARGET SURREALDB DATABASE: '{db_name}'. Use or create this database via the MCP tools (NEVER target 'main')."
                )
            }
        } else {
            base_goal
        };

        let verify_citations = req
            .verify_citations
            .unwrap_or(self.config.research.verify_citations);
        let ledger_enabled = req
            .enable_ledger
            .unwrap_or(self.config.research.ledger_enabled);
        let audit_provider = non_empty_trimmed(req.audit_provider.as_deref())
            .or_else(|| non_empty_trimmed(self.config.research.audit_provider.as_deref()));
        let audit_model = non_empty_trimmed(req.audit_model.as_deref())
            .or_else(|| non_empty_trimmed(self.config.research.audit_model.as_deref()));
        let timeout_secs = req
            .timeout_secs
            .or(self.config.research.default_timeout_secs)
            .filter(|&s| s > 0);
        let enable_grounding = req.enable_grounding.unwrap_or(attachments.is_empty());

        let defaults = AutonomousGoalConfig::default();
        let save_topic = req
            .save_topic
            .unwrap_or(topic.is_some() && !goal.is_empty() && !result_table.is_empty());
        let topic_enabled = req
            .topic_enabled
            .or_else(|| stored_topic.as_ref().map(|t| t.enabled))
            .unwrap_or(true);
        let goal_cfg = AutonomousGoalConfig {
            goal: effective_goal,
            result_table: result_table.clone(),
            candidates_table: non_empty_trimmed(req.candidates_table.as_deref()),
            state_table: non_empty_trimmed(req.state_table.as_deref()),
            topic,
            topics_table: Some(topics_table),
            save_topic,
            topic_enabled,
            description: non_empty_trimmed(req.description.as_deref()),
            discovery_guidance: non_empty_trimmed(req.discovery_guidance.as_deref()),
            recommended_result_fields: clean_string_list(req.recommended_result_fields),
            result_table_ddl: non_empty_trimmed(req.result_table_ddl.as_deref()),
            candidates_table_ddl: non_empty_trimmed(req.candidates_table_ddl.as_deref()),
            state_table_ddl: non_empty_trimmed(req.state_table_ddl.as_deref()),
            omit_fields: req.omit_fields,
            auto_define_verification_fields: req
                .auto_define_verification_fields
                .or_else(|| {
                    stored_topic
                        .as_ref()
                        .and_then(|t| t.auto_define_verification_fields)
                })
                .unwrap_or(defaults.auto_define_verification_fields),
            cleanup_temp_tables: req
                .cleanup_temp_tables
                .unwrap_or(defaults.cleanup_temp_tables),
            resume_goal_id,
            start_date: non_empty_trimmed(req.start_date.as_deref()),
            end_date: non_empty_trimmed(req.end_date.as_deref()),
            interval: non_empty_trimmed(req.interval.as_deref()),
            region: non_empty_trimmed(req.region.as_deref()),
            evaluation_criteria: req.evaluation_criteria,
            enrichment_objectives: req.enrichment_objectives,
            max_rounds: req
                .max_rounds
                .unwrap_or(self.config.research.autonomous_max_rounds),
            max_spawns_per_round: req
                .max_spawns_per_round
                .unwrap_or(self.config.research.autonomous_max_spawns_per_round),
            max_total_spawns: req
                .max_total_spawns
                .unwrap_or(self.config.research.autonomous_max_total_spawns),
            max_parallel: req
                .max_parallel
                .unwrap_or(self.config.research.autonomous_max_parallel),
            slices_per_round: req
                .slices_per_round
                .unwrap_or(self.config.research.autonomous_slices_per_round),
            max_zero_yield_rounds: req
                .max_zero_yield_rounds
                .unwrap_or(defaults.max_zero_yield_rounds),
            min_records_target: req.min_records_target,
            min_credibility_score: req
                .min_credibility_score
                .or_else(|| stored_topic.as_ref().and_then(|t| t.min_credibility_score))
                .unwrap_or(self.config.research.autonomous_min_credibility_score),
            require_verification: req
                .require_verification
                .or_else(|| stored_topic.as_ref().and_then(|t| t.require_verification))
                .unwrap_or(defaults.require_verification),
            enable_enrichment: req
                .enable_enrichment
                .or_else(|| stored_topic.as_ref().and_then(|t| t.enable_enrichment))
                .unwrap_or(defaults.enable_enrichment),
            fresh_eyes_judge: req.fresh_eyes_judge.unwrap_or(defaults.fresh_eyes_judge),
            audit_provider,
            audit_model,
            ledger_enabled,
            verify_citations,
            timeout_secs,
            preload_skills: clean_string_list(req.skills),
            custom_roles,
        };

        tracing::info!(
            rpc = rpc_name,
            provider = %resolved_provider,
            model = %effective_model,
            result_table = %result_table,
            topic = ?goal_cfg.topic,
            max_rounds = goal_cfg.max_rounds,
            max_spawns_per_round = goal_cfg.max_spawns_per_round,
            max_total_spawns = goal_cfg.max_total_spawns,
            max_parallel = goal_cfg.max_parallel,
            min_credibility_score = goal_cfg.min_credibility_score,
            grounding = enable_grounding,
            exa = search_tools.enable_exa,
            octen = search_tools.enable_octen,
            mcp_tools_count = mcp_tools.tool_names().len(),
            "Starting autonomous research run"
        );

        let mcp_tools_cleanup = mcp_tools.clone();
        let options = AgentRunOptions {
            provider: req.provider,
            model: req.model,
            temperature: req.temperature,
            preamble: req.preamble,
            enable_grounding,
            thinking_level: req.thinking_level,
            base_url: req.base_url,
            attachments,
            search_tools,
            mcp_tools,
            fallback_models: req.fallback_models,
            exhausted_models: Some(ExhaustedModelTracker::new()),
            max_turns: None,
            evidence_ledger: None,
            verify_citations,
            tool_concurrency: Some(self.default_tool_concurrency()),
            llm_http_client: Some(self.llm_http_client.clone()),
            tool_http_client: Some(self.tool_http_client.clone()),
        };

        let engine = AutonomousResearchEngine::new(Arc::clone(&self.config), Arc::new(db));
        Ok(PreparedAutonomousRun {
            engine,
            goal_cfg,
            options,
            mcp_tools_cleanup,
            effective_ns,
            effective_db,
        })
    }
}

fn resolve_topics_table(raw: Option<&str>) -> Result<String, Status> {
    let table = non_empty_trimmed(raw).unwrap_or_else(|| DEFAULT_TOPICS_TABLE.to_string());
    format_surreal_ident(&table).map_err(Status::invalid_argument)?;
    Ok(table)
}

fn clean_string_list(items: Vec<String>) -> Vec<String> {
    items
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn validate_autonomous_limits(
    max_rounds: Option<u32>,
    max_spawns_per_round: Option<u32>,
    max_total_spawns: Option<u32>,
    max_parallel: Option<u32>,
    slices_per_round: Option<u32>,
) -> Result<(), Status> {
    if max_rounds == Some(0) {
        return Err(Status::invalid_argument(
            "max_rounds must be greater than 0",
        ));
    }
    if max_spawns_per_round == Some(0) {
        return Err(Status::invalid_argument(
            "max_spawns_per_round must be greater than 0",
        ));
    }
    if max_total_spawns == Some(0) {
        return Err(Status::invalid_argument(
            "max_total_spawns must be greater than 0",
        ));
    }
    if max_parallel == Some(0) {
        return Err(Status::invalid_argument(
            "max_parallel must be greater than 0",
        ));
    }
    if slices_per_round == Some(0) {
        return Err(Status::invalid_argument(
            "slices_per_round must be greater than 0",
        ));
    }
    Ok(())
}

fn validate_min_credibility_score(score: Option<f64>) -> Result<(), Status> {
    if let Some(s) = score
        && (!s.is_finite() || !(0.0..=1.0).contains(&s))
    {
        return Err(Status::invalid_argument(
            "min_credibility_score must be a finite number between 0.0 and 1.0",
        ));
    }
    Ok(())
}

fn map_research_topic_msg(rec: ResearchTopicRecord) -> ResearchTopicMessage {
    ResearchTopicMessage {
        topic: rec.topic,
        goal: rec.goal,
        description: rec.description,
        result_table: rec.result_table,
        candidates_table: rec.candidates_table,
        state_table: rec.state_table,
        result_table_ddl: rec.result_table_ddl,
        candidates_table_ddl: rec.candidates_table_ddl,
        state_table_ddl: rec.state_table_ddl,
        omit_fields: rec.omit_fields,
        discovery_guidance: rec.discovery_guidance,
        evaluation_criteria: rec.evaluation_criteria,
        enrichment_objectives: rec.enrichment_objectives,
        recommended_result_fields: rec.recommended_result_fields,
        region: rec.region,
        default_interval: rec.default_interval,
        min_credibility_score: rec.min_credibility_score,
        require_verification: rec.require_verification,
        enable_enrichment: rec.enable_enrichment,
        auto_define_verification_fields: rec.auto_define_verification_fields,
        enabled: rec.enabled,
        initial_start_date: rec.initial_start_date,
        last_covered_date: rec.last_covered_date,
        last_run_at: rec.last_run_at,
        last_goal_id: rec.last_goal_id,
        last_run_status: rec.last_run_status,
        total_runs: rec.total_runs,
        total_promoted_records: rec.total_promoted_records,
        created_at: rec.created_at,
        updated_at: rec.updated_at,
    }
}

fn map_topic_update_report(report: TopicUpdateReport) -> RunResearchTopicUpdateResponse {
    let success = report.topics_failed == 0;
    let message = format!(
        "Topic update through {} on '{}': processed={}, updated={}, skipped={}, failed={}, total_promoted={}",
        report.target_end_date,
        report.topics_table,
        report.topics_processed,
        report.topics_updated,
        report.topics_skipped,
        report.topics_failed,
        report.total_promoted
    );
    let results = report
        .results
        .into_iter()
        .map(|r| TopicUpdateEntryMsg {
            topic: r.topic,
            result_table: r.result_table,
            window_start_date: r.window_start_date,
            window_end_date: r.window_end_date,
            previous_covered_date: r.previous_covered_date,
            new_covered_date: r.new_covered_date,
            skipped: r.skipped,
            success: r.success,
            goal_id: r.goal_id,
            status: r.status,
            records_promoted: r.records_promoted,
            records_rejected: r.records_rejected,
            duration_ms: r.duration_ms,
            message: r.message,
        })
        .collect();

    RunResearchTopicUpdateResponse {
        success,
        topics_table: report.topics_table,
        target_end_date: report.target_end_date,
        topics_processed: report.topics_processed,
        topics_updated: report.topics_updated,
        topics_skipped: report.topics_skipped,
        topics_failed: report.topics_failed,
        total_promoted: report.total_promoted,
        results,
        total_duration_ms: report.total_duration_ms,
        message,
    }
}

fn map_agent_skill_msg(skill: AgentSkill) -> AgentSkillMessage {
    AgentSkillMessage {
        name: skill.name,
        description: skill.description,
        content: skill.content,
        tags: skill.tags,
        source_url: skill.source_url,
        enabled: skill.enabled,
        updated_at: skill.updated_at,
    }
}

/// Derives a safe SurrealDB snake_case table identifier (`research_<slug>`) from a free-form query.
pub fn derive_research_table_name(query: &str) -> String {
    const MAX_SLUG_LEN: usize = 48;

    let mut slug = String::with_capacity(query.len().min(MAX_SLUG_LEN));
    let mut prev_sep = true;

    for ch in query.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            prev_sep = false;
        } else if !prev_sep {
            slug.push('_');
            prev_sep = true;
        }
        if slug.len() >= MAX_SLUG_LEN {
            break;
        }
    }

    let trimmed = slug.trim_matches('_');
    if trimmed.is_empty() {
        "research_dataset".to_string()
    } else if trimmed.starts_with("research_") {
        trimmed.to_string()
    } else {
        format!("research_{trimmed}")
    }
}

/// Returns `true` if a row field name is internal storage/verification metadata noise
/// that should be omitted from chart-facing column lists.
fn is_internal_noise_column(key: &str) -> bool {
    key.starts_with('_')
        || matches!(
            key,
            "id" | "dedup_key"
                | "verifications"
                | "verification_dates"
                | "verification_count"
                | "verification_status"
                | "last_verified_at"
        )
}

/// Collects unique non-noise column keys present across extracted rows.
/// Requested `preferred_fields` that appear in the data are placed first in their requested order,
/// followed by any additional discovered columns in sorted order.
pub fn extract_dataset_columns(
    records: &[serde_json::Value],
    preferred_fields: &[String],
) -> Vec<String> {
    let mut discovered = BTreeSet::new();
    for row in records {
        if let Some(obj) = row.as_object() {
            for key in obj.keys() {
                if !is_internal_noise_column(key) {
                    discovered.insert(key.clone());
                }
            }
        }
    }

    let mut ordered = Vec::with_capacity(discovered.len());
    for field in preferred_fields {
        let trimmed = field.trim();
        if !trimmed.is_empty() && discovered.remove(trimmed) {
            ordered.push(trimmed.to_string());
        }
    }
    ordered.extend(discovered);
    ordered
}

fn push_clean_http_url(raw: &str, out: &mut Vec<String>, seen: &mut HashSet<String>) {
    let cleaned = raw.trim().trim_end_matches(|c: char| {
        matches!(c, '.' | ',' | ';' | ')' | ']' | '}' | '>' | '"' | '\'')
    });
    if (cleaned.starts_with("http://") || cleaned.starts_with("https://"))
        && seen.insert(cleaned.to_string())
    {
        out.push(cleaned.to_string());
    }
}

fn collect_urls_from_json_value(
    val: &serde_json::Value,
    out: &mut Vec<String>,
    seen: &mut HashSet<String>,
) {
    match val {
        serde_json::Value::String(s) => push_clean_http_url(s, out, seen),
        serde_json::Value::Array(arr) => {
            for item in arr {
                if let Some(s) = item.as_str() {
                    push_clean_http_url(s, out, seen);
                }
            }
        }
        _ => {}
    }
}

/// Extracts deduplicated HTTP(S) source URLs from structured rows and any additional citation lists.
pub fn extract_dataset_sources(
    records: &[serde_json::Value],
    extra_sources: &[String],
) -> Vec<String> {
    const PRIORITY_URL_KEYS: &[&str] = &[
        "source_url",
        "url",
        "link",
        "source",
        "sources",
        "source_urls",
        "citation",
        "citations",
        "reference",
        "references",
    ];

    let mut out = Vec::new();
    let mut seen = HashSet::new();

    for row in records {
        let Some(obj) = row.as_object() else {
            continue;
        };
        for key in PRIORITY_URL_KEYS {
            if let Some(val) = obj.get(*key) {
                collect_urls_from_json_value(val, &mut out, &mut seen);
            }
        }
        for (key, val) in obj {
            if !PRIORITY_URL_KEYS.contains(&key.as_str()) {
                collect_urls_from_json_value(val, &mut out, &mut seen);
            }
        }
    }

    for src in extra_sources {
        push_clean_http_url(src, &mut out, &mut seen);
    }

    out
}

/// Builds the extraction prompt for `ResearchDataset`, guiding flat chart-ready JSON rows
/// with numeric fields preserved as JSON numbers when `fields` are requested on a schemaless table.
pub fn build_research_dataset_prompt(
    query: &str,
    requested_fields: &[String],
    has_schema_fields: bool,
    max_records: u32,
) -> String {
    if has_schema_fields {
        let mut prompt = format!(
            "{query}\n\nReturn at most {max_records} factual, deduplicated records conforming strictly to the table schema."
        );
        if !requested_fields.is_empty() {
            prompt.push_str(&format!(
                " Prioritize capturing information relevant to: {}.",
                requested_fields.join(", ")
            ));
        }
        prompt
    } else if !requested_fields.is_empty() {
        let field_list = requested_fields
            .iter()
            .map(|f| format!("`{f}`"))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "{query}\n\n\
            DATASET EXTRACTION REQUIREMENTS:\n\
            - Emit a JSON array of at most {max_records} clean, flat JSON objects.\n\
            - Use THESE EXACT field names on every object: {field_list}.\n\
            - Keep numeric fields (such as years, amounts, counts, percentages, scores, durations) as JSON numbers (NOT quoted strings) so the dataset can be charted directly.\n\
            - Do NOT wrap fields in nested objects; keep every row flat and consistent.\n\
            - Populate any source/url field with verifiable HTTP(S) URLs from real sources."
        )
    } else {
        format!(
            "{query}\n\n\
            DATASET EXTRACTION REQUIREMENTS:\n\
            - Emit a JSON array of at most {max_records} clean, flat, chart-ready JSON objects.\n\
            - Use consistent, concise snake_case column names across all rows.\n\
            - Keep numeric metrics (years, amounts, counts, percentages, scores) as JSON numbers (NOT quoted strings) for direct charting.\n\
            - Include a `source_url` string field containing a verifiable HTTP(S) URL for each row where available."
        )
    }
}

/// Maps known alias fields and filters out unpermitted fields according to the introspected table schema.
pub fn sanitize_and_map_records(
    records: Vec<serde_json::Value>,
    field_names: &[String],
) -> Vec<serde_json::Value> {
    if field_names.is_empty() {
        return records;
    }

    let allowed_keys: std::collections::HashSet<&str> = field_names
        .iter()
        .map(|s| s.as_str())
        .chain(std::iter::once("id"))
        .collect();

    const FIELD_ALIASES: &[(&str, &[&str])] = &[
        ("incident_date", &["date", "crime_date"]),
        ("url", &["link", "source_url"]),
        ("discovery_query", &["query"]),
    ];

    records
        .into_iter()
        .map(|record| {
            if let serde_json::Value::Object(mut map) = record {
                for &(target, aliases) in FIELD_ALIASES {
                    if allowed_keys.contains(target)
                        && !map.contains_key(target)
                        && let Some(val) = aliases.iter().find_map(|alias| map.remove(*alias))
                    {
                        map.insert(target.to_string(), val);
                    }
                }

                // Merge title / incident_title / headline into raw_text if raw_text is allowed but title is not
                if allowed_keys.contains("raw_text") {
                    let title_val = ["incident_title", "title", "headline"]
                        .into_iter()
                        .find_map(|key| {
                            if !allowed_keys.contains(key) {
                                map.remove(key)
                            } else {
                                None
                            }
                        });

                    if let Some(title) = title_val
                        && let Some(title_str) = title.as_str()
                    {
                        if let Some(existing_raw) = map.get_mut("raw_text") {
                            if let Some(raw_str) = existing_raw.as_str()
                                && !raw_str.contains(title_str)
                            {
                                *existing_raw =
                                    serde_json::json!(format!("{}: {}", title_str, raw_str));
                            }
                        } else {
                            map.insert(
                                "raw_text".to_string(),
                                serde_json::Value::String(title_str.to_string()),
                            );
                        }
                    }
                }

                // Filter only allowed keys
                let mut filtered = serde_json::Map::new();
                for (k, v) in map {
                    if allowed_keys.contains(k.as_str()) {
                        filtered.insert(k, v);
                    } else {
                        tracing::warn!(
                            dropped_field = %k,
                            "Pruned undeclared field from record to strictly conform to table schema"
                        );
                    }
                }
                serde_json::Value::Object(filtered)
            } else {
                record
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_surreal_record_id_handles_bare_uuid_numeric_and_rejects_injection() {
        assert_eq!(
            format_surreal_record_id("abc123", "entries").unwrap(),
            "entries:abc123"
        );
        assert_eq!(
            format_surreal_record_id("entries:abc123", "entries").unwrap(),
            "entries:abc123"
        );
        assert_eq!(
            format_surreal_record_id("entries:01JXYZ99ABC", "entries").unwrap(),
            "entries:`01JXYZ99ABC`"
        );
        assert_eq!(
            format_surreal_record_id("entries:550e8400-e29b-41d4-a716-446655440000", "entries")
                .unwrap(),
            "entries:`550e8400-e29b-41d4-a716-446655440000`"
        );
        assert_eq!(
            format_surreal_record_id("my-table:my-id", "entries").unwrap(),
            "`my-table`:`my-id`"
        );
        assert_eq!(
            format_surreal_record_id("entries:⟨123⟩", "entries").unwrap(),
            "entries:`123`"
        );
        assert_eq!(
            format_surreal_record_id("entries:123", "entries").unwrap(),
            "entries:123"
        );

        assert!(format_surreal_record_id("", "entries").is_err());
        assert!(format_surreal_record_id("entries:", "entries").is_err());
        assert!(format_surreal_record_id(":abc", "entries").is_err());
        assert!(format_surreal_record_id("entries:bad; DROP TABLE x", "entries").is_err());
        assert!(format_surreal_record_id("entries:a:b", "entries").is_err());
    }

    #[test]
    fn test_build_role_registry_custom_and_enabled_filtering() {
        let custom = vec![AgentRoleSpec {
            role: "legal_auditor".to_string(),
            description: "Audits statutory citations".to_string(),
            system_preamble: "Verify statutory references.".to_string(),
            provider: Some("local1".to_string()),
            model: Some("legal-v1".to_string()),
            temperature: Some(0.2),
            thinking_level: Some("low".to_string()),
            enable_grounding: Some(false),
            allow_search_tools: Some(false),
            max_turns: Some(4),
            allow_mcp_tools: Some(false),
        }];
        let enabled = vec!["researcher".to_string(), "legal_auditor".to_string()];

        let registry = build_role_registry(&custom, &enabled).unwrap();
        let names: Vec<&str> = registry.list().iter().map(|s| s.role.as_str()).collect();
        assert_eq!(names, vec!["researcher", "legal_auditor"]);

        let err = build_role_registry(&custom, &["unknown_role".to_string()]).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        let empty_custom = vec![AgentRoleSpec {
            role: "   ".to_string(),
            ..Default::default()
        }];
        let err = build_role_registry(&empty_custom, &[]).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn test_derive_research_table_name_slugs() {
        assert_eq!(
            derive_research_table_name("Corruption from the German SPD"),
            "research_corruption_from_the_german_spd"
        );
        assert_eq!(
            derive_research_table_name("  research_custom_topic!! "),
            "research_custom_topic"
        );
        assert_eq!(
            derive_research_table_name("!!! --- ???"),
            "research_dataset"
        );
        let long = derive_research_table_name(
            "a very long natural language research query about european energy infrastructure investments 2020 2026",
        );
        assert!(long.starts_with("research_"));
        assert!(!long.ends_with('_'));
        assert!(format_surreal_ident(&long).is_ok());
    }

    #[test]
    fn test_extract_dataset_columns_excludes_noise_and_orders_preferred() {
        let rows = vec![
            serde_json::json!({
                "id": "research_spd:abc123",
                "title": "Case A",
                "year": 2002,
                "amount_eur": 500000,
                "extra_note": "Note",
                "dedup_key": "case-a",
                "verifications": [],
                "verification_status": "verified",
                "_internal": true
            }),
            serde_json::json!({
                "id": "research_spd:def456",
                "title": "Case B",
                "year": 2019,
                "category": "procurement",
                "source_url": "https://example.de/case-b"
            }),
        ];

        let preferred = vec![
            "title".to_string(),
            "year".to_string(),
            "category".to_string(),
            "missing_field".to_string(),
        ];
        let cols = extract_dataset_columns(&rows, &preferred);
        assert_eq!(
            cols,
            vec![
                "title".to_string(),
                "year".to_string(),
                "category".to_string(),
                "amount_eur".to_string(),
                "extra_note".to_string(),
                "source_url".to_string(),
            ]
        );
    }

    #[test]
    fn test_extract_dataset_sources_deduplicates_and_cleans_urls() {
        let rows = vec![
            serde_json::json!({
                "title": "Case A",
                "source_url": "https://example.de/a.",
                "sources": ["https://example.de/b", "not-a-url", "https://example.de/a"]
            }),
            serde_json::json!({
                "title": "Case B",
                "reference_link": "http://archive.example.org/doc-1)",
                "url": "https://example.de/b"
            }),
        ];
        let extra = vec![
            "https://example.de/c".to_string(),
            "https://example.de/b".to_string(),
            "ftp://ignored.example.org/file".to_string(),
        ];

        let sources = extract_dataset_sources(&rows, &extra);
        assert_eq!(
            sources,
            vec![
                "https://example.de/a".to_string(),
                "https://example.de/b".to_string(),
                "http://archive.example.org/doc-1".to_string(),
                "https://example.de/c".to_string(),
            ]
        );

        let compact = serde_json::to_string(&rows).unwrap();
        assert!(!compact.contains('\n'));
    }

    #[test]
    fn test_build_research_dataset_prompt_guides_numeric_flat_rows() {
        let prompt = build_research_dataset_prompt(
            "SPD corruption cases",
            &[
                "title".to_string(),
                "year".to_string(),
                "amount_eur".to_string(),
            ],
            false,
            25,
        );
        assert!(prompt.contains("at most 25"));
        assert!(prompt.contains("`title`, `year`, `amount_eur`"));
        assert!(prompt.contains("JSON numbers"));
        assert!(!prompt.contains("raw_text"));
    }
}
