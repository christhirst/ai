use crate::config::{AppConfig, DatabaseConfig};
use crate::db::{
    AppDb, escape_surreal_str, execute_surrealql, get_defined_tables, get_table_schema_summary,
    init_db_from_config, insert_dynamic_records, set_table_comment,
};
use crate::grpc::extractor::{
    SearchToolsSelection, extract_table_data_with_search_tools_and_fallback,
    fact_check_record_with_search_tools_and_fallback,
};
use crate::grpc::intervals::{
    DateIntervalStep, generate_interval_steps, inject_timeframe_into_prompt, parse_flexible_date,
    parse_interval,
};
use crate::grpc::pb::table_populator_service_server::TablePopulatorService;
use crate::grpc::pb::{
    ExecuteSurrealQlRequest, ExecuteSurrealQlResponse, FactCheckEntriesRequest,
    FactCheckEntriesResponse, FactCheckResult, GetTableInfoRequest, GetTableInfoResponse,
    IntervalIterationResult, ListTablesRequest, ListTablesResponse, PopulateTableIntervalRequest,
    PopulateTableIntervalResponse, PopulateTableRequest, PopulateTableResponse,
};
use std::sync::Arc;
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

struct PreparedIntervalRun {
    db: AppDb,
    steps: Vec<DateIntervalStep>,
    model_fields: Vec<String>,
    target_field_names: Vec<String>,
    effective_ns: String,
    effective_db: String,
}

#[derive(Clone)]
struct LlmStepOverrides<'a> {
    provider: Option<&'a str>,
    model: Option<&'a str>,
    temperature: Option<f64>,
    preamble: Option<&'a str>,
    enable_grounding: bool,
    thinking_level: Option<&'a str>,
    base_url: Option<&'a str>,
    search_tools: SearchToolsSelection,
    pub fallback_models: &'a [String],
    pub exhausted_models: Option<&'a std::sync::Mutex<std::collections::HashSet<String>>>,
}

#[derive(Clone)]
pub struct TablePopulatorServiceImpl {
    pub config: Arc<AppConfig>,
    pub db: Arc<AppDb>,
}

impl TablePopulatorServiceImpl {
    pub fn new(config: Arc<AppConfig>, db: Arc<AppDb>) -> Self {
        Self { config, db }
    }

    fn resolve_request_search_tools(
        &self,
        tool_search: Option<&str>,
        tool_search_api_key: Option<&str>,
        enable_exa: Option<bool>,
        exa_api_key: Option<&str>,
        enable_octen: Option<bool>,
        octen_api_key: Option<&str>,
    ) -> Result<SearchToolsSelection, Status> {
        let (enable_exa, exa_api_key, enable_octen, octen_api_key) = self
            .config
            .resolve_search_tools(
                tool_search,
                tool_search_api_key,
                enable_exa,
                exa_api_key,
                enable_octen,
                octen_api_key,
            )
            .map_err(Status::invalid_argument)?;

        Ok(SearchToolsSelection {
            enable_exa,
            exa_api_key,
            enable_octen,
            octen_api_key,
        })
    }

    /// Resolves the database instance to use based on optional request overrides for namespace/database.
    async fn get_db_for_request(
        &self,
        ns_override: Option<&str>,
        db_override: Option<&str>,
    ) -> Result<AppDb, Status> {
        let ns = ns_override.unwrap_or(&self.config.db.namespace);
        let db = db_override.unwrap_or(&self.config.db.database);

        if ns == self.config.db.namespace && db == self.config.db.database {
            Ok((*self.db).clone())
        } else {
            let custom_cfg = DatabaseConfig {
                endpoint: self.config.db.endpoint.clone(),
                namespace: ns.to_string(),
                database: db.to_string(),
                username: self.config.db.username.clone(),
                password: self.config.db.password.clone(),
            };
            init_db_from_config(&custom_cfg).await.map_err(|e| {
                Status::internal(format!(
                    "Failed to connect to target SurrealDB {ns}/{db}: {e}"
                ))
            })
        }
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

        // 1. If DDL statement is provided, execute once before intervals
        if let Some(ddl) = req.define_table_sql.as_deref() {
            let trimmed_ddl = ddl.trim();
            if !trimmed_ddl.is_empty() {
                if !should_execute_ddl(trimmed_ddl, table_name) {
                    tracing::warn!(
                        table = %table_name,
                        ddl = %trimmed_ddl,
                        "Ignoring invalid or bare table name in define_table_sql; skipping SurrealQL execution"
                    );
                } else {
                    tracing::info!(table = %table_name, ddl = %trimmed_ddl, "Executing provided DDL in SurrealDB before intervals");
                    if let Err(e) = execute_surrealql(&db, trimmed_ddl).await {
                        tracing::error!(table = %table_name, error = %e, "Failed to execute DDL in SurrealDB");
                        return Err(Status::invalid_argument(format!(
                            "Failed to execute DDL in SurrealDB: {e}"
                        )));
                    }
                }
            }
        }

        // 2. Set table comment reflecting base prompt and date interval
        let comment_str = format!(
            "{prompt} (Interval: {}, {} to {})",
            req.interval, req.start_date, req.end_date
        );
        if let Err(e) = set_table_comment(&db, table_name, &comment_str).await {
            tracing::warn!(table = %table_name, error = %e, "Failed to set table comment");
        }

        // 3. Introspect schema
        let schema_summary = match get_table_schema_summary(&db, table_name).await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(table = %table_name, error = %e, "Could not introspect table schema");
                crate::db::TableSchemaSummary {
                    table_name: table_name.to_string(),
                    comment: comment_str,
                    fields: Vec::new(),
                    field_names: Vec::new(),
                    raw_info: serde_json::Value::Null,
                }
            }
        };

        let omit_set: std::collections::HashSet<&str> = req
            .omit_fields
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();

        let model_fields: Vec<String> = if omit_set.is_empty() {
            schema_summary.fields
        } else {
            schema_summary
                .fields
                .into_iter()
                .filter(|f| {
                    let (name, _, _) = crate::grpc::extractor::parse_field_info(f);
                    !omit_set.contains(name.as_str())
                })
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
            schema_summary.field_names
        } else {
            schema_summary
                .field_names
                .into_iter()
                .filter(|name| !omit_set.contains(name.as_str()))
                .collect()
        };

        let effective_ns = ns_override.unwrap_or(&self.config.db.namespace).to_string();
        let effective_db = db_override.unwrap_or(&self.config.db.database).to_string();

        Ok(PreparedIntervalRun {
            db,
            steps,
            model_fields,
            target_field_names,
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
        overrides: &LlmStepOverrides<'_>,
    ) -> IntervalIterationResult {
        let step_start = std::time::Instant::now();
        let prompt = inject_timeframe_into_prompt(template_prompt, &step.timeframe_label);
        tracing::info!(
            table = %table_name,
            timeframe = %step.timeframe_label,
            "PopulateTableInterval starting step"
        );

        let records = match extract_table_data_with_search_tools_and_fallback(
            &self.config,
            &prompt,
            table_name,
            &prepared.model_fields,
            overrides.provider,
            overrides.model,
            overrides.temperature,
            overrides.preamble,
            overrides.enable_grounding,
            overrides.thinking_level,
            overrides.base_url,
            &[],
            overrides.search_tools.clone(),
            overrides.fallback_models,
            overrides.exhausted_models,
        )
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

        let has_ids = !req.record_ids.is_empty();
        let has_date = req
            .start_date
            .as_deref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false)
            || req
                .end_date
                .as_deref()
                .map(|s| !s.trim().is_empty())
                .unwrap_or(false);
        let has_status = req
            .status_filter
            .as_deref()
            .map(|s| !s.trim().is_empty())
            .unwrap_or(false);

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
            let normalized_ids: Vec<String> = req
                .record_ids
                .iter()
                .map(|id| {
                    let trimmed = id.trim();
                    if trimmed.contains(':') {
                        trimmed.to_string()
                    } else {
                        format!("{table_name}:{trimmed}")
                    }
                })
                .collect();
            where_clauses.push(format!("id IN [{}]", normalized_ids.join(", ")));
        }

        // 2. Date range filter
        if has_date {
            let date_field = req
                .date_field
                .as_deref()
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .unwrap_or("incident_date");

            let start_opt = if let Some(ref s) = req.start_date {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    Some(parse_flexible_date(trimmed, false).map_err(Status::invalid_argument)?)
                } else {
                    None
                }
            } else {
                None
            };

            let end_opt = if let Some(ref e) = req.end_date {
                let trimmed = e.trim();
                if !trimmed.is_empty() {
                    Some(parse_flexible_date(trimmed, true).map_err(Status::invalid_argument)?)
                } else {
                    None
                }
            } else {
                None
            };

            match (start_opt, end_opt) {
                (Some(start_d), Some(end_d)) => {
                    let start_str = start_d.format("%Y-%m-%d").to_string();
                    let end_str = end_d.format("%Y-%m-%d").to_string();
                    where_clauses.push(format!(
                        "(({date_field} >= <datetime>'{start_str}T00:00:00Z' AND {date_field} <= <datetime>'{end_str}T23:59:59Z') OR ({date_field} >= '{start_str}' AND {date_field} <= '{end_str}'))"
                    ));
                }
                (Some(start_d), None) => {
                    let start_str = start_d.format("%Y-%m-%d").to_string();
                    where_clauses.push(format!(
                        "({date_field} >= <datetime>'{start_str}T00:00:00Z' OR {date_field} >= '{start_str}')"
                    ));
                }
                (None, Some(end_d)) => {
                    let end_str = end_d.format("%Y-%m-%d").to_string();
                    where_clauses.push(format!(
                        "({date_field} <= <datetime>'{end_str}T23:59:59Z' OR {date_field} <= '{end_str}')"
                    ));
                }
                (None, None) => {}
            }
        }

        // 3. Status filter
        if let Some(ref st) = req.status_filter {
            let trimmed = st.trim();
            if !trimmed.is_empty() {
                let escaped = escape_surreal_str(trimmed);
                where_clauses.push(format!("status = '{escaped}'"));
            }
        }

        let mut query = format!("SELECT * FROM {table_name}");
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
        overrides: &LlmStepOverrides<'_>,
    ) -> FactCheckResult {
        let record_id = match record.get("id") {
            Some(serde_json::Value::String(s)) => s.clone(),
            Some(serde_json::Value::Object(o)) => {
                if let (Some(tb), Some(id)) = (o.get("tb"), o.get("id")) {
                    format!(
                        "{}:{}",
                        tb.as_str().unwrap_or_default(),
                        id.as_str().unwrap_or_default()
                    )
                } else {
                    serde_json::to_string(o).unwrap_or_default()
                }
            }
            Some(other) => other.to_string().trim_matches('"').to_string(),
            None => String::new(),
        };

        let record_json =
            serde_json::to_string_pretty(record).unwrap_or_else(|_| record.to_string());

        let outcome = match fact_check_record_with_search_tools_and_fallback(
            &self.config,
            &record_json,
            table_name,
            overrides.provider,
            overrides.model,
            overrides.temperature,
            overrides.preamble,
            overrides.thinking_level,
            overrides.base_url,
            overrides.search_tools.clone(),
            overrides.fallback_models,
            overrides.exhausted_models,
        )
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
                };
            }
        };

        let mut db_updated = false;
        if update_db_status && !record_id.is_empty() {
            let full_id = if record_id.contains(':') {
                record_id.clone()
            } else {
                format!("{table_name}:{record_id}")
            };
            let update_sql = format!("UPDATE {full_id} SET status = '{}';", outcome.status);
            match execute_surrealql(db, &update_sql).await {
                Ok(_) => {
                    tracing::info!(
                        table = %table_name,
                        record_id = %full_id,
                        status = %outcome.status,
                        "Record status updated in SurrealDB"
                    );
                    db_updated = true;
                }
                Err(e) => {
                    tracing::warn!(
                        table = %table_name,
                        record_id = %full_id,
                        error = %e,
                        "Failed to update record status in SurrealDB"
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

        let attachments = if !req.file_names.is_empty() {
            let (conn_name, s3_cfg) = self
                .config
                .get_s3_connection(req.s3_connection.as_deref())
                .ok_or_else(|| {
                    Status::invalid_argument(format!(
                        "S3 connection '{}' not found in configuration",
                        req.s3_connection.as_deref().unwrap_or("default")
                    ))
                })?;

            tracing::info!(
                connection = %conn_name,
                files_count = req.file_names.len(),
                "PopulateTable: fetching documents from S3 storage"
            );

            crate::grpc::s3_fetcher::fetch_s3_documents(
                s3_cfg,
                req.s3_bucket.as_deref(),
                &req.file_names,
            )
            .await
            .map_err(|e| {
                Status::invalid_argument(format!("Failed to retrieve S3 documents: {e}"))
            })?
        } else {
            Vec::new()
        };

        let effective_model = req.model.as_deref().unwrap_or(&self.config.model);
        let effective_provider = req
            .provider
            .as_deref()
            .unwrap_or(match self.config.provider {
                crate::config::ModelProvider::Gemini => "gemini",
                crate::config::ModelProvider::Qwen => "qwen",
                crate::config::ModelProvider::Local1 => "local1",
                crate::config::ModelProvider::Local2 => "local2",
            });
        tracing::info!(
            table = %table_name,
            provider = %effective_provider,
            model = %effective_model,
            has_attachments = !attachments.is_empty(),
            namespace = ?req.namespace,
            database = ?req.database,
            "Received request on server: PopulateTable"
        );

        if prompt.is_empty() && attachments.is_empty() {
            tracing::warn!("PopulateTable request rejected: prompt or S3 files must be provided");
            return Err(Status::invalid_argument(
                "Either prompt or S3 file_names must be provided",
            ));
        }
        if table_name.is_empty() {
            tracing::warn!("PopulateTable request rejected: table name must not be empty");
            return Err(Status::invalid_argument("Table name must not be empty"));
        }

        let effective_prompt = if prompt.is_empty() {
            "Extract all relevant records matching the table schema from the attached S3 document(s)."
                .to_string()
        } else {
            prompt.clone()
        };

        let db = self
            .get_db_for_request(req.namespace.as_deref(), req.database.as_deref())
            .await?;

        // 1. If DDL statement is provided, execute it first
        if let Some(ddl) = &req.define_table_sql {
            let trimmed_ddl = ddl.trim();
            if !trimmed_ddl.is_empty() {
                if !should_execute_ddl(trimmed_ddl, &table_name) {
                    tracing::warn!(
                        table = %table_name,
                        ddl = %trimmed_ddl,
                        "Ignoring invalid or bare table name in define_table_sql; skipping SurrealQL execution"
                    );
                } else {
                    tracing::info!(table = %table_name, ddl = %trimmed_ddl, "Executing provided DDL in SurrealDB");
                    if let Err(e) = execute_surrealql(&db, trimmed_ddl).await {
                        tracing::error!(table = %table_name, error = %e, "Failed to execute DDL in SurrealDB");
                        return Err(Status::invalid_argument(format!(
                            "Failed to execute DDL in SurrealDB: {e}"
                        )));
                    }
                }
            }
        }

        // 2. Set the prompt / provenance as the table COMMENT
        let comment_str = if !attachments.is_empty() {
            let files_summary = attachments
                .iter()
                .filter_map(|a| a.filename())
                .collect::<Vec<_>>()
                .join(", ");
            let conn = req.s3_connection.as_deref().unwrap_or("default");
            if prompt.is_empty() {
                format!("Extracted from S3 [{conn}]: {files_summary}")
            } else {
                format!("{prompt} [Source: S3 ({conn}) {files_summary}]")
            }
        } else {
            prompt.clone()
        };
        if let Err(e) = set_table_comment(&db, &table_name, &comment_str).await {
            tracing::warn!(table = %table_name, error = %e, "Failed to set table comment");
        }

        // 3. Introspect table schema to extract fields
        let schema_summary = match get_table_schema_summary(&db, &table_name).await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(table = %table_name, error = %e, "Could not introspect table schema");
                crate::db::TableSchemaSummary {
                    table_name: table_name.clone(),
                    comment: comment_str.clone(),
                    fields: Vec::new(),
                    field_names: Vec::new(),
                    raw_info: serde_json::Value::Null,
                }
            }
        };

        // Filter out any fields specified in req.omit_fields from model instructions and DB payload
        let omit_set: std::collections::HashSet<&str> = req
            .omit_fields
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();

        if !omit_set.is_empty() {
            tracing::info!(
                table = %table_name,
                omitted_fields = ?req.omit_fields,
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
                    let (name, _, _) = crate::grpc::extractor::parse_field_info(f);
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

        // 4. Extract structured data using Rig / Gemini / Qwen / Local1 / Local2
        // Grounding defaults to false if S3 attachments were provided (unless explicitly requested), else true
        let enable_grounding = req.enable_grounding.unwrap_or(attachments.is_empty());
        let search_tools = self.resolve_request_search_tools(
            req.tool_search.as_deref(),
            req.tool_search_api_key.as_deref(),
            req.enable_exa,
            req.exa_api_key.as_deref(),
            req.enable_octen,
            req.octen_api_key.as_deref(),
        )?;

        let effective_model = effective_model.to_string();
        let effective_provider = effective_provider.to_string();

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

        let handle = tokio::spawn(async move {
            let records = match extract_table_data_with_search_tools_and_fallback(
                &this.config,
                &effective_prompt,
                &table_name,
                &model_fields,
                req.provider.as_deref(),
                req.model.as_deref(),
                req.temperature,
                req.preamble.as_deref(),
                enable_grounding,
                req.thinking_level.as_deref(),
                req.base_url.as_deref(),
                &attachments,
                search_tools,
                &req.fallback_models,
                None,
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

            // 5. Sanitize records to strictly conform to target schema and prune omitted fields
            let sanitized_records = sanitize_and_map_records(records, &target_field_names);

            // 6. Insert structured records into SurrealDB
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
            let table_schema_json = serde_json::to_string_pretty(&schema_summary.raw_info)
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
                table_comment: schema_summary.comment,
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

        let search_tools = self.resolve_request_search_tools(
            req.tool_search.as_deref(),
            req.tool_search_api_key.as_deref(),
            req.enable_exa,
            req.exa_api_key.as_deref(),
            req.enable_octen,
            req.octen_api_key.as_deref(),
        )?;

        let prepared = self
            .prepare_interval_run(&req, &prompt, &table_name)
            .await?;

        let mut disconnect_guard =
            CallerDisconnectGuard::new("PopulateTableInterval", table_name.clone());
        let this = self.clone();

        let handle = tokio::spawn(async move {
            let exhausted_models = std::sync::Mutex::new(std::collections::HashSet::new());
            let overrides = LlmStepOverrides {
                provider: req.provider.as_deref(),
                model: req.model.as_deref(),
                temperature: req.temperature,
                preamble: req.preamble.as_deref(),
                enable_grounding: req.enable_grounding.unwrap_or(true),
                thinking_level: req.thinking_level.as_deref(),
                base_url: req.base_url.as_deref(),
                search_tools,
                fallback_models: &req.fallback_models,
                exhausted_models: Some(&exhausted_models),
            };

            let total_steps = prepared.steps.len();
            let mut iterations = Vec::with_capacity(total_steps);
            let mut total_records_count = 0u64;
            let mut completed_iterations = 0u32;
            let mut failed_iterations = 0u32;

            for (i, step) in prepared.steps.iter().enumerate() {
                if i > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                }

                let res = this
                    .execute_single_interval_step(step, &prompt, &table_name, &prepared, &overrides)
                    .await;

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

                iterations.push(res);
            }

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

        let search_tools = self.resolve_request_search_tools(
            req.tool_search.as_deref(),
            req.tool_search_api_key.as_deref(),
            req.enable_exa,
            req.exa_api_key.as_deref(),
            req.enable_octen,
            req.octen_api_key.as_deref(),
        )?;

        let prepared = self
            .prepare_interval_run(&req, &prompt, &table_name)
            .await?;

        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let this = self.clone();

        tokio::spawn(async move {
            let exhausted_models = std::sync::Mutex::new(std::collections::HashSet::new());
            let overrides = LlmStepOverrides {
                provider: req.provider.as_deref(),
                model: req.model.as_deref(),
                temperature: req.temperature,
                preamble: req.preamble.as_deref(),
                enable_grounding: req.enable_grounding.unwrap_or(true),
                thinking_level: req.thinking_level.as_deref(),
                base_url: req.base_url.as_deref(),
                search_tools,
                fallback_models: &req.fallback_models,
                exhausted_models: Some(&exhausted_models),
            };

            for (i, step) in prepared.steps.iter().enumerate() {
                if i > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                }

                let res = this
                    .execute_single_interval_step(step, &prompt, &table_name, &prepared, &overrides)
                    .await;

                if tx.send(Ok(res)).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn fact_check_entries(
        &self,
        request: Request<FactCheckEntriesRequest>,
    ) -> Result<Response<FactCheckEntriesResponse>, Status> {
        let req = request.into_inner();
        let table_name = req.table_name.trim().to_string();

        let search_tools = self.resolve_request_search_tools(
            req.tool_search.as_deref(),
            req.tool_search_api_key.as_deref(),
            req.enable_exa,
            req.exa_api_key.as_deref(),
            req.enable_octen,
            req.octen_api_key.as_deref(),
        )?;

        let (db, records) = self.fetch_records_for_fact_check(&req).await?;
        let total_found = records.len();
        tracing::info!(
            table = %table_name,
            count = total_found,
            exa = search_tools.enable_exa,
            octen = search_tools.enable_octen,
            "Starting batch fact-check"
        );

        let update_db_status = req.update_db_status.unwrap_or(true);
        let exhausted_models = std::sync::Mutex::new(std::collections::HashSet::new());
        let overrides = LlmStepOverrides {
            provider: req.provider.as_deref(),
            model: req.model.as_deref(),
            temperature: req.temperature,
            preamble: req.preamble.as_deref(),
            enable_grounding: true,
            thinking_level: req.thinking_level.as_deref(),
            base_url: req.base_url.as_deref(),
            search_tools,
            fallback_models: &req.fallback_models,
            exhausted_models: Some(&exhausted_models),
        };

        let mut results = Vec::with_capacity(total_found);
        let mut confirmed_count = 0u64;
        let mut disputed_count = 0u64;
        let mut unverifiable_count = 0u64;
        let mut failed_count = 0u64;
        let mut checked_status_count = 0u64;
        let mut discarded_status_count = 0u64;

        for (i, record) in records.iter().enumerate() {
            if i > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            }

            let res = self
                .execute_single_fact_check(&db, &table_name, record, update_db_status, &overrides)
                .await;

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

            results.push(res);
        }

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

        Ok(Response::new(response))
    }

    type FactCheckEntriesStreamStream = ReceiverStream<Result<FactCheckResult, Status>>;

    async fn fact_check_entries_stream(
        &self,
        request: Request<FactCheckEntriesRequest>,
    ) -> Result<Response<Self::FactCheckEntriesStreamStream>, Status> {
        let req = request.into_inner();
        let table_name = req.table_name.trim().to_string();

        let search_tools = self.resolve_request_search_tools(
            req.tool_search.as_deref(),
            req.tool_search_api_key.as_deref(),
            req.enable_exa,
            req.exa_api_key.as_deref(),
            req.enable_octen,
            req.octen_api_key.as_deref(),
        )?;

        let (db, records) = self.fetch_records_for_fact_check(&req).await?;
        let (tx, rx) = tokio::sync::mpsc::channel(16);

        let this = self.clone();

        tokio::spawn(async move {
            let update_db_status = req.update_db_status.unwrap_or(true);
            let exhausted_models = std::sync::Mutex::new(std::collections::HashSet::new());
            let overrides = LlmStepOverrides {
                provider: req.provider.as_deref(),
                model: req.model.as_deref(),
                temperature: req.temperature,
                preamble: req.preamble.as_deref(),
                enable_grounding: true,
                thinking_level: req.thinking_level.as_deref(),
                base_url: req.base_url.as_deref(),
                search_tools,
                fallback_models: &req.fallback_models,
                exhausted_models: Some(&exhausted_models),
            };

            for (i, record) in records.iter().enumerate() {
                if i > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                }

                let res = this
                    .execute_single_fact_check(
                        &db,
                        &table_name,
                        record,
                        update_db_status,
                        &overrides,
                    )
                    .await;

                if tx.send(Ok(res)).await.is_err() {
                    break;
                }
            }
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

    records
        .into_iter()
        .map(|record| {
            if let serde_json::Value::Object(mut map) = record {
                // 1. Alias date / crime_date -> incident_date if allowed and missing
                if allowed_keys.contains("incident_date") && !map.contains_key("incident_date")
                    && let Some(val) = map.remove("date").or_else(|| map.remove("crime_date")) {
                        map.insert("incident_date".to_string(), val);
                    }

                // 2. Alias link / source_url -> url if allowed and missing
                if allowed_keys.contains("url") && !map.contains_key("url")
                    && let Some(val) = map.remove("link").or_else(|| map.remove("source_url")) {
                        map.insert("url".to_string(), val);
                    }

                // 3. Alias query -> discovery_query if allowed and missing
                if allowed_keys.contains("discovery_query") && !map.contains_key("discovery_query")
                    && let Some(val) = map.remove("query") {
                        map.insert("discovery_query".to_string(), val);
                    }

                // 4. Merge title / incident_title / headline into raw_text if raw_text is allowed but title is not
                if allowed_keys.contains("raw_text") {
                    let title_val = if !allowed_keys.contains("incident_title") {
                        map.remove("incident_title")
                    } else {
                        None
                    }
                    .or_else(|| {
                        if !allowed_keys.contains("title") {
                            map.remove("title")
                        } else {
                            None
                        }
                    })
                    .or_else(|| {
                        if !allowed_keys.contains("headline") {
                            map.remove("headline")
                        } else {
                            None
                        }
                    });

                    if let Some(title) = title_val
                        && let Some(title_str) = title.as_str() {
                            if let Some(existing_raw) = map.get_mut("raw_text") {
                                if let Some(raw_str) = existing_raw.as_str()
                                    && !raw_str.contains(title_str) {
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

                // 5. Filter only allowed keys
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
