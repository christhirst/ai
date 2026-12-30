use crate::db::{
    AppDb, coerce_surrealql_literals, escape_surreal_str, execute_surrealql, format_surreal_ident,
    get_db_info, get_table_schema_summary, strip_null_fields,
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fmt;

pub type DbResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub const VERIFICATION_FIELD_NAMES: &[&str] = &[
    "verification_status",
    "last_verified_at",
    "verification_dates",
    "verification_count",
    "credibility_score",
    "dedup_key",
    "verifications",
];

pub const VERIFICATION_FIELD_DEFS: &[(&str, &str)] = &[
    ("verification_status", "TYPE option<string>"),
    ("last_verified_at", "TYPE option<datetime | string>"),
    (
        "verification_dates",
        "TYPE option<array<datetime | string>>",
    ),
    ("verification_count", "TYPE option<int>"),
    ("credibility_score", "TYPE option<float>"),
    ("dedup_key", "TYPE option<string>"),
    ("verifications", "TYPE option<array<object>> FLEXIBLE"),
];

fn to_send_err(err: Box<dyn std::error::Error>) -> Box<dyn std::error::Error + Send + Sync> {
    err.to_string().into()
}

fn default_empty_object() -> serde_json::Value {
    serde_json::json!({})
}

/// Lifecycle status of an autonomous goal-driven research job.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GoalStatus {
    Pending,
    Running,
    Converged,
    StoppedBudget,
    StoppedMaxRounds,
    StoppedTimeout,
    Failed,
}

impl GoalStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            GoalStatus::Pending => "pending",
            GoalStatus::Running => "running",
            GoalStatus::Converged => "converged",
            GoalStatus::StoppedBudget => "stopped_budget",
            GoalStatus::StoppedMaxRounds => "stopped_max_rounds",
            GoalStatus::StoppedTimeout => "stopped_timeout",
            GoalStatus::Failed => "failed",
        }
    }
}

impl fmt::Display for GoalStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Execution status of a single research work slice.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkSliceStatus {
    Pending,
    InProgress,
    Completed,
    Exhausted,
    Failed,
}

impl WorkSliceStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            WorkSliceStatus::Pending => "pending",
            WorkSliceStatus::InProgress => "in_progress",
            WorkSliceStatus::Completed => "completed",
            WorkSliceStatus::Exhausted => "exhausted",
            WorkSliceStatus::Failed => "failed",
        }
    }
}

/// Bounded sub-unit of research coverage tracked in goal state.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WorkSlice {
    pub slice_id: String,
    pub label: String,
    pub query_focus: String,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    #[serde(default)]
    pub region_or_scope: Option<String>,
    pub status: WorkSliceStatus,
    #[serde(default)]
    pub attempts: u32,
    #[serde(default)]
    pub candidates_found: u64,
    #[serde(default)]
    pub last_error: Option<String>,
    pub updated_at: String,
}

/// Persistent progress and coverage snapshot for an autonomous research goal.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GoalStateRecord {
    pub goal_id: String,
    pub goal: String,
    pub topic: String,
    pub result_table: String,
    pub candidates_table: String,
    pub state_table: String,
    pub status: GoalStatus,
    #[serde(default)]
    pub current_round: u32,
    #[serde(default)]
    pub max_rounds: u32,
    #[serde(default)]
    pub total_spawns_used: u32,
    #[serde(default)]
    pub slices: Vec<WorkSlice>,
    #[serde(default)]
    pub coverage_notes: Vec<String>,
    #[serde(default)]
    pub dead_ends: Vec<String>,
    #[serde(default)]
    pub discovered_count: u64,
    #[serde(default)]
    pub evaluated_count: u64,
    #[serde(default)]
    pub enriched_count: u64,
    #[serde(default)]
    pub verified_count: u64,
    #[serde(default)]
    pub promoted_count: u64,
    #[serde(default)]
    pub rejected_count: u64,
    #[serde(default)]
    pub stop_reason: String,
    pub created_at: String,
    pub updated_at: String,
}

/// Pipeline stage for a staged candidate occurrence.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CandidateStageStatus {
    Discovered,
    Evaluated,
    Enriched,
    Verified,
    Promoted,
    Rejected,
    Duplicate,
}

impl CandidateStageStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            CandidateStageStatus::Discovered => "discovered",
            CandidateStageStatus::Evaluated => "evaluated",
            CandidateStageStatus::Enriched => "enriched",
            CandidateStageStatus::Verified => "verified",
            CandidateStageStatus::Promoted => "promoted",
            CandidateStageStatus::Rejected => "rejected",
            CandidateStageStatus::Duplicate => "duplicate",
        }
    }
}

/// Staged candidate record held in the candidates table prior to promotion.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CandidateOccurrence {
    pub candidate_id: String,
    pub goal_id: String,
    pub dedup_key: String,
    pub topic: String,
    pub title: String,
    pub summary: String,
    #[serde(default)]
    pub occurrence_date: Option<String>,
    #[serde(default)]
    pub location: Option<String>,
    #[serde(default)]
    pub entities: Vec<String>,
    #[serde(default = "default_empty_object")]
    pub raw_data: serde_json::Value,
    #[serde(default = "default_empty_object")]
    pub enrichment_data: serde_json::Value,
    #[serde(default)]
    pub source_urls: Vec<String>,
    #[serde(default)]
    pub unverified_source_urls: Vec<String>,
    #[serde(default)]
    pub discovery_query: String,
    #[serde(default)]
    pub slice_id: String,
    pub stage_status: CandidateStageStatus,
    #[serde(default)]
    pub credibility_score: Option<f64>,
    #[serde(default)]
    pub credibility_verdict: Option<String>,
    #[serde(default)]
    pub credibility_notes: Option<String>,
    #[serde(default)]
    pub follow_up_needed: bool,
    #[serde(default)]
    pub follow_up_questions: Vec<String>,
    #[serde(default)]
    pub promoted_record_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// Append-only verification audit entry attached to promoted or re-verified result records.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct VerificationEntry {
    pub verified_at: String,
    pub verdict: String,
    pub credibility_score: f64,
    pub verifier_role: String,
    pub verifier_model: String,
    pub verifier_provider: String,
    #[serde(default)]
    pub sources: Vec<String>,
    #[serde(default)]
    pub unverified_sources: Vec<String>,
    #[serde(default)]
    pub notes: String,
}

/// Returns the default staging candidates table name for a given result table.
pub fn default_candidates_table(result_table: &str) -> String {
    format!("{result_table}_candidates")
}

/// Returns the default goal state table name for a given result table.
pub fn default_state_table(result_table: &str) -> String {
    format!("{result_table}_goal_state")
}

fn normalize_key_segment(raw: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = true;
    for ch in raw.chars() {
        if ch.is_alphanumeric() {
            for lower in ch.to_lowercase() {
                out.push(lower);
            }
            prev_dash = false;
        } else if !prev_dash {
            out.push('-');
            prev_dash = true;
        }
    }
    out.trim_matches('-').to_string()
}

/// Computes a deterministic lowercase normalized deduplication key from core occurrence fields.
pub fn compute_candidate_dedup_key(
    topic: &str,
    title: &str,
    occurrence_date: Option<&str>,
    location: Option<&str>,
) -> String {
    let mut segments = Vec::new();
    for raw in [Some(topic), Some(title), occurrence_date, location]
        .into_iter()
        .flatten()
    {
        let norm = normalize_key_segment(raw);
        if !norm.is_empty() {
            segments.push(norm);
        }
    }
    if segments.is_empty() {
        "unknown".to_string()
    } else {
        segments.join("-")
    }
}

fn extract_id_part_string(val: &serde_json::Value) -> Option<String> {
    match val {
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Object(map) => {
            for key in ["String", "Number", "Uuid"] {
                if let Some(inner) = map.get(key)
                    && let Some(s) = extract_id_part_string(inner)
                {
                    return Some(s);
                }
            }
            None
        }
        _ => None,
    }
}

/// Extracts a canonical `"table:id"` (or bare ID) string from SurrealDB JSON record ID shapes.
pub fn extract_record_id_string(val: &serde_json::Value) -> Option<String> {
    match val {
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        }
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Object(map) => {
            let table = map
                .get("tb")
                .or_else(|| map.get("table"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let id_val = map.get("id").or_else(|| map.get("key"));
            if let (Some(tb), Some(iv)) = (table, id_val)
                && let Some(id_str) = extract_id_part_string(iv)
            {
                return Some(format!("{tb}:{id_str}"));
            }
            if let Some(iv) = id_val
                && let Some(id_str) = extract_id_part_string(iv)
                && id_str.contains(':')
            {
                return Some(id_str);
            }
            None
        }
        _ => None,
    }
}

fn format_surreal_record_id(expected_table: &str, raw_id: &str) -> DbResult<String> {
    let trimmed = raw_id.trim();
    if trimmed.is_empty() {
        return Err("Record ID must not be empty".into());
    }

    let (tb_raw, id_raw) = if let Some((tb, id)) = trimmed.split_once(':') {
        (tb.trim().trim_matches('`'), id.trim())
    } else {
        (expected_table, trimmed)
    };

    if tb_raw != expected_table {
        return Err(format!(
            "Record ID table '{tb_raw}' does not match expected table '{expected_table}'"
        )
        .into());
    }
    let safe_table = format_surreal_ident(tb_raw)
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;

    let unquoted_id = id_raw
        .strip_prefix('`')
        .and_then(|s| s.strip_suffix('`'))
        .or_else(|| id_raw.strip_prefix('⟨').and_then(|s| s.strip_suffix('⟩')))
        .unwrap_or(id_raw);

    if unquoted_id.is_empty() {
        return Err(format!("Record ID '{raw_id}' has an empty ID component").into());
    }

    if !unquoted_id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(format!(
            "Invalid SurrealQL record ID '{raw_id}': only ASCII alphanumeric characters, underscores, and hyphens are allowed"
        )
        .into());
    }

    let is_bare_ident = {
        let mut chars = unquoted_id.chars();
        chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    };

    if is_bare_ident {
        Ok(format!("{safe_table}:{unquoted_id}"))
    } else {
        Ok(format!("{safe_table}:`{unquoted_id}`"))
    }
}

fn looks_like_ddl(sql: &str) -> bool {
    let upper = sql.trim().to_ascii_uppercase();
    upper.starts_with("DEFINE ") || upper.contains("DEFINE TABLE") || upper.contains("DEFINE FIELD")
}

async fn ensure_single_staging_table(
    db: &AppDb,
    table_name: &str,
    opt_ddl: Option<&str>,
) -> DbResult<()> {
    let safe_table = format_surreal_ident(table_name)?;
    if let Some(ddl) = opt_ddl.map(str::trim).filter(|s| !s.is_empty())
        && looks_like_ddl(ddl)
    {
        execute_surrealql(db, ddl).await.map_err(to_send_err)?;
        return Ok(());
    }
    let sql = format!("DEFINE TABLE IF NOT EXISTS {safe_table} SCHEMALESS;");
    execute_surrealql(db, &sql).await.map_err(to_send_err)?;
    Ok(())
}

/// Ensures both staging tables exist (using optional custom DDL when provided, else `SCHEMALESS`).
pub async fn ensure_staging_tables(
    db: &AppDb,
    candidates_table: &str,
    candidates_ddl: Option<&str>,
    state_table: &str,
    state_ddl: Option<&str>,
) -> DbResult<()> {
    ensure_single_staging_table(db, candidates_table, candidates_ddl).await?;
    ensure_single_staging_table(db, state_table, state_ddl).await?;
    Ok(())
}

fn table_def_is_schemafull(def_str: &str) -> bool {
    // Strip single/double quoted segments so literals like COMMENT 'SCHEMAFULL' do not trigger.
    let mut masked = def_str.as_bytes().to_vec();
    let mut in_quote: Option<u8> = None;
    let mut escaped = false;
    for b in &mut masked {
        match in_quote {
            Some(q) => {
                let cur = *b;
                *b = b' ';
                if escaped {
                    escaped = false;
                } else if cur == b'\\' {
                    escaped = true;
                } else if cur == q {
                    in_quote = None;
                }
            }
            None => {
                if *b == b'\'' || *b == b'"' {
                    in_quote = Some(*b);
                    *b = b' ';
                }
            }
        }
    }
    let masked_str = String::from_utf8_lossy(&masked).to_ascii_uppercase();
    masked_str
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|tok| tok == "SCHEMAFULL")
}

/// Inspects `result_table` and optionally defines missing verification fields on `SCHEMAFULL` tables.
///
/// Returns the verification field names that exist (or were added) on the table.
pub async fn ensure_result_verification_fields(
    db: &AppDb,
    result_table: &str,
    auto_define: bool,
) -> DbResult<Vec<String>> {
    let safe_table = format_surreal_ident(result_table)?;

    let existing_fields: HashSet<String> = match get_table_schema_summary(db, result_table).await {
        Ok(summary) => summary.field_names.into_iter().collect(),
        Err(e) if e.to_string().contains("does not exist") => HashSet::new(),
        Err(e) => return Err(to_send_err(e)),
    };

    let db_info = get_db_info(db).await.map_err(to_send_err)?;
    let is_schemafull = db_info
        .get("tables")
        .and_then(|t| t.as_object())
        .and_then(|tables| tables.get(result_table))
        .and_then(|v| v.as_str())
        .is_some_and(table_def_is_schemafull);

    let mut present_or_added = Vec::new();
    for &(field_name, field_type) in VERIFICATION_FIELD_DEFS {
        if existing_fields.contains(field_name) {
            present_or_added.push(field_name.to_string());
        } else if auto_define && is_schemafull {
            let ddl = format!(
                "DEFINE FIELD IF NOT EXISTS {field_name} ON TABLE {safe_table} {field_type};"
            );
            execute_surrealql(db, &ddl).await.map_err(to_send_err)?;
            present_or_added.push(field_name.to_string());
        }
    }

    Ok(present_or_added)
}

async fn run_select_json(
    db: &AppDb,
    sql: &str,
    binds: Vec<(&'static str, String)>,
) -> DbResult<Vec<serde_json::Value>> {
    match db {
        AppDb::Local(local) => {
            let mut q = local.query(sql);
            for (k, v) in binds {
                q = q.bind((k, v));
            }
            let mut resp = q.await?;
            match resp.take::<Vec<serde_json::Value>>(0) {
                Ok(rows) => Ok(rows),
                Err(e) if e.to_string().contains("does not exist") => Ok(Vec::new()),
                Err(_) => match resp.take::<Option<serde_json::Value>>(0) {
                    Ok(Some(serde_json::Value::Array(arr))) => Ok(arr),
                    Ok(Some(serde_json::Value::Null)) | Ok(None) => Ok(Vec::new()),
                    Ok(Some(other)) => Ok(vec![other]),
                    Err(e2) if e2.to_string().contains("does not exist") => Ok(Vec::new()),
                    Err(e2) => Err(Box::new(e2)),
                },
            }
        }
        AppDb::Remote(remote) => {
            let res = match remote.query_raw(sql).await {
                Ok(v) => v,
                Err(e) if e.to_string().contains("does not exist") => return Ok(Vec::new()),
                Err(e) => return Err(to_send_err(e)),
            };
            match res {
                serde_json::Value::Null => Ok(Vec::new()),
                serde_json::Value::Array(arr) => Ok(arr),
                other => Err(format!("Expected JSON array from query, got: {other}").into()),
            }
        }
    }
}

/// Persists a `GoalStateRecord` using idempotent delete-by-`goal_id` + insert.
pub async fn save_goal_state(
    db: &AppDb,
    state_table: &str,
    state: &GoalStateRecord,
) -> DbResult<()> {
    let safe_table = format_surreal_ident(state_table)?;
    let cleaned = strip_null_fields(&serde_json::to_value(state)?);
    let goal_id = state.goal_id.as_str();

    match db {
        AppDb::Local(local) => {
            match local
                .query(format!("DELETE FROM {safe_table} WHERE goal_id = $goal_id"))
                .bind(("goal_id", goal_id.to_string()))
                .await
            {
                Ok(_) => {}
                Err(e) if e.to_string().contains("does not exist") => {}
                Err(e) => return Err(Box::new(e)),
            }
            let _: Vec<serde_json::Value> =
                local.insert(state_table).content(vec![cleaned]).await?;
            Ok(())
        }
        AppDb::Remote(remote) => {
            let esc_id = escape_surreal_str(goal_id);
            let json = serde_json::to_string(&cleaned)?;
            let sql = format!(
                "DELETE FROM {safe_table} WHERE goal_id = '{esc_id}'; \
                 INSERT INTO {safe_table} {json};"
            );
            let _ = remote.query_raw(&sql).await.map_err(to_send_err)?;
            Ok(())
        }
    }
}

/// Loads a `GoalStateRecord` by `goal_id`, returning `None` if absent or table does not exist.
pub async fn load_goal_state(
    db: &AppDb,
    state_table: &str,
    goal_id: &str,
) -> DbResult<Option<GoalStateRecord>> {
    let safe_table = format_surreal_ident(state_table)?;
    let rows = match db {
        AppDb::Local(_) => {
            run_select_json(
                db,
                &format!("SELECT * FROM {safe_table} WHERE goal_id = $goal_id LIMIT 1"),
                vec![("goal_id", goal_id.to_string())],
            )
            .await?
        }
        AppDb::Remote(_) => {
            let esc = escape_surreal_str(goal_id);
            run_select_json(
                db,
                &format!("SELECT * FROM {safe_table} WHERE goal_id = '{esc}' LIMIT 1;"),
                vec![],
            )
            .await?
        }
    };
    let Some(first) = rows.into_iter().next() else {
        return Ok(None);
    };
    let rec: GoalStateRecord = serde_json::from_value(first)?;
    Ok(Some(rec))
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

async fn insert_single_json(
    db: &AppDb,
    table: &str,
    safe_table: &str,
    payload: serde_json::Value,
    coerce_dates_on_remote: bool,
) -> DbResult<serde_json::Value> {
    let cleaned = strip_null_fields(&payload);
    match db {
        AppDb::Local(local) => {
            let inserted: Vec<serde_json::Value> =
                local.insert(table).content(vec![cleaned]).await?;
            inserted
                .into_iter()
                .next()
                .ok_or_else(|| format!("Insert into '{table}' returned no record").into())
        }
        AppDb::Remote(remote) => {
            let json = serde_json::to_string(&cleaned)?;
            let body = if coerce_dates_on_remote {
                coerce_surrealql_literals(&json)
            } else {
                json
            };
            let sql = format!("INSERT INTO {safe_table} {body};");
            let res = remote.query_raw(&sql).await.map_err(to_send_err)?;
            match res {
                serde_json::Value::Array(arr) => arr.into_iter().next().ok_or_else(|| {
                    format!("Remote insert into '{table}' returned empty array").into()
                }),
                serde_json::Value::Object(_) => Ok(res),
                other => {
                    Err(format!("Unexpected remote insert response for '{table}': {other}").into())
                }
            }
        }
    }
}

async fn update_record_by_id(
    db: &AppDb,
    table: &str,
    raw_record_id: &str,
    payload: serde_json::Value,
    use_merge: bool,
    coerce_dates_on_remote: bool,
) -> DbResult<serde_json::Value> {
    let safe_rid = format_surreal_record_id(table, raw_record_id)?;
    let mut cleaned = strip_null_fields(&payload);
    if let Some(obj) = cleaned.as_object_mut() {
        obj.remove("id");
    }
    let op = if use_merge { "MERGE" } else { "CONTENT" };

    match db {
        AppDb::Local(local) => {
            let mut resp = local
                .query(format!("UPDATE {safe_rid} {op} $data RETURN AFTER"))
                .bind(("data", cleaned))
                .await?;
            let rows: Vec<serde_json::Value> = resp.take(0)?;
            rows.into_iter()
                .next()
                .ok_or_else(|| format!("Update of '{safe_rid}' returned no record").into())
        }
        AppDb::Remote(remote) => {
            let json = serde_json::to_string(&cleaned)?;
            let body = if coerce_dates_on_remote {
                coerce_surrealql_literals(&json)
            } else {
                json
            };
            let sql = format!("UPDATE {safe_rid} {op} {body} RETURN AFTER;");
            let res = remote.query_raw(&sql).await.map_err(to_send_err)?;
            match res {
                serde_json::Value::Array(arr) => arr.into_iter().next().ok_or_else(|| {
                    format!("Remote update of '{safe_rid}' returned empty array").into()
                }),
                serde_json::Value::Object(_) => Ok(res),
                other => Err(format!(
                    "Unexpected remote update response for '{safe_rid}': {other}"
                )
                .into()),
            }
        }
    }
}

async fn find_candidate_by_dedup_key(
    db: &AppDb,
    safe_table: &str,
    goal_id: &str,
    dedup_key: &str,
) -> DbResult<Option<(Option<String>, CandidateOccurrence)>> {
    if dedup_key.trim().is_empty() {
        return Ok(None);
    }
    let rows = match db {
        AppDb::Local(_) => {
            run_select_json(
                db,
                &format!(
                    "SELECT * FROM {safe_table} WHERE goal_id = $goal_id AND dedup_key = $dedup_key LIMIT 1"
                ),
                vec![
                    ("goal_id", goal_id.to_string()),
                    ("dedup_key", dedup_key.to_string()),
                ],
            )
            .await?
        }
        AppDb::Remote(_) => {
            let esc_goal = escape_surreal_str(goal_id);
            let esc_key = escape_surreal_str(dedup_key);
            run_select_json(
                db,
                &format!(
                    "SELECT * FROM {safe_table} WHERE goal_id = '{esc_goal}' AND dedup_key = '{esc_key}' LIMIT 1;"
                ),
                vec![],
            )
            .await?
        }
    };
    let Some(first) = rows.into_iter().next() else {
        return Ok(None);
    };
    let rid = first.get("id").and_then(extract_record_id_string);
    let cand: CandidateOccurrence = serde_json::from_value(first)?;
    Ok(Some((rid, cand)))
}

/// Inserts candidates into `candidates_table`, merging duplicates sharing `(goal_id, dedup_key)`.
///
/// Returns `(inserted_count, merged_duplicate_count)`.
pub async fn upsert_candidates(
    db: &AppDb,
    candidates_table: &str,
    candidates: &[CandidateOccurrence],
) -> DbResult<(usize, usize)> {
    let safe_table = format_surreal_ident(candidates_table)?;
    let mut inserted = 0usize;
    let mut merged = 0usize;

    for candidate in candidates {
        if let Some((existing_rid, mut existing)) =
            find_candidate_by_dedup_key(db, &safe_table, &candidate.goal_id, &candidate.dedup_key)
                .await?
        {
            merge_unique_strings(&mut existing.source_urls, &candidate.source_urls);
            merge_unique_strings(
                &mut existing.unverified_source_urls,
                &candidate.unverified_source_urls,
            );
            merge_unique_strings(&mut existing.entities, &candidate.entities);
            if !candidate.updated_at.trim().is_empty() {
                existing.updated_at = candidate.updated_at.clone();
            }

            if let Some(rid) = existing_rid {
                let payload = serde_json::to_value(&existing)?;
                let _ =
                    update_record_by_id(db, candidates_table, &rid, payload, false, false).await?;
            } else {
                update_candidate(db, candidates_table, &existing).await?;
            }
            merged += 1;
        } else {
            let payload = serde_json::to_value(candidate)?;
            let _ = insert_single_json(db, candidates_table, &safe_table, payload, false).await?;
            inserted += 1;
        }
    }

    Ok((inserted, merged))
}

/// Lists candidates for a goal, optionally filtered by allowed `CandidateStageStatus` values.
pub async fn list_candidates_for_goal(
    db: &AppDb,
    candidates_table: &str,
    goal_id: &str,
    stages: Option<&[CandidateStageStatus]>,
) -> DbResult<Vec<CandidateOccurrence>> {
    let safe_table = format_surreal_ident(candidates_table)?;
    if let Some(s) = stages
        && s.is_empty()
    {
        return Ok(Vec::new());
    }

    let rows = match db {
        AppDb::Local(_) => {
            run_select_json(
                db,
                &format!("SELECT * FROM {safe_table} WHERE goal_id = $goal_id"),
                vec![("goal_id", goal_id.to_string())],
            )
            .await?
        }
        AppDb::Remote(_) => {
            let esc = escape_surreal_str(goal_id);
            run_select_json(
                db,
                &format!("SELECT * FROM {safe_table} WHERE goal_id = '{esc}';"),
                vec![],
            )
            .await?
        }
    };

    let stage_set: Option<HashSet<String>> =
        stages.map(|s| s.iter().map(|st| st.as_str().to_string()).collect());

    let mut out = Vec::new();
    for row in rows {
        let cand: CandidateOccurrence = serde_json::from_value(row)?;
        if let Some(ref allowed) = stage_set
            && !allowed.contains(cand.stage_status.as_str())
        {
            continue;
        }
        out.push(cand);
    }
    Ok(out)
}

/// Replaces the candidate record matching `(candidate_id, goal_id)`.
pub async fn update_candidate(
    db: &AppDb,
    candidates_table: &str,
    candidate: &CandidateOccurrence,
) -> DbResult<()> {
    let safe_table = format_surreal_ident(candidates_table)?;
    let cleaned = strip_null_fields(&serde_json::to_value(candidate)?);

    match db {
        AppDb::Local(local) => {
            match local
                .query(format!(
                    "DELETE FROM {safe_table} WHERE candidate_id = $candidate_id AND goal_id = $goal_id"
                ))
                .bind(("candidate_id", candidate.candidate_id.clone()))
                .bind(("goal_id", candidate.goal_id.clone()))
                .await
            {
                Ok(_) => {}
                Err(e) if e.to_string().contains("does not exist") => {}
                Err(e) => return Err(Box::new(e)),
            }
            let _: Vec<serde_json::Value> = local
                .insert(candidates_table)
                .content(vec![cleaned])
                .await?;
            Ok(())
        }
        AppDb::Remote(remote) => {
            let esc_cid = escape_surreal_str(&candidate.candidate_id);
            let esc_gid = escape_surreal_str(&candidate.goal_id);
            let json = serde_json::to_string(&cleaned)?;
            let sql = format!(
                "DELETE FROM {safe_table} WHERE candidate_id = '{esc_cid}' AND goal_id = '{esc_gid}'; \
                 INSERT INTO {safe_table} {json};"
            );
            let _ = remote.query_raw(&sql).await.map_err(to_send_err)?;
            Ok(())
        }
    }
}

fn is_non_empty_json_value(val: &serde_json::Value) -> bool {
    match val {
        serde_json::Value::Null => false,
        serde_json::Value::String(s) => !s.trim().is_empty(),
        serde_json::Value::Array(arr) => !arr.is_empty(),
        serde_json::Value::Object(map) => !map.is_empty(),
        _ => true,
    }
}

fn filter_payload_fields(
    payload: &serde_json::Map<String, serde_json::Value>,
    allowed_fields: &[String],
    include_verification_fields: bool,
) -> serde_json::Map<String, serde_json::Value> {
    let allowed_set: Option<HashSet<&str>> = if allowed_fields.is_empty() {
        None
    } else {
        Some(allowed_fields.iter().map(String::as_str).collect())
    };
    let verification_set: HashSet<&str> = VERIFICATION_FIELD_NAMES.iter().copied().collect();

    let mut out = serde_json::Map::new();
    for (k, v) in payload {
        if k == "id" || v.is_null() {
            continue;
        }
        if include_verification_fields && verification_set.contains(k.as_str()) {
            out.insert(k.clone(), v.clone());
            continue;
        }
        if !include_verification_fields && verification_set.contains(k.as_str()) {
            continue;
        }
        if let Some(ref allowed) = allowed_set
            && !allowed.contains(k.as_str())
        {
            continue;
        }
        out.insert(k.clone(), v.clone());
    }
    out
}

fn extract_existing_verification_dates(
    obj: &serde_json::Map<String, serde_json::Value>,
) -> Vec<serde_json::Value> {
    match obj.get("verification_dates") {
        Some(serde_json::Value::Array(arr)) => arr.clone(),
        Some(serde_json::Value::String(s)) if !s.trim().is_empty() => {
            vec![serde_json::Value::String(s.clone())]
        }
        _ => Vec::new(),
    }
}

fn extract_existing_verification_count(
    obj: &serde_json::Map<String, serde_json::Value>,
    existing_dates_len: usize,
) -> u64 {
    match obj.get("verification_count") {
        Some(serde_json::Value::Number(n)) => n.as_u64().unwrap_or(existing_dates_len as u64),
        _ => existing_dates_len as u64,
    }
}

fn extract_existing_verifications(
    obj: &serde_json::Map<String, serde_json::Value>,
) -> Vec<serde_json::Value> {
    match obj.get("verifications") {
        Some(serde_json::Value::Array(arr)) => arr.clone(),
        _ => Vec::new(),
    }
}

fn apply_verification_fields(
    target: &mut serde_json::Map<String, serde_json::Value>,
    existing: Option<&serde_json::Map<String, serde_json::Value>>,
    verification: &VerificationEntry,
) -> DbResult<()> {
    let mut dates = existing
        .map(extract_existing_verification_dates)
        .unwrap_or_default();
    let base_count = existing
        .map(|e| extract_existing_verification_count(e, dates.len()))
        .unwrap_or(0);
    let mut verifications = existing
        .map(extract_existing_verifications)
        .unwrap_or_default();

    dates.push(serde_json::Value::String(verification.verified_at.clone()));
    verifications.push(serde_json::to_value(verification)?);

    target.insert(
        "verification_status".to_string(),
        serde_json::Value::String(verification.verdict.clone()),
    );
    target.insert(
        "last_verified_at".to_string(),
        serde_json::Value::String(verification.verified_at.clone()),
    );
    target.insert(
        "verification_dates".to_string(),
        serde_json::Value::Array(dates),
    );
    target.insert(
        "verification_count".to_string(),
        serde_json::json!(base_count + 1),
    );
    target.insert(
        "credibility_score".to_string(),
        serde_json::json!(verification.credibility_score),
    );
    target.insert(
        "verifications".to_string(),
        serde_json::Value::Array(verifications),
    );
    Ok(())
}

/// Promotes a verified candidate into `result_table`, deduplicating by `dedup_key`.
///
/// If a row with matching `dedup_key` exists, merges non-empty fields and appends the new
/// verification entry without overwriting prior verification history.
pub async fn promote_verified_record(
    db: &AppDb,
    result_table: &str,
    record_payload: serde_json::Value,
    dedup_key: &str,
    verification: &VerificationEntry,
    allowed_fields: &[String],
) -> DbResult<(String, serde_json::Value)> {
    let safe_table = format_surreal_ident(result_table)?;
    let incoming_map = record_payload.as_object().cloned().unwrap_or_default();
    let filtered_incoming = filter_payload_fields(&incoming_map, allowed_fields, false);

    let existing_row = if !dedup_key.trim().is_empty() {
        let rows = match db {
            AppDb::Local(_) => {
                run_select_json(
                    db,
                    &format!("SELECT * FROM {safe_table} WHERE dedup_key = $dedup_key LIMIT 1"),
                    vec![("dedup_key", dedup_key.to_string())],
                )
                .await?
            }
            AppDb::Remote(_) => {
                let esc = escape_surreal_str(dedup_key);
                run_select_json(
                    db,
                    &format!("SELECT * FROM {safe_table} WHERE dedup_key = '{esc}' LIMIT 1;"),
                    vec![],
                )
                .await?
            }
        };
        rows.into_iter().next()
    } else {
        None
    };

    if let Some(existing_val) = existing_row {
        let existing_id = existing_val
            .get("id")
            .and_then(extract_record_id_string)
            .ok_or_else(|| "Existing result record missing valid ID".to_string())?;
        let existing_map = existing_val.as_object().cloned().unwrap_or_default();

        let mut update_map = serde_json::Map::new();
        for (k, v) in filtered_incoming {
            if is_non_empty_json_value(&v) {
                update_map.insert(k, v);
            }
        }
        apply_verification_fields(&mut update_map, Some(&existing_map), verification)?;
        if !dedup_key.trim().is_empty() {
            update_map.insert(
                "dedup_key".to_string(),
                serde_json::Value::String(dedup_key.to_string()),
            );
        }

        let updated = update_record_by_id(
            db,
            result_table,
            &existing_id,
            serde_json::Value::Object(update_map),
            true,
            true,
        )
        .await?;
        let ret_id = updated
            .get("id")
            .and_then(extract_record_id_string)
            .unwrap_or(existing_id);
        return Ok((ret_id, updated));
    }

    let mut new_map = filtered_incoming;
    apply_verification_fields(&mut new_map, None, verification)?;
    if !dedup_key.trim().is_empty() {
        new_map.insert(
            "dedup_key".to_string(),
            serde_json::Value::String(dedup_key.to_string()),
        );
    }

    let inserted = insert_single_json(
        db,
        result_table,
        &safe_table,
        serde_json::Value::Object(new_map),
        true,
    )
    .await?;
    let inserted_id = inserted
        .get("id")
        .and_then(extract_record_id_string)
        .ok_or_else(|| "Inserted result record missing ID".to_string())?;
    Ok((inserted_id, inserted))
}

/// Appends a verification pass to an existing record in `result_table`, preserving all prior
/// `verification_dates` and `verifications` entries and incrementing `verification_count`.
pub async fn record_verification_on_result_entry(
    db: &AppDb,
    result_table: &str,
    record_id: &str,
    verification: &VerificationEntry,
    field_updates: Option<&serde_json::Map<String, serde_json::Value>>,
    allowed_fields: &[String],
) -> DbResult<serde_json::Value> {
    let safe_rid = format_surreal_record_id(result_table, record_id)?;
    let rows = run_select_json(db, &format!("SELECT * FROM {safe_rid}"), vec![]).await?;
    let existing_val = rows
        .into_iter()
        .next()
        .ok_or_else(|| format!("Record '{safe_rid}' not found in '{result_table}'"))?;
    let existing_map = existing_val.as_object().cloned().unwrap_or_default();

    let mut update_map = match field_updates {
        Some(updates) => filter_payload_fields(updates, allowed_fields, false),
        None => serde_json::Map::new(),
    };
    apply_verification_fields(&mut update_map, Some(&existing_map), verification)?;

    update_record_by_id(
        db,
        result_table,
        record_id,
        serde_json::Value::Object(update_map),
        true,
        true,
    )
    .await
}

fn parse_verification_timestamp(val: &serde_json::Value) -> Option<chrono::DateTime<chrono::Utc>> {
    let raw = val.as_str()?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(raw) {
        return Some(dt.with_timezone(&chrono::Utc));
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d") {
        return date.and_hms_opt(0, 0, 0).map(|naive| {
            chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(naive, chrono::Utc)
        });
    }
    None
}

/// Queries records from `result_table` matching verification criteria.
pub async fn query_result_entries_for_verification(
    db: &AppDb,
    result_table: &str,
    record_ids: &[String],
    unverified_only: bool,
    reverify_older_than_days: Option<u32>,
    status_filter: Option<&str>,
    limit: Option<u64>,
) -> DbResult<Vec<serde_json::Value>> {
    let safe_table = format_surreal_ident(result_table)?;

    let mut rows = if !record_ids.is_empty() {
        let mut collected = Vec::new();
        for rid in record_ids {
            let safe_rid = format_surreal_record_id(result_table, rid)?;
            let found = run_select_json(db, &format!("SELECT * FROM {safe_rid}"), vec![]).await?;
            collected.extend(found);
        }
        collected
    } else {
        run_select_json(db, &format!("SELECT * FROM {safe_table}"), vec![]).await?
    };

    let status_norm = status_filter
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let cutoff = reverify_older_than_days
        .map(|days| chrono::Utc::now() - chrono::Duration::days(i64::from(days)));

    rows.retain(|row| {
        let Some(obj) = row.as_object() else {
            return false;
        };

        if unverified_only {
            let status_is_unverified = match obj.get("verification_status") {
                None | Some(serde_json::Value::Null) => true,
                Some(serde_json::Value::String(s)) => {
                    let t = s.trim().to_ascii_lowercase();
                    t.is_empty() || t == "unverified"
                }
                _ => false,
            };
            let count_is_zero = match obj.get("verification_count") {
                None | Some(serde_json::Value::Null) => true,
                Some(serde_json::Value::Number(n)) => n.as_u64().unwrap_or(0) == 0,
                _ => false,
            };
            if !status_is_unverified && !count_is_zero {
                return false;
            }
        }

        if let Some(ref target_status) = status_norm {
            let actual = obj
                .get("verification_status")
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_ascii_lowercase())
                .unwrap_or_default();
            if actual != *target_status {
                return false;
            }
        }

        if let Some(cutoff_dt) = cutoff {
            let last_dt = obj
                .get("last_verified_at")
                .and_then(parse_verification_timestamp);
            if let Some(dt) = last_dt
                && dt >= cutoff_dt
            {
                return false;
            }
        }

        true
    });

    if let Some(max) = limit {
        rows.truncate(max as usize);
    }

    Ok(rows)
}

/// Removes staging candidates and goal state rows belonging to `goal_id`.
pub async fn cleanup_goal_temp_data(
    db: &AppDb,
    candidates_table: &str,
    state_table: &str,
    goal_id: &str,
) -> DbResult<()> {
    let safe_candidates = format_surreal_ident(candidates_table)?;
    let safe_state = format_surreal_ident(state_table)?;

    match db {
        AppDb::Local(local) => {
            for table_sql in [safe_candidates, safe_state] {
                match local
                    .query(format!("DELETE FROM {table_sql} WHERE goal_id = $goal_id"))
                    .bind(("goal_id", goal_id.to_string()))
                    .await
                {
                    Ok(_) => {}
                    Err(e) if e.to_string().contains("does not exist") => {}
                    Err(e) => return Err(Box::new(e)),
                }
            }
            Ok(())
        }
        AppDb::Remote(remote) => {
            let esc = escape_surreal_str(goal_id);
            for table_sql in [safe_candidates, safe_state] {
                match remote
                    .query_raw(&format!("DELETE FROM {table_sql} WHERE goal_id = '{esc}';"))
                    .await
                {
                    Ok(_) => {}
                    Err(e) if e.to_string().contains("does not exist") => {}
                    Err(e) => return Err(to_send_err(e)),
                }
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DatabaseConfig;
    use crate::db::HttpDbClient;
    use crate::db::test_support::spawn_sequence_http_server;

    fn remote_db(addr: std::net::SocketAddr) -> AppDb {
        AppDb::Remote(HttpDbClient::new(&DatabaseConfig {
            endpoint: format!("http://{addr}"),
            namespace: "data".to_string(),
            database: "ai".to_string(),
            username: None,
            password: None,
        }))
    }

    #[test]
    fn test_format_surreal_record_id_validation() {
        assert_eq!(
            format_surreal_record_id("events", "events:abc123").unwrap(),
            "events:abc123"
        );
        assert_eq!(
            format_surreal_record_id("events", "abc-123").unwrap(),
            "events:`abc-123`"
        );
        assert_eq!(
            format_surreal_record_id("my-events", "my-events:42").unwrap(),
            "`my-events`:`42`"
        );
        assert!(format_surreal_record_id("events", "other:abc").is_err());
        assert!(format_surreal_record_id("events", "events:a; DROP TABLE x").is_err());
        assert!(format_surreal_record_id("events", "").is_err());
    }

    #[tokio::test]
    async fn test_remote_promote_and_record_verification_sql_generation() {
        let (addr, server) = spawn_sequence_http_server(4, |idx, _req| match idx {
            // promote_verified_record: SELECT by dedup_key -> empty
            0 => (200, r#"[{"status":"OK","result":[]}]"#.to_string()),
            // promote_verified_record: INSERT INTO events ...
            1 => (
                200,
                r#"[{"status":"OK","result":[{"id":"events:r1","title":"Test","verification_count":1,"verification_dates":["2026-01-01T00:00:00Z"]}]}]"#
                    .to_string(),
            ),
            // record_verification_on_result_entry: SELECT existing
            2 => (
                200,
                r#"[{"status":"OK","result":[{"id":"events:r1","title":"Test","verification_count":1,"verification_dates":["2026-01-01T00:00:00Z"],"verifications":[{"verified_at":"2026-01-01T00:00:00Z","verdict":"verified","credibility_score":0.8,"verifier_role":"v1","verifier_model":"m1","verifier_provider":"p1","sources":[],"unverified_sources":[],"notes":""}]}]}]"#
                    .to_string(),
            ),
            // record_verification_on_result_entry: UPDATE MERGE
            3 => (
                200,
                r#"[{"status":"OK","result":[{"id":"events:r1","title":"Test","verification_count":2,"verification_dates":["2026-01-01T00:00:00Z","2026-02-01T00:00:00Z"]}]}]"#
                    .to_string(),
            ),
            _ => unreachable!(),
        })
        .await;

        let db = remote_db(addr);
        let v1 = VerificationEntry {
            verified_at: "2026-01-01T00:00:00Z".to_string(),
            verdict: "verified".to_string(),
            credibility_score: 0.8,
            verifier_role: "v1".to_string(),
            verifier_model: "m1".to_string(),
            verifier_provider: "p1".to_string(),
            sources: vec!["https://example.org/a".to_string()],
            unverified_sources: vec![],
            notes: "Initial check".to_string(),
        };

        let (rid, _inserted) = promote_verified_record(
            &db,
            "events",
            serde_json::json!({"title": "Test", "ignored_extra": "drop"}),
            "topic-test-2026-01-01",
            &v1,
            &["title".to_string()],
        )
        .await
        .unwrap();
        assert_eq!(rid, "events:r1");

        let v2 = VerificationEntry {
            verified_at: "2026-02-01T00:00:00Z".to_string(),
            verdict: "verified".to_string(),
            credibility_score: 0.95,
            verifier_role: "v2".to_string(),
            verifier_model: "m2".to_string(),
            verifier_provider: "p2".to_string(),
            sources: vec!["https://example.org/b".to_string()],
            unverified_sources: vec![],
            notes: "Re-verified".to_string(),
        };

        let updated = record_verification_on_result_entry(
            &db,
            "events",
            "events:r1",
            &v2,
            None,
            &["title".to_string()],
        )
        .await
        .unwrap();
        assert_eq!(updated["verification_count"], 2);

        let reqs = server.await.unwrap();
        assert!(reqs[0].contains("WHERE dedup_key = 'topic-test-2026-01-01'"));
        assert!(reqs[1].contains("INSERT INTO events"));
        assert!(reqs[1].contains("<datetime>'2026-01-01T00:00:00Z'"));
        assert!(!reqs[1].contains("ignored_extra"));
        assert!(reqs[2].contains("SELECT * FROM events:r1"));
        assert!(reqs[3].contains("UPDATE events:r1 MERGE"));
        assert!(reqs[3].contains("<datetime>'2026-02-01T00:00:00Z'"));
        assert!(reqs[3].contains("\"verification_count\":2"));
    }

    #[tokio::test]
    async fn test_remote_save_and_load_goal_state_and_cleanup() {
        let (addr, server) = spawn_sequence_http_server(4, |idx, _req| match idx {
            0 => (200, r#"[{"status":"OK","result":[]}]"#.to_string()),
            1 => (
                200,
                r#"[{"status":"OK","result":[{"goal_id":"g1","goal":"Find events","topic":"test","result_table":"events","candidates_table":"events_candidates","state_table":"events_goal_state","status":"running","current_round":1,"max_rounds":3,"total_spawns_used":2,"slices":[],"coverage_notes":[],"dead_ends":[],"discovered_count":1,"evaluated_count":0,"enriched_count":0,"verified_count":0,"promoted_count":0,"rejected_count":0,"stop_reason":"","created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z"}]}]"#
                    .to_string(),
            ),
            2 | 3 => (200, r#"[{"status":"OK","result":[]}]"#.to_string()),
            _ => unreachable!(),
        })
        .await;

        let db = remote_db(addr);
        let state = GoalStateRecord {
            goal_id: "g1".to_string(),
            goal: "Find events".to_string(),
            topic: "test".to_string(),
            result_table: "events".to_string(),
            candidates_table: "events_candidates".to_string(),
            state_table: "events_goal_state".to_string(),
            status: GoalStatus::Running,
            current_round: 1,
            max_rounds: 3,
            total_spawns_used: 2,
            slices: vec![],
            coverage_notes: vec![],
            dead_ends: vec![],
            discovered_count: 1,
            evaluated_count: 0,
            enriched_count: 0,
            verified_count: 0,
            promoted_count: 0,
            rejected_count: 0,
            stop_reason: String::new(),
            created_at: "2026-01-01T00:00:00Z".to_string(),
            updated_at: "2026-01-01T00:00:00Z".to_string(),
        };

        save_goal_state(&db, "events_goal_state", &state)
            .await
            .unwrap();
        let loaded = load_goal_state(&db, "events_goal_state", "g1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.goal_id, "g1");
        assert_eq!(loaded.status, GoalStatus::Running);

        cleanup_goal_temp_data(&db, "events_candidates", "events_goal_state", "g1")
            .await
            .unwrap();

        let reqs = server.await.unwrap();
        assert!(reqs[0].contains("DELETE FROM events_goal_state WHERE goal_id = 'g1';"));
        assert!(reqs[0].contains("INSERT INTO events_goal_state"));
        assert!(reqs[1].contains("SELECT * FROM events_goal_state WHERE goal_id = 'g1' LIMIT 1;"));
        assert!(reqs[2].contains("DELETE FROM events_candidates WHERE goal_id = 'g1';"));
        assert!(reqs[3].contains("DELETE FROM events_goal_state WHERE goal_id = 'g1';"));
    }
}
