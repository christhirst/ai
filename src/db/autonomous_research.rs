use crate::db::{
    AppDb, coerce_surrealql_literals, escape_surreal_str, execute_surrealql, format_surreal_ident,
    get_db_info, get_table_schema_summary, strip_null_fields,
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fmt;

pub type DbResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub const DEFAULT_TOPICS_TABLE: &str = "_autonomous_research_topics";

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

fn default_topic_enabled() -> bool {
    true
}

/// Persistent DB-backed research topic definition and incremental run watermark.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ResearchTopicRecord {
    pub topic: String,
    pub goal: String,
    #[serde(default)]
    pub description: String,
    pub result_table: String,
    pub candidates_table: String,
    pub state_table: String,
    #[serde(default)]
    pub result_table_ddl: Option<String>,
    #[serde(default)]
    pub candidates_table_ddl: Option<String>,
    #[serde(default)]
    pub state_table_ddl: Option<String>,
    #[serde(default)]
    pub omit_fields: Vec<String>,
    #[serde(default)]
    pub discovery_guidance: Option<String>,
    #[serde(default)]
    pub evaluation_criteria: Vec<String>,
    #[serde(default)]
    pub enrichment_objectives: Vec<String>,
    #[serde(default)]
    pub recommended_result_fields: Vec<String>,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub default_interval: Option<String>,
    #[serde(default)]
    pub min_credibility_score: Option<f64>,
    #[serde(default)]
    pub require_verification: Option<bool>,
    #[serde(default)]
    pub enable_enrichment: Option<bool>,
    #[serde(default)]
    pub auto_define_verification_fields: Option<bool>,
    #[serde(default = "default_topic_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub initial_start_date: Option<String>,
    #[serde(default)]
    pub last_covered_date: Option<String>,
    #[serde(default)]
    pub last_run_at: Option<String>,
    #[serde(default)]
    pub last_goal_id: Option<String>,
    #[serde(default)]
    pub last_run_status: Option<String>,
    #[serde(default)]
    pub total_runs: u64,
    #[serde(default)]
    pub total_promoted_records: u64,
    pub created_at: String,
    pub updated_at: String,
}

/// Normalizes and validates a research topic slug (`[a-z0-9][a-z0-9_-]{0,95}`).
pub fn normalize_and_validate_topic_name(raw: &str) -> Result<String, String> {
    let lowered = raw.trim().to_lowercase();
    let replaced = lowered.replace([' ', '/'], "_");
    let mut normalized = String::with_capacity(replaced.len());
    let mut prev_underscore = false;
    for ch in replaced.chars() {
        if ch == '_' {
            if !prev_underscore {
                normalized.push('_');
            }
            prev_underscore = true;
        } else {
            normalized.push(ch);
            prev_underscore = false;
        }
    }

    if normalized.is_empty() {
        return Err("Topic name must not be empty".to_string());
    }
    if normalized.len() > 96 {
        return Err(format!(
            "Topic name '{normalized}' exceeds maximum length of 96 characters"
        ));
    }
    let Some(first) = normalized.chars().next() else {
        return Err("Topic name must not be empty".to_string());
    };
    if !first.is_ascii_alphanumeric() {
        return Err(format!(
            "Invalid topic name '{normalized}': must start with an ASCII letter or digit"
        ));
    }
    if !normalized
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
    {
        return Err(format!(
            "Invalid topic name '{normalized}': only [a-z0-9_-] characters are allowed"
        ));
    }

    Ok(normalized)
}

/// Ensures the research topics registry table exists as `SCHEMALESS`.
pub async fn ensure_topics_table(db: &AppDb, topics_table: &str) -> DbResult<()> {
    let safe_table = format_surreal_ident(topics_table)?;
    let sql = format!("DEFINE TABLE IF NOT EXISTS {safe_table} SCHEMALESS;");
    execute_surrealql(db, &sql).await.map_err(to_send_err)?;
    Ok(())
}

fn is_newer_covered_date(existing: Option<&str>, candidate: &str) -> bool {
    let Some(prev) = existing.map(str::trim).filter(|s| !s.is_empty()) else {
        return true;
    };
    match (
        crate::grpc::intervals::parse_flexible_date(prev, true),
        crate::grpc::intervals::parse_flexible_date(candidate, true),
    ) {
        (Ok(prev_d), Ok(cand_d)) => cand_d > prev_d,
        _ => candidate > prev,
    }
}

async fn write_research_topic_record(
    db: &AppDb,
    topics_table: &str,
    safe_table: &str,
    record: &ResearchTopicRecord,
) -> DbResult<()> {
    let cleaned = strip_null_fields(&serde_json::to_value(record)?);
    let topic = record.topic.as_str();

    match db {
        AppDb::Local(local) => {
            match local
                .query(format!("DELETE FROM {safe_table} WHERE topic = $topic"))
                .bind(("topic", topic.to_string()))
                .await
            {
                Ok(_) => {}
                Err(e) if e.to_string().contains("does not exist") => {}
                Err(e) => return Err(Box::new(e)),
            }
            let _: Vec<serde_json::Value> =
                local.insert(topics_table).content(vec![cleaned]).await?;
            Ok(())
        }
        AppDb::Remote(remote) => {
            let esc_topic = escape_surreal_str(topic);
            let json = serde_json::to_string(&cleaned)?;
            let sql = format!(
                "DELETE FROM {safe_table} WHERE topic = '{esc_topic}'; \
                 INSERT INTO {safe_table} {json};"
            );
            let _ = remote.query_raw(&sql).await.map_err(to_send_err)?;
            Ok(())
        }
    }
}

/// Inserts or updates a research topic definition, preserving run history and watermarks on update.
pub async fn upsert_research_topic(
    db: &AppDb,
    topics_table: &str,
    record: &ResearchTopicRecord,
) -> DbResult<ResearchTopicRecord> {
    let safe_table = format_surreal_ident(topics_table)?;
    let slug = normalize_and_validate_topic_name(&record.topic)
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
    format_surreal_ident(&record.result_table)
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
    format_surreal_ident(&record.candidates_table)
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
    format_surreal_ident(&record.state_table)
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;

    let existing = get_research_topic(db, topics_table, &slug).await?;
    let now = chrono::Utc::now().to_rfc3339();
    let mut merged = record.clone();
    merged.topic = slug;
    merged.updated_at = now.clone();

    if let Some(prev) = existing {
        if !prev.created_at.trim().is_empty() {
            merged.created_at = prev.created_at;
        } else if merged.created_at.trim().is_empty() {
            merged.created_at = now;
        }
        merged.last_run_at = prev.last_run_at;
        merged.last_goal_id = prev.last_goal_id;
        merged.last_run_status = prev.last_run_status;
        merged.total_runs = prev.total_runs;
        merged.total_promoted_records = prev.total_promoted_records;

        if let Some(prev_init) = prev
            .initial_start_date
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            merged.initial_start_date = Some(prev_init.to_string());
        }

        let caller_covered = merged
            .last_covered_date
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match caller_covered {
            Some(cand) if is_newer_covered_date(prev.last_covered_date.as_deref(), cand) => {
                merged.last_covered_date = Some(cand.to_string());
            }
            _ => {
                merged.last_covered_date = prev.last_covered_date;
            }
        }
    } else if merged.created_at.trim().is_empty() {
        merged.created_at = now;
    }

    write_research_topic_record(db, topics_table, &safe_table, &merged).await?;
    Ok(merged)
}

/// Fetches a single research topic definition by slug, returning `None` if absent.
pub async fn get_research_topic(
    db: &AppDb,
    topics_table: &str,
    topic: &str,
) -> DbResult<Option<ResearchTopicRecord>> {
    let safe_table = format_surreal_ident(topics_table)?;
    let slug = normalize_and_validate_topic_name(topic)
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;

    let rows = match db {
        AppDb::Local(_) => {
            run_select_json(
                db,
                &format!("SELECT * FROM {safe_table} WHERE topic = $topic LIMIT 1"),
                vec![("topic", slug)],
            )
            .await?
        }
        AppDb::Remote(_) => {
            let esc = escape_surreal_str(&slug);
            run_select_json(
                db,
                &format!("SELECT * FROM {safe_table} WHERE topic = '{esc}' LIMIT 1;"),
                vec![],
            )
            .await?
        }
    };

    let Some(first) = rows.into_iter().next() else {
        return Ok(None);
    };
    let rec: ResearchTopicRecord = serde_json::from_value(first)?;
    Ok(Some(rec))
}

/// Lists all research topics sorted by `topic ASC`, optionally filtering to enabled topics only.
pub async fn list_research_topics(
    db: &AppDb,
    topics_table: &str,
    enabled_only: bool,
) -> DbResult<Vec<ResearchTopicRecord>> {
    let safe_table = format_surreal_ident(topics_table)?;
    let rows = match db {
        AppDb::Local(_) => {
            run_select_json(db, &format!("SELECT * FROM {safe_table}"), vec![]).await?
        }
        AppDb::Remote(_) => {
            run_select_json(db, &format!("SELECT * FROM {safe_table};"), vec![]).await?
        }
    };

    let mut out = Vec::new();
    for row in rows {
        let rec: ResearchTopicRecord = serde_json::from_value(row)?;
        if !enabled_only || rec.enabled {
            out.push(rec);
        }
    }
    out.sort_by(|a, b| a.topic.cmp(&b.topic));
    Ok(out)
}

/// Deletes a research topic by slug, returning `true` if a record existed and was deleted.
pub async fn delete_research_topic(db: &AppDb, topics_table: &str, topic: &str) -> DbResult<bool> {
    let safe_table = format_surreal_ident(topics_table)?;
    let slug = normalize_and_validate_topic_name(topic)
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;

    match db {
        AppDb::Local(local) => {
            let mut resp = match local
                .query(format!(
                    "DELETE FROM {safe_table} WHERE topic = $topic RETURN BEFORE"
                ))
                .bind(("topic", slug))
                .await
            {
                Ok(r) => r,
                Err(e) if e.to_string().contains("does not exist") => return Ok(false),
                Err(e) => return Err(Box::new(e)),
            };
            match resp.take::<Vec<serde_json::Value>>(0) {
                Ok(rows) => Ok(!rows.is_empty()),
                Err(e) if e.to_string().contains("does not exist") => Ok(false),
                Err(e) => Err(Box::new(e)),
            }
        }
        AppDb::Remote(remote) => {
            let esc = escape_surreal_str(&slug);
            let res = remote
                .query_raw(&format!(
                    "DELETE FROM {safe_table} WHERE topic = '{esc}' RETURN BEFORE;"
                ))
                .await
                .map_err(to_send_err)?;
            match res {
                serde_json::Value::Null => Ok(false),
                serde_json::Value::Array(arr) => Ok(!arr.is_empty()),
                serde_json::Value::Object(_) => Ok(true),
                other => Err(format!("Unexpected remote delete response: {other}").into()),
            }
        }
    }
}

/// Updates run metadata and monotonically advances `last_covered_date` for an existing topic.
pub async fn update_research_topic_run_watermark(
    db: &AppDb,
    topics_table: &str,
    topic: &str,
    goal_id: &str,
    status: &str,
    covered_end_date: Option<&str>,
    promoted_delta: u64,
) -> DbResult<Option<ResearchTopicRecord>> {
    let safe_table = format_surreal_ident(topics_table)?;
    let slug = normalize_and_validate_topic_name(topic)
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;

    let Some(mut existing) = get_research_topic(db, topics_table, &slug).await? else {
        return Ok(None);
    };

    let now = chrono::Utc::now().to_rfc3339();
    existing.last_run_at = Some(now.clone());
    existing.last_goal_id = Some(goal_id.to_string());
    existing.last_run_status = Some(status.to_string());
    existing.total_runs = existing.total_runs.saturating_add(1);
    existing.total_promoted_records = existing
        .total_promoted_records
        .saturating_add(promoted_delta);
    existing.updated_at = now;

    if let Some(raw_end) = covered_end_date.map(str::trim).filter(|s| !s.is_empty()) {
        let parsed_new = crate::grpc::intervals::parse_flexible_date(raw_end, true)
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
        let normalized_new = parsed_new.format("%Y-%m-%d").to_string();
        if is_newer_covered_date(existing.last_covered_date.as_deref(), &normalized_new) {
            existing.last_covered_date = Some(normalized_new);
        }
    }

    write_research_topic_record(db, topics_table, &safe_table, &existing).await?;
    Ok(Some(existing))
}

/// Computes the next incremental `(start_date, end_date)` window for a topic update run.
///
/// Returns `Ok(None)` when the topic's watermark already covers `target_end_date` and
/// `force_rerun` is `false`.
pub fn compute_incremental_update_window(
    topic: &ResearchTopicRecord,
    target_end_date: &str,
    fallback_start_date: Option<&str>,
    overlap_days: u32,
    force_rerun: bool,
) -> Result<Option<(String, String)>, String> {
    use chrono::{Days, NaiveDate};

    let target_end = crate::grpc::intervals::parse_flexible_date(target_end_date, true)?;

    let prev_end: Option<NaiveDate> = if let Some(raw_covered) = topic
        .last_covered_date
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(crate::grpc::intervals::parse_flexible_date(
            raw_covered,
            true,
        )?)
    } else {
        None
    };

    if let Some(prev_end) = prev_end {
        if prev_end >= target_end && !force_rerun {
            return Ok(None);
        }
        let start = if overlap_days > 0 {
            prev_end
                .checked_sub_days(Days::new((overlap_days - 1) as u64))
                .ok_or_else(|| "Date underflow computing incremental overlap window".to_string())?
                .min(target_end)
        } else if prev_end < target_end {
            prev_end
                .checked_add_days(Days::new(1))
                .ok_or_else(|| "Date overflow computing incremental start date".to_string())?
        } else {
            target_end
        };
        return Ok(Some((
            start.format("%Y-%m-%d").to_string(),
            target_end.format("%Y-%m-%d").to_string(),
        )));
    }

    let start = if let Some(raw_init) = topic
        .initial_start_date
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        crate::grpc::intervals::parse_flexible_date(raw_init, false)?
    } else if let Some(raw_fallback) = fallback_start_date.map(str::trim).filter(|s| !s.is_empty())
    {
        crate::grpc::intervals::parse_flexible_date(raw_fallback, false)?
    } else {
        target_end
            .checked_sub_days(Days::new(30))
            .ok_or_else(|| "Date underflow computing default 30-day lookback".to_string())?
    };

    if start > target_end {
        return Err(format!(
            "Incremental start date '{}' is after target end date '{}'",
            start.format("%Y-%m-%d"),
            target_end.format("%Y-%m-%d")
        ));
    }

    Ok(Some((
        start.format("%Y-%m-%d").to_string(),
        target_end.format("%Y-%m-%d").to_string(),
    )))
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

fn merge_candidate_fields(target: &mut CandidateOccurrence, incoming: &CandidateOccurrence) {
    merge_unique_strings(&mut target.source_urls, &incoming.source_urls);
    merge_unique_strings(
        &mut target.unverified_source_urls,
        &incoming.unverified_source_urls,
    );
    merge_unique_strings(&mut target.entities, &incoming.entities);
    if !incoming.updated_at.trim().is_empty() {
        target.updated_at = incoming.updated_at.clone();
    }
}

async fn find_candidates_by_dedup_keys(
    db: &AppDb,
    safe_table: &str,
    goal_id: &str,
    dedup_keys: &[String],
) -> DbResult<std::collections::HashMap<String, (Option<String>, CandidateOccurrence)>> {
    let mut found = std::collections::HashMap::new();
    if dedup_keys.is_empty() {
        return Ok(found);
    }

    let rows = match db {
        AppDb::Local(local) => {
            let mut resp = match local
                .query(format!(
                    "SELECT * FROM {safe_table} WHERE goal_id = $goal_id AND dedup_key IN $dedup_keys"
                ))
                .bind(("goal_id", goal_id.to_string()))
                .bind(("dedup_keys", dedup_keys.to_vec()))
                .await
            {
                Ok(r) => r,
                Err(e) if e.to_string().contains("does not exist") => return Ok(found),
                Err(e) => return Err(Box::new(e)),
            };
            match resp.take::<Vec<serde_json::Value>>(0) {
                Ok(rows) => rows,
                Err(e) if e.to_string().contains("does not exist") => Vec::new(),
                Err(_) => match resp.take::<Option<serde_json::Value>>(0) {
                    Ok(Some(serde_json::Value::Array(arr))) => arr,
                    Ok(Some(serde_json::Value::Null)) | Ok(None) => Vec::new(),
                    Ok(Some(other)) => vec![other],
                    Err(e2) if e2.to_string().contains("does not exist") => Vec::new(),
                    Err(e2) => return Err(Box::new(e2)),
                },
            }
        }
        AppDb::Remote(_) => {
            let esc_goal = escape_surreal_str(goal_id);
            let list_sql = dedup_keys
                .iter()
                .map(|k| format!("'{}'", escape_surreal_str(k)))
                .collect::<Vec<_>>()
                .join(", ");
            run_select_json(
                db,
                &format!(
                    "SELECT * FROM {safe_table} WHERE goal_id = '{esc_goal}' AND dedup_key IN [{list_sql}];"
                ),
                vec![],
            )
            .await?
        }
    };

    for row in rows {
        let rid = row.get("id").and_then(extract_record_id_string);
        let cand: CandidateOccurrence = serde_json::from_value(row)?;
        if !cand.dedup_key.trim().is_empty() {
            found.entry(cand.dedup_key.clone()).or_insert((rid, cand));
        }
    }

    Ok(found)
}

async fn insert_batch_json(
    db: &AppDb,
    table: &str,
    safe_table: &str,
    payloads: Vec<serde_json::Value>,
) -> DbResult<()> {
    if payloads.is_empty() {
        return Ok(());
    }
    let cleaned: Vec<serde_json::Value> = payloads.iter().map(strip_null_fields).collect();
    match db {
        AppDb::Local(local) => {
            let _: Vec<serde_json::Value> = local.insert(table).content(cleaned).await?;
            Ok(())
        }
        AppDb::Remote(remote) => {
            let json = serde_json::to_string(&cleaned)?;
            let sql = format!("INSERT INTO {safe_table} {json};");
            let _ = remote.query_raw(&sql).await.map_err(to_send_err)?;
            Ok(())
        }
    }
}

/// Inserts candidates into `candidates_table`, deduplicating within the incoming batch and
/// merging duplicates sharing `(goal_id, dedup_key)` against existing rows using batched reads
/// and bulk inserts plus bounded concurrent updates.
///
/// Returns `(inserted_count, merged_duplicate_count)`.
pub async fn upsert_candidates(
    db: &AppDb,
    candidates_table: &str,
    candidates: &[CandidateOccurrence],
) -> DbResult<(usize, usize)> {
    let safe_table = format_surreal_ident(candidates_table)?;
    if candidates.is_empty() {
        return Ok((0, 0));
    }

    // 1. In-memory intra-slice deduplication by (goal_id, dedup_key) for non-empty dedup_keys.
    let mut unique_candidates: Vec<CandidateOccurrence> = Vec::with_capacity(candidates.len());
    let mut dedup_positions: std::collections::HashMap<(String, String), usize> =
        std::collections::HashMap::new();
    let mut merged = 0usize;

    for candidate in candidates {
        if !candidate.dedup_key.trim().is_empty() {
            let key = (candidate.goal_id.clone(), candidate.dedup_key.clone());
            if let Some(&pos) = dedup_positions.get(&key) {
                merge_candidate_fields(&mut unique_candidates[pos], candidate);
                merged += 1;
                continue;
            }
            let pos = unique_candidates.len();
            dedup_positions.insert(key, pos);
        }
        unique_candidates.push(candidate.clone());
    }

    // 2. Collect unique non-empty dedup keys grouped by goal_id and batch-fetch existing rows.
    let mut keys_by_goal: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    for candidate in &unique_candidates {
        if !candidate.dedup_key.trim().is_empty() {
            keys_by_goal
                .entry(candidate.goal_id.clone())
                .or_default()
                .push(candidate.dedup_key.clone());
        }
    }

    let mut existing_map: std::collections::HashMap<
        (String, String),
        (Option<String>, CandidateOccurrence),
    > = std::collections::HashMap::new();
    for (goal_id, keys) in keys_by_goal {
        let fetched = find_candidates_by_dedup_keys(db, &safe_table, &goal_id, &keys).await?;
        for (dedup_key, entry) in fetched {
            existing_map.insert((goal_id.clone(), dedup_key), entry);
        }
    }

    // 3. Partition into bulk inserts and bounded concurrent updates.
    let mut to_insert: Vec<serde_json::Value> = Vec::new();
    let mut to_update: Vec<(Option<String>, CandidateOccurrence)> = Vec::new();

    for candidate in unique_candidates {
        if !candidate.dedup_key.trim().is_empty() {
            let key = (candidate.goal_id.clone(), candidate.dedup_key.clone());
            if let Some((existing_rid, mut existing)) = existing_map.remove(&key) {
                merge_candidate_fields(&mut existing, &candidate);
                to_update.push((existing_rid, existing));
                merged += 1;
                continue;
            }
        }
        to_insert.push(serde_json::to_value(candidate)?);
    }

    let inserted = to_insert.len();
    insert_batch_json(db, candidates_table, &safe_table, to_insert).await?;

    if !to_update.is_empty() {
        let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(4));
        let mut join_set = tokio::task::JoinSet::new();
        for (existing_rid, existing) in to_update {
            let db = db.clone();
            let candidates_table = candidates_table.to_string();
            let semaphore = std::sync::Arc::clone(&semaphore);
            join_set.spawn(async move {
                let _permit = semaphore.acquire_owned().await.map_err(
                    |e| -> Box<dyn std::error::Error + Send + Sync> {
                        format!("Candidate update semaphore closed: {e}").into()
                    },
                )?;
                if let Some(rid) = existing_rid {
                    let payload = serde_json::to_value(&existing)?;
                    let _ =
                        update_record_by_id(&db, &candidates_table, &rid, payload, false, false)
                            .await?;
                } else {
                    update_candidate(&db, &candidates_table, &existing).await?;
                }
                Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
            });
        }
        while let Some(joined) = join_set.join_next().await {
            joined.map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                format!("Candidate update task failed: {e}").into()
            })??;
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
            auth_level: None,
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

    #[test]
    fn test_normalize_and_validate_topic_name() {
        assert_eq!(
            normalize_and_validate_topic_name("  Climate / Policy  Reports ").unwrap(),
            "climate_policy_reports"
        );
        assert_eq!(
            normalize_and_validate_topic_name("energy-grid_2026").unwrap(),
            "energy-grid_2026"
        );
        assert_eq!(
            normalize_and_validate_topic_name("2026_updates").unwrap(),
            "2026_updates"
        );
        assert!(normalize_and_validate_topic_name("").is_err());
        assert!(normalize_and_validate_topic_name("   ").is_err());
        assert!(normalize_and_validate_topic_name("_leading").is_err());
        assert!(normalize_and_validate_topic_name("-leading").is_err());
        assert!(normalize_and_validate_topic_name("bad;drop").is_err());
        assert!(normalize_and_validate_topic_name(&"a".repeat(97)).is_err());
    }

    #[test]
    fn test_compute_incremental_update_window_cases() {
        let base = ResearchTopicRecord {
            topic: "grid_outages".to_string(),
            goal: "Track grid outages".to_string(),
            description: String::new(),
            result_table: "grid_outages".to_string(),
            candidates_table: "grid_outages_candidates".to_string(),
            state_table: "grid_outages_goal_state".to_string(),
            result_table_ddl: None,
            candidates_table_ddl: None,
            state_table_ddl: None,
            omit_fields: vec![],
            discovery_guidance: None,
            evaluation_criteria: vec![],
            enrichment_objectives: vec![],
            recommended_result_fields: vec![],
            region: None,
            default_interval: None,
            min_credibility_score: None,
            require_verification: None,
            enable_enrichment: None,
            auto_define_verification_fields: None,
            enabled: true,
            initial_start_date: None,
            last_covered_date: None,
            last_run_at: None,
            last_goal_id: None,
            last_run_status: None,
            total_runs: 0,
            total_promoted_records: 0,
            created_at: "2026-01-01T00:00:00Z".to_string(),
            updated_at: "2026-01-01T00:00:00Z".to_string(),
        };

        // Never run, no start dates -> 30 day lookback.
        assert_eq!(
            compute_incremental_update_window(&base, "2026-02-15", None, 0, false).unwrap(),
            Some(("2026-01-16".to_string(), "2026-02-15".to_string()))
        );

        // Fallback start date when initial_start_date absent.
        assert_eq!(
            compute_incremental_update_window(&base, "2026-02-15", Some("2026-02"), 0, false)
                .unwrap(),
            Some(("2026-02-01".to_string(), "2026-02-15".to_string()))
        );

        // initial_start_date takes precedence over fallback.
        let mut with_init = base.clone();
        with_init.initial_start_date = Some("2026-01-05".to_string());
        assert_eq!(
            compute_incremental_update_window(&with_init, "2026-02-15", Some("2026-02"), 0, false)
                .unwrap(),
            Some(("2026-01-05".to_string(), "2026-02-15".to_string()))
        );

        // start > target_end errors.
        assert!(
            compute_incremental_update_window(&with_init, "2026-01-01", None, 0, false).is_err()
        );

        // Covered watermark advances strictly by +1 day when overlap_days == 0.
        let mut covered = base.clone();
        covered.last_covered_date = Some("2026-02-10".to_string());
        assert_eq!(
            compute_incremental_update_window(&covered, "2026-02-15", None, 0, false).unwrap(),
            Some(("2026-02-11".to_string(), "2026-02-15".to_string()))
        );

        // Already up to date -> Ok(None).
        assert_eq!(
            compute_incremental_update_window(&covered, "2026-02-10", None, 0, false).unwrap(),
            None
        );

        // force_rerun with overlap_days == 0 -> single target_end day.
        assert_eq!(
            compute_incremental_update_window(&covered, "2026-02-10", None, 0, true).unwrap(),
            Some(("2026-02-10".to_string(), "2026-02-10".to_string()))
        );

        // overlap_days == 3 -> prev_end - 2 days.
        assert_eq!(
            compute_incremental_update_window(&covered, "2026-02-15", None, 3, false).unwrap(),
            Some(("2026-02-08".to_string(), "2026-02-15".to_string()))
        );

        // Non-converged first run (last_run_at set, last_covered_date None) must NOT poison
        // the watermark with last_run_at.
        let mut non_converged = base;
        non_converged.last_run_at = Some("2026-02-12T15:30:00Z".to_string());
        non_converged.last_run_status = Some("stopped_budget".to_string());
        assert_eq!(
            compute_incremental_update_window(&non_converged, "2026-02-15", None, 0, false)
                .unwrap(),
            Some(("2026-01-16".to_string(), "2026-02-15".to_string()))
        );
        assert_eq!(
            compute_incremental_update_window(
                &non_converged,
                "2026-02-15",
                Some("2026-01-20"),
                0,
                false
            )
            .unwrap(),
            Some(("2026-01-20".to_string(), "2026-02-15".to_string()))
        );
        non_converged.initial_start_date = Some("2026-01-05".to_string());
        assert_eq!(
            compute_incremental_update_window(
                &non_converged,
                "2026-02-15",
                Some("2026-01-20"),
                0,
                false
            )
            .unwrap(),
            Some(("2026-01-05".to_string(), "2026-02-15".to_string()))
        );
    }

    #[tokio::test]
    async fn test_remote_topics_registry_crud_and_watermark() {
        let existing_json = serde_json::json!({
            "topic": "grid_outages",
            "goal": "Track grid outages",
            "description": "Power grid events",
            "result_table": "grid_outages",
            "candidates_table": "grid_outages_candidates",
            "state_table": "grid_outages_goal_state",
            "enabled": true,
            "last_covered_date": "2026-02-10",
            "total_runs": 1,
            "total_promoted_records": 4,
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-02-10T00:00:00Z"
        });
        let existing_str = serde_json::to_string(&existing_json).unwrap();
        let existing_str_2 = existing_str.clone();
        let existing_str_3 = existing_str.clone();

        let (addr, server) = spawn_sequence_http_server(7, move |idx, _req| match idx {
            // ensure_topics_table
            0 => (200, r#"[{"status":"OK","result":[]}]"#.to_string()),
            // upsert_research_topic: GET existing
            1 => (
                200,
                format!(r#"[{{"status":"OK","result":[{existing_str}]}}]"#),
            ),
            // upsert_research_topic: DELETE + INSERT
            2 => (200, r#"[{"status":"OK","result":[]}]"#.to_string()),
            // list_research_topics
            3 => (
                200,
                format!(r#"[{{"status":"OK","result":[{existing_str_2}]}}]"#),
            ),
            // update_research_topic_run_watermark: GET existing
            4 => (
                200,
                format!(r#"[{{"status":"OK","result":[{existing_str_3}]}}]"#),
            ),
            // update_research_topic_run_watermark: DELETE + INSERT
            5 => (200, r#"[{"status":"OK","result":[]}]"#.to_string()),
            // delete_research_topic
            6 => (
                200,
                r#"[{"status":"OK","result":[{"topic":"grid_outages"}]}]"#.to_string(),
            ),
            _ => unreachable!(),
        })
        .await;

        let db = remote_db(addr);
        ensure_topics_table(&db, DEFAULT_TOPICS_TABLE)
            .await
            .unwrap();

        let rec = ResearchTopicRecord {
            topic: "Grid Outages".to_string(),
            goal: "Updated goal".to_string(),
            description: "Updated desc".to_string(),
            result_table: "grid_outages".to_string(),
            candidates_table: "grid_outages_candidates".to_string(),
            state_table: "grid_outages_goal_state".to_string(),
            result_table_ddl: None,
            candidates_table_ddl: None,
            state_table_ddl: None,
            omit_fields: vec![],
            discovery_guidance: Some("Check utility bulletins".to_string()),
            evaluation_criteria: vec![],
            enrichment_objectives: vec![],
            recommended_result_fields: vec![],
            region: None,
            default_interval: None,
            min_credibility_score: None,
            require_verification: None,
            enable_enrichment: None,
            auto_define_verification_fields: None,
            enabled: true,
            initial_start_date: None,
            last_covered_date: Some("2026-01-01".to_string()), // older -> must NOT overwrite 2026-02-10
            last_run_at: None,
            last_goal_id: None,
            last_run_status: None,
            total_runs: 0,
            total_promoted_records: 0,
            created_at: "2026-03-01T00:00:00Z".to_string(), // must preserve 2026-01-01
            updated_at: "2026-03-01T00:00:00Z".to_string(),
        };

        let saved = upsert_research_topic(&db, DEFAULT_TOPICS_TABLE, &rec)
            .await
            .unwrap();
        assert_eq!(saved.topic, "grid_outages");
        assert_eq!(saved.created_at, "2026-01-01T00:00:00Z");
        assert_eq!(saved.last_covered_date.as_deref(), Some("2026-02-10"));
        assert_eq!(saved.total_runs, 1);
        assert_eq!(saved.total_promoted_records, 4);

        let listed = list_research_topics(&db, DEFAULT_TOPICS_TABLE, true)
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);

        let updated = update_research_topic_run_watermark(
            &db,
            DEFAULT_TOPICS_TABLE,
            "grid_outages",
            "g2",
            "converged",
            Some("2026-02-20"),
            3,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(updated.last_covered_date.as_deref(), Some("2026-02-20"));
        assert_eq!(updated.last_goal_id.as_deref(), Some("g2"));
        assert_eq!(updated.total_runs, 2);
        assert_eq!(updated.total_promoted_records, 7);

        let deleted = delete_research_topic(&db, DEFAULT_TOPICS_TABLE, "grid_outages")
            .await
            .unwrap();
        assert!(deleted);

        let reqs = server.await.unwrap();
        assert!(
            reqs[0].contains("DEFINE TABLE IF NOT EXISTS _autonomous_research_topics SCHEMALESS;")
        );
        assert!(reqs[1].contains(
            "SELECT * FROM _autonomous_research_topics WHERE topic = 'grid_outages' LIMIT 1;"
        ));
        assert!(
            reqs[2]
                .contains("DELETE FROM _autonomous_research_topics WHERE topic = 'grid_outages';")
        );
        assert!(reqs[2].contains("INSERT INTO _autonomous_research_topics"));
        assert!(reqs[3].contains("SELECT * FROM _autonomous_research_topics;"));
        assert!(reqs[5].contains("\"last_covered_date\":\"2026-02-20\""));
        assert!(reqs[5].contains("\"total_runs\":2"));
        assert!(reqs[5].contains("\"total_promoted_records\":7"));
        assert!(reqs[6].contains(
            "DELETE FROM _autonomous_research_topics WHERE topic = 'grid_outages' RETURN BEFORE;"
        ));
    }

    #[tokio::test]
    async fn test_upsert_candidates_batches_local_and_remote_dedup() {
        use crate::db::init_memory_db;

        let sample = |cid: &str, key: &str, url: &str, entity: &str| CandidateOccurrence {
            candidate_id: cid.to_string(),
            goal_id: "goal_batch".to_string(),
            dedup_key: key.to_string(),
            topic: "batch_topic".to_string(),
            title: format!("Title {key}"),
            summary: "Summary".to_string(),
            occurrence_date: Some("2026-01-10".to_string()),
            location: Some("Berlin".to_string()),
            entities: vec![entity.to_string()],
            raw_data: serde_json::json!({}),
            enrichment_data: serde_json::json!({}),
            source_urls: vec![url.to_string()],
            unverified_source_urls: vec![],
            discovery_query: "q".to_string(),
            slice_id: "s1".to_string(),
            stage_status: CandidateStageStatus::Discovered,
            credibility_score: None,
            credibility_verdict: None,
            credibility_notes: None,
            follow_up_needed: false,
            follow_up_questions: vec![],
            promoted_record_id: None,
            created_at: "2026-01-10T00:00:00Z".to_string(),
            updated_at: "2026-01-10T00:00:00Z".to_string(),
        };

        // 1. Local in-memory DB: intra-slice dedup + existing row merge
        let local_db = AppDb::Local(init_memory_db("batch_ns", "batch_db").await.unwrap());
        ensure_staging_tables(&local_db, "batch_cands", None, "batch_state", None)
            .await
            .unwrap();
        let batch1 = vec![
            sample("c1", "k1", "https://a.example/1", "Alice"),
            sample("c2", "k1", "https://a.example/2", "Bob"),
            sample("c3", "k2", "https://b.example/1", "Carol"),
        ];
        let (ins1, mrg1) = upsert_candidates(&local_db, "batch_cands", &batch1)
            .await
            .unwrap();
        assert_eq!((ins1, mrg1), (2, 1));

        let batch2 = vec![
            sample("c4", "k1", "https://a.example/3", "Dave"),
            sample("c5", "k3", "https://c.example/1", "Eve"),
        ];
        let (ins2, mrg2) = upsert_candidates(&local_db, "batch_cands", &batch2)
            .await
            .unwrap();
        assert_eq!((ins2, mrg2), (1, 1));

        let stored = list_candidates_for_goal(&local_db, "batch_cands", "goal_batch", None)
            .await
            .unwrap();
        assert_eq!(stored.len(), 3);
        let k1 = stored.iter().find(|c| c.dedup_key == "k1").unwrap();
        assert_eq!(k1.source_urls.len(), 3);
        assert_eq!(k1.entities.len(), 3);

        // 2. Mocked remote SurrealDB HTTP: single batch lookup + single bulk insert + update
        let existing_json = serde_json::to_value(sample(
            "existing_1",
            "k1",
            "https://existing.example/1",
            "Existing",
        ))
        .unwrap();
        let mut existing_with_id = existing_json.as_object().unwrap().clone();
        existing_with_id.insert(
            "id".to_string(),
            serde_json::json!("batch_cands:existing_1"),
        );
        let existing_resp = serde_json::json!([{
            "status": "OK",
            "result": [existing_with_id]
        }])
        .to_string();

        let (addr, server) =
            crate::db::test_support::spawn_sequence_http_server(3, move |idx, _| match idx {
                0 => (200, existing_resp.clone()),
                1 => (200, r#"[{"status":"OK","result":[]}]"#.to_string()),
                2 => (
                    200,
                    r#"[{"status":"OK","result":[{"id":"batch_cands:existing_1"}]}]"#.to_string(),
                ),
                _ => unreachable!(),
            })
            .await;
        let remote_db = AppDb::Remote(crate::db::HttpDbClient::new(
            &crate::config::DatabaseConfig {
                endpoint: format!("http://{addr}"),
                namespace: "ns".to_string(),
                database: "db".to_string(),
                username: None,
                password: None,
                auth_level: None,
            },
        ));
        let remote_batch = vec![
            sample("r1", "k1", "https://new.example/1", "New1"),
            sample("r2", "k2", "https://new.example/2", "New2"),
            sample("r3", "k3", "https://new.example/3", "New3"),
        ];
        let (r_ins, r_mrg) = upsert_candidates(&remote_db, "batch_cands", &remote_batch)
            .await
            .unwrap();
        assert_eq!((r_ins, r_mrg), (2, 1));
        let reqs = server.await.unwrap();
        assert!(reqs[0].contains("dedup_key IN ['k1', 'k2', 'k3']"));
        assert!(reqs[1].contains("INSERT INTO batch_cands ["));
        assert!(reqs[2].contains("UPDATE batch_cands:existing_1 CONTENT"));
    }
}
