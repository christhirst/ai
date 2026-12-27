use crate::db::{AppDb, decode_remote_records, escape_surreal_str, take_local_records};
use serde::{Deserialize, Serialize};
use surrealdb_types::SurrealValue;

pub const TABLE_RESEARCH_RUNS: &str = "_research_runs";
pub const TABLE_RESEARCH_DEAD_ENDS: &str = "_research_dead_ends";

/// Persistent record of a completed (or failed) research orchestration run stored in SurrealDB.
#[derive(Debug, Clone, Serialize, Deserialize, SurrealValue, PartialEq)]
pub struct ResearchRunEntry {
    pub run_id: String,
    pub objective: String,
    #[serde(default)]
    pub target_table: Option<String>,
    pub manager_model: String,
    pub provider: String,
    pub spawned_count: u64,
    pub records_count: u64,
    #[serde(default)]
    pub verified_urls: Vec<String>,
    #[serde(default)]
    pub dropped_urls: Vec<String>,
    #[serde(default)]
    pub fresh_eyes_verdict: Option<String>,
    pub summary: String,
    pub success: bool,
    pub duration_ms: u64,
    pub created_at: String,
}

/// Persistent record of a ruled-out query or dead-end approach so later runs avoid repeating it.
#[derive(Debug, Clone, Serialize, Deserialize, SurrealValue, PartialEq)]
pub struct ResearchDeadEnd {
    #[serde(default)]
    pub run_id: Option<String>,
    pub topic: String,
    pub query: String,
    pub reason: String,
    pub source: String,
    pub created_at: String,
}

/// Inserts a [`ResearchRunEntry`] into `_research_runs`.
pub async fn record_research_run(
    db: &AppDb,
    entry: &ResearchRunEntry,
) -> Result<(), Box<dyn std::error::Error>> {
    match db {
        AppDb::Local(local) => {
            let _: Option<ResearchRunEntry> = local
                .create(TABLE_RESEARCH_RUNS)
                .content(entry.clone())
                .await?;
            Ok(())
        }
        AppDb::Remote(remote) => {
            let json = serde_json::to_string(entry)?;
            let sql = format!("INSERT INTO {TABLE_RESEARCH_RUNS} {json};");
            let _ = remote.query_raw(&sql).await?;
            Ok(())
        }
    }
}

/// Inserts a [`ResearchDeadEnd`] into `_research_dead_ends`.
pub async fn record_dead_end(
    db: &AppDb,
    entry: &ResearchDeadEnd,
) -> Result<(), Box<dyn std::error::Error>> {
    match db {
        AppDb::Local(local) => {
            let _: Option<ResearchDeadEnd> = local
                .create(TABLE_RESEARCH_DEAD_ENDS)
                .content(entry.clone())
                .await?;
            Ok(())
        }
        AppDb::Remote(remote) => {
            let json = serde_json::to_string(entry)?;
            let sql = format!("INSERT INTO {TABLE_RESEARCH_DEAD_ENDS} {json};");
            let _ = remote.query_raw(&sql).await?;
            Ok(())
        }
    }
}

/// Queries recent research runs ordered newest-first, optionally filtered by substring match on
/// `objective` or `target_table`. Returns an empty list if the table has not been created yet.
pub async fn query_recent_runs(
    db: &AppDb,
    topic_filter: Option<&str>,
    limit: usize,
) -> Result<Vec<ResearchRunEntry>, Box<dyn std::error::Error>> {
    let effective_limit = limit.clamp(1, 200);
    let filter = topic_filter.map(str::trim).filter(|s| !s.is_empty());

    match db {
        AppDb::Local(local) => {
            let mut resp = if let Some(q) = filter {
                local
                    .query(format!(
                        "SELECT * FROM {TABLE_RESEARCH_RUNS} \
                         WHERE string::lowercase(objective) CONTAINS string::lowercase($q) \
                            OR (target_table IS NOT NONE AND string::lowercase(target_table) CONTAINS string::lowercase($q)) \
                         ORDER BY created_at DESC LIMIT $limit"
                    ))
                    .bind(("q", q.to_string()))
                    .bind(("limit", effective_limit as i64))
                    .await?
            } else {
                local
                    .query(format!(
                        "SELECT * FROM {TABLE_RESEARCH_RUNS} ORDER BY created_at DESC LIMIT $limit"
                    ))
                    .bind(("limit", effective_limit as i64))
                    .await?
            };
            take_local_records(&mut resp, "query_recent_runs")
        }
        AppDb::Remote(remote) => {
            let sql = if let Some(q) = filter {
                let esc = escape_surreal_str(q);
                format!(
                    "SELECT * FROM {TABLE_RESEARCH_RUNS} \
                     WHERE string::lowercase(objective) CONTAINS string::lowercase('{esc}') \
                        OR (target_table IS NOT NONE AND string::lowercase(target_table) CONTAINS string::lowercase('{esc}')) \
                     ORDER BY created_at DESC LIMIT {effective_limit};"
                )
            } else {
                format!(
                    "SELECT * FROM {TABLE_RESEARCH_RUNS} ORDER BY created_at DESC LIMIT {effective_limit};"
                )
            };
            let res = match remote.query_raw(&sql).await {
                Ok(v) => v,
                Err(e) if e.to_string().contains("does not exist") => return Ok(Vec::new()),
                Err(e) => return Err(e),
            };
            decode_remote_records(res, "query_recent_runs")
        }
    }
}

/// Queries recorded research dead ends ordered newest-first, optionally filtered by substring match
/// on `topic`, `query`, or `reason`. Returns an empty list if the table has not been created yet.
pub async fn query_dead_ends(
    db: &AppDb,
    topic_filter: Option<&str>,
    limit: usize,
) -> Result<Vec<ResearchDeadEnd>, Box<dyn std::error::Error>> {
    let effective_limit = limit.clamp(1, 200);
    let filter = topic_filter.map(str::trim).filter(|s| !s.is_empty());

    match db {
        AppDb::Local(local) => {
            let mut resp = if let Some(q) = filter {
                local
                    .query(format!(
                        "SELECT * FROM {TABLE_RESEARCH_DEAD_ENDS} \
                         WHERE string::lowercase(topic) CONTAINS string::lowercase($q) \
                            OR string::lowercase(query) CONTAINS string::lowercase($q) \
                            OR string::lowercase(reason) CONTAINS string::lowercase($q) \
                         ORDER BY created_at DESC LIMIT $limit"
                    ))
                    .bind(("q", q.to_string()))
                    .bind(("limit", effective_limit as i64))
                    .await?
            } else {
                local
                    .query(format!(
                        "SELECT * FROM {TABLE_RESEARCH_DEAD_ENDS} ORDER BY created_at DESC LIMIT $limit"
                    ))
                    .bind(("limit", effective_limit as i64))
                    .await?
            };
            take_local_records(&mut resp, "query_dead_ends")
        }
        AppDb::Remote(remote) => {
            let sql = if let Some(q) = filter {
                let esc = escape_surreal_str(q);
                format!(
                    "SELECT * FROM {TABLE_RESEARCH_DEAD_ENDS} \
                     WHERE string::lowercase(topic) CONTAINS string::lowercase('{esc}') \
                        OR string::lowercase(query) CONTAINS string::lowercase('{esc}') \
                        OR string::lowercase(reason) CONTAINS string::lowercase('{esc}') \
                     ORDER BY created_at DESC LIMIT {effective_limit};"
                )
            } else {
                format!(
                    "SELECT * FROM {TABLE_RESEARCH_DEAD_ENDS} ORDER BY created_at DESC LIMIT {effective_limit};"
                )
            };
            let res = match remote.query_raw(&sql).await {
                Ok(v) => v,
                Err(e) if e.to_string().contains("does not exist") => return Ok(Vec::new()),
                Err(e) => return Err(e),
            };
            decode_remote_records(res, "query_dead_ends")
        }
    }
}
