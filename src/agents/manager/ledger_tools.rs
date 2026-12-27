use crate::agents::manager::spawn_tool::ManagerToolError;
use crate::db::{
    AppDb, ResearchDeadEnd, ResearchRunEntry, query_dead_ends, query_recent_runs, record_dead_end,
};
use rig::tool::{PortableTool, ToolErrorKind, ToolExecutionError};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

fn map_ledger_error(error: ManagerToolError) -> ToolExecutionError {
    let msg = error.to_string();
    let kind = match error {
        ManagerToolError::InvalidArgs(_) => ToolErrorKind::InvalidArgs,
        _ => ToolErrorKind::Other,
    };
    ToolExecutionError::new(kind, msg)
}

/// Arguments for [`QueryResearchLedgerTool`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QueryResearchLedgerArgs {
    /// Optional keyword filter matching objective, table name, topic, query, or dead-end reason.
    #[serde(default)]
    pub topic_filter: Option<String>,
    /// Maximum number of runs and dead ends to return (default: 10, max: 50).
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Output returned by [`QueryResearchLedgerTool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryResearchLedgerOutput {
    pub recent_runs: Vec<ResearchRunEntry>,
    pub dead_ends: Vec<ResearchDeadEnd>,
}

/// Rig tool letting `ManagerAgent` inspect past research runs and ruled-out dead ends from SurrealDB.
#[derive(Clone)]
pub struct QueryResearchLedgerTool {
    db: Arc<AppDb>,
}

impl QueryResearchLedgerTool {
    pub fn new(db: Arc<AppDb>) -> Self {
        Self { db }
    }
}

impl PortableTool for QueryResearchLedgerTool {
    const NAME: &'static str = "query_research_ledger";
    type Args = QueryResearchLedgerArgs;
    type Output = QueryResearchLedgerOutput;
    type Error = ManagerToolError;

    fn description(&self) -> String {
        "Query the persistent SurrealDB research ledger for recent completed runs and recorded dead-end queries so you avoid repeating exhausted searches."
            .to_string()
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {
                "topic_filter": {
                    "type": "string",
                    "description": "Optional substring filter matching objective, target table, topic, query, or reason."
                },
                "limit": {
                    "type": "integer",
                    "description": "Maximum number of runs and dead ends to return (default: 10, max: 50)."
                }
            }
        })
    }

    fn map_error(&self, error: Self::Error) -> ToolExecutionError {
        map_ledger_error(error)
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let limit = args.limit.unwrap_or(10).clamp(1, 50);
        let filter = args.topic_filter.as_deref();
        let recent_runs = query_recent_runs(&self.db, filter, limit)
            .await
            .map_err(|e| {
                ManagerToolError::Execution(format!("Failed to query research runs: {e}"))
            })?;
        let dead_ends = query_dead_ends(&self.db, filter, limit)
            .await
            .map_err(|e| ManagerToolError::Execution(format!("Failed to query dead ends: {e}")))?;

        Ok(QueryResearchLedgerOutput {
            recent_runs,
            dead_ends,
        })
    }
}

/// Arguments for [`RecordDeadEndTool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordDeadEndArgs {
    /// Short topic or domain label.
    pub topic: String,
    /// Exact query or approach that failed or yielded no useful results.
    pub query: String,
    /// Concise explanation of why it was ruled out.
    pub reason: String,
    /// Optional tool or source name (e.g. 'exa_search', 'paper_discover', 'pubmed').
    #[serde(default)]
    pub source: Option<String>,
}

/// Output returned by [`RecordDeadEndTool`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordDeadEndOutput {
    pub recorded: bool,
    pub topic: String,
    pub query: String,
}

/// Rig tool letting `ManagerAgent` record ruled-out queries and dead ends into SurrealDB.
#[derive(Clone)]
pub struct RecordDeadEndTool {
    db: Arc<AppDb>,
    run_id: Option<String>,
}

impl RecordDeadEndTool {
    pub fn new(db: Arc<AppDb>, run_id: Option<String>) -> Self {
        Self { db, run_id }
    }
}

impl PortableTool for RecordDeadEndTool {
    const NAME: &'static str = "record_research_dead_end";
    type Args = RecordDeadEndArgs;
    type Output = RecordDeadEndOutput;
    type Error = ManagerToolError;

    fn description(&self) -> String {
        "Record a ruled-out search query or failed research angle in the persistent SurrealDB dead-end ledger so future runs avoid repeating it."
            .to_string()
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
            "type": "object",
            "properties": {
                "topic": {
                    "type": "string",
                    "description": "Short topic or domain label."
                },
                "query": {
                    "type": "string",
                    "description": "Query or approach that yielded no useful evidence."
                },
                "reason": {
                    "type": "string",
                    "description": "Why this query or approach was ruled out."
                },
                "source": {
                    "type": "string",
                    "description": "Optional tool or source name (e.g. 'exa_search', 'paper_discover')."
                }
            },
            "required": ["topic", "query", "reason"]
        })
    }

    fn map_error(&self, error: Self::Error) -> ToolExecutionError {
        map_ledger_error(error)
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let topic = args.topic.trim().to_string();
        let query = args.query.trim().to_string();
        let reason = args.reason.trim().to_string();
        if topic.is_empty() || query.is_empty() || reason.is_empty() {
            return Err(ManagerToolError::InvalidArgs(
                "topic, query, and reason must not be empty".to_string(),
            ));
        }
        let source = args
            .source
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("manager")
            .to_string();

        record_dead_end(
            &self.db,
            &ResearchDeadEnd {
                run_id: self.run_id.clone(),
                topic: topic.clone(),
                query: query.clone(),
                reason,
                source,
                created_at: chrono::Utc::now().to_rfc3339(),
            },
        )
        .await
        .map_err(|e| ManagerToolError::Execution(format!("Failed to record dead end: {e}")))?;

        Ok(RecordDeadEndOutput {
            recorded: true,
            topic,
            query,
        })
    }
}
