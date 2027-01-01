use crate::agents::manager::RoleSpec;
use serde::{Deserialize, Serialize};

fn default_true() -> bool {
    true
}

fn default_max_rounds() -> u32 {
    5
}

fn default_max_spawns_per_round() -> u32 {
    12
}

fn default_max_total_spawns() -> u32 {
    60
}

fn default_max_parallel() -> u32 {
    4
}

fn default_max_parallel_topics() -> u32 {
    2
}

fn default_slices_per_round() -> u32 {
    4
}

fn default_max_zero_yield_rounds() -> u32 {
    2
}

fn default_min_credibility_score() -> f64 {
    0.6
}

/// Configuration for an autonomous goal-driven research run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutonomousGoalConfig {
    pub goal: String,
    pub result_table: String,
    #[serde(default)]
    pub candidates_table: Option<String>,
    #[serde(default)]
    pub state_table: Option<String>,
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub topics_table: Option<String>,
    #[serde(default)]
    pub save_topic: bool,
    #[serde(default = "default_true")]
    pub topic_enabled: bool,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub discovery_guidance: Option<String>,
    #[serde(default)]
    pub recommended_result_fields: Vec<String>,
    #[serde(default)]
    pub result_table_ddl: Option<String>,
    #[serde(default)]
    pub candidates_table_ddl: Option<String>,
    #[serde(default)]
    pub state_table_ddl: Option<String>,
    #[serde(default)]
    pub omit_fields: Vec<String>,
    #[serde(default = "default_true")]
    pub auto_define_verification_fields: bool,
    #[serde(default)]
    pub cleanup_temp_tables: bool,
    #[serde(default)]
    pub resume_goal_id: Option<String>,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    #[serde(default)]
    pub interval: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub evaluation_criteria: Vec<String>,
    #[serde(default)]
    pub enrichment_objectives: Vec<String>,
    #[serde(default = "default_max_rounds")]
    pub max_rounds: u32,
    #[serde(default = "default_max_spawns_per_round")]
    pub max_spawns_per_round: u32,
    #[serde(default = "default_max_total_spawns")]
    pub max_total_spawns: u32,
    #[serde(default = "default_max_parallel")]
    pub max_parallel: u32,
    #[serde(default = "default_slices_per_round")]
    pub slices_per_round: u32,
    #[serde(default = "default_max_zero_yield_rounds")]
    pub max_zero_yield_rounds: u32,
    #[serde(default)]
    pub min_records_target: Option<u64>,
    #[serde(default = "default_min_credibility_score")]
    pub min_credibility_score: f64,
    #[serde(default = "default_true")]
    pub require_verification: bool,
    #[serde(default = "default_true")]
    pub enable_enrichment: bool,
    #[serde(default = "default_true")]
    pub fresh_eyes_judge: bool,
    #[serde(default)]
    pub audit_provider: Option<String>,
    #[serde(default)]
    pub audit_model: Option<String>,
    #[serde(default)]
    pub ledger_enabled: bool,
    #[serde(default = "default_true")]
    pub verify_citations: bool,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub preload_skills: Vec<String>,
    #[serde(default)]
    pub custom_roles: Vec<RoleSpec>,
}

impl Default for AutonomousGoalConfig {
    fn default() -> Self {
        Self {
            goal: String::new(),
            result_table: String::new(),
            candidates_table: None,
            state_table: None,
            topic: None,
            topics_table: None,
            save_topic: false,
            topic_enabled: default_true(),
            description: None,
            discovery_guidance: None,
            recommended_result_fields: Vec::new(),
            result_table_ddl: None,
            candidates_table_ddl: None,
            state_table_ddl: None,
            omit_fields: Vec::new(),
            auto_define_verification_fields: default_true(),
            cleanup_temp_tables: false,
            resume_goal_id: None,
            start_date: None,
            end_date: None,
            interval: None,
            region: None,
            evaluation_criteria: Vec::new(),
            enrichment_objectives: Vec::new(),
            max_rounds: default_max_rounds(),
            max_spawns_per_round: default_max_spawns_per_round(),
            max_total_spawns: default_max_total_spawns(),
            max_parallel: default_max_parallel(),
            slices_per_round: default_slices_per_round(),
            max_zero_yield_rounds: default_max_zero_yield_rounds(),
            min_records_target: None,
            min_credibility_score: default_min_credibility_score(),
            require_verification: default_true(),
            enable_enrichment: default_true(),
            fresh_eyes_judge: default_true(),
            audit_provider: None,
            audit_model: None,
            ledger_enabled: false,
            verify_citations: default_true(),
            timeout_secs: None,
            preload_skills: Vec::new(),
            custom_roles: Vec::new(),
        }
    }
}

impl AutonomousGoalConfig {
    /// Creates a new [`AutonomousGoalConfig`] for the given goal and destination result table.
    pub fn new(goal: impl Into<String>, result_table: impl Into<String>) -> Self {
        Self {
            goal: goal.into(),
            result_table: result_table.into(),
            ..Default::default()
        }
    }

    pub fn with_topic(mut self, topic: impl Into<String>) -> Self {
        self.topic = Some(topic.into());
        self
    }

    pub fn with_topics_table(mut self, topics_table: impl Into<String>) -> Self {
        self.topics_table = Some(topics_table.into());
        self
    }

    pub fn with_save_topic(mut self, save_topic: bool) -> Self {
        self.save_topic = save_topic;
        self
    }

    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn with_discovery_guidance(mut self, guidance: impl Into<String>) -> Self {
        self.discovery_guidance = Some(guidance.into());
        self
    }

    pub fn with_recommended_result_fields(mut self, fields: Vec<String>) -> Self {
        self.recommended_result_fields = fields;
        self
    }

    pub fn with_candidates_table(mut self, table: impl Into<String>) -> Self {
        self.candidates_table = Some(table.into());
        self
    }

    pub fn with_state_table(mut self, table: impl Into<String>) -> Self {
        self.state_table = Some(table.into());
        self
    }

    pub fn with_date_range(
        mut self,
        start_date: impl Into<String>,
        end_date: impl Into<String>,
    ) -> Self {
        self.start_date = Some(start_date.into());
        self.end_date = Some(end_date.into());
        self
    }

    pub fn with_region(mut self, region: impl Into<String>) -> Self {
        self.region = Some(region.into());
        self
    }

    pub fn with_max_rounds(mut self, max_rounds: u32) -> Self {
        self.max_rounds = max_rounds;
        self
    }

    pub fn with_max_spawns_per_round(mut self, max_spawns: u32) -> Self {
        self.max_spawns_per_round = max_spawns;
        self
    }

    pub fn with_max_total_spawns(mut self, max_total_spawns: u32) -> Self {
        self.max_total_spawns = max_total_spawns;
        self
    }

    pub fn with_max_parallel(mut self, max_parallel: u32) -> Self {
        self.max_parallel = max_parallel;
        self
    }

    pub fn with_slices_per_round(mut self, slices_per_round: u32) -> Self {
        self.slices_per_round = slices_per_round;
        self
    }

    pub fn with_min_credibility_score(mut self, score: f64) -> Self {
        self.min_credibility_score = score.clamp(0.0, 1.0);
        self
    }

    pub fn with_audit_routing(mut self, provider: Option<String>, model: Option<String>) -> Self {
        self.audit_provider = provider;
        self.audit_model = model;
        self
    }
}

/// Metrics and judge decision produced by a single autonomous research round.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutonomousRoundSummary {
    pub round: u32,
    pub slices_processed: u32,
    pub candidates_discovered: u64,
    pub duplicates_merged: u64,
    pub candidates_evaluated: u64,
    pub candidates_enriched: u64,
    pub records_verified: u64,
    pub records_promoted: u64,
    pub records_rejected: u64,
    pub spawns_used: u32,
    pub judge_verdict: String,
    pub judge_summary: String,
    pub duration_ms: u64,
}

/// Final report returned at the completion of an autonomous goal-driven research run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutonomousGoalReport {
    pub goal_id: String,
    pub status: String,
    pub result_table: String,
    pub candidates_table: String,
    pub state_table: String,
    pub topic: String,
    pub rounds_completed: u32,
    pub total_spawns_used: u32,
    pub total_discovered: u64,
    pub total_evaluated: u64,
    pub total_enriched: u64,
    pub total_verified: u64,
    pub total_promoted: u64,
    pub total_rejected: u64,
    pub stop_reason: String,
    pub rounds: Vec<AutonomousRoundSummary>,
    pub verified_sources: Vec<String>,
    pub unverified_sources: Vec<String>,
    pub result_data_json: String,
    pub total_duration_ms: u64,
    pub ledger_run_id: Option<String>,
}

/// Progress event emitted during streaming execution of an autonomous research goal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutonomousProgressEvent {
    pub goal_id: String,
    pub event_type: String,
    pub round: u32,
    pub message: String,
    pub slice_id: Option<String>,
    pub candidate_id: Option<String>,
    pub result_record_id: Option<String>,
    pub promoted_so_far: u64,
    pub spawns_used: u32,
    pub payload_json: String,
    pub timestamp: String,
}

/// Configuration for batch verification of existing records in a result table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyEntriesConfig {
    pub result_table: String,
    #[serde(default)]
    pub record_ids: Vec<String>,
    #[serde(default)]
    pub unverified_only: bool,
    #[serde(default)]
    pub reverify_older_than_days: Option<u32>,
    #[serde(default)]
    pub status_filter: Option<String>,
    #[serde(default)]
    pub limit: Option<u64>,
    #[serde(default = "default_max_parallel")]
    pub max_parallel: u32,
    #[serde(default = "default_true")]
    pub auto_define_verification_fields: bool,
    #[serde(default)]
    pub allow_record_enrichment: bool,
    #[serde(default)]
    pub goal_context: Option<String>,
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub verification_criteria: Vec<String>,
    #[serde(default)]
    pub audit_provider: Option<String>,
    #[serde(default)]
    pub audit_model: Option<String>,
    #[serde(default = "default_true")]
    pub verify_citations: bool,
}

impl Default for VerifyEntriesConfig {
    fn default() -> Self {
        Self {
            result_table: String::new(),
            record_ids: Vec::new(),
            unverified_only: false,
            reverify_older_than_days: None,
            status_filter: None,
            limit: None,
            max_parallel: default_max_parallel(),
            auto_define_verification_fields: default_true(),
            allow_record_enrichment: false,
            goal_context: None,
            topic: None,
            verification_criteria: Vec::new(),
            audit_provider: None,
            audit_model: None,
            verify_citations: default_true(),
        }
    }
}

impl VerifyEntriesConfig {
    /// Creates a new [`VerifyEntriesConfig`] targeting `result_table`.
    pub fn new(result_table: impl Into<String>) -> Self {
        Self {
            result_table: result_table.into(),
            ..Default::default()
        }
    }
}

/// Per-record verification report produced by a batch entry verification run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifiedEntryReport {
    pub record_id: String,
    pub verdict: String,
    pub credibility_score: f64,
    pub verified_at: String,
    pub verification_count: u64,
    pub verification_dates: Vec<String>,
    pub explanation: String,
    pub sources: Vec<String>,
    pub unverified_sources: Vec<String>,
    pub db_updated: bool,
    pub success: bool,
    pub error: Option<String>,
}

/// Aggregated report returned by a batch entry verification run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyEntriesReport {
    pub result_table: String,
    pub total_processed: u64,
    pub verified_count: u64,
    pub partially_verified_count: u64,
    pub disputed_count: u64,
    pub unverifiable_count: u64,
    pub failed_count: u64,
    pub entries: Vec<VerifiedEntryReport>,
    pub total_duration_ms: u64,
}

/// Configuration for running incremental updates across one or more DB-backed research topics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicUpdateConfig {
    #[serde(default)]
    pub topics: Vec<String>,
    #[serde(default)]
    pub run_all_enabled: bool,
    #[serde(default)]
    pub topics_table: Option<String>,
    #[serde(default)]
    pub target_end_date: Option<String>,
    #[serde(default)]
    pub fallback_start_date: Option<String>,
    #[serde(default)]
    pub overlap_days: u32,
    #[serde(default)]
    pub force_rerun: bool,
    #[serde(default)]
    pub interval_override: Option<String>,
    #[serde(default = "default_max_rounds")]
    pub max_rounds: u32,
    #[serde(default = "default_max_spawns_per_round")]
    pub max_spawns_per_round: u32,
    #[serde(default = "default_max_total_spawns")]
    pub max_total_spawns: u32,
    #[serde(default = "default_max_parallel")]
    pub max_parallel: u32,
    #[serde(default = "default_max_parallel_topics")]
    pub max_parallel_topics: u32,
    #[serde(default = "default_slices_per_round")]
    pub slices_per_round: u32,
    #[serde(default = "default_max_zero_yield_rounds")]
    pub max_zero_yield_rounds: u32,
    #[serde(default)]
    pub min_credibility_score: Option<f64>,
    #[serde(default)]
    pub require_verification: Option<bool>,
    #[serde(default)]
    pub enable_enrichment: Option<bool>,
    #[serde(default = "default_true")]
    pub fresh_eyes_judge: bool,
    #[serde(default)]
    pub audit_provider: Option<String>,
    #[serde(default)]
    pub audit_model: Option<String>,
    #[serde(default)]
    pub ledger_enabled: bool,
    #[serde(default = "default_true")]
    pub verify_citations: bool,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub preload_skills: Vec<String>,
    #[serde(default)]
    pub custom_roles: Vec<RoleSpec>,
}

impl Default for TopicUpdateConfig {
    fn default() -> Self {
        Self {
            topics: Vec::new(),
            run_all_enabled: false,
            topics_table: None,
            target_end_date: None,
            fallback_start_date: None,
            overlap_days: 0,
            force_rerun: false,
            interval_override: None,
            max_rounds: default_max_rounds(),
            max_spawns_per_round: default_max_spawns_per_round(),
            max_total_spawns: default_max_total_spawns(),
            max_parallel: default_max_parallel(),
            max_parallel_topics: default_max_parallel_topics(),
            slices_per_round: default_slices_per_round(),
            max_zero_yield_rounds: default_max_zero_yield_rounds(),
            min_credibility_score: None,
            require_verification: None,
            enable_enrichment: None,
            fresh_eyes_judge: default_true(),
            audit_provider: None,
            audit_model: None,
            ledger_enabled: false,
            verify_citations: default_true(),
            timeout_secs: None,
            preload_skills: Vec::new(),
            custom_roles: Vec::new(),
        }
    }
}

/// Per-topic result entry returned from [`crate::agents::AutonomousResearchEngine::run_topic_update`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicUpdateEntryReport {
    pub topic: String,
    pub result_table: String,
    pub window_start_date: Option<String>,
    pub window_end_date: Option<String>,
    pub previous_covered_date: Option<String>,
    pub new_covered_date: Option<String>,
    pub skipped: bool,
    pub success: bool,
    pub goal_id: Option<String>,
    pub status: String,
    pub records_promoted: u64,
    pub records_rejected: u64,
    pub duration_ms: u64,
    pub message: String,
}

/// Aggregated report returned from [`crate::agents::AutonomousResearchEngine::run_topic_update`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicUpdateReport {
    pub topics_table: String,
    pub target_end_date: String,
    pub topics_processed: u32,
    pub topics_updated: u32,
    pub topics_skipped: u32,
    pub topics_failed: u32,
    pub total_promoted: u64,
    pub results: Vec<TopicUpdateEntryReport>,
    pub total_duration_ms: u64,
}
