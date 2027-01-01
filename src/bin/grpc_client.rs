use ai::agents::resolve_provider_and_model;
use ai::config::AppConfig;
use ai::grpc::{
    AgentGrpcClient, AutonomousProgressEvent, AutonomousResearchRequest,
    AutonomousResearchResponse, ClientAuth, DeleteResearchTopicRequest, DeleteSkillRequest,
    ExecuteSurrealQlRequest, GetAutonomousResearchStatusRequest,
    GetAutonomousResearchStatusResponse, GetResearchTopicRequest, GetSkillRequest,
    GetTableInfoRequest, ListResearchRunsRequest, ListResearchTopicsRequest, ListSkillsRequest,
    ListTablesRequest, PopulateTableIntervalRequest, PopulateTableRequest, ResearchTopicMessage,
    RunManagerAgentRequest, RunManagerAgentResponse, RunResearchTopicUpdateRequest,
    RunResearchTopicUpdateResponse, UploadSkillRequest, UpsertResearchTopicRequest,
    VerifyResearchEntriesRequest, VerifyResearchEntriesResponse, connect_client_with_auth,
};
use clap::Parser;

#[derive(Parser, Debug)]
#[command(name = "grpc_client")]
#[command(about = "CLI client for Tonic gRPC Table Populator & SurrealDB Agent")]
struct Cli {
    /// gRPC server address
    #[arg(short, long, default_value = "http://127.0.0.1:50051")]
    addr: String,

    /// Admin password for Basic Auth (can also be set via ADMIN_PASSWORD env var)
    #[arg(short = 'P', long = "password")]
    password: Option<String>,

    /// Admin username for Basic Auth (defaults to "admin", can also be set via ADMIN_USER / GRPC_ADMIN_USER env var)
    #[arg(short = 'u', long = "user")]
    user: Option<String>,

    /// OAuth 2.0 Bearer token (can also be set via OAUTH_TOKEN or BEARER_TOKEN env var)
    #[arg(short = 'T', long = "token")]
    token: Option<String>,

    /// Target SurrealDB table name (optional in --manager mode)
    #[arg(short, long)]
    table: Option<String>,

    /// Prompt for structured extraction, or objective when --manager is set
    #[arg(short, long)]
    prompt: Option<String>,

    /// Optional SurrealQL DDL statements (e.g. "DEFINE TABLE ... SCHEMAFULL; DEFINE FIELD ...")
    #[arg(short = 'd', long)]
    ddl: Option<String>,

    /// Optional namespace override
    #[arg(short = 'n', long)]
    namespace: Option<String>,

    /// Optional database override
    #[arg(long)]
    database: Option<String>,

    /// List all defined tables in SurrealDB
    #[arg(short = 'l', long)]
    list_tables: bool,

    /// Get schema and prompt comment for a specific table
    #[arg(short = 'i', long)]
    info: Option<String>,

    /// Optional LLM provider override: "gemini", "qwen", "local1", "local2"
    #[arg(long = "provider")]
    provider: Option<String>,

    /// S3 connection name configured in config.toml (e.g. "default", "archive")
    #[arg(long = "s3-connection")]
    s3_connection: Option<String>,

    /// S3 URIs (e.g. "s3://my-bucket/reports/2026-10-18.csv") or object keys to fetch and supply to the agent
    #[arg(short = 'f', long = "file")]
    files: Vec<String>,

    /// Optional fallback S3 bucket override
    #[arg(long = "s3-bucket")]
    s3_bucket: Option<String>,

    /// Optional provider base URL override (e.g. for Qwen / DashScope compatible mode or coding plan)
    #[arg(long = "base-url")]
    base_url: Option<String>,

    /// Optional model override
    #[arg(short = 'm', long)]
    model: Option<String>,

    /// Ordered fallback LLM models to try when the primary model hits quota/rate limit (comma-separated or repeated)
    #[arg(
        long = "fallback-models",
        visible_aliases = ["fallback-model", "fall-back-models"],
        value_delimiter = ','
    )]
    pub fallback_models: Vec<String>,

    /// Optional fields to omit from model schema and DB payload (e.g. -O status -O crime_id)
    #[arg(short = 'O', long = "omit-field")]
    omit_fields: Vec<String>,

    /// Optional interval step for time iteration: "daily", "weekly", "monthly", "yearly"
    #[arg(short = 'I', long)]
    interval: Option<String>,

    /// Start date for interval stepping (e.g. "2000-01" or "2000-01-01")
    #[arg(long)]
    start_date: Option<String>,

    /// End date for interval stepping (e.g. "2000-12" or "2000-12-31")
    #[arg(long)]
    end_date: Option<String>,

    /// Optional thinking level: "minimal", "low", "medium", "high"
    #[arg(long = "thinking-level")]
    thinking_level: Option<String>,

    /// External search provider selection: "exa" ("exa.ai"), "octen" ("octen.ai"), "both" ("all"), or "none"
    #[arg(long = "tool-search")]
    tool_search: Option<String>,

    /// Optional generic API key override for the selected tool_search provider
    #[arg(long = "tool-search-api-key")]
    tool_search_api_key: Option<String>,

    /// Enable Exa.ai research tools (exa_search and exa_get_contents) for the agent
    #[arg(long = "exa")]
    exa: bool,

    /// Optional Exa.ai API key override (can also be set via EXA_API_KEY or config.toml)
    #[arg(long = "exa-api-key")]
    exa_api_key: Option<String>,

    /// Enable Octen.ai research tools (octen_search and octen_extract) for the agent
    #[arg(long = "octen")]
    octen: bool,

    /// Optional Octen.ai API key override (can also be set via OCTEN_API_KEY or config.toml)
    #[arg(long = "octen-api-key")]
    octen_api_key: Option<String>,

    /// Run ManagerAgent orchestration (RunManagerAgent RPC) instead of single-agent table population
    #[arg(long = "manager")]
    manager: bool,

    /// Maximum total sub-agent spawns allowed per ManagerAgent run
    #[arg(long = "max-spawns")]
    max_spawns: Option<u32>,

    /// Maximum parallel sub-agents executed concurrently by ManagerAgent (or steps in interval runs)
    #[arg(long = "max-parallel")]
    max_parallel: Option<u32>,

    /// Maximum independent topics executed concurrently by --run-topic-update
    #[arg(long = "max-parallel-topics")]
    max_parallel_topics: Option<u32>,

    /// Maximum tool-calling turns allowed for the ManagerAgent orchestrator
    #[arg(long = "max-manager-turns")]
    max_manager_turns: Option<u32>,

    /// Comma-separated or repeated subset of specialized roles enabled for ManagerAgent
    #[arg(long = "roles", value_delimiter = ',')]
    roles: Vec<String>,

    /// Enable MCP tool integration (e.g. solid-api SurrealDB schema/CRUD tools) for ManagerAgent
    #[arg(long = "enable-mcp")]
    enable_mcp: bool,

    /// Optional MCP Streamable HTTP server URL override (e.g. http://127.0.0.1:50052/mcp)
    #[arg(long = "mcp-url")]
    mcp_url: Option<String>,

    /// Optional MCP Basic Auth username override
    #[arg(long = "mcp-user")]
    mcp_user: Option<String>,

    /// Optional MCP Basic Auth password override
    #[arg(long = "mcp-password")]
    mcp_password: Option<String>,

    /// Optional MCP Bearer token override
    #[arg(long = "mcp-bearer-token")]
    mcp_bearer_token: Option<String>,

    /// Optional comma-separated or repeated MCP tool allowlist override
    #[arg(long = "mcp-allowed-tools", value_delimiter = ',')]
    mcp_allowed_tools: Vec<String>,

    /// Optional target SurrealDB database name hint for MCP research-to-DB workflows
    #[arg(long = "target-database")]
    target_database: Option<String>,

    /// Enable keyless scientific literature tools (alphaXiv, OpenAlex, bioRxiv, PubMed)
    #[arg(long = "literature")]
    literature: bool,

    /// Enable persistent SurrealDB research ledger for this ManagerAgent run
    #[arg(long = "enable-ledger")]
    enable_ledger: bool,

    /// Disable programmatic EvidenceLedger URL verification
    #[arg(long = "no-verify-citations")]
    no_verify_citations: bool,

    /// Enable unbiased fresh-eyes reviewer gate on ManagerAgent run
    #[arg(long = "fresh-eyes")]
    fresh_eyes: bool,

    /// Optional cross-provider override for Reviewer / FactChecker roles
    #[arg(long = "audit-provider")]
    audit_provider: Option<String>,

    /// Optional model override for Reviewer / FactChecker roles
    #[arg(long = "audit-model")]
    audit_model: Option<String>,

    /// Optional run-level timeout in seconds for ManagerAgent
    #[arg(long = "timeout-secs")]
    timeout_secs: Option<u64>,

    /// Maximum inline byte size for spawned sub-agent outputs (full output readable via read_spawn_output)
    #[arg(long = "max-spawn-output-bytes")]
    max_spawn_output_bytes: Option<u32>,

    /// Database-backed skill names to preload into ManagerAgent preamble (repeatable or comma-separated)
    #[arg(long = "skill", value_delimiter = ',')]
    skills: Vec<String>,

    /// Upload a local SKILL.md file into SurrealDB (`_agent_skills`) via UploadSkill RPC
    #[arg(long = "upload-skill")]
    upload_skill: Option<std::path::PathBuf>,

    /// Optional skill name override for --upload-skill (defaults to YAML frontmatter `name:`)
    #[arg(long = "skill-name")]
    skill_name: Option<String>,

    /// Optional skill description override for --upload-skill (defaults to YAML frontmatter `description:`)
    #[arg(long = "skill-description")]
    skill_description: Option<String>,

    /// Optional tags for --upload-skill (repeatable or comma-separated)
    #[arg(long = "skill-tag", value_delimiter = ',')]
    skill_tags: Vec<String>,

    /// Optional source URL metadata for --upload-skill
    #[arg(long = "skill-source-url")]
    skill_source_url: Option<String>,

    /// Upload the skill as disabled
    #[arg(long = "skill-disabled")]
    skill_disabled: bool,

    /// List agent skills stored in SurrealDB (`_agent_skills`)
    #[arg(long = "list-skills")]
    list_skills: bool,

    /// Retrieve a single agent skill by name from SurrealDB (`_agent_skills`)
    #[arg(long = "get-skill")]
    get_skill: Option<String>,

    /// Delete an agent skill by name from SurrealDB (`_agent_skills`)
    #[arg(long = "delete-skill")]
    delete_skill: Option<String>,

    /// List recent research runs and dead ends from the SurrealDB research ledger
    #[arg(long = "list-research-runs")]
    list_research_runs: bool,

    /// Run autonomous goal-driven multi-round research (RunAutonomousResearch / Stream)
    #[arg(long = "autonomous")]
    autonomous: bool,

    /// User-defined topic slug loaded from or persisted to --topics-table (default `_autonomous_research_topics`)
    #[arg(long = "topic")]
    topic: Option<String>,

    /// SurrealDB registry table name for persistent research topic definitions (default `_autonomous_research_topics`)
    #[arg(long = "topics-table")]
    topics_table: Option<String>,

    /// Domain discovery guidance injected into autonomous discovery prompts and saved with the topic
    #[arg(long = "discovery-guidance")]
    discovery_guidance: Option<String>,

    /// Evaluation criterion for autonomous research or topic upsert (repeatable)
    #[arg(long = "evaluation-criteria")]
    evaluation_criteria: Vec<String>,

    /// Enrichment objective for autonomous research or topic upsert (repeatable)
    #[arg(long = "enrichment-objective")]
    enrichment_objectives: Vec<String>,

    /// Persist the resolved topic definition into --topics-table during --autonomous runs
    #[arg(long = "save-topic", conflicts_with = "no_save_topic")]
    save_topic: bool,

    /// Do not persist the topic definition into --topics-table during --autonomous runs
    #[arg(long = "no-save-topic", conflicts_with = "save_topic")]
    no_save_topic: bool,

    /// Insert or update a research topic definition in --topics-table (UpsertResearchTopic RPC)
    #[arg(long = "upsert-topic")]
    upsert_topic: bool,

    /// List research topics stored in --topics-table (ListResearchTopics RPC)
    #[arg(long = "list-topics")]
    list_topics: bool,

    /// Retrieve a single research topic definition by slug (GetResearchTopic RPC)
    #[arg(long = "get-topic")]
    get_topic: Option<String>,

    /// Delete a research topic definition by slug (DeleteResearchTopic RPC)
    #[arg(long = "delete-topic")]
    delete_topic: Option<String>,

    /// Run incremental autonomous updates for --topic or --all-topics (RunResearchTopicUpdate RPC)
    #[arg(long = "run-topic-update")]
    run_topic_update: bool,

    /// Update all enabled topics in --topics-table when running --run-topic-update
    #[arg(long = "all-topics")]
    all_topics: bool,

    /// Target inclusive end date (e.g. "2026-12-31") for --run-topic-update
    #[arg(long = "target-end-date")]
    target_end_date: Option<String>,

    /// Number of overlap days before the previous watermark for --run-topic-update
    #[arg(long = "overlap-days")]
    overlap_days: Option<u32>,

    /// Re-run incremental update even when the topic watermark already covers --target-end-date
    #[arg(long = "force-rerun")]
    force_rerun: bool,

    /// Staging candidates table name for autonomous research (defaults to <table_name>_candidates)
    #[arg(long = "candidates-table")]
    candidates_table: Option<String>,

    /// Goal state checkpoint table name for autonomous research (defaults to <table_name>_goal_state)
    #[arg(long = "state-table")]
    state_table: Option<String>,

    /// Maximum number of autonomous research rounds
    #[arg(long = "max-rounds")]
    max_rounds: Option<u32>,

    /// Maximum sub-agent spawns per autonomous research round
    #[arg(long = "max-spawns-per-round")]
    max_spawns_per_round: Option<u32>,

    /// Maximum total sub-agent spawns across an autonomous research run
    #[arg(long = "max-total-spawns")]
    max_total_spawns: Option<u32>,

    /// Target number of work slices processed per autonomous research round
    #[arg(long = "slices-per-round")]
    slices_per_round: Option<u32>,

    /// Minimum credibility score (0.0 to 1.0) required for autonomous promotion
    #[arg(long = "min-credibility")]
    min_credibility: Option<f64>,

    /// Resume a previously checkpointed autonomous research goal by ID
    #[arg(long = "resume-goal-id")]
    resume_goal_id: Option<String>,

    /// Clean up staging rows for the goal after convergence
    #[arg(long = "cleanup-temp-tables")]
    cleanup_temp_tables: bool,

    /// Fetch persisted checkpoint status and work slices for an autonomous goal ID
    #[arg(long = "autonomous-status")]
    autonomous_status: Option<String>,

    /// Batch verify or re-verify existing entries in --table (VerifyResearchEntries RPC)
    #[arg(long = "verify-entries")]
    verify_entries: bool,

    /// Verify only entries that have not been verified yet (--verify-entries)
    #[arg(long = "unverified-only")]
    unverified_only: bool,

    /// Re-verify entries whose last_verified_at is older than N days (--verify-entries)
    #[arg(long = "reverify-older-than-days")]
    reverify_older_than_days: Option<u32>,

    /// Allow the verifier to fill missing/updated fields on existing records (--verify-entries)
    #[arg(long = "allow-record-enrichment")]
    allow_record_enrichment: bool,

    /// Stream progress events live (used with --autonomous)
    #[arg(long = "stream")]
    stream: bool,

    /// Execute arbitrary SurrealQL query
    #[arg(short = 'q', long)]
    query: Option<String>,
}

struct ResolvedSearchFlags {
    has_tool_search: bool,
    use_exa: bool,
    use_octen: bool,
    enable_exa: Option<bool>,
    enable_octen: Option<bool>,
}

fn non_empty_trimmed(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn first_trimmed_env(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| {
        std::env::var(k)
            .ok()
            .and_then(|v| non_empty_trimmed(Some(&v)))
    })
}

fn parse_role_list(items: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for item in items {
        for part in item.split(',') {
            let trimmed = part.trim();
            if !trimmed.is_empty() && seen.insert(trimmed.to_ascii_lowercase()) {
                out.push(trimmed.to_string());
            }
        }
    }
    out
}

fn resolve_client_auth(cli: &Cli, config: &AppConfig) -> Option<ClientAuth> {
    if let Some(token) = non_empty_trimmed(cli.token.as_deref())
        .or_else(|| first_trimmed_env(&["OAUTH_TOKEN", "BEARER_TOKEN"]))
    {
        return Some(ClientAuth::Bearer(token));
    }

    let pass = non_empty_trimmed(cli.password.as_deref())
        .or_else(|| non_empty_trimmed(config.grpc.auth.admin_password.as_deref()))
        .or_else(|| first_trimmed_env(&["ADMIN_PASSWORD", "GRPC_ADMIN_PASSWORD"]));

    pass.map(|pass| {
        let user = non_empty_trimmed(cli.user.as_deref())
            .or_else(|| first_trimmed_env(&["ADMIN_USER", "GRPC_ADMIN_USER"]))
            .or_else(|| non_empty_trimmed(Some(&config.grpc.auth.admin_user)))
            .unwrap_or_else(|| "admin".to_string());
        ClientAuth::Basic { user, pass }
    })
}

fn resolve_search_flags(cli: &Cli) -> ResolvedSearchFlags {
    let has_tool_search = non_empty_trimmed(cli.tool_search.as_deref()).is_some();
    let use_exa = cli.exa || non_empty_trimmed(cli.exa_api_key.as_deref()).is_some();
    let use_octen = cli.octen || non_empty_trimmed(cli.octen_api_key.as_deref()).is_some();
    ResolvedSearchFlags {
        has_tool_search,
        use_exa,
        use_octen,
        enable_exa: use_exa.then_some(true),
        enable_octen: use_octen.then_some(true),
    }
}

struct RunBannerContext<'a> {
    target_ns: &'a str,
    target_db: &'a str,
    effective_provider: &'a str,
    effective_model: &'a str,
    cli: &'a Cli,
    search_flags: &'a ResolvedSearchFlags,
    fallback_models: &'a [String],
}

impl RunBannerContext<'_> {
    fn print_banner(&self, title: &str, table: Option<&str>) {
        println!("=== {title} ===");
        println!("Target Namespace: {}", self.target_ns);
        println!("Target Database: {}", self.target_db);
        if let Some(tbl) = table {
            println!("Target Table: {tbl}");
        }
        println!("Provider: {}", self.effective_provider);
        println!("Model: {}", self.effective_model);
        if let Some(ref bu) = self.cli.base_url {
            println!("Base URL: {bu}");
        }
        if !self.cli.omit_fields.is_empty() {
            println!("Omit Fields: {:?}", self.cli.omit_fields);
        }
        if let Some(ref tl) = self.cli.thinking_level {
            println!("Thinking Level: {tl}");
        }
        if let Some(ref ddl) = self.cli.ddl {
            println!("Provided DDL: {ddl}");
        }
        if !self.cli.files.is_empty() {
            if let Some(ref conn) = self.cli.s3_connection {
                println!("S3 Connection: {conn}");
            }
            if let Some(ref bucket) = self.cli.s3_bucket {
                println!("S3 Bucket: {bucket}");
            }
            println!("S3 Files ({}): {:?}", self.cli.files.len(), self.cli.files);
        }
        if let Some(ts) = non_empty_trimmed(self.cli.tool_search.as_deref()) {
            println!("Tool Search: {ts}");
        }
        if self.search_flags.use_exa {
            println!("Exa.ai Research Tools: ENABLED");
        }
        if self.search_flags.use_octen {
            println!("Octen.ai Research Tools: ENABLED");
        }
        if !self.fallback_models.is_empty() {
            println!("Fallback Models: {:?}", self.fallback_models);
        }
    }
}

fn summarize_text(text: &str, max_chars: usize) -> String {
    let normalized = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.chars().count() <= max_chars {
        normalized
    } else {
        let truncated: String = normalized.chars().take(max_chars).collect();
        format!("{truncated}...")
    }
}

fn print_manager_response(resp: &RunManagerAgentResponse) {
    println!("\n=== Manager Agent Response ===");
    println!("Success: {}", resp.success);
    println!("Manager Model: {}", resp.manager_model);
    println!("Total Duration: {} ms", resp.total_duration_ms);
    println!("Message: {}", resp.message);
    println!("Spawned Role Runs ({}):", resp.spawned_runs.len());
    for run in &resp.spawned_runs {
        let model_label = match (run.provider.trim(), run.model_used.trim()) {
            ("", "") => "unknown".to_string(),
            ("", m) => m.to_string(),
            (p, "") => p.to_string(),
            (p, m) => format!("{p}/{m}"),
        };
        let detail = if run.success {
            summarize_text(&run.output, 200)
        } else {
            run.error
                .as_deref()
                .map(|e| format!("error: {e}"))
                .unwrap_or_else(|| "error: unknown failure".to_string())
        };
        println!(
            "  - [#{}] role={} ({}) duration={}ms success={} | {}",
            run.spawn_id, run.role, model_label, run.duration_ms, run.success, detail
        );
    }
    if let Some(ref tbl) = resp.table_name {
        println!("\nTable: {tbl}");
        println!("Records Inserted: {}", resp.records_count);
        println!("Inserted Records Data:\n{}", resp.data_json);
    }
    if !resp.verified_sources.is_empty() {
        println!("Verified Sources ({}):", resp.verified_sources.len());
        for s in &resp.verified_sources {
            println!("  - {s}");
        }
    }
    if !resp.unverified_sources.is_empty() {
        println!(
            "Dropped Unverified Sources ({}):",
            resp.unverified_sources.len()
        );
        for s in &resp.unverified_sources {
            println!("  - {s}");
        }
    }
    if let Some(ref verdict) = resp.fresh_eyes_verdict {
        println!(
            "Fresh-Eyes Review: {verdict}{}",
            resp.fresh_eyes_summary
                .as_deref()
                .map(|s| format!(" — {s}"))
                .unwrap_or_default()
        );
    }
    if let Some(ref rid) = resp.ledger_run_id {
        println!("Ledger Run ID: {rid}");
    }
    println!("\nFinal Response:\n{}", resp.final_response);
}

fn build_manager_request(
    cli: &Cli,
    search_flags: &ResolvedSearchFlags,
    fallback_models: Vec<String>,
) -> Result<RunManagerAgentRequest, Box<dyn std::error::Error>> {
    if cli.interval.is_some() {
        return Err("--manager cannot be combined with --interval".into());
    }

    let objective = non_empty_trimmed(cli.prompt.as_deref()).unwrap_or_default();
    let has_files = !cli.files.is_empty();
    if objective.is_empty() && !has_files {
        return Err("--prompt or --file is required when --manager is set".into());
    }

    let enabled_roles = parse_role_list(&cli.roles);
    let table_name = non_empty_trimmed(cli.table.as_deref());

    Ok(RunManagerAgentRequest {
        objective,
        provider: cli.provider.clone(),
        model: cli.model.clone(),
        temperature: None,
        preamble: None,
        enable_grounding: if has_files { None } else { Some(true) },
        thinking_level: cli.thinking_level.clone(),
        base_url: cli.base_url.clone(),
        s3_connection: cli.s3_connection.clone(),
        file_names: cli.files.clone(),
        s3_bucket: cli.s3_bucket.clone(),
        exa_api_key: cli.exa_api_key.clone(),
        enable_exa: search_flags.enable_exa,
        tool_search: cli.tool_search.clone(),
        tool_search_api_key: cli.tool_search_api_key.clone(),
        octen_api_key: cli.octen_api_key.clone(),
        enable_octen: search_flags.enable_octen,
        fallback_models,
        max_spawns: cli.max_spawns,
        max_parallel: cli.max_parallel,
        max_manager_turns: cli.max_manager_turns,
        enabled_roles,
        custom_roles: Vec::new(),
        table_name,
        namespace: cli.namespace.clone(),
        database: cli.database.clone(),
        define_table_sql: cli.ddl.clone(),
        omit_fields: cli.omit_fields.clone(),
        enable_mcp: (cli.enable_mcp || non_empty_trimmed(cli.mcp_url.as_deref()).is_some())
            .then_some(true),
        mcp_server_url: non_empty_trimmed(cli.mcp_url.as_deref()),
        mcp_auth_username: non_empty_trimmed(cli.mcp_user.as_deref()),
        mcp_auth_password: non_empty_trimmed(cli.mcp_password.as_deref()),
        mcp_bearer_token: non_empty_trimmed(cli.mcp_bearer_token.as_deref()),
        mcp_allowed_tools: parse_role_list(&cli.mcp_allowed_tools),
        target_database: non_empty_trimmed(cli.target_database.as_deref()),
        enable_literature: cli.literature.then_some(true),
        enable_ledger: cli.enable_ledger.then_some(true),
        verify_citations: cli.no_verify_citations.then_some(false),
        fresh_eyes_review: cli.fresh_eyes.then_some(true),
        audit_provider: non_empty_trimmed(cli.audit_provider.as_deref()),
        audit_model: non_empty_trimmed(cli.audit_model.as_deref()),
        timeout_secs: cli.timeout_secs,
        skills: parse_role_list(&cli.skills),
        max_spawn_output_bytes: cli.max_spawn_output_bytes,
    })
}

fn resolve_save_topic_flag(cli: &Cli) -> Option<bool> {
    if cli.save_topic {
        Some(true)
    } else if cli.no_save_topic {
        Some(false)
    } else {
        None
    }
}

fn build_autonomous_request(
    cli: &Cli,
    search_flags: &ResolvedSearchFlags,
    fallback_models: Vec<String>,
) -> Result<AutonomousResearchRequest, Box<dyn std::error::Error>> {
    let topic = non_empty_trimmed(cli.topic.as_deref());
    let result_table = non_empty_trimmed(cli.table.as_deref()).unwrap_or_default();
    if result_table.is_empty() && topic.is_none() {
        return Err("--table or --topic is required with --autonomous".into());
    }
    let goal = non_empty_trimmed(cli.prompt.as_deref()).unwrap_or_default();
    let resume_goal_id = non_empty_trimmed(cli.resume_goal_id.as_deref());
    let has_files = !cli.files.is_empty();
    if goal.is_empty() && topic.is_none() && resume_goal_id.is_none() && !has_files {
        return Err(
            "--prompt, --topic, --resume-goal-id, or --file is required when --autonomous is set"
                .into(),
        );
    }

    Ok(AutonomousResearchRequest {
        goal,
        result_table,
        candidates_table: non_empty_trimmed(cli.candidates_table.as_deref()),
        state_table: non_empty_trimmed(cli.state_table.as_deref()),
        topic,
        namespace: cli.namespace.clone(),
        database: cli.database.clone(),
        result_table_ddl: cli.ddl.clone(),
        candidates_table_ddl: None,
        state_table_ddl: None,
        omit_fields: cli.omit_fields.clone(),
        auto_define_verification_fields: None,
        cleanup_temp_tables: cli.cleanup_temp_tables.then_some(true),
        resume_goal_id,
        start_date: non_empty_trimmed(cli.start_date.as_deref()),
        end_date: non_empty_trimmed(cli.end_date.as_deref()),
        interval: non_empty_trimmed(cli.interval.as_deref()),
        region: None,
        evaluation_criteria: cli
            .evaluation_criteria
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        enrichment_objectives: cli
            .enrichment_objectives
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        max_rounds: cli.max_rounds,
        max_spawns_per_round: cli.max_spawns_per_round,
        max_total_spawns: cli.max_total_spawns,
        max_parallel: cli.max_parallel,
        slices_per_round: cli.slices_per_round,
        max_zero_yield_rounds: None,
        min_records_target: None,
        min_credibility_score: cli.min_credibility,
        require_verification: None,
        enable_enrichment: None,
        fresh_eyes_judge: cli.fresh_eyes.then_some(true),
        provider: cli.provider.clone(),
        model: cli.model.clone(),
        temperature: None,
        preamble: None,
        enable_grounding: if has_files { None } else { Some(true) },
        thinking_level: cli.thinking_level.clone(),
        base_url: cli.base_url.clone(),
        fallback_models,
        audit_provider: non_empty_trimmed(cli.audit_provider.as_deref()),
        audit_model: non_empty_trimmed(cli.audit_model.as_deref()),
        s3_connection: cli.s3_connection.clone(),
        file_names: cli.files.clone(),
        s3_bucket: cli.s3_bucket.clone(),
        exa_api_key: cli.exa_api_key.clone(),
        enable_exa: search_flags.enable_exa,
        tool_search: cli.tool_search.clone(),
        tool_search_api_key: cli.tool_search_api_key.clone(),
        octen_api_key: cli.octen_api_key.clone(),
        enable_octen: search_flags.enable_octen,
        enable_literature: cli.literature.then_some(true),
        enable_mcp: (cli.enable_mcp || non_empty_trimmed(cli.mcp_url.as_deref()).is_some())
            .then_some(true),
        mcp_server_url: non_empty_trimmed(cli.mcp_url.as_deref()),
        mcp_auth_username: non_empty_trimmed(cli.mcp_user.as_deref()),
        mcp_auth_password: non_empty_trimmed(cli.mcp_password.as_deref()),
        mcp_bearer_token: non_empty_trimmed(cli.mcp_bearer_token.as_deref()),
        mcp_allowed_tools: parse_role_list(&cli.mcp_allowed_tools),
        target_database: non_empty_trimmed(cli.target_database.as_deref()),
        enable_ledger: cli.enable_ledger.then_some(true),
        verify_citations: cli.no_verify_citations.then_some(false),
        timeout_secs: cli.timeout_secs,
        skills: parse_role_list(&cli.skills),
        custom_roles: Vec::new(),
        topics_table: non_empty_trimmed(cli.topics_table.as_deref()),
        save_topic: resolve_save_topic_flag(cli),
        description: None,
        discovery_guidance: non_empty_trimmed(cli.discovery_guidance.as_deref()),
        recommended_result_fields: Vec::new(),
        topic_enabled: None,
    })
}

fn build_upsert_topic_request(
    cli: &Cli,
) -> Result<UpsertResearchTopicRequest, Box<dyn std::error::Error>> {
    let topic =
        non_empty_trimmed(cli.topic.as_deref()).ok_or("--topic is required with --upsert-topic")?;
    let goal = non_empty_trimmed(cli.prompt.as_deref())
        .ok_or("--prompt is required with --upsert-topic")?;
    let result_table =
        non_empty_trimmed(cli.table.as_deref()).ok_or("--table is required with --upsert-topic")?;

    Ok(UpsertResearchTopicRequest {
        topic,
        goal,
        result_table,
        topics_table: non_empty_trimmed(cli.topics_table.as_deref()),
        description: None,
        candidates_table: non_empty_trimmed(cli.candidates_table.as_deref()),
        state_table: non_empty_trimmed(cli.state_table.as_deref()),
        result_table_ddl: cli.ddl.clone(),
        candidates_table_ddl: None,
        state_table_ddl: None,
        omit_fields: cli.omit_fields.clone(),
        discovery_guidance: non_empty_trimmed(cli.discovery_guidance.as_deref()),
        evaluation_criteria: cli
            .evaluation_criteria
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        enrichment_objectives: cli
            .enrichment_objectives
            .iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        recommended_result_fields: Vec::new(),
        region: None,
        default_interval: non_empty_trimmed(cli.interval.as_deref()),
        min_credibility_score: cli.min_credibility,
        require_verification: None,
        enable_enrichment: None,
        auto_define_verification_fields: None,
        enabled: Some(true),
        initial_start_date: non_empty_trimmed(cli.start_date.as_deref()),
        last_covered_date: non_empty_trimmed(cli.end_date.as_deref()),
        namespace: cli.namespace.clone(),
        database: cli.database.clone(),
    })
}

fn build_topic_update_request(
    cli: &Cli,
    search_flags: &ResolvedSearchFlags,
    fallback_models: Vec<String>,
) -> Result<RunResearchTopicUpdateRequest, Box<dyn std::error::Error>> {
    let topics: Vec<String> = non_empty_trimmed(cli.topic.as_deref())
        .map(|t| vec![t])
        .unwrap_or_default();
    if topics.is_empty() && !cli.all_topics {
        return Err("--topic or --all-topics is required with --run-topic-update".into());
    }

    Ok(RunResearchTopicUpdateRequest {
        topics,
        run_all_enabled: cli.all_topics.then_some(true),
        topics_table: non_empty_trimmed(cli.topics_table.as_deref()),
        namespace: cli.namespace.clone(),
        database: cli.database.clone(),
        target_end_date: non_empty_trimmed(cli.target_end_date.as_deref())
            .or_else(|| non_empty_trimmed(cli.end_date.as_deref())),
        fallback_start_date: non_empty_trimmed(cli.start_date.as_deref()),
        overlap_days: cli.overlap_days,
        force_rerun: cli.force_rerun.then_some(true),
        interval: non_empty_trimmed(cli.interval.as_deref()),
        max_rounds: cli.max_rounds,
        max_spawns_per_round: cli.max_spawns_per_round,
        max_total_spawns: cli.max_total_spawns,
        max_parallel: cli.max_parallel,
        slices_per_round: cli.slices_per_round,
        max_zero_yield_rounds: None,
        min_credibility_score: cli.min_credibility,
        require_verification: None,
        enable_enrichment: None,
        fresh_eyes_judge: cli.fresh_eyes.then_some(true),
        provider: cli.provider.clone(),
        model: cli.model.clone(),
        temperature: None,
        preamble: None,
        enable_grounding: Some(true),
        thinking_level: cli.thinking_level.clone(),
        base_url: cli.base_url.clone(),
        fallback_models,
        audit_provider: non_empty_trimmed(cli.audit_provider.as_deref()),
        audit_model: non_empty_trimmed(cli.audit_model.as_deref()),
        exa_api_key: cli.exa_api_key.clone(),
        enable_exa: search_flags.enable_exa,
        tool_search: cli.tool_search.clone(),
        tool_search_api_key: cli.tool_search_api_key.clone(),
        octen_api_key: cli.octen_api_key.clone(),
        enable_octen: search_flags.enable_octen,
        enable_literature: cli.literature.then_some(true),
        enable_ledger: cli.enable_ledger.then_some(true),
        verify_citations: cli.no_verify_citations.then_some(false),
        timeout_secs: cli.timeout_secs,
        skills: parse_role_list(&cli.skills),
        custom_roles: Vec::new(),
        max_parallel_topics: cli.max_parallel_topics,
    })
}

fn build_autonomous_status_request(
    cli: &Cli,
    goal_id: &str,
) -> Result<GetAutonomousResearchStatusRequest, Box<dyn std::error::Error>> {
    let state_table = non_empty_trimmed(cli.state_table.as_deref()).unwrap_or_default();
    let result_table = non_empty_trimmed(cli.table.as_deref());
    if state_table.is_empty() && result_table.is_none() {
        return Err("--state-table or --table is required with --autonomous-status".into());
    }
    Ok(GetAutonomousResearchStatusRequest {
        goal_id: goal_id.trim().to_string(),
        state_table,
        result_table,
        namespace: cli.namespace.clone(),
        database: cli.database.clone(),
    })
}

fn build_verify_entries_request(
    cli: &Cli,
    search_flags: &ResolvedSearchFlags,
    fallback_models: Vec<String>,
) -> Result<VerifyResearchEntriesRequest, Box<dyn std::error::Error>> {
    let result_table = non_empty_trimmed(cli.table.as_deref())
        .ok_or("--table is required with --verify-entries")?;
    Ok(VerifyResearchEntriesRequest {
        result_table,
        namespace: cli.namespace.clone(),
        database: cli.database.clone(),
        record_ids: Vec::new(),
        unverified_only: cli.unverified_only.then_some(true),
        reverify_older_than_days: cli.reverify_older_than_days,
        status_filter: None,
        limit: None,
        max_parallel: cli.max_parallel,
        auto_define_verification_fields: None,
        allow_record_enrichment: cli.allow_record_enrichment.then_some(true),
        goal_context: non_empty_trimmed(cli.prompt.as_deref()),
        topic: non_empty_trimmed(cli.topic.as_deref()),
        verification_criteria: Vec::new(),
        provider: cli.provider.clone(),
        model: cli.model.clone(),
        temperature: None,
        preamble: None,
        enable_grounding: Some(true),
        thinking_level: cli.thinking_level.clone(),
        base_url: cli.base_url.clone(),
        fallback_models,
        audit_provider: non_empty_trimmed(cli.audit_provider.as_deref()),
        audit_model: non_empty_trimmed(cli.audit_model.as_deref()),
        exa_api_key: cli.exa_api_key.clone(),
        enable_exa: search_flags.enable_exa,
        tool_search: cli.tool_search.clone(),
        tool_search_api_key: cli.tool_search_api_key.clone(),
        octen_api_key: cli.octen_api_key.clone(),
        enable_octen: search_flags.enable_octen,
        enable_literature: cli.literature.then_some(true),
        verify_citations: cli.no_verify_citations.then_some(false),
    })
}

fn print_autonomous_response(resp: &AutonomousResearchResponse) {
    println!("\n=== Autonomous Research Response ===");
    println!("Success: {} | Status: {}", resp.success, resp.status);
    println!("Goal ID: {}", resp.goal_id);
    println!("Topic: {}", resp.topic);
    println!(
        "Tables: result='{}', candidates='{}', state='{}'",
        resp.result_table, resp.candidates_table, resp.state_table
    );
    println!(
        "Rounds Completed: {} | Spawns Used: {} | Duration: {} ms",
        resp.rounds_completed, resp.total_spawns_used, resp.total_duration_ms
    );
    println!(
        "Totals: discovered={}, evaluated={}, enriched={}, verified={}, promoted={}, rejected={}",
        resp.total_discovered,
        resp.total_evaluated,
        resp.total_enriched,
        resp.total_verified,
        resp.total_promoted,
        resp.total_rejected
    );
    println!("Stop Reason: {}", resp.stop_reason);
    println!("Message: {}", resp.message);
    if let Some(ref lid) = resp.ledger_run_id {
        println!("Ledger Run ID: {lid}");
    }
    if !resp.rounds.is_empty() {
        println!("\nRounds ({}):", resp.rounds.len());
        for r in &resp.rounds {
            println!(
                "  - Round {}: slices={}, disc={}, dup={}, eval={}, enr={}, ver={}, prom={}, rej={}, spawns={}, judge={} ({} ms) | {}",
                r.round,
                r.slices_processed,
                r.candidates_discovered,
                r.duplicates_merged,
                r.candidates_evaluated,
                r.candidates_enriched,
                r.records_verified,
                r.records_promoted,
                r.records_rejected,
                r.spawns_used,
                r.judge_verdict,
                r.duration_ms,
                summarize_text(&r.judge_summary, 140)
            );
        }
    }
    if !resp.verified_sources.is_empty() {
        println!("\nVerified Sources ({}):", resp.verified_sources.len());
        for s in &resp.verified_sources {
            println!("  - {s}");
        }
    }
    if !resp.unverified_sources.is_empty() {
        println!(
            "\nDropped Unverified Sources ({}):",
            resp.unverified_sources.len()
        );
        for s in &resp.unverified_sources {
            println!("  - {s}");
        }
    }
    if !resp.result_data_json.is_empty() && resp.result_data_json != "[]" {
        println!("\nResult Records Preview:\n{}", resp.result_data_json);
    }
}

fn print_autonomous_event(evt: &AutonomousProgressEvent) {
    let mut extras = Vec::new();
    if let Some(ref sid) = evt.slice_id {
        extras.push(format!("slice={sid}"));
    }
    if let Some(ref cid) = evt.candidate_id {
        extras.push(format!("candidate={cid}"));
    }
    if let Some(ref rid) = evt.result_record_id {
        extras.push(format!("record={rid}"));
    }
    let extra_str = if extras.is_empty() {
        String::new()
    } else {
        format!(" [{}]", extras.join(", "))
    };
    println!(
        "[{} | round={} | {} | promoted={} spawns={}{}]: {}",
        evt.timestamp,
        evt.round,
        evt.event_type,
        evt.promoted_so_far,
        evt.spawns_used,
        extra_str,
        evt.message
    );
}

fn print_autonomous_status(resp: &GetAutonomousResearchStatusResponse) {
    println!("\n=== Autonomous Research Goal Status ===");
    if !resp.found {
        println!("Found: false | Goal ID: {}", resp.goal_id);
        println!("State Table: {}", resp.state_table);
        println!("Message: {}", resp.message);
        return;
    }
    println!("Found: true | Status: {}", resp.status);
    println!("Goal ID: {}", resp.goal_id);
    println!("Goal: {}", resp.goal);
    println!("Topic: {}", resp.topic);
    println!(
        "Tables: result='{}', candidates='{}', state='{}'",
        resp.result_table, resp.candidates_table, resp.state_table
    );
    println!(
        "Round: {}/{} | Spawns Used: {}",
        resp.current_round, resp.max_rounds, resp.total_spawns_used
    );
    println!(
        "Counts: discovered={}, evaluated={}, enriched={}, verified={}, promoted={}, rejected={}",
        resp.discovered_count,
        resp.evaluated_count,
        resp.enriched_count,
        resp.verified_count,
        resp.promoted_count,
        resp.rejected_count
    );
    if !resp.stop_reason.is_empty() {
        println!("Stop Reason: {}", resp.stop_reason);
    }
    println!(
        "Created: {} | Updated: {}",
        resp.created_at, resp.updated_at
    );
    if !resp.slices.is_empty() {
        println!("\nWork Slices ({}):", resp.slices.len());
        for s in &resp.slices {
            println!(
                "  - [{}] {} status={} attempts={} found={} focus={}",
                s.slice_id, s.label, s.status, s.attempts, s.candidates_found, s.query_focus
            );
            if let Some(ref err) = s.last_error {
                println!("      error: {err}");
            }
        }
    }
    if !resp.coverage_notes.is_empty() {
        println!("\nCoverage Notes:");
        for note in &resp.coverage_notes {
            println!("  - {note}");
        }
    }
    if !resp.dead_ends.is_empty() {
        println!("\nDead Ends:");
        for de in &resp.dead_ends {
            println!("  - {de}");
        }
    }
}

fn print_research_topic(t: &ResearchTopicMessage) {
    println!(
        "Topic: {} (enabled={}, total_runs={}, total_promoted={})",
        t.topic, t.enabled, t.total_runs, t.total_promoted_records
    );
    println!("  Goal: {}", t.goal);
    if !t.description.is_empty() {
        println!("  Description: {}", t.description);
    }
    println!(
        "  Tables: result='{}', candidates='{}', state='{}'",
        t.result_table, t.candidates_table, t.state_table
    );
    if let Some(ref g) = t.discovery_guidance {
        println!("  Discovery Guidance: {}", summarize_text(g, 200));
    }
    if !t.evaluation_criteria.is_empty() {
        println!("  Evaluation Criteria ({}):", t.evaluation_criteria.len());
        for c in &t.evaluation_criteria {
            println!("    - {c}");
        }
    }
    if !t.enrichment_objectives.is_empty() {
        println!(
            "  Enrichment Objectives ({}):",
            t.enrichment_objectives.len()
        );
        for o in &t.enrichment_objectives {
            println!("    - {o}");
        }
    }
    if !t.recommended_result_fields.is_empty() {
        println!("  Recommended Fields: {:?}", t.recommended_result_fields);
    }
    if t.initial_start_date.is_some() || t.last_covered_date.is_some() {
        println!(
            "  Dates: initial_start_date={:?}, last_covered_date={:?}",
            t.initial_start_date, t.last_covered_date
        );
    }
    if t.last_run_at.is_some() || t.last_run_status.is_some() {
        println!(
            "  Last Run: status={:?}, goal_id={:?}, at={:?}",
            t.last_run_status, t.last_goal_id, t.last_run_at
        );
    }
    println!("  Created: {} | Updated: {}", t.created_at, t.updated_at);
}

fn print_topic_update_response(resp: &RunResearchTopicUpdateResponse) {
    println!("\n=== Research Topic Update Response ===");
    println!(
        "Success: {} | Table: {} | Target End Date: {}",
        resp.success, resp.topics_table, resp.target_end_date
    );
    println!(
        "Processed: {} | updated={}, skipped={}, failed={}, total_promoted={}",
        resp.topics_processed,
        resp.topics_updated,
        resp.topics_skipped,
        resp.topics_failed,
        resp.total_promoted
    );
    println!("Total Duration: {} ms", resp.total_duration_ms);
    println!("Message: {}", resp.message);
    for r in &resp.results {
        println!(
            "  - {} -> '{}' | status={} skipped={} success={} window={:?}..{:?} covered={:?}->{:?} promoted={} rejected={} ({} ms) | {}",
            r.topic,
            r.result_table,
            r.status,
            r.skipped,
            r.success,
            r.window_start_date,
            r.window_end_date,
            r.previous_covered_date,
            r.new_covered_date,
            r.records_promoted,
            r.records_rejected,
            r.duration_ms,
            r.message
        );
    }
}

fn print_verify_entries_response(resp: &VerifyResearchEntriesResponse) {
    println!("\n=== Verify Research Entries Response ===");
    println!("Success: {} | Table: {}", resp.success, resp.result_table);
    println!(
        "Processed: {} | verified={}, partially_verified={}, disputed={}, unverifiable={}, failed={}",
        resp.total_processed,
        resp.verified_count,
        resp.partially_verified_count,
        resp.disputed_count,
        resp.unverifiable_count,
        resp.failed_count
    );
    println!("Total Duration: {} ms", resp.total_duration_ms);
    println!("Message: {}", resp.message);
    for e in &resp.entries {
        println!(
            "  - {} | verdict={} score={:.2} count={} db_updated={} success={} verified_at={}",
            e.record_id,
            e.verdict,
            e.credibility_score,
            e.verification_count,
            e.db_updated,
            e.success,
            e.verified_at
        );
        if !e.verification_dates.is_empty() {
            println!("      dates: {:?}", e.verification_dates);
        }
        if !e.explanation.is_empty() {
            println!("      explanation: {}", summarize_text(&e.explanation, 160));
        }
        if !e.sources.is_empty() {
            println!("      sources: {:?}", e.sources);
        }
        if let Some(ref err) = e.error {
            println!("      error: {err}");
        }
    }
}

async fn dispatch_populate_table(
    client: &mut AgentGrpcClient,
    req: PopulateTableRequest,
    flags: &ResolvedSearchFlags,
) -> Result<ai::grpc::PopulateTableResponse, tonic::Status> {
    if flags.has_tool_search {
        client.populate_table(req).await
    } else if flags.use_octen && !flags.use_exa {
        client.populate_table_octen(req).await
    } else if flags.use_exa && !flags.use_octen {
        client.populate_table_exa(req).await
    } else {
        client.populate_table(req).await
    }
    .map(|r| r.into_inner())
}

async fn dispatch_populate_table_interval(
    client: &mut AgentGrpcClient,
    req: PopulateTableIntervalRequest,
    flags: &ResolvedSearchFlags,
) -> Result<ai::grpc::PopulateTableIntervalResponse, tonic::Status> {
    if flags.has_tool_search {
        client.populate_table_interval(req).await
    } else if flags.use_octen && !flags.use_exa {
        client.populate_table_interval_octen(req).await
    } else if flags.use_exa && !flags.use_octen {
        client.populate_table_interval_exa(req).await
    } else {
        client.populate_table_interval(req).await
    }
    .map(|r| r.into_inner())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();
    let config = match AppConfig::load().await {
        Ok(cfg) => cfg,
        Err(err) => {
            tracing::warn!(
                error = %err,
                "Failed to load AppConfig in grpc_client; falling back to defaults"
            );
            AppConfig::default()
        }
    };

    let auth = resolve_client_auth(&cli, &config);

    println!("Connecting to gRPC server at {}...", cli.addr);
    if let Some(ref a) = auth {
        match a {
            ClientAuth::Basic { user, .. } => println!("Using Basic Authentication (user: {user})"),
            ClientAuth::Bearer(_) => println!("Using OAuth 2.0 Bearer Authentication"),
        }
    }
    let mut client = connect_client_with_auth(&cli.addr, auth).await?;
    println!("Connected successfully.\n");

    if let Some(skill_path) = &cli.upload_skill {
        let content = std::fs::read_to_string(skill_path)?;
        println!(
            "=== Uploading Agent Skill from {} ===",
            skill_path.display()
        );
        let resp = client
            .upload_skill(UploadSkillRequest {
                name: non_empty_trimmed(cli.skill_name.as_deref()),
                description: non_empty_trimmed(cli.skill_description.as_deref()),
                content,
                tags: parse_role_list(&cli.skill_tags),
                source_url: non_empty_trimmed(cli.skill_source_url.as_deref()),
                enabled: Some(!cli.skill_disabled),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!("Success: {}", resp.success);
        println!("Message: {}", resp.message);
        if let Some(skill) = resp.skill {
            println!("Stored Skill: {} (enabled={})", skill.name, skill.enabled);
            println!("Description: {}", skill.description);
            if !skill.tags.is_empty() {
                println!("Tags: {:?}", skill.tags);
            }
        }
        return Ok(());
    }

    if cli.list_skills {
        println!("=== Listing Stored Agent Skills ===");
        let resp = client
            .list_skills(ListSkillsRequest {
                enabled_only: Some(false),
                tag: cli.skill_tags.first().cloned(),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!("Skills ({}):", resp.skills.len());
        for s in resp.skills {
            println!(
                "  - {} (enabled={}, tags={:?}): {}",
                s.name, s.enabled, s.tags, s.description
            );
        }
        return Ok(());
    }

    if let Some(name) = &cli.get_skill {
        println!("=== Getting Agent Skill '{name}' ===");
        let resp = client
            .get_skill(GetSkillRequest {
                name: name.clone(),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        if let Some(s) = resp.skill {
            println!("Name: {} (enabled={})", s.name, s.enabled);
            println!("Description: {}", s.description);
            println!("Tags: {:?}", s.tags);
            if let Some(src) = s.source_url {
                println!("Source URL: {src}");
            }
            println!("\n{}", s.content);
        } else {
            println!("Skill '{name}' not found.");
        }
        return Ok(());
    }

    if let Some(name) = &cli.delete_skill {
        println!("=== Deleting Agent Skill '{name}' ===");
        let resp = client
            .delete_skill(DeleteSkillRequest {
                name: name.clone(),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!("Success: {} | Deleted: {}", resp.success, resp.deleted);
        println!("Message: {}", resp.message);
        return Ok(());
    }

    if cli.list_research_runs {
        println!("=== Research Ledger: Recent Runs & Dead Ends ===");
        let resp = client
            .list_research_runs(ListResearchRunsRequest {
                topic_filter: non_empty_trimmed(cli.prompt.as_deref()),
                limit: Some(20),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!("Runs ({}):", resp.runs.len());
        for r in resp.runs {
            println!(
                "  - {} [{}] ({}/{}) spawns={} verified={} dropped={} verdict={:?} | {}",
                r.run_id,
                r.created_at,
                r.provider,
                r.manager_model,
                r.spawned_count,
                r.verified_sources.len(),
                r.dropped_urls.len(),
                r.fresh_eyes_verdict,
                summarize_text(&r.objective, 120)
            );
        }
        println!("\nDead Ends ({}):", resp.dead_ends.len());
        for d in resp.dead_ends {
            println!(
                "  - [{}] topic={} query={:?} reason={}",
                d.source, d.topic, d.query, d.reason
            );
        }
        return Ok(());
    }

    if cli.list_tables {
        println!("=== Listing Defined Tables ===");
        let resp = client
            .list_tables(ListTablesRequest {
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!("Tables ({}): {:?}", resp.tables.len(), resp.tables);
        return Ok(());
    }

    if let Some(tbl) = &cli.info {
        println!("=== Table Schema & Provenance Info for '{tbl}' ===");
        let resp = client
            .get_table_info(GetTableInfoRequest {
                table_name: tbl.clone(),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!("Table Name: {}", resp.table_name);
        println!(
            "Prompt Comment: {}",
            if resp.comment.is_empty() {
                "(none)"
            } else {
                &resp.comment
            }
        );
        println!("Fields: {:?}", resp.fields);
        println!("\nRaw Schema:\n{}", resp.schema_json);
        return Ok(());
    }

    if cli.upsert_topic {
        let req = build_upsert_topic_request(&cli)?;
        println!("=== Upserting Research Topic '{}' ===", req.topic);
        let resp = client.upsert_research_topic(req).await?.into_inner();
        println!("Success: {}", resp.success);
        println!("Message: {}", resp.message);
        if let Some(ref topic) = resp.topic {
            print_research_topic(topic);
        }
        return Ok(());
    }

    if cli.list_topics {
        println!("=== Listing Research Topics ===");
        let resp = client
            .list_research_topics(ListResearchTopicsRequest {
                topics_table: non_empty_trimmed(cli.topics_table.as_deref()),
                enabled_only: Some(false),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!(
            "Topics Table: {} ({} topics)",
            resp.topics_table,
            resp.topics.len()
        );
        for t in &resp.topics {
            println!(
                "  - {} (enabled={}, result_table='{}', last_covered={:?}, runs={}, promoted={}): {}",
                t.topic,
                t.enabled,
                t.result_table,
                t.last_covered_date,
                t.total_runs,
                t.total_promoted_records,
                summarize_text(&t.goal, 100)
            );
        }
        return Ok(());
    }

    if let Some(name) = &cli.get_topic {
        println!("=== Getting Research Topic '{name}' ===");
        let resp = client
            .get_research_topic(GetResearchTopicRequest {
                topic: name.clone(),
                topics_table: non_empty_trimmed(cli.topics_table.as_deref()),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        if let Some(ref t) = resp.topic {
            print_research_topic(t);
        } else {
            println!("Research topic '{name}' not found.");
        }
        return Ok(());
    }

    if let Some(name) = &cli.delete_topic {
        println!("=== Deleting Research Topic '{name}' ===");
        let resp = client
            .delete_research_topic(DeleteResearchTopicRequest {
                topic: name.clone(),
                topics_table: non_empty_trimmed(cli.topics_table.as_deref()),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!("Success: {} | Deleted: {}", resp.success, resp.deleted);
        println!("Message: {}", resp.message);
        return Ok(());
    }

    if let Some(goal_id) = &cli.autonomous_status {
        let req = build_autonomous_status_request(&cli, goal_id)?;
        let resp = client
            .get_autonomous_research_status(req)
            .await?
            .into_inner();
        print_autonomous_status(&resp);
        return Ok(());
    }

    if let Some(sql) = &cli.query {
        println!("=== Executing SurrealQL Query ===");
        println!("SQL: {sql}");
        let resp = client
            .execute_surreal_ql(ExecuteSurrealQlRequest {
                sql: sql.clone(),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!("Success: {}", resp.success);
        println!("Message: {}", resp.message);
        println!("Result:\n{}", resp.result_json);
        return Ok(());
    }

    let (resolved_provider, effective_model) =
        resolve_provider_and_model(&config, cli.provider.as_deref(), cli.model.as_deref())?;
    let effective_provider = resolved_provider.to_string();

    let target_ns = cli.namespace.as_deref().unwrap_or(&config.db.namespace);
    let target_db = cli.database.as_deref().unwrap_or(&config.db.database);
    let search_flags = resolve_search_flags(&cli);
    let fallback_models = AppConfig::parse_model_list(&cli.fallback_models);
    let banner_ctx = RunBannerContext {
        target_ns,
        target_db,
        effective_provider: &effective_provider,
        effective_model: &effective_model,
        cli: &cli,
        search_flags: &search_flags,
        fallback_models: &fallback_models,
    };

    if cli.verify_entries {
        let req = build_verify_entries_request(&cli, &search_flags, fallback_models.clone())?;
        banner_ctx.print_banner(
            "Verifying Research Entries via gRPC",
            Some(&req.result_table),
        );
        let resp = client.verify_research_entries(req).await?.into_inner();
        print_verify_entries_response(&resp);
        return Ok(());
    }

    if cli.run_topic_update {
        let req = build_topic_update_request(&cli, &search_flags, fallback_models.clone())?;
        let label = if req.topics.is_empty() {
            "all enabled topics".to_string()
        } else {
            req.topics.join(", ")
        };
        banner_ctx.print_banner("Running Research Topic Update via gRPC", None);
        println!("Targets: {label}");
        if let Some(ref tt) = req.topics_table {
            println!("Topics Table: {tt}");
        }
        if let Some(ref end) = req.target_end_date {
            println!("Target End Date: {end}");
        }
        if let Some(od) = req.overlap_days {
            println!("Overlap Days: {od}");
        }
        if req.force_rerun == Some(true) {
            println!("Force Rerun: true");
        }
        let resp = client.run_research_topic_update(req).await?.into_inner();
        print_topic_update_response(&resp);
        return Ok(());
    }

    if cli.autonomous {
        let req = build_autonomous_request(&cli, &search_flags, fallback_models.clone())?;
        banner_ctx.print_banner(
            if cli.stream {
                "Running Autonomous Research (Streaming) via gRPC"
            } else {
                "Running Autonomous Research via gRPC"
            },
            (!req.result_table.is_empty()).then_some(req.result_table.as_str()),
        );
        if let Some(ref topic) = req.topic {
            println!("Topic: {topic}");
        }
        if let Some(ref ct) = req.candidates_table {
            println!("Candidates Table: {ct}");
        }
        if let Some(ref st) = req.state_table {
            println!("State Table: {st}");
        }
        if let Some(mr) = req.max_rounds {
            println!("Max Rounds: {mr}");
        }
        if cli.stream {
            let mut stream = client
                .run_autonomous_research_stream(req)
                .await?
                .into_inner();
            while let Some(evt) = stream.message().await? {
                print_autonomous_event(&evt);
            }
        } else {
            let resp = client.run_autonomous_research(req).await?.into_inner();
            print_autonomous_response(&resp);
        }
        return Ok(());
    }

    if cli.manager {
        let req = build_manager_request(&cli, &search_flags, fallback_models.clone())?;
        banner_ctx.print_banner("Running ManagerAgent via gRPC", req.table_name.as_deref());
        if let Some(max_spawns) = req.max_spawns {
            println!("Max Spawns: {max_spawns}");
        }
        if let Some(max_parallel) = req.max_parallel {
            println!("Max Parallel: {max_parallel}");
        }
        if let Some(max_turns) = req.max_manager_turns {
            println!("Max Manager Turns: {max_turns}");
        }
        if !req.enabled_roles.is_empty() {
            println!("Enabled Roles: {:?}", req.enabled_roles);
        }
        if req.enable_mcp == Some(true) {
            println!("MCP Integration: ENABLED");
        }
        if let Some(ref url) = req.mcp_server_url {
            println!("MCP Server URL: {url}");
        }
        if let Some(ref target_db) = req.target_database {
            println!("Target MCP Database: {target_db}");
        }

        let resp = client.run_manager_agent(req).await?.into_inner();
        print_manager_response(&resp);
        return Ok(());
    }

    let table = cli.table.clone().unwrap_or_else(|| "homecides".to_string());

    if let Some(interval) = cli.interval.clone() {
        if !cli.files.is_empty() {
            return Err(
                "--file cannot be combined with --interval; interval stepping operates on prompt templates only"
                    .into(),
            );
        }

        let start_date = cli
            .start_date
            .clone()
            .ok_or("--start-date is required when --interval is specified")?;
        let end_date = cli
            .end_date
            .clone()
            .ok_or("--end-date is required when --interval is specified")?;
        let prompt = non_empty_trimmed(cli.prompt.as_deref())
            .unwrap_or_else(|| config.prompt_typed.query.clone());

        banner_ctx.print_banner(
            "Populating SurrealDB Table iteratively over Intervals",
            Some(&table),
        );
        println!("Interval: {interval}");
        println!("Date Range: {start_date} to {end_date}");

        let req = PopulateTableIntervalRequest {
            prompt,
            table_name: table,
            interval,
            start_date,
            end_date,
            namespace: cli.namespace,
            database: cli.database,
            define_table_sql: cli.ddl,
            model: cli.model,
            temperature: None,
            preamble: None,
            enable_grounding: Some(true),
            omit_fields: cli.omit_fields,
            thinking_level: cli.thinking_level,
            provider: cli.provider,
            base_url: cli.base_url,
            s3_connection: cli.s3_connection,
            file_names: Vec::new(),
            s3_bucket: cli.s3_bucket,
            exa_api_key: cli.exa_api_key,
            enable_exa: search_flags.enable_exa,
            tool_search: cli.tool_search,
            tool_search_api_key: cli.tool_search_api_key,
            octen_api_key: cli.octen_api_key,
            enable_octen: search_flags.enable_octen,
            fallback_models,
            enable_literature: cli.literature.then_some(true),
            max_parallel: cli.max_parallel,
        };

        let resp = dispatch_populate_table_interval(&mut client, req, &search_flags).await?;

        println!("\n=== Interval Iterations Completed ===");
        println!("Success: {}", resp.success);
        println!("Message: {}", resp.message);
        println!(
            "Completed Iterations: {}/{}",
            resp.completed_iterations,
            resp.completed_iterations + resp.failed_iterations
        );
        println!("Total Records Inserted: {}", resp.total_records_count);

        println!("\n=== Breakdown by Iteration ===");
        for (i, iter) in resp.iterations.iter().enumerate() {
            println!(
                "[{}/{}] Timeframe: {} ({} to {}) -> success={}, records={}, msg={}",
                i + 1,
                resp.iterations.len(),
                iter.timeframe,
                iter.start_date,
                iter.end_date,
                iter.success,
                iter.records_count,
                iter.message
            );
        }

        return Ok(());
    }

    let has_files = !cli.files.is_empty();
    let prompt = cli.prompt.clone().unwrap_or_else(|| {
        if has_files {
            String::new()
        } else {
            config.prompt_typed.query.clone()
        }
    });

    banner_ctx.print_banner("Populating SurrealDB Table via gRPC", Some(&table));

    let req = PopulateTableRequest {
        prompt,
        table_name: table,
        namespace: cli.namespace,
        database: cli.database,
        define_table_sql: cli.ddl,
        model: cli.model,
        temperature: None,
        preamble: None,
        enable_grounding: if has_files { None } else { Some(true) },
        omit_fields: cli.omit_fields,
        thinking_level: cli.thinking_level,
        provider: cli.provider,
        base_url: cli.base_url,
        s3_connection: cli.s3_connection,
        file_names: cli.files,
        s3_bucket: cli.s3_bucket,
        exa_api_key: cli.exa_api_key,
        enable_exa: search_flags.enable_exa,
        tool_search: cli.tool_search,
        tool_search_api_key: cli.tool_search_api_key,
        octen_api_key: cli.octen_api_key,
        enable_octen: search_flags.enable_octen,
        fallback_models,
        enable_literature: cli.literature.then_some(true),
    };

    let resp = dispatch_populate_table(&mut client, req, &search_flags).await?;

    println!("\n=== Response ===");
    println!("Success: {}", resp.success);
    println!("Message: {}", resp.message);
    println!("Records Inserted: {}", resp.records_count);
    println!("Saved Table Comment: {}", resp.table_comment);
    println!("\nInserted Records Data:\n{}", resp.data_json);

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn base_args<'a>(extra: &[&'a str]) -> Vec<&'a str> {
        let mut args = vec!["grpc_client", "--table", "events", "--prompt", "extract"];
        args.extend_from_slice(extra);
        args
    }

    #[test]
    fn test_cli_parses_fallback_models_comma_and_repeated() {
        let cli = Cli::try_parse_from(base_args(&[
            "--fallback-models",
            "qwen3.5-flash,qwen-plus",
            "--fallback-model",
            "qwen-turbo",
        ]))
        .expect("Failed to parse --fallback-models flags");

        assert_eq!(
            AppConfig::parse_model_list(&cli.fallback_models),
            vec!["qwen3.5-flash", "qwen-plus", "qwen-turbo"]
        );
    }

    #[test]
    fn test_cli_parses_fall_back_models_alias() {
        let cli = Cli::try_parse_from(base_args(&[
            "--fall-back-models",
            "qwen3.5-flash, qwen-plus",
        ]))
        .expect("Failed to parse --fall-back-models alias");

        assert_eq!(
            AppConfig::parse_model_list(&cli.fallback_models),
            vec!["qwen3.5-flash", "qwen-plus"]
        );
    }

    #[test]
    fn test_cli_parses_manager_flags_and_roles() {
        let cli = Cli::try_parse_from([
            "grpc_client",
            "--manager",
            "--prompt",
            "Research and verify 2024 incidents",
            "--max-spawns",
            "6",
            "--max-parallel",
            "3",
            "--max-manager-turns",
            "10",
            "--roles",
            "researcher, fact_checker",
            "--roles",
            "summarizer",
        ])
        .expect("Failed to parse --manager flags");

        assert!(cli.manager);
        assert_eq!(cli.max_spawns, Some(6));
        assert_eq!(cli.max_parallel, Some(3));
        assert_eq!(cli.max_manager_turns, Some(10));
        assert!(cli.table.is_none());

        let flags = resolve_search_flags(&cli);
        let req = build_manager_request(&cli, &flags, Vec::new())
            .expect("build_manager_request should succeed");
        assert_eq!(req.objective, "Research and verify 2024 incidents");
        assert_eq!(req.table_name, None);
        assert_eq!(req.max_spawns, Some(6));
        assert_eq!(req.max_parallel, Some(3));
        assert_eq!(req.max_manager_turns, Some(10));
        assert_eq!(
            req.enabled_roles,
            vec!["researcher", "fact_checker", "summarizer"]
        );
    }

    #[test]
    fn test_build_manager_request_requires_prompt_or_file_and_optional_table() {
        let cli_missing = Cli::try_parse_from(["grpc_client", "--manager"])
            .expect("CLI should parse missing prompt");
        let flags = resolve_search_flags(&cli_missing);
        let err = build_manager_request(&cli_missing, &flags, Vec::new()).unwrap_err();
        assert!(
            err.to_string()
                .contains("--prompt or --file is required when --manager is set")
        );

        let cli_with_file = Cli::try_parse_from([
            "grpc_client",
            "--manager",
            "--file",
            "s3://bucket/data.csv",
            "--table",
            "events",
        ])
        .expect("CLI should parse file + table");
        let req = build_manager_request(
            &cli_with_file,
            &resolve_search_flags(&cli_with_file),
            vec![],
        )
        .expect("build_manager_request with --file should succeed");
        assert_eq!(req.objective, "");
        assert_eq!(req.file_names, vec!["s3://bucket/data.csv"]);
        assert_eq!(req.table_name.as_deref(), Some("events"));
    }

    #[test]
    fn test_resolve_client_auth_trims_env_vars_and_supports_grpc_admin_user() {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved: Vec<(&str, Option<String>)> = [
            "OAUTH_TOKEN",
            "BEARER_TOKEN",
            "ADMIN_PASSWORD",
            "GRPC_ADMIN_PASSWORD",
            "ADMIN_USER",
            "GRPC_ADMIN_USER",
        ]
        .into_iter()
        .map(|k| (k, std::env::var(k).ok()))
        .collect();

        unsafe {
            std::env::set_var("OAUTH_TOKEN", "   \n");
            std::env::set_var("BEARER_TOKEN", "  tok-123  \n");
            std::env::remove_var("ADMIN_PASSWORD");
            std::env::remove_var("GRPC_ADMIN_PASSWORD");
            std::env::remove_var("ADMIN_USER");
            std::env::remove_var("GRPC_ADMIN_USER");
        }

        let cli = Cli::try_parse_from(["grpc_client", "-l"]).unwrap();
        let cfg = AppConfig::default();
        match resolve_client_auth(&cli, &cfg) {
            Some(ClientAuth::Bearer(tok)) => assert_eq!(tok, "tok-123"),
            other => panic!("Expected trimmed Bearer token, got: {other:?}"),
        }

        unsafe {
            std::env::set_var("BEARER_TOKEN", "   ");
            std::env::set_var("ADMIN_PASSWORD", "  pw-secret \n");
            std::env::set_var("ADMIN_USER", "   ");
            std::env::set_var("GRPC_ADMIN_USER", "  ops_admin \t");
        }

        match resolve_client_auth(&cli, &cfg) {
            Some(ClientAuth::Basic { user, pass }) => {
                assert_eq!(user, "ops_admin");
                assert_eq!(pass, "pw-secret");
            }
            other => panic!("Expected trimmed Basic auth, got: {other:?}"),
        }

        for (k, v) in saved {
            unsafe {
                match v {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
            }
        }
    }

    #[test]
    fn test_resolve_provider_and_model_local_default_fallback() {
        let cfg = AppConfig::default();
        let (provider, model) =
            resolve_provider_and_model(&cfg, Some("local1"), None).expect("local1 resolves");
        assert_eq!(provider.to_string(), "local1");
        assert_eq!(model, "default");

        let (provider2, model2) =
            resolve_provider_and_model(&cfg, Some("local2"), None).expect("local2 resolves");
        assert_eq!(provider2.to_string(), "local2");
        assert_eq!(model2, "default");
    }

    #[test]
    fn test_summarize_text_utf8_safe() {
        let sample = "Überblick   für   Berlin — 2024";
        assert_eq!(summarize_text(sample, 10), "Überblick ...");
    }

    #[test]
    fn test_cli_parses_manager_mcp_flags() {
        let cli = Cli::try_parse_from([
            "grpc_client",
            "--manager",
            "--enable-mcp",
            "--mcp-url",
            "http://127.0.0.1:50052/mcp",
            "--mcp-user",
            "admin",
            "--mcp-password",
            "secret",
            "--mcp-allowed-tools",
            "list_databases,create_database",
            "--target-database",
            "climate_research",
            "--prompt",
            "Research global CO2 trends and store them",
        ])
        .expect("Failed to parse --manager MCP flags");

        let req = build_manager_request(&cli, &resolve_search_flags(&cli), Vec::new())
            .expect("build_manager_request should succeed");
        assert_eq!(req.enable_mcp, Some(true));
        assert_eq!(
            req.mcp_server_url.as_deref(),
            Some("http://127.0.0.1:50052/mcp")
        );
        assert_eq!(req.mcp_auth_username.as_deref(), Some("admin"));
        assert_eq!(req.mcp_auth_password.as_deref(), Some("secret"));
        assert_eq!(
            req.mcp_allowed_tools,
            vec!["list_databases", "create_database"]
        );
        assert_eq!(req.target_database.as_deref(), Some("climate_research"));
    }

    #[test]
    fn test_cli_parses_research_skills_and_ledger_flags() {
        let cli = Cli::try_parse_from([
            "grpc_client",
            "--manager",
            "--literature",
            "--enable-ledger",
            "--no-verify-citations",
            "--fresh-eyes",
            "--audit-provider",
            "qwen",
            "--audit-model",
            "qwen-plus",
            "--timeout-secs",
            "180",
            "--max-spawn-output-bytes",
            "4096",
            "--skill",
            "orx-lit-review,orx-reports",
            "--prompt",
            "Survey papers",
        ])
        .expect("Failed to parse research flags");

        let req = build_manager_request(&cli, &resolve_search_flags(&cli), Vec::new())
            .expect("build_manager_request should succeed");
        assert_eq!(req.enable_literature, Some(true));
        assert_eq!(req.enable_ledger, Some(true));
        assert_eq!(req.verify_citations, Some(false));
        assert_eq!(req.fresh_eyes_review, Some(true));
        assert_eq!(req.audit_provider.as_deref(), Some("qwen"));
        assert_eq!(req.audit_model.as_deref(), Some("qwen-plus"));
        assert_eq!(req.timeout_secs, Some(180));
        assert_eq!(req.max_spawn_output_bytes, Some(4096));
        assert_eq!(req.skills, vec!["orx-lit-review", "orx-reports"]);

        let skill_cli = Cli::try_parse_from([
            "grpc_client",
            "--upload-skill",
            "./orx-lit-review.md",
            "--list-skills",
            "--get-skill",
            "orx-lit-review",
            "--delete-skill",
            "orx-lit-review",
            "--list-research-runs",
        ])
        .expect("Failed to parse skill and ledger management flags");
        assert!(skill_cli.upload_skill.is_some());
        assert!(skill_cli.list_skills);
        assert_eq!(skill_cli.get_skill.as_deref(), Some("orx-lit-review"));
        assert_eq!(skill_cli.delete_skill.as_deref(), Some("orx-lit-review"));
        assert!(skill_cli.list_research_runs);
    }

    #[test]
    fn test_cli_parses_autonomous_and_verify_flags() {
        let cli = Cli::try_parse_from([
            "grpc_client",
            "--autonomous",
            "--stream",
            "--topic",
            "homicides",
            "--table",
            "german_homicides",
            "--candidates-table",
            "homicides_cand",
            "--state-table",
            "homicides_state",
            "--prompt",
            "Find homicides in Germany 2000-2026",
            "--max-rounds",
            "6",
            "--max-spawns-per-round",
            "10",
            "--max-total-spawns",
            "50",
            "--slices-per-round",
            "3",
            "--max-parallel",
            "2",
            "--min-credibility",
            "0.75",
            "--resume-goal-id",
            "goal_123",
            "--cleanup-temp-tables",
            "--audit-provider",
            "gemini",
            "--audit-model",
            "gemini-3.7-flash",
            "--tool-search",
            "both",
        ])
        .expect("Failed to parse autonomous flags");

        assert!(cli.autonomous);
        assert!(cli.stream);
        assert!(cli.cleanup_temp_tables);
        let req =
            build_autonomous_request(&cli, &resolve_search_flags(&cli), vec!["qwen-turbo".into()])
                .expect("build_autonomous_request should succeed");
        assert_eq!(req.topic.as_deref(), Some("homicides"));
        assert_eq!(req.result_table, "german_homicides");
        assert_eq!(req.candidates_table.as_deref(), Some("homicides_cand"));
        assert_eq!(req.state_table.as_deref(), Some("homicides_state"));
        assert_eq!(req.max_rounds, Some(6));
        assert_eq!(req.max_spawns_per_round, Some(10));
        assert_eq!(req.max_total_spawns, Some(50));
        assert_eq!(req.slices_per_round, Some(3));
        assert_eq!(req.max_parallel, Some(2));
        assert_eq!(req.min_credibility_score, Some(0.75));
        assert_eq!(req.resume_goal_id.as_deref(), Some("goal_123"));
        assert_eq!(req.cleanup_temp_tables, Some(true));
        assert_eq!(req.audit_provider.as_deref(), Some("gemini"));
        assert_eq!(req.audit_model.as_deref(), Some("gemini-3.7-flash"));
        assert_eq!(req.fallback_models, vec!["qwen-turbo"]);

        let status_cli = Cli::try_parse_from([
            "grpc_client",
            "--autonomous-status",
            "goal_abc",
            "--table",
            "german_homicides",
        ])
        .expect("Failed to parse --autonomous-status");
        assert_eq!(status_cli.autonomous_status.as_deref(), Some("goal_abc"));
        let status_req = build_autonomous_status_request(&status_cli, "goal_abc")
            .expect("status request should build");
        assert_eq!(status_req.goal_id, "goal_abc");
        assert_eq!(status_req.result_table.as_deref(), Some("german_homicides"));

        let verify_cli = Cli::try_parse_from([
            "grpc_client",
            "--verify-entries",
            "--table",
            "german_homicides",
            "--topic",
            "homicides",
            "--unverified-only",
            "--reverify-older-than-days",
            "30",
            "--allow-record-enrichment",
            "--max-parallel",
            "4",
        ])
        .expect("Failed to parse --verify-entries flags");
        assert!(verify_cli.verify_entries);
        let verify_req =
            build_verify_entries_request(&verify_cli, &resolve_search_flags(&verify_cli), vec![])
                .expect("verify request should build");
        assert_eq!(verify_req.result_table, "german_homicides");
        assert_eq!(verify_req.topic.as_deref(), Some("homicides"));
        assert_eq!(verify_req.unverified_only, Some(true));
        assert_eq!(verify_req.reverify_older_than_days, Some(30));
        assert_eq!(verify_req.allow_record_enrichment, Some(true));
        assert_eq!(verify_req.max_parallel, Some(4));

        // Validation: missing table/prompt errors cleanly
        let bad_auton =
            Cli::try_parse_from(["grpc_client", "--autonomous", "--table", "t"]).unwrap();
        assert!(
            build_autonomous_request(&bad_auton, &resolve_search_flags(&bad_auton), vec![])
                .is_err()
        );
        let bad_status = Cli::try_parse_from(["grpc_client", "--autonomous-status", "g1"]).unwrap();
        assert!(build_autonomous_status_request(&bad_status, "g1").is_err());
        let bad_verify = Cli::try_parse_from(["grpc_client", "--verify-entries"]).unwrap();
        assert!(
            build_verify_entries_request(&bad_verify, &resolve_search_flags(&bad_verify), vec![])
                .is_err()
        );
    }

    #[test]
    fn test_cli_parses_topic_registry_and_update_flags() {
        // Autonomous run with only --topic (reuses saved DB topic) + --no-save-topic
        let rerun_cli = Cli::try_parse_from([
            "grpc_client",
            "--autonomous",
            "--topic",
            "energy_grants",
            "--topics-table",
            "custom_topics",
            "--no-save-topic",
            "--discovery-guidance",
            "Search official subsidy portals",
            "--evaluation-criteria",
            "Must cite primary grant document",
            "--evaluation-criteria",
            "Must specify EUR amount",
            "--enrichment-objective",
            "Capture recipient legal entity",
        ])
        .expect("Failed to parse topic-only --autonomous flags");
        let rerun_req =
            build_autonomous_request(&rerun_cli, &resolve_search_flags(&rerun_cli), vec![])
                .expect("topic-only autonomous request should build");
        assert_eq!(rerun_req.topic.as_deref(), Some("energy_grants"));
        assert_eq!(rerun_req.topics_table.as_deref(), Some("custom_topics"));
        assert_eq!(rerun_req.save_topic, Some(false));
        assert_eq!(
            rerun_req.discovery_guidance.as_deref(),
            Some("Search official subsidy portals")
        );
        assert_eq!(
            rerun_req.evaluation_criteria,
            vec![
                "Must cite primary grant document",
                "Must specify EUR amount"
            ]
        );
        assert_eq!(
            rerun_req.enrichment_objectives,
            vec!["Capture recipient legal entity"]
        );
        assert!(rerun_req.result_table.is_empty());
        assert!(rerun_req.goal.is_empty());

        // --save-topic sets Some(true) and conflicts with --no-save-topic
        let save_cli = Cli::try_parse_from([
            "grpc_client",
            "--autonomous",
            "--topic",
            "energy_grants",
            "--save-topic",
        ])
        .expect("Failed to parse --save-topic");
        assert_eq!(resolve_save_topic_flag(&save_cli), Some(true));
        assert!(
            Cli::try_parse_from([
                "grpc_client",
                "--autonomous",
                "--topic",
                "x",
                "--save-topic",
                "--no-save-topic",
            ])
            .is_err()
        );

        // --upsert-topic
        let upsert_cli = Cli::try_parse_from([
            "grpc_client",
            "--upsert-topic",
            "--topic",
            "grid_outages",
            "--topics-table",
            "my_topics",
            "--table",
            "grid_outages_tbl",
            "--prompt",
            "Track grid outages",
            "--discovery-guidance",
            "Query regulator bulletins",
            "--evaluation-criteria",
            "Confirmed MW loss",
            "--enrichment-objective",
            "Find restoration time",
            "--start-date",
            "2025-01-01",
            "--end-date",
            "2025-01-31",
            "--min-credibility",
            "0.8",
        ])
        .expect("Failed to parse --upsert-topic");
        let upsert_req = build_upsert_topic_request(&upsert_cli).expect("upsert req should build");
        assert_eq!(upsert_req.topic, "grid_outages");
        assert_eq!(upsert_req.topics_table.as_deref(), Some("my_topics"));
        assert_eq!(upsert_req.result_table, "grid_outages_tbl");
        assert_eq!(upsert_req.goal, "Track grid outages");
        assert_eq!(
            upsert_req.discovery_guidance.as_deref(),
            Some("Query regulator bulletins")
        );
        assert_eq!(upsert_req.evaluation_criteria, vec!["Confirmed MW loss"]);
        assert_eq!(
            upsert_req.enrichment_objectives,
            vec!["Find restoration time"]
        );
        assert_eq!(upsert_req.initial_start_date.as_deref(), Some("2025-01-01"));
        assert_eq!(upsert_req.last_covered_date.as_deref(), Some("2025-01-31"));
        assert_eq!(upsert_req.min_credibility_score, Some(0.8));

        // --list-topics / --get-topic / --delete-topic
        let mgmt_cli = Cli::try_parse_from([
            "grpc_client",
            "--list-topics",
            "--get-topic",
            "grid_outages",
            "--delete-topic",
            "grid_outages",
        ])
        .expect("Failed to parse topic registry flags");
        assert!(mgmt_cli.list_topics);
        assert_eq!(mgmt_cli.get_topic.as_deref(), Some("grid_outages"));
        assert_eq!(mgmt_cli.delete_topic.as_deref(), Some("grid_outages"));

        // --run-topic-update
        let update_cli = Cli::try_parse_from([
            "grpc_client",
            "--run-topic-update",
            "--all-topics",
            "--topics-table",
            "my_topics",
            "--target-end-date",
            "2025-02-28",
            "--overlap-days",
            "5",
            "--force-rerun",
            "--max-rounds",
            "3",
            "--tool-search",
            "both",
        ])
        .expect("Failed to parse --run-topic-update");
        let update_req =
            build_topic_update_request(&update_cli, &resolve_search_flags(&update_cli), vec![])
                .expect("update req should build");
        assert_eq!(update_req.run_all_enabled, Some(true));
        assert_eq!(update_req.topics_table.as_deref(), Some("my_topics"));
        assert_eq!(update_req.target_end_date.as_deref(), Some("2025-02-28"));
        assert_eq!(update_req.overlap_days, Some(5));
        assert_eq!(update_req.force_rerun, Some(true));
        assert_eq!(update_req.max_rounds, Some(3));

        // Validation: --run-topic-update without --topic or --all-topics
        let bad_update = Cli::try_parse_from(["grpc_client", "--run-topic-update"]).unwrap();
        assert!(
            build_topic_update_request(&bad_update, &resolve_search_flags(&bad_update), vec![])
                .is_err()
        );
    }
}
