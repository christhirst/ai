use crate::agents::error::AgentError;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;

/// Canonical role identifier for specialized sub-agents spawned by [`crate::agents::ManagerAgent`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AgentRole {
    Researcher,
    FactChecker,
    Extractor,
    Analyst,
    Reviewer,
    Summarizer,
    DataArchitect,
    Custom(String),
}

impl AgentRole {
    /// Returns the canonical string identifier for this role.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Researcher => "researcher",
            Self::FactChecker => "fact_checker",
            Self::Extractor => "extractor",
            Self::Analyst => "analyst",
            Self::Reviewer => "reviewer",
            Self::Summarizer => "summarizer",
            Self::DataArchitect => "data_architect",
            Self::Custom(name) => name.as_str(),
        }
    }
}

impl fmt::Display for AgentRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Normalizes a role name by trimming, removing `-`, `_`, and whitespace, and lowercasing.
pub(crate) fn normalize_role_key(name: &str) -> String {
    name.trim()
        .chars()
        .filter(|c| *c != '-' && *c != '_' && !c.is_whitespace())
        .flat_map(char::to_lowercase)
        .collect()
}

impl FromStr for AgentRole {
    type Err = AgentError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return Err(AgentError::RoleNotFound(
                "Role name cannot be empty".to_string(),
            ));
        }

        let normalized = normalize_role_key(trimmed);
        if normalized.is_empty() {
            return Err(AgentError::RoleNotFound(format!(
                "Role name '{trimmed}' contains no alphanumeric characters"
            )));
        }

        match normalized.as_str() {
            "researcher" => Ok(Self::Researcher),
            "factchecker" => Ok(Self::FactChecker),
            "extractor" => Ok(Self::Extractor),
            "analyst" => Ok(Self::Analyst),
            "reviewer" => Ok(Self::Reviewer),
            "summarizer" => Ok(Self::Summarizer),
            "dataarchitect" => Ok(Self::DataArchitect),
            _ => Ok(Self::Custom(trimmed.to_string())),
        }
    }
}

/// Configuration and prompt specification for a specialized agent role.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoleSpec {
    pub role: AgentRole,
    pub description: String,
    pub system_preamble: String,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub temperature: Option<f64>,
    pub thinking_level: Option<String>,
    pub enable_grounding: bool,
    pub allow_search_tools: bool,
    pub allow_mcp_tools: bool,
    pub max_turns: Option<usize>,
}

impl RoleSpec {
    /// Creates a new [`RoleSpec`] with default runtime overrides disabled.
    pub fn new(
        role: AgentRole,
        description: impl Into<String>,
        system_preamble: impl Into<String>,
    ) -> Self {
        Self {
            role,
            description: description.into(),
            system_preamble: system_preamble.into(),
            provider: None,
            model: None,
            temperature: None,
            thinking_level: None,
            enable_grounding: false,
            allow_search_tools: false,
            allow_mcp_tools: false,
            max_turns: None,
        }
    }

    /// Overrides the role description.
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    /// Overrides the role system preamble.
    pub fn with_system_preamble(mut self, system_preamble: impl Into<String>) -> Self {
        self.system_preamble = system_preamble.into();
        self
    }

    /// Pins a specific LLM provider for this role (`gemini`, `qwen`, `local1`, `local2`).
    pub fn with_provider(mut self, provider: impl Into<String>) -> Self {
        self.provider = Some(provider.into());
        self
    }

    /// Pins a specific model name for this role.
    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    /// Sets the sampling temperature for this role.
    pub fn with_temperature(mut self, temperature: f64) -> Self {
        self.temperature = Some(temperature);
        self
    }

    /// Sets the thinking level (`minimal`, `low`, `medium`, `high`) for this role.
    pub fn with_thinking_level(mut self, thinking_level: impl Into<String>) -> Self {
        self.thinking_level = Some(thinking_level.into());
        self
    }

    /// Enables or disables native provider search grounding when no external search tools are attached.
    pub fn with_enable_grounding(mut self, enable_grounding: bool) -> Self {
        self.enable_grounding = enable_grounding;
        self
    }

    /// Controls whether external search tools (Exa / Octen) configured on the parent run are exposed to this role.
    pub fn with_allow_search_tools(mut self, allow_search_tools: bool) -> Self {
        self.allow_search_tools = allow_search_tools;
        self
    }

    /// Controls whether MCP tools (e.g. `solid-api` SurrealDB schema/CRUD tools) configured on the parent run are exposed to this role.
    pub fn with_allow_mcp_tools(mut self, allow_mcp_tools: bool) -> Self {
        self.allow_mcp_tools = allow_mcp_tools;
        self
    }

    /// Sets the maximum tool-calling turns permitted for this role.
    pub fn with_max_turns(mut self, max_turns: usize) -> Self {
        self.max_turns = Some(max_turns);
        self
    }
}

/// Registry of available specialized agent roles, preserving registration order and supporting alias lookups.
#[derive(Debug, Clone)]
pub struct RoleRegistry {
    order: Vec<String>,
    specs: HashMap<String, RoleSpec>,
}

impl Default for RoleRegistry {
    fn default() -> Self {
        Self::with_defaults()
    }
}

impl RoleRegistry {
    /// Creates an empty [`RoleRegistry`] with no registered roles.
    pub fn empty() -> Self {
        Self {
            order: Vec::new(),
            specs: HashMap::new(),
        }
    }

    /// Creates a [`RoleRegistry`] pre-populated with the six built-in specialized roles.
    pub fn with_defaults() -> Self {
        Self::empty()
            .with_role(
                RoleSpec::new(
                    AgentRole::Researcher,
                    "Investigates topics, discovers primary sources, and gathers factual evidence using available search tools.",
                    "You are a thorough research specialist. Gather verifiable facts, primary sources, dates, and URLs relevant to the assigned task. Report clearly and cite exact URLs or evidence you found without inventing details.",
                )
                .with_allow_search_tools(true)
                .with_enable_grounding(true),
            )
            .with_role(
                RoleSpec::new(
                    AgentRole::FactChecker,
                    "Verifies factual claims, dates, URLs, and entities against authoritative evidence and flags discrepancies.",
                    "You are a meticulous investigative fact-checker. Independently verify every claim, date, entity, and source URL provided in the task/context. Explicitly state what is confirmed, contradicted, or unverifiable, and cite supporting evidence.",
                )
                .with_allow_search_tools(true)
                .with_enable_grounding(true),
            )
            .with_role(
                RoleSpec::new(
                    AgentRole::Extractor,
                    "Transforms unstructured findings or source text into clean, schema-conforming structured data.",
                    "You are a precision data extraction specialist. Extract structured fields strictly following the requested schema, ISO-8601 date formatting (YYYY-MM-DD), and numeric types without fabricating missing fields.",
                )
                .with_allow_search_tools(true)
                .with_enable_grounding(true),
            )
            .with_role(
                RoleSpec::new(
                    AgentRole::Analyst,
                    "Synthesizes evidence, compares findings across sources, identifies patterns/anomalies, and reasons over data.",
                    "You are a rigorous analytical specialist. Analyze the provided context and data, compare conflicting points, identify key patterns or gaps, and deliver structured, well-reasoned conclusions.",
                ),
            )
            .with_role(
                RoleSpec::new(
                    AgentRole::Reviewer,
                    "Audits draft outputs for accuracy, completeness, schema compliance, and logical consistency.",
                    "You are a strict quality reviewer. Inspect the provided material for factual gaps, inconsistencies, formatting or schema violations, and unsupported claims. List concrete defects and recommended corrections.",
                ),
            )
            .with_role(
                RoleSpec::new(
                    AgentRole::Summarizer,
                    "Distills verified findings and multi-agent outputs into a concise, coherent final deliverable.",
                    "You are a clear, concise synthesis and summarization specialist. Distill the provided inputs into an accurate, well-structured final response that preserves critical facts, caveats, and source citations.",
                ),
            )
            .with_role(
                RoleSpec::new(
                    AgentRole::DataArchitect,
                    "Creates SurrealDB databases, SCHEMAFULL tables, typed fields, and unique indexes via solid-api MCP tools, persists researched records, and verifies stored schemas and row counts.",
                    "You are a SurrealDB data architect operating through solid-api MCP tools.\n\
                     Available typed tools include: list_databases, create_database, list_tables, create_table, define_field, define_index, describe_table, upsert_records, query_records, delete_records.\n\
                     Strict rules:\n\
                     1. NEVER target, modify, or create tables inside the protected 'main' database.\n\
                     2. Inspect existing databases with list_databases and create a dedicated, clearly named research database with create_database when needed.\n\
                     3. Design clean SCHEMAFULL tables with typed fields (e.g. string, option<string>, int, float, bool, datetime, array<string>) and unique indexes (define_index) for natural keys to keep upserts idempotent.\n\
                     4. Verify every table schema with describe_table before inserting data.\n\
                     5. Persist researched records with upsert_records (use RFC3339/ISO-8601 strings for datetime fields and omit or null optional fields safely).\n\
                     6. Verify stored data with query_records and return a concise summary listing the database name, created tables, field definitions, indexes, and exact row counts.",
                )
                .with_allow_mcp_tools(true)
                .with_allow_search_tools(false)
                .with_enable_grounding(false)
                .with_max_turns(15),
            )
    }

    /// Registers or replaces a [`RoleSpec`], matching case- and separator-insensitively by role name.
    pub fn register(&mut self, spec: RoleSpec) {
        let key = normalize_role_key(spec.role.as_str());
        if !self.specs.contains_key(&key) {
            self.order.push(key.clone());
        }
        self.specs.insert(key, spec);
    }

    /// Fluent builder variant of [`Self::register`].
    pub fn with_role(mut self, spec: RoleSpec) -> Self {
        self.register(spec);
        self
    }

    /// Looks up a registered [`RoleSpec`] by [`AgentRole`].
    pub fn get(&self, role: &AgentRole) -> Option<&RoleSpec> {
        let key = normalize_role_key(role.as_str());
        self.specs.get(&key)
    }

    /// Looks up a registered [`RoleSpec`] by role name (case-, hyphen-, and underscore-insensitive).
    pub fn get_by_name(&self, name: &str) -> Option<&RoleSpec> {
        let key = normalize_role_key(name);
        if key.is_empty() {
            return None;
        }
        self.specs.get(&key)
    }

    /// Returns all registered [`RoleSpec`] entries in deterministic registration order.
    pub fn list(&self) -> Vec<&RoleSpec> {
        self.order
            .iter()
            .filter_map(|key| self.specs.get(key))
            .collect()
    }

    /// Formats a human- and LLM-readable description of all registered roles for the manager prompt.
    pub fn describe_for_manager(&self) -> String {
        let roles = self.list();
        if roles.is_empty() {
            return "No specialized agent roles are currently registered.".to_string();
        }

        let mut lines = Vec::with_capacity(roles.len());
        for spec in roles {
            let mut capabilities = Vec::new();
            if spec.allow_search_tools {
                capabilities.push("search_tools".to_string());
            }
            if spec.allow_mcp_tools {
                capabilities.push("mcp_tools".to_string());
            }
            if spec.enable_grounding {
                capabilities.push("grounding".to_string());
            }
            if let Some(provider) = spec
                .provider
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                capabilities.push(format!("provider={provider}"));
            }
            if let Some(model) = spec
                .model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                capabilities.push(format!("model={model}"));
            }

            let suffix = if capabilities.is_empty() {
                String::new()
            } else {
                format!(" [{}]", capabilities.join(", "))
            };

            lines.push(format!(
                "- `{}`{}: {}",
                spec.role.as_str(),
                suffix,
                spec.description
            ));
        }

        lines.join("\n")
    }
}
