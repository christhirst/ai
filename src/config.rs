use config::{Config, ConfigError, Environment, File};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ExecutionVariant {
    #[serde(rename = "normal", alias = "prompt")]
    Normal,
    #[default]
    #[serde(rename = "typed", alias = "prompt_typed")]
    Typed,
    #[serde(rename = "all", alias = "both")]
    All,
}

impl fmt::Display for ExecutionVariant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Normal => write!(f, "normal"),
            Self::Typed => write!(f, "typed"),
            Self::All => write!(f, "all"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ModelProvider {
    #[default]
    Gemini,
    Qwen,
    #[serde(rename = "local1", alias = "custom1", alias = "hosted1")]
    Local1,
    #[serde(rename = "local2", alias = "custom2", alias = "hosted2")]
    Local2,
}

impl fmt::Display for ModelProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Gemini => write!(f, "gemini"),
            Self::Qwen => write!(f, "qwen"),
            Self::Local1 => write!(f, "local1"),
            Self::Local2 => write!(f, "local2"),
        }
    }
}

impl std::str::FromStr for ModelProvider {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_lowercase().as_str() {
            "gemini" | "google" => Ok(Self::Gemini),
            "qwen" | "dashscope" | "aliyun" | "alibaba" => Ok(Self::Qwen),
            "local1" | "local_1" | "custom1" | "custom_1" | "hosted1" | "hosted_1" => {
                Ok(Self::Local1)
            }
            "local2" | "local_2" | "custom2" | "custom_2" | "hosted2" | "hosted_2" => {
                Ok(Self::Local2)
            }
            other => Err(format!(
                "Unsupported provider '{other}': allowed providers are 'gemini', 'qwen', 'local1', 'local2'."
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ToolSearchProvider {
    #[default]
    None,
    Exa,
    Octen,
    Both,
}

impl ToolSearchProvider {
    pub fn uses_exa(self) -> bool {
        matches!(self, Self::Exa | Self::Both)
    }

    pub fn uses_octen(self) -> bool {
        matches!(self, Self::Octen | Self::Both)
    }
}

impl fmt::Display for ToolSearchProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => write!(f, "none"),
            Self::Exa => write!(f, "exa"),
            Self::Octen => write!(f, "octen"),
            Self::Both => write!(f, "both"),
        }
    }
}

impl std::str::FromStr for ToolSearchProvider {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_lowercase().as_str() {
            "" | "none" | "off" | "false" | "disabled" => Ok(Self::None),
            "exa" | "exa.ai" | "exa_ai" | "exa-ai" => Ok(Self::Exa),
            "octen" | "octen.ai" | "octen_ai" | "octen-ai" => Ok(Self::Octen),
            "both" | "all" | "exa,octen" | "octen,exa" | "exa+octen" | "octen+exa" => {
                Ok(Self::Both)
            }
            other => Err(format!(
                "Unsupported tool_search '{other}': allowed options are 'exa' ('exa.ai'), 'octen' ('octen.ai'), 'both' ('all'), or 'none'."
            )),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct ResearchConfig {
    #[serde(default)]
    pub enable_literature: bool,
    #[serde(default = "default_alphaxiv_api_url")]
    pub alphaxiv_api_url: String,
    #[serde(default = "default_alphaxiv_web_url")]
    pub alphaxiv_web_url: String,
    #[serde(default = "default_openalex_api_url")]
    pub openalex_api_url: String,
    #[serde(default)]
    pub openalex_api_key: Option<String>,
    #[serde(default)]
    pub openalex_mailto: Option<String>,
    #[serde(default = "default_biorxiv_api_url")]
    pub biorxiv_api_url: String,
    #[serde(default = "default_pubmed_api_url")]
    pub pubmed_api_url: String,
    #[serde(default = "default_ncbi_email")]
    pub ncbi_email: String,
    #[serde(default)]
    pub ledger_enabled: bool,
    #[serde(default = "default_verify_citations")]
    pub verify_citations: bool,
    #[serde(default)]
    pub fresh_eyes_review: bool,
    #[serde(default)]
    pub audit_provider: Option<String>,
    #[serde(default)]
    pub audit_model: Option<String>,
    #[serde(default = "default_max_spawn_output_bytes")]
    pub max_spawn_output_bytes: usize,
    #[serde(default)]
    pub default_timeout_secs: Option<u64>,
    #[serde(default = "default_skills_enabled")]
    pub skills_enabled: bool,
    #[serde(default = "default_autonomous_max_rounds")]
    pub autonomous_max_rounds: u32,
    #[serde(default = "default_autonomous_max_spawns_per_round")]
    pub autonomous_max_spawns_per_round: u32,
    #[serde(default = "default_autonomous_max_total_spawns")]
    pub autonomous_max_total_spawns: u32,
    #[serde(default = "default_autonomous_max_parallel")]
    pub autonomous_max_parallel: u32,
    #[serde(default = "default_autonomous_slices_per_round")]
    pub autonomous_slices_per_round: u32,
    #[serde(default = "default_autonomous_min_credibility_score")]
    pub autonomous_min_credibility_score: f64,
    #[serde(default = "default_tool_concurrency")]
    pub tool_concurrency: usize,
    #[serde(default = "default_interval_max_parallel")]
    pub interval_max_parallel: u32,
    #[serde(default = "default_fact_check_max_parallel")]
    pub fact_check_max_parallel: u32,
    #[serde(default = "default_max_parallel_topics")]
    pub max_parallel_topics: u32,
}

impl Default for ResearchConfig {
    fn default() -> Self {
        Self {
            enable_literature: false,
            alphaxiv_api_url: default_alphaxiv_api_url(),
            alphaxiv_web_url: default_alphaxiv_web_url(),
            openalex_api_url: default_openalex_api_url(),
            openalex_api_key: None,
            openalex_mailto: None,
            biorxiv_api_url: default_biorxiv_api_url(),
            pubmed_api_url: default_pubmed_api_url(),
            ncbi_email: default_ncbi_email(),
            ledger_enabled: false,
            verify_citations: default_verify_citations(),
            fresh_eyes_review: false,
            audit_provider: None,
            audit_model: None,
            max_spawn_output_bytes: default_max_spawn_output_bytes(),
            default_timeout_secs: None,
            skills_enabled: default_skills_enabled(),
            autonomous_max_rounds: default_autonomous_max_rounds(),
            autonomous_max_spawns_per_round: default_autonomous_max_spawns_per_round(),
            autonomous_max_total_spawns: default_autonomous_max_total_spawns(),
            autonomous_max_parallel: default_autonomous_max_parallel(),
            autonomous_slices_per_round: default_autonomous_slices_per_round(),
            autonomous_min_credibility_score: default_autonomous_min_credibility_score(),
            tool_concurrency: default_tool_concurrency(),
            interval_max_parallel: default_interval_max_parallel(),
            fact_check_max_parallel: default_fact_check_max_parallel(),
            max_parallel_topics: default_max_parallel_topics(),
        }
    }
}

pub fn default_alphaxiv_api_url() -> String {
    "https://api.alphaxiv.org".to_string()
}

pub fn default_alphaxiv_web_url() -> String {
    "https://www.alphaxiv.org".to_string()
}

pub fn default_openalex_api_url() -> String {
    "https://api.openalex.org".to_string()
}

pub fn default_biorxiv_api_url() -> String {
    "https://api.biorxiv.org".to_string()
}

pub fn default_pubmed_api_url() -> String {
    "https://eutils.ncbi.nlm.nih.gov/entrez/eutils".to_string()
}

pub fn default_ncbi_email() -> String {
    "ai-agent@example.com".to_string()
}

pub fn default_verify_citations() -> bool {
    true
}

pub fn default_max_spawn_output_bytes() -> usize {
    8192
}

pub fn default_skills_enabled() -> bool {
    true
}

pub fn default_autonomous_max_rounds() -> u32 {
    5
}

pub fn default_autonomous_max_spawns_per_round() -> u32 {
    12
}

pub fn default_autonomous_max_total_spawns() -> u32 {
    60
}

pub fn default_autonomous_max_parallel() -> u32 {
    4
}

pub fn default_autonomous_slices_per_round() -> u32 {
    4
}

pub fn default_autonomous_min_credibility_score() -> f64 {
    0.6
}

pub fn default_tool_concurrency() -> usize {
    4
}

pub fn default_interval_max_parallel() -> u32 {
    4
}

pub fn default_fact_check_max_parallel() -> u32 {
    4
}

pub fn default_max_parallel_topics() -> u32 {
    2
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PromptConfig {
    #[serde(default = "default_prompt_query")]
    pub query: String,
}

impl Default for PromptConfig {
    fn default() -> Self {
        Self {
            query: default_prompt_query(),
        }
    }
}

fn default_prompt_query() -> String {
    "Hello! Tell me a one-sentence joke about programming.".to_string()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PromptTypedConfig {
    #[serde(default = "default_typed_query")]
    pub query: String,
}

impl Default for PromptTypedConfig {
    fn default() -> Self {
        Self {
            query: default_typed_query(),
        }
    }
}

fn default_typed_query() -> String {
    "Give me the GDP of Germany for each year 1990 to 2025".to_string()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DatabaseConfig {
    #[serde(default = "default_db_endpoint")]
    pub endpoint: String,
    #[serde(default = "default_db_namespace")]
    pub namespace: String,
    #[serde(default = "default_db_database")]
    pub database: String,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    /// SurrealDB signin scope: `"auto"` (default), `"root"`, `"namespace"`, or `"database"`.
    #[serde(default = "default_db_auth_level")]
    pub auth_level: Option<String>,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            endpoint: default_db_endpoint(),
            namespace: default_db_namespace(),
            database: default_db_database(),
            username: None,
            password: None,
            auth_level: default_db_auth_level(),
        }
    }
}

fn default_db_endpoint() -> String {
    String::new()
}

fn default_db_namespace() -> String {
    "data".to_string()
}

fn default_db_database() -> String {
    "ai".to_string()
}

pub fn default_db_auth_level() -> Option<String> {
    Some("auto".to_string())
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq)]
pub struct GrpcOauthConfig {
    #[serde(default)]
    pub well_known_url: Option<String>,
    #[serde(default)]
    pub token_url: Option<String>,
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub client_secret: Option<String>,
    #[serde(default)]
    pub jwks_url: Option<String>,
    #[serde(default)]
    pub issuer: Option<String>,
    #[serde(default)]
    pub audience: Option<String>,
    #[serde(default)]
    pub jwt_secret: Option<String>,
    #[serde(default)]
    pub jwt_public_key: Option<String>,
    #[serde(default)]
    pub static_tokens: Vec<String>,
    #[serde(default)]
    pub check_on_startup: Option<bool>,
}

fn has_non_empty_str(opt: Option<&str>) -> bool {
    opt.is_some_and(|s| !s.trim().is_empty())
}

impl GrpcOauthConfig {
    pub fn is_configured(&self) -> bool {
        [
            self.well_known_url.as_deref(),
            self.jwks_url.as_deref(),
            self.jwt_secret.as_deref(),
            self.jwt_public_key.as_deref(),
            self.client_id.as_deref(),
            self.client_secret.as_deref(),
        ]
        .into_iter()
        .any(has_non_empty_str)
            || self.static_tokens.iter().any(|t| !t.trim().is_empty())
    }
}

pub fn default_admin_user() -> String {
    "admin".to_string()
}

pub fn default_allow_unauthenticated_reflection() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct GrpcAuthConfig {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default = "default_admin_user")]
    pub admin_user: String,
    #[serde(default)]
    pub admin_password: Option<String>,
    #[serde(default)]
    pub oauth: GrpcOauthConfig,
    #[serde(default = "default_allow_unauthenticated_reflection")]
    pub allow_unauthenticated_reflection: bool,
}

impl Default for GrpcAuthConfig {
    fn default() -> Self {
        Self {
            enabled: None,
            admin_user: default_admin_user(),
            admin_password: None,
            oauth: GrpcOauthConfig::default(),
            allow_unauthenticated_reflection: default_allow_unauthenticated_reflection(),
        }
    }
}

impl GrpcAuthConfig {
    /// Returns true if authentication is explicitly enabled, or if unset and either
    /// admin_password or oauth is configured.
    pub fn is_active(&self) -> bool {
        match self.enabled {
            Some(explicit) => explicit,
            None => has_non_empty_str(self.admin_password.as_deref()) || self.oauth.is_configured(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GrpcConfig {
    #[serde(default = "default_grpc_host")]
    pub host: String,
    #[serde(default = "default_grpc_port")]
    pub port: u16,
    #[serde(default)]
    pub worker_threads: Option<usize>,
    #[serde(default = "default_grpc_http2_keepalive_interval_secs")]
    pub http2_keepalive_interval_secs: u64,
    #[serde(default = "default_grpc_http2_keepalive_timeout_secs")]
    pub http2_keepalive_timeout_secs: u64,
    #[serde(default = "default_grpc_tcp_keepalive_secs")]
    pub tcp_keepalive_secs: u64,
    #[serde(default)]
    pub auth: GrpcAuthConfig,
}

impl Default for GrpcConfig {
    fn default() -> Self {
        Self {
            host: default_grpc_host(),
            port: default_grpc_port(),
            worker_threads: None,
            http2_keepalive_interval_secs: default_grpc_http2_keepalive_interval_secs(),
            http2_keepalive_timeout_secs: default_grpc_http2_keepalive_timeout_secs(),
            tcp_keepalive_secs: default_grpc_tcp_keepalive_secs(),
            auth: GrpcAuthConfig::default(),
        }
    }
}

fn default_grpc_host() -> String {
    "127.0.0.1".to_string()
}

fn default_grpc_port() -> u16 {
    50051
}

pub fn default_grpc_http2_keepalive_interval_secs() -> u64 {
    30
}

pub fn default_grpc_http2_keepalive_timeout_secs() -> u64 {
    10
}

pub fn default_grpc_tcp_keepalive_secs() -> u64 {
    60
}

pub use crate::vault::{
    VaultConfig, VaultKeysConfig, default_vault_address, default_vault_auth_mount,
    default_vault_auto_renew, default_vault_enabled, default_vault_kv_version, default_vault_mount,
    default_vault_path,
};

fn parse_single_model_list_item(
    raw: &str,
    out: &mut Vec<String>,
    seen: &mut std::collections::HashSet<String>,
) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return;
    }

    if trimmed.starts_with('[')
        && trimmed.ends_with(']')
        && let Ok(arr) = serde_json::from_str::<Vec<String>>(trimmed)
    {
        for item in arr {
            parse_single_model_list_item(&item, out, seen);
        }
        return;
    }

    let unwrapped = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);

    for part in unwrapped.split(',') {
        let cleaned = part
            .trim()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .trim()
            .trim_matches(|c| c == '"' || c == '\'')
            .trim();
        if !cleaned.is_empty() && seen.insert(cleaned.to_string()) {
            out.push(cleaned.to_string());
        }
    }
}

/// Serde deserializer supporting both TOML/JSON arrays of model names and comma-separated / JSON-array strings.
pub fn deserialize_model_list<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct ModelListVisitor;

    impl<'de> serde::de::Visitor<'de> for ModelListVisitor {
        type Value = Vec<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a comma-separated string or a list of model names")
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(AppConfig::parse_model_list(&[value]))
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(AppConfig::parse_model_list(&[value]))
        }

        fn visit_seq<S>(self, mut seq: S) -> Result<Self::Value, S::Error>
        where
            S: serde::de::SeqAccess<'de>,
        {
            let mut items = Vec::new();
            while let Some(elem) = seq.next_element::<String>()? {
                items.push(elem);
            }
            Ok(AppConfig::parse_model_list(&items))
        }

        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Vec::new())
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Vec::new())
        }
    }

    deserializer.deserialize_any(ModelListVisitor)
}

/// Serde deserializer for optional model lists supporting both arrays and comma-separated strings.
pub fn deserialize_option_model_list<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct OptionModelListVisitor;

    impl<'de> serde::de::Visitor<'de> for OptionModelListVisitor {
        type Value = Option<Vec<String>>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("an optional comma-separated string or list of model names")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(None)
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: serde::Deserializer<'de>,
        {
            deserialize_model_list(deserializer).map(Some)
        }
    }

    deserializer.deserialize_option(OptionModelListVisitor)
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq)]
pub struct LocalLlmConfig {
    #[serde(default, alias = "url")]
    pub base_url: Option<String>,
    #[serde(default, alias = "key")]
    pub api_key: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(
        default,
        alias = "fall_back_models",
        deserialize_with = "deserialize_option_model_list"
    )]
    pub fallback_models: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq)]
pub struct QwenConfig {
    #[serde(default, alias = "url")]
    pub base_url: Option<String>,
    #[serde(default, alias = "key")]
    pub api_key: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(
        default,
        alias = "fall_back_models",
        deserialize_with = "deserialize_option_model_list"
    )]
    pub fallback_models: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq)]
pub struct ExaConfig {
    #[serde(default, alias = "url")]
    pub base_url: Option<String>,
    #[serde(default, alias = "key")]
    pub api_key: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq)]
pub struct OctenConfig {
    #[serde(default, alias = "url")]
    pub base_url: Option<String>,
    #[serde(default, alias = "key")]
    pub api_key: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum McpTransport {
    #[default]
    #[serde(alias = "streamable-http", alias = "http", alias = "streamablehttp")]
    StreamableHttp,
    Stdio,
}

impl fmt::Display for McpTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StreamableHttp => write!(f, "streamable_http"),
            Self::Stdio => write!(f, "stdio"),
        }
    }
}

impl std::str::FromStr for McpTransport {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "streamable_http" | "streamable-http" | "streamablehttp" | "http" => {
                Ok(Self::StreamableHttp)
            }
            "stdio" => Ok(Self::Stdio),
            other => Err(format!(
                "Unsupported MCP transport '{other}': allowed values are 'streamable_http' or 'stdio'."
            )),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct McpServerConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub transport: McpTransport,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub bearer_token: Option<String>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
}

impl Default for McpServerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            transport: McpTransport::StreamableHttp,
            url: None,
            username: None,
            password: None,
            bearer_token: None,
            headers: HashMap::new(),
            command: None,
            args: Vec::new(),
            env: HashMap::new(),
            allowed_tools: Vec::new(),
            timeout_secs: None,
        }
    }
}

pub fn default_mcp_timeout_secs() -> u64 {
    30
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct McpConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_mcp_timeout_secs")]
    pub default_timeout_secs: u64,
    #[serde(default)]
    pub servers: HashMap<String, McpServerConfig>,
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            default_timeout_secs: default_mcp_timeout_secs(),
            servers: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq)]
pub struct S3StorageConfig {
    #[serde(default, alias = "url")]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub bucket: Option<String>,
    #[serde(default, alias = "key", alias = "access_key_id")]
    pub access_key: Option<String>,
    #[serde(default, alias = "secret", alias = "secret_access_key")]
    pub secret_key: Option<String>,
    #[serde(default, alias = "token", alias = "session_token")]
    pub session_token: Option<String>,
    #[serde(default)]
    pub path_style: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AppConfig {
    #[serde(default)]
    pub provider: ModelProvider,
    #[serde(default)]
    pub gemini_api_key: String,
    #[serde(default, alias = "dashscope_api_key")]
    pub qwen_api_key: String,
    #[serde(
        default = "default_qwen_base_url",
        alias = "qwen_url",
        alias = "dashscope_base_url",
        alias = "dashscope_url"
    )]
    pub qwen_base_url: String,
    #[serde(default = "default_model")]
    pub model: String,
    #[serde(default = "default_qwen_model", alias = "dashscope_model")]
    pub qwen_model: String,
    #[serde(
        default,
        alias = "fall_back_models",
        alias = "qwen_fallback_models",
        deserialize_with = "deserialize_model_list"
    )]
    pub fallback_models: Vec<String>,
    #[serde(default)]
    pub qwen: Option<QwenConfig>,
    #[serde(default)]
    pub tool_search: Option<String>,
    #[serde(default, alias = "exa_key")]
    pub exa_api_key: String,
    #[serde(default = "default_exa_base_url", alias = "exa_url")]
    pub exa_base_url: String,
    #[serde(default)]
    pub exa: Option<ExaConfig>,
    #[serde(default, alias = "octen_key")]
    pub octen_api_key: String,
    #[serde(default = "default_octen_base_url", alias = "octen_url")]
    pub octen_base_url: String,
    #[serde(default)]
    pub octen: Option<OctenConfig>,
    #[serde(default, alias = "custom1", alias = "hosted1")]
    pub local1: Option<LocalLlmConfig>,
    #[serde(default, alias = "custom2", alias = "hosted2")]
    pub local2: Option<LocalLlmConfig>,
    #[serde(default)]
    pub s3: std::collections::HashMap<String, S3StorageConfig>,
    #[serde(default = "default_temperature")]
    pub temperature: Option<f64>,
    #[serde(default = "default_preamble")]
    pub preamble: Option<String>,
    #[serde(default)]
    pub variant: ExecutionVariant,
    #[serde(default)]
    pub prompt: PromptConfig,
    #[serde(default)]
    pub prompt_typed: PromptTypedConfig,
    #[serde(default)]
    pub db: DatabaseConfig,
    #[serde(default)]
    pub grpc: GrpcConfig,
    #[serde(default)]
    pub vault: VaultConfig,
    #[serde(default)]
    pub mcp: McpConfig,
    #[serde(default)]
    pub research: ResearchConfig,
}

pub fn default_qwen_base_url() -> String {
    "https://dashscope-intl.aliyuncs.com/compatible-mode/v1".to_string()
}

pub fn default_qwen_model() -> String {
    "qwen-plus".to_string()
}

pub fn default_exa_base_url() -> String {
    "https://api.exa.ai".to_string()
}

pub fn default_octen_base_url() -> String {
    "https://api.octen.ai".to_string()
}

fn default_model() -> String {
    "gemini-3.5-flash-lite".to_string()
}

fn default_temperature() -> Option<f64> {
    Some(0.0)
}

fn default_preamble() -> Option<String> {
    Some("You are a helpful assistant.".to_string())
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            provider: ModelProvider::default(),
            gemini_api_key: String::new(),
            qwen_api_key: String::new(),
            qwen_base_url: default_qwen_base_url(),
            model: default_model(),
            qwen_model: default_qwen_model(),
            fallback_models: Vec::new(),
            qwen: None,
            tool_search: None,
            exa_api_key: String::new(),
            exa_base_url: default_exa_base_url(),
            exa: None,
            octen_api_key: String::new(),
            octen_base_url: default_octen_base_url(),
            octen: None,
            local1: None,
            local2: None,
            temperature: default_temperature(),
            preamble: default_preamble(),
            variant: ExecutionVariant::default(),
            prompt: PromptConfig::default(),
            prompt_typed: PromptTypedConfig::default(),
            db: DatabaseConfig::default(),
            grpc: GrpcConfig::default(),
            vault: VaultConfig::default(),
            s3: HashMap::new(),
            mcp: McpConfig::default(),
            research: ResearchConfig::default(),
        }
    }
}

fn first_raw_env(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| std::env::var(k).ok())
}

fn first_trimmed_env(keys: &[&str]) -> Option<String> {
    first_raw_env(keys)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn non_empty_trimmed_value(val: Option<&serde_json::Value>) -> Option<String> {
    val.and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn apply_local_llm_env(
    target: &mut Option<LocalLlmConfig>,
    url_keys: &[&str],
    key_keys: &[&str],
    model_keys: &[&str],
) {
    if let Some(url) = first_trimmed_env(url_keys) {
        let entry = target.get_or_insert_with(Default::default);
        entry.base_url = Some(url.trim_end_matches('/').to_string());
    }
    if let Some(key) = first_trimmed_env(key_keys) {
        let entry = target.get_or_insert_with(Default::default);
        entry.api_key = Some(key);
    }
    if let Some(model) = first_trimmed_env(model_keys) {
        let entry = target.get_or_insert_with(Default::default);
        entry.model = Some(model);
    }
    if let Some(local) = target.as_mut()
        && let Some(ref mut url) = local.base_url
    {
        *url = url.trim().trim_end_matches('/').to_string();
    }
}

fn apply_local_llm_secrets(
    secret_map: &serde_json::Map<String, serde_json::Value>,
    target: &mut Option<LocalLlmConfig>,
    url_keys: &[&str],
    key_keys: &[&str],
    model_keys: &[&str],
) -> usize {
    let mut updated = 0;
    let first_val = |keys: &[&str]| {
        keys.iter()
            .find_map(|k| non_empty_trimmed_value(secret_map.get(*k)))
    };

    if let Some(url) = first_val(url_keys) {
        let normalized = url.trim_end_matches('/').to_string();
        if !normalized.is_empty() {
            target.get_or_insert_with(Default::default).base_url = Some(normalized);
            updated += 1;
        }
    }
    if let Some(key) = first_val(key_keys) {
        target.get_or_insert_with(Default::default).api_key = Some(key);
        updated += 1;
    }
    if let Some(model) = first_val(model_keys) {
        target.get_or_insert_with(Default::default).model = Some(model);
        updated += 1;
    }
    updated
}

fn should_fallback_oauth_jwt_secret(oauth: &GrpcOauthConfig) -> bool {
    ![
        oauth.jwt_secret.as_deref(),
        oauth.jwt_public_key.as_deref(),
        oauth.well_known_url.as_deref(),
        oauth.jwks_url.as_deref(),
    ]
    .into_iter()
    .any(has_non_empty_str)
}

fn parse_bool_flag(s: &str) -> bool {
    let trimmed = s.trim();
    trimmed.eq_ignore_ascii_case("true") || trimmed == "1"
}

fn resolve_optional_api_key(
    override_key: Option<&str>,
    primary: &str,
    nested: Option<&str>,
) -> Option<String> {
    if let Some(key) = override_key.map(str::trim).filter(|k| !k.is_empty()) {
        return Some(key.to_string());
    }
    if !primary.trim().is_empty() {
        return Some(primary.trim().to_string());
    }
    nested
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(ToString::to_string)
}

fn resolve_optional_base_url(
    nested: Option<&str>,
    primary: &str,
    default_fn: fn() -> String,
) -> String {
    if let Some(url) = nested
        .map(|u| u.trim().trim_end_matches('/'))
        .filter(|u| !u.is_empty())
    {
        return url.to_string();
    }
    let trimmed = primary.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        default_fn()
    } else {
        trimmed.to_string()
    }
}

impl AppConfig {
    /// Splits, trims, strips optional brackets/quotes, filters empty entries,
    /// and deduplicates a list of model names while preserving order.
    pub fn parse_model_list<S: AsRef<str>>(raw_items: &[S]) -> Vec<String> {
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for item in raw_items {
            parse_single_model_list_item(item.as_ref(), &mut out, &mut seen);
        }
        out
    }

    /// Resolves the ordered fallback model list for `provider`, preferring non-empty
    /// per-request `override_models`, then provider-specific config (`[local1]`, `[local2]`,
    /// or `[qwen]`), and falling back to top-level `fallback_models`.
    pub fn resolve_fallback_models(
        &self,
        provider: ModelProvider,
        override_models: &[String],
    ) -> Vec<String> {
        let parsed_override = Self::parse_model_list(override_models);
        if !parsed_override.is_empty() {
            return parsed_override;
        }

        match provider {
            ModelProvider::Local1 | ModelProvider::Local2 => {
                let local_cfg = match provider {
                    ModelProvider::Local1 => self.local1.as_ref(),
                    ModelProvider::Local2 => self.local2.as_ref(),
                    _ => None,
                };
                if let Some(list) = local_cfg.and_then(|c| c.fallback_models.as_deref()) {
                    let parsed = Self::parse_model_list(list);
                    if !parsed.is_empty() {
                        return parsed;
                    }
                }
            }
            ModelProvider::Qwen => {
                let top = Self::parse_model_list(&self.fallback_models);
                if !top.is_empty() {
                    return top;
                }
                if let Some(list) = self
                    .qwen
                    .as_ref()
                    .and_then(|q| q.fallback_models.as_deref())
                {
                    let parsed = Self::parse_model_list(list);
                    if !parsed.is_empty() {
                        return parsed;
                    }
                }
                return Vec::new();
            }
            ModelProvider::Gemini => {}
        }

        Self::parse_model_list(&self.fallback_models)
    }

    /// Resolves the full deduplicated model try-chain starting with `primary_model`
    /// followed by the configured/overridden fallback models in order.
    pub fn resolve_model_chain(
        &self,
        provider: ModelProvider,
        primary_model: &str,
        override_models: &[String],
    ) -> Vec<String> {
        let mut chain = Vec::new();
        let mut seen = std::collections::HashSet::new();

        let primary = primary_model.trim();
        if !primary.is_empty() && seen.insert(primary.to_string()) {
            chain.push(primary.to_string());
        }

        for model in self.resolve_fallback_models(provider, override_models) {
            if seen.insert(model.clone()) {
                chain.push(model);
            }
        }

        chain
    }

    /// Resolves an S3 storage configuration by connection name.
    /// If connection_name is None or empty:
    /// 1. Tries "default"
    /// 2. If only one S3 connection is defined in config, returns that one.
    /// 3. Returns None if no connection matches.
    pub fn get_s3_connection(
        &self,
        connection_name: Option<&str>,
    ) -> Option<(&str, &S3StorageConfig)> {
        if let Some(name) = connection_name.filter(|n| !n.trim().is_empty()) {
            self.s3.get_key_value(name).map(|(k, v)| (k.as_str(), v))
        } else if let Some((k, v)) = self.s3.get_key_value("default") {
            Some((k.as_str(), v))
        } else if self.s3.len() == 1 {
            self.s3.iter().next().map(|(k, v)| (k.as_str(), v))
        } else {
            None
        }
    }

    /// Resolves the Exa.ai API key to use, preferring the per-request override if non-empty,
    /// otherwise falling back to the configured `exa_api_key` (or `[exa].api_key`).
    pub fn resolve_exa_api_key(&self, override_key: Option<&str>) -> Option<String> {
        resolve_optional_api_key(
            override_key,
            &self.exa_api_key,
            self.exa.as_ref().and_then(|e| e.api_key.as_deref()),
        )
    }

    /// Resolves the Exa.ai base URL, preferring `[exa].base_url` if set, else `exa_base_url`.
    pub fn resolve_exa_base_url(&self) -> String {
        resolve_optional_base_url(
            self.exa.as_ref().and_then(|e| e.base_url.as_deref()),
            &self.exa_base_url,
            default_exa_base_url,
        )
    }

    /// Resolves the Octen.ai API key to use, preferring the per-request override if non-empty,
    /// otherwise falling back to the configured `octen_api_key` (or `[octen].api_key`).
    pub fn resolve_octen_api_key(&self, override_key: Option<&str>) -> Option<String> {
        resolve_optional_api_key(
            override_key,
            &self.octen_api_key,
            self.octen.as_ref().and_then(|o| o.api_key.as_deref()),
        )
    }

    /// Resolves the Octen.ai base URL, preferring `[octen].base_url` if set, else `octen_base_url`.
    pub fn resolve_octen_base_url(&self) -> String {
        resolve_optional_base_url(
            self.octen.as_ref().and_then(|o| o.base_url.as_deref()),
            &self.octen_base_url,
            default_octen_base_url,
        )
    }

    /// Resolves which external search tools (Exa.ai and/or Octen.ai) and API keys to enable
    /// based on request overrides and config defaults.
    pub fn resolve_search_tools(
        &self,
        tool_search_override: Option<&str>,
        tool_search_api_key_override: Option<&str>,
        enable_exa: Option<bool>,
        exa_api_key_override: Option<&str>,
        enable_octen: Option<bool>,
        octen_api_key_override: Option<&str>,
    ) -> Result<(bool, Option<String>, bool, Option<String>), String> {
        let clean_opt = |opt: Option<&str>| -> Option<String> {
            opt.map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
        };

        let generic_key = clean_opt(tool_search_api_key_override);
        let exa_override = clean_opt(exa_api_key_override).or_else(|| generic_key.clone());
        let octen_override = clean_opt(octen_api_key_override).or(generic_key);

        let has_exa_key_override = clean_opt(exa_api_key_override).is_some();
        let has_octen_key_override = clean_opt(octen_api_key_override).is_some();

        let (use_exa, use_octen) = if let Some(raw_ts) = clean_opt(tool_search_override) {
            let provider: ToolSearchProvider = raw_ts.parse()?;
            (
                provider.uses_exa() || enable_exa.unwrap_or(false),
                provider.uses_octen() || enable_octen.unwrap_or(false),
            )
        } else if enable_exa.is_some()
            || enable_octen.is_some()
            || has_exa_key_override
            || has_octen_key_override
        {
            (
                enable_exa.unwrap_or(has_exa_key_override),
                enable_octen.unwrap_or(has_octen_key_override),
            )
        } else if let Some(cfg_ts) = clean_opt(self.tool_search.as_deref()) {
            let provider: ToolSearchProvider = cfg_ts.parse()?;
            (provider.uses_exa(), provider.uses_octen())
        } else {
            (false, false)
        };

        let resolved_exa_key = if use_exa {
            Some(self.resolve_exa_api_key(exa_override.as_deref()).ok_or_else(|| {
                "Exa API key is not configured. Please set EXA_API_KEY, exa_api_key in config.toml, OpenBao/Vault, or pass exa_api_key / tool_search_api_key in the gRPC request.".to_string()
            })?)
        } else {
            None
        };

        let resolved_octen_key = if use_octen {
            Some(self.resolve_octen_api_key(octen_override.as_deref()).ok_or_else(|| {
                "Octen API key is not configured. Please set OCTEN_API_KEY, octen_api_key in config.toml, OpenBao/Vault, or pass octen_api_key / tool_search_api_key in the gRPC request.".to_string()
            })?)
        } else {
            None
        };

        Ok((use_exa, resolved_exa_key, use_octen, resolved_octen_key))
    }

    /// Resolves whether Exa, Octen, and/or keyless scientific literature tools should be enabled.
    /// Keeps [`ToolSearchProvider`] parsing strictly backwards-compatible while also accepting
    /// comma/plus-delimited tokens containing `"literature"` / `"papers"` (e.g. `"exa,literature"`).
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub fn resolve_search_tools_with_literature(
        &self,
        tool_search_override: Option<&str>,
        tool_search_api_key_override: Option<&str>,
        enable_exa: Option<bool>,
        exa_api_key_override: Option<&str>,
        enable_octen: Option<bool>,
        octen_api_key_override: Option<&str>,
        enable_literature: Option<bool>,
    ) -> Result<(bool, Option<String>, bool, Option<String>, bool), String> {
        let clean_opt = |opt: Option<&str>| -> Option<String> {
            opt.map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
        };

        let mut lit_from_token = false;
        let filtered_ts: Option<String> = if let Some(raw) = clean_opt(tool_search_override) {
            let parts: Vec<String> = raw
                .split([',', '+'])
                .map(|p| p.trim().to_ascii_lowercase())
                .filter(|p| !p.is_empty())
                .collect();
            let mut non_lit = Vec::new();
            for part in parts {
                if matches!(part.as_str(), "literature" | "papers" | "scholar") {
                    lit_from_token = true;
                } else {
                    non_lit.push(part);
                }
            }
            if non_lit.is_empty() {
                Some("none".to_string())
            } else {
                Some(non_lit.join(","))
            }
        } else if let Some(cfg_ts) = clean_opt(self.tool_search.as_deref()) {
            let parts: Vec<String> = cfg_ts
                .split([',', '+'])
                .map(|p| p.trim().to_ascii_lowercase())
                .filter(|p| !p.is_empty())
                .collect();
            let mut non_lit = Vec::new();
            for part in parts {
                if matches!(part.as_str(), "literature" | "papers" | "scholar") {
                    lit_from_token = true;
                } else {
                    non_lit.push(part);
                }
            }
            if non_lit.is_empty() {
                Some("none".to_string())
            } else {
                Some(non_lit.join(","))
            }
        } else {
            None
        };

        let (use_exa, exa_key, use_octen, octen_key) = self.resolve_search_tools(
            filtered_ts.as_deref(),
            tool_search_api_key_override,
            enable_exa,
            exa_api_key_override,
            enable_octen,
            octen_api_key_override,
        )?;

        let use_literature =
            enable_literature.unwrap_or(self.research.enable_literature || lit_from_token);

        Ok((use_exa, exa_key, use_octen, octen_key, use_literature))
    }

    /// Resolves the Tokio worker thread count for `grpc_server` before the runtime is started.
    ///
    /// Precedence:
    /// 1. `GRPC_WORKER_THREADS` / `TOKIO_WORKER_THREADS` / `APP_GRPC_WORKER_THREADS` env vars (`> 0`).
    /// 2. `[grpc].worker_threads` from config file (`> 0`).
    /// 3. `std::thread::available_parallelism().max(4)` (so CPU-limited Docker/Kubernetes pods
    ///    still run at least 4 worker threads for concurrent async I/O).
    pub fn resolve_grpc_worker_threads() -> usize {
        if let Some(workers) = first_trimmed_env(&[
            "GRPC_WORKER_THREADS",
            "TOKIO_WORKER_THREADS",
            "APP_GRPC_WORKER_THREADS",
        ])
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        {
            return workers;
        }

        if let Some(workers) = Self::load_from_config()
            .ok()
            .and_then(|c| c.grpc.worker_threads)
            .filter(|&n| n > 0)
        {
            return workers;
        }

        std::thread::available_parallelism()
            .map(|n| n.get().max(4))
            .unwrap_or(4)
    }

    pub fn load_from_config() -> Result<Self, ConfigError> {
        let env_map: config::Map<String, String> = std::env::vars()
            .filter(|(k, _)| {
                !matches!(
                    k.as_str(),
                    "FALLBACK_MODELS" | "FALL_BACK_MODELS" | "QWEN_FALLBACK_MODELS"
                )
            })
            .collect();

        let builder = Config::builder()
            .set_default("provider", "gemini")?
            .set_default("gemini_api_key", "")?
            .set_default("qwen_api_key", "")?
            .set_default("qwen_base_url", default_qwen_base_url())?
            .set_default("exa_api_key", "")?
            .set_default("exa_base_url", default_exa_base_url())?
            .set_default("octen_api_key", "")?
            .set_default("octen_base_url", default_octen_base_url())?
            .set_default("model", default_model())?
            .set_default("qwen_model", default_qwen_model())?
            .set_default("temperature", 0.0)?
            .set_default("preamble", "You are a helpful assistant.")?
            .set_default("variant", "typed")?
            .set_default("prompt.query", default_prompt_query())?
            .set_default("prompt_typed.query", default_typed_query())?
            .set_default("db.endpoint", default_db_endpoint())?
            .set_default("db.namespace", default_db_namespace())?
            .set_default("db.database", default_db_database())?
            .set_default("db.auth_level", "auto")?
            .set_default("grpc.host", default_grpc_host())?
            .set_default("grpc.port", default_grpc_port() as i64)?
            .set_default(
                "grpc.http2_keepalive_interval_secs",
                default_grpc_http2_keepalive_interval_secs() as i64,
            )?
            .set_default(
                "grpc.http2_keepalive_timeout_secs",
                default_grpc_http2_keepalive_timeout_secs() as i64,
            )?
            .set_default(
                "grpc.tcp_keepalive_secs",
                default_grpc_tcp_keepalive_secs() as i64,
            )?
            .set_default(
                "research.tool_concurrency",
                default_tool_concurrency() as i64,
            )?
            .set_default(
                "research.interval_max_parallel",
                default_interval_max_parallel() as i64,
            )?
            .set_default(
                "research.fact_check_max_parallel",
                default_fact_check_max_parallel() as i64,
            )?
            .set_default(
                "research.max_parallel_topics",
                default_max_parallel_topics() as i64,
            )?
            .set_default(
                "grpc.auth.allow_unauthenticated_reflection",
                default_allow_unauthenticated_reflection(),
            )?
            .set_default("vault.enabled", default_vault_enabled())?
            .set_default("vault.address", default_vault_address())?
            .set_default("vault.mount", default_vault_mount())?
            .set_default("vault.path", default_vault_path())?
            .set_default("vault.kv_version", default_vault_kv_version() as i64)?
            .set_default("vault.auto_renew", default_vault_auto_renew())?
            .set_default("mcp.enabled", false)?
            .set_default(
                "mcp.default_timeout_secs",
                default_mcp_timeout_secs() as i64,
            )?
            .add_source(File::with_name("config/config").required(false))
            .add_source(File::with_name("config").required(false))
            .add_source(Environment::with_prefix("APP").separator("_"))
            .add_source(Environment::default().source(Some(env_map)));

        let mut config: AppConfig = builder.build()?.try_deserialize()?;

        // If [qwen] table was configured in TOML, apply non-empty values
        if let Some(ref qwen) = config.qwen {
            if let Some(ref url) = qwen.base_url
                && !url.trim().is_empty()
            {
                config.qwen_base_url = url.trim().to_string();
            }
            if let Some(ref key) = qwen.api_key
                && !key.trim().is_empty()
            {
                config.qwen_api_key = key.trim().to_string();
            }
            if let Some(ref qm) = qwen.model
                && !qm.trim().is_empty()
            {
                config.qwen_model = qm.trim().to_string();
            }
            if config.fallback_models.is_empty()
                && let Some(ref qwen_fallbacks) = qwen.fallback_models
            {
                let parsed = Self::parse_model_list(qwen_fallbacks);
                if !parsed.is_empty() {
                    config.fallback_models = parsed;
                }
            }
        }

        if let Some(p) = first_raw_env(&["PROVIDER", "APP_PROVIDER", "AI_PROVIDER"])
            && let Ok(provider) = p.parse::<ModelProvider>()
        {
            config.provider = provider;
        }

        if let Some(key) = first_trimmed_env(&["GEMINI_API_KEY"]) {
            config.gemini_api_key = key;
        }

        if let Some(key) = first_trimmed_env(&[
            "QWEN_API_KEY",
            "DASHSCOPE_API_KEY",
            "APP_QWEN_API_KEY",
            "APP_DASHSCOPE_API_KEY",
        ]) {
            config.qwen_api_key = key;
        }

        if let Some(base_url) = first_trimmed_env(&[
            "QWEN_BASE_URL",
            "DASHSCOPE_BASE_URL",
            "APP_QWEN_BASE_URL",
            "QWEN_URL",
            "DASHSCOPE_URL",
        ]) {
            config.qwen_base_url = base_url;
        }

        // Normalize qwen_base_url by stripping any trailing slash
        config.qwen_base_url = config
            .qwen_base_url
            .trim()
            .trim_end_matches('/')
            .to_string();

        if let Some(qm) = first_trimmed_env(&["QWEN_MODEL", "APP_QWEN_MODEL"]) {
            config.qwen_model = qm;
        }

        if let Some(raw_fallbacks) = first_trimmed_env(&[
            "FALLBACK_MODELS",
            "FALL_BACK_MODELS",
            "QWEN_FALLBACK_MODELS",
            "APP_FALLBACK_MODELS",
            "APP_QWEN_FALLBACK_MODELS",
        ]) {
            config.fallback_models = Self::parse_model_list(&[raw_fallbacks]);
        }

        // If [exa] table was configured in TOML, apply non-empty values
        if let Some(ref exa) = config.exa {
            if let Some(ref url) = exa.base_url
                && !url.trim().is_empty()
            {
                config.exa_base_url = url.trim().to_string();
            }
            if let Some(ref key) = exa.api_key
                && !key.trim().is_empty()
            {
                config.exa_api_key = key.trim().to_string();
            }
        }

        if let Some(key) = first_trimmed_env(&["EXA_API_KEY", "APP_EXA_API_KEY", "EXA_KEY"]) {
            config.exa_api_key = key;
        }

        if let Some(base_url) = first_trimmed_env(&["EXA_BASE_URL", "APP_EXA_BASE_URL", "EXA_URL"])
        {
            config.exa_base_url = base_url;
        }

        config.exa_base_url = config.exa_base_url.trim().trim_end_matches('/').to_string();

        // If [octen] table was configured in TOML, apply non-empty values
        if let Some(ref octen) = config.octen {
            if let Some(ref url) = octen.base_url
                && !url.trim().is_empty()
            {
                config.octen_base_url = url.trim().to_string();
            }
            if let Some(ref key) = octen.api_key
                && !key.trim().is_empty()
            {
                config.octen_api_key = key.trim().to_string();
            }
        }

        if let Some(key) = first_trimmed_env(&["OCTEN_API_KEY", "APP_OCTEN_API_KEY", "OCTEN_KEY"]) {
            config.octen_api_key = key;
        }

        if let Some(base_url) =
            first_trimmed_env(&["OCTEN_BASE_URL", "APP_OCTEN_BASE_URL", "OCTEN_URL"])
        {
            config.octen_base_url = base_url;
        }

        config.octen_base_url = config
            .octen_base_url
            .trim()
            .trim_end_matches('/')
            .to_string();

        if let Some(ts) = first_trimmed_env(&["TOOL_SEARCH", "APP_TOOL_SEARCH"]) {
            config.tool_search = Some(ts);
        }

        // Environment variable overrides and base URL normalization for local1 / local2
        apply_local_llm_env(
            &mut config.local1,
            &[
                "LOCAL1_BASE_URL",
                "APP_LOCAL1_BASE_URL",
                "LOCAL1_URL",
                "CUSTOM1_BASE_URL",
            ],
            &["LOCAL1_API_KEY", "APP_LOCAL1_API_KEY", "CUSTOM1_API_KEY"],
            &["LOCAL1_MODEL", "APP_LOCAL1_MODEL", "CUSTOM1_MODEL"],
        );
        apply_local_llm_env(
            &mut config.local2,
            &[
                "LOCAL2_BASE_URL",
                "APP_LOCAL2_BASE_URL",
                "LOCAL2_URL",
                "CUSTOM2_BASE_URL",
            ],
            &["LOCAL2_API_KEY", "APP_LOCAL2_API_KEY", "CUSTOM2_API_KEY"],
            &["LOCAL2_MODEL", "APP_LOCAL2_MODEL", "CUSTOM2_MODEL"],
        );

        if let Some(pass) = first_trimmed_env(&[
            "SURREAL_PASS",
            "SURREALDB_PASS",
            "APP_SURREALDB_PASS",
            "APP_SURREAL_PASS",
            "DB_PASSWORD",
            "APP_DB_PASSWORD",
        ]) {
            config.db.password = Some(pass);
        }

        if let Some(user) = first_trimmed_env(&[
            "SURREAL_USER",
            "SURREALDB_USER",
            "APP_SURREALDB_USER",
            "APP_SURREAL_USER",
            "DB_USERNAME",
            "DB_USER",
            "APP_DB_USER",
        ]) {
            config.db.username = Some(user);
        }

        if let Some(endpoint) = first_trimmed_env(&[
            "SURREAL_URL",
            "SURREALDB_URL",
            "DB_ENDPOINT",
            "APP_SURREAL_URL",
            "APP_SURREALDB_URL",
            "APP_DB_ENDPOINT",
        ]) {
            config.db.endpoint = endpoint;
        }

        if let Some(ns) = first_trimmed_env(&[
            "SURREAL_NS",
            "SURREALDB_NS",
            "APP_SURREALDB_NS",
            "APP_SURREAL_NS",
            "DB_NAMESPACE",
            "APP_DB_NAMESPACE",
        ]) {
            config.db.namespace = ns;
        }

        if let Some(db) = first_trimmed_env(&[
            "SURREAL_DB",
            "SURREALDB_DB",
            "APP_SURREALDB_DB",
            "APP_SURREAL_DB",
            "DB_DATABASE",
            "APP_DB_DATABASE",
        ]) {
            config.db.database = db;
        }

        if let Some(auth_level) = first_trimmed_env(&[
            "SURREALDB_AUTH_LEVEL",
            "SURREAL_AUTH_LEVEL",
            "DB_AUTH_LEVEL",
            "APP_SURREALDB_AUTH_LEVEL",
            "APP_SURREAL_AUTH_LEVEL",
            "APP_DB_AUTH_LEVEL",
        ]) {
            config.db.auth_level = Some(auth_level);
        }

        if let Some(host) = first_trimmed_env(&["GRPC_HOST", "APP_GRPC_HOST"]) {
            config.grpc.host = host;
        }

        if let Some(port_str) = first_trimmed_env(&["GRPC_PORT", "APP_GRPC_PORT"])
            && let Ok(port) = port_str.parse::<u16>()
        {
            config.grpc.port = port;
        }

        if let Some(workers_str) = first_trimmed_env(&[
            "GRPC_WORKER_THREADS",
            "TOKIO_WORKER_THREADS",
            "APP_GRPC_WORKER_THREADS",
        ]) && let Ok(workers) = workers_str.parse::<usize>()
            && workers > 0
        {
            config.grpc.worker_threads = Some(workers);
        }

        if let Some(v) = first_trimmed_env(&[
            "GRPC_HTTP2_KEEPALIVE_INTERVAL_SECS",
            "APP_GRPC_HTTP2_KEEPALIVE_INTERVAL_SECS",
        ]) && let Ok(secs) = v.parse::<u64>()
        {
            config.grpc.http2_keepalive_interval_secs = secs;
        }

        if let Some(v) = first_trimmed_env(&[
            "GRPC_HTTP2_KEEPALIVE_TIMEOUT_SECS",
            "APP_GRPC_HTTP2_KEEPALIVE_TIMEOUT_SECS",
        ]) && let Ok(secs) = v.parse::<u64>()
        {
            config.grpc.http2_keepalive_timeout_secs = secs;
        }

        if let Some(v) =
            first_trimmed_env(&["GRPC_TCP_KEEPALIVE_SECS", "APP_GRPC_TCP_KEEPALIVE_SECS"])
            && let Ok(secs) = v.parse::<u64>()
        {
            config.grpc.tcp_keepalive_secs = secs;
        }

        if let Some(admin_pw) = first_trimmed_env(&[
            "ADMIN_PASSWORD",
            "GRPC_ADMIN_PASSWORD",
            "APP_ADMIN_PASSWORD",
            "APP_GRPC_ADMIN_PASSWORD",
            "APP_GRPC_AUTH_ADMIN_PASSWORD",
        ]) {
            config.grpc.auth.admin_password = Some(admin_pw);
        }

        if let Some(admin_user) = first_trimmed_env(&[
            "ADMIN_USER",
            "GRPC_ADMIN_USER",
            "APP_ADMIN_USER",
            "APP_GRPC_ADMIN_USER",
        ]) {
            config.grpc.auth.admin_user = admin_user;
        }

        if let Some(auth_enabled) = first_raw_env(&["GRPC_AUTH_ENABLED", "APP_GRPC_AUTH_ENABLED"]) {
            config.grpc.auth.enabled = Some(parse_bool_flag(&auth_enabled));
        }

        if let Some(allow_refl) = first_raw_env(&[
            "GRPC_ALLOW_UNAUTHENTICATED_REFLECTION",
            "APP_GRPC_ALLOW_UNAUTHENTICATED_REFLECTION",
            "ALLOW_UNAUTHENTICATED_REFLECTION",
        ]) {
            config.grpc.auth.allow_unauthenticated_reflection = parse_bool_flag(&allow_refl);
        }

        if let Some(jwks) = first_trimmed_env(&[
            "OAUTH_JWKS_URL",
            "GRPC_OAUTH_JWKS_URL",
            "APP_OAUTH_JWKS_URL",
        ]) {
            config.grpc.auth.oauth.jwks_url = Some(jwks);
        }

        if let Some(iss) =
            first_trimmed_env(&["OAUTH_ISSUER", "GRPC_OAUTH_ISSUER", "APP_OAUTH_ISSUER"])
        {
            config.grpc.auth.oauth.issuer = Some(iss);
        }

        if let Some(aud) = first_trimmed_env(&[
            "OAUTH_AUDIENCE",
            "GRPC_OAUTH_AUDIENCE",
            "APP_OAUTH_AUDIENCE",
        ]) {
            config.grpc.auth.oauth.audience = Some(aud);
        }

        if let Some(secret) = first_trimmed_env(&[
            "OAUTH_JWT_SECRET",
            "GRPC_OAUTH_JWT_SECRET",
            "APP_OAUTH_JWT_SECRET",
            "AI_GRPC_OAUTH_SECRET",
            "GRPC_OAUTH_SECRET",
        ]) {
            config.grpc.auth.oauth.jwt_secret = Some(secret);
        }

        if let Some(pub_key) = first_trimmed_env(&[
            "OAUTH_JWT_PUBLIC_KEY",
            "GRPC_OAUTH_JWT_PUBLIC_KEY",
            "APP_OAUTH_JWT_PUBLIC_KEY",
        ]) {
            config.grpc.auth.oauth.jwt_public_key = Some(pub_key);
        }

        if let Some(enabled_str) =
            first_raw_env(&["VAULT_ENABLED", "OPENBAO_ENABLED", "APP_VAULT_ENABLED"])
        {
            config.vault.enabled = parse_bool_flag(&enabled_str);
        }

        if let Some(addr) = first_trimmed_env(&[
            "VAULT_ADDR",
            "OPENBAO_ADDR",
            "APP_VAULT_ADDR",
            "APP_VAULT_ADDRESS",
        ]) {
            config.vault.address = addr;
        }

        if let Some(role_id) = first_trimmed_env(&[
            "VAULT_ROLE_ID",
            "OPENBAO_ROLE_ID",
            "APP_VAULT_ROLE_ID",
            "VAULT_APPROLE_ROLE_ID",
            "OPENBAO_APPROLE_ROLE_ID",
        ]) {
            config.vault.role_id = Some(role_id);
        }

        if let Some(secret_id) = first_trimmed_env(&[
            "VAULT_SECRET_ID",
            "OPENBAO_SECRET_ID",
            "APP_VAULT_SECRET_ID",
            "VAULT_APPROLE_SECRET_ID",
            "OPENBAO_APPROLE_SECRET_ID",
        ]) {
            config.vault.secret_id = Some(secret_id);
        }

        if let Some(auth_mount) = first_trimmed_env(&[
            "VAULT_AUTH_MOUNT",
            "OPENBAO_AUTH_MOUNT",
            "APP_VAULT_AUTH_MOUNT",
            "VAULT_APPROLE_MOUNT",
            "OPENBAO_APPROLE_MOUNT",
            "APP_VAULT_APPROLE_MOUNT",
        ]) {
            config.vault.auth_mount = auth_mount;
        }

        if let Some(token) = first_trimmed_env(&["VAULT_TOKEN", "OPENBAO_TOKEN", "APP_VAULT_TOKEN"])
        {
            config.vault.token = Some(token);
        }

        if let Some(mount) = first_trimmed_env(&["VAULT_MOUNT", "OPENBAO_MOUNT", "APP_VAULT_MOUNT"])
        {
            config.vault.mount = mount;
        }

        if let Some(path) = first_trimmed_env(&["VAULT_PATH", "OPENBAO_PATH", "APP_VAULT_PATH"]) {
            config.vault.path = path;
        }

        if let Some(ns) = first_trimmed_env(&[
            "VAULT_NAMESPACE",
            "OPENBAO_NAMESPACE",
            "APP_VAULT_NAMESPACE",
        ]) {
            config.vault.namespace = Some(ns);
        }

        if let Some(ver_str) = first_raw_env(&[
            "VAULT_KV_VERSION",
            "OPENBAO_KV_VERSION",
            "APP_VAULT_KV_VERSION",
        ]) && let Ok(ver) = ver_str.trim().parse::<u32>()
        {
            config.vault.kv_version = ver;
        }

        if let Some(auto_renew_str) = first_raw_env(&[
            "VAULT_AUTO_RENEW",
            "OPENBAO_AUTO_RENEW",
            "APP_VAULT_AUTO_RENEW",
        ]) {
            config.vault.auto_renew = parse_bool_flag(&auto_renew_str);
        }

        if let Some(inc) = first_trimmed_env(&[
            "VAULT_RENEW_INCREMENT",
            "OPENBAO_RENEW_INCREMENT",
            "APP_VAULT_RENEW_INCREMENT",
        ]) {
            config.vault.renew_increment = Some(inc);
        }

        // OpenResearch-inspired [research] environment variable overrides
        if let Some(v) = first_raw_env(&[
            "RESEARCH_ENABLE_LITERATURE",
            "ENABLE_LITERATURE",
            "APP_RESEARCH_ENABLE_LITERATURE",
        ]) {
            config.research.enable_literature = parse_bool_flag(&v);
        }
        if let Some(v) = first_trimmed_env(&["ALPHAXIV_API_URL", "APP_ALPHAXIV_API_URL"]) {
            config.research.alphaxiv_api_url = v;
        }
        if let Some(v) = first_trimmed_env(&["ALPHAXIV_WEB_URL", "APP_ALPHAXIV_WEB_URL"]) {
            config.research.alphaxiv_web_url = v;
        }
        if let Some(v) = first_trimmed_env(&["OPENALEX_API_URL", "APP_OPENALEX_API_URL"]) {
            config.research.openalex_api_url = v;
        }
        if let Some(v) = first_trimmed_env(&["OPENALEX_API_KEY", "APP_OPENALEX_API_KEY"]) {
            config.research.openalex_api_key = Some(v);
        }
        if let Some(v) = first_trimmed_env(&["OPENALEX_MAILTO", "APP_OPENALEX_MAILTO"]) {
            config.research.openalex_mailto = Some(v);
        }
        if let Some(v) = first_trimmed_env(&["BIORXIV_API_URL", "APP_BIORXIV_API_URL"]) {
            config.research.biorxiv_api_url = v;
        }
        if let Some(v) = first_trimmed_env(&["PUBMED_API_URL", "APP_PUBMED_API_URL"]) {
            config.research.pubmed_api_url = v;
        }
        if let Some(v) = first_trimmed_env(&["NCBI_EMAIL", "APP_NCBI_EMAIL"]) {
            config.research.ncbi_email = v;
        }
        if let Some(v) = first_raw_env(&[
            "RESEARCH_LEDGER_ENABLED",
            "LEDGER_ENABLED",
            "APP_RESEARCH_LEDGER_ENABLED",
        ]) {
            config.research.ledger_enabled = parse_bool_flag(&v);
        }
        if let Some(v) = first_raw_env(&[
            "RESEARCH_VERIFY_CITATIONS",
            "VERIFY_CITATIONS",
            "APP_RESEARCH_VERIFY_CITATIONS",
        ]) {
            config.research.verify_citations = parse_bool_flag(&v);
        }
        if let Some(v) = first_raw_env(&[
            "RESEARCH_FRESH_EYES_REVIEW",
            "FRESH_EYES_REVIEW",
            "APP_RESEARCH_FRESH_EYES_REVIEW",
        ]) {
            config.research.fresh_eyes_review = parse_bool_flag(&v);
        }
        if let Some(v) = first_trimmed_env(&["RESEARCH_AUDIT_PROVIDER", "AUDIT_PROVIDER"]) {
            config.research.audit_provider = Some(v);
        }
        if let Some(v) = first_trimmed_env(&["RESEARCH_AUDIT_MODEL", "AUDIT_MODEL"]) {
            config.research.audit_model = Some(v);
        }
        if let Some(v) =
            first_raw_env(&["RESEARCH_MAX_SPAWN_OUTPUT_BYTES", "MAX_SPAWN_OUTPUT_BYTES"])
            && let Ok(parsed) = v.trim().parse::<usize>()
        {
            config.research.max_spawn_output_bytes = parsed;
        }
        if let Some(v) = first_raw_env(&["RESEARCH_TIMEOUT_SECS", "MANAGER_TIMEOUT_SECS"])
            && let Ok(parsed) = v.trim().parse::<u64>()
            && parsed > 0
        {
            config.research.default_timeout_secs = Some(parsed);
        }
        if let Some(v) = first_raw_env(&["RESEARCH_SKILLS_ENABLED", "SKILLS_ENABLED"]) {
            config.research.skills_enabled = parse_bool_flag(&v);
        }
        if let Some(v) = first_trimmed_env(&[
            "AGENT_TOOL_CONCURRENCY",
            "RESEARCH_TOOL_CONCURRENCY",
            "APP_RESEARCH_TOOL_CONCURRENCY",
        ]) && let Ok(parsed) = v.parse::<usize>()
            && parsed > 0
        {
            config.research.tool_concurrency = parsed;
        }
        if let Some(v) = first_trimmed_env(&[
            "INTERVAL_MAX_PARALLEL",
            "RESEARCH_INTERVAL_MAX_PARALLEL",
            "APP_RESEARCH_INTERVAL_MAX_PARALLEL",
        ]) && let Ok(parsed) = v.parse::<u32>()
            && parsed > 0
        {
            config.research.interval_max_parallel = parsed;
        }
        if let Some(v) = first_trimmed_env(&[
            "FACT_CHECK_MAX_PARALLEL",
            "RESEARCH_FACT_CHECK_MAX_PARALLEL",
            "APP_RESEARCH_FACT_CHECK_MAX_PARALLEL",
        ]) && let Ok(parsed) = v.parse::<u32>()
            && parsed > 0
        {
            config.research.fact_check_max_parallel = parsed;
        }
        if let Some(v) = first_trimmed_env(&[
            "AUTONOMOUS_MAX_PARALLEL",
            "RESEARCH_AUTONOMOUS_MAX_PARALLEL",
            "APP_RESEARCH_AUTONOMOUS_MAX_PARALLEL",
        ]) && let Ok(parsed) = v.parse::<u32>()
            && parsed > 0
        {
            config.research.autonomous_max_parallel = parsed;
        }
        if let Some(v) = first_trimmed_env(&[
            "MAX_PARALLEL_TOPICS",
            "RESEARCH_MAX_PARALLEL_TOPICS",
            "APP_RESEARCH_MAX_PARALLEL_TOPICS",
        ]) && let Ok(parsed) = v.parse::<u32>()
            && parsed > 0
        {
            config.research.max_parallel_topics = parsed;
        }

        // Standard AWS / S3 environment variables populating or overriding s3["default"]
        if let Some(endpoint) = first_trimmed_env(&[
            "AWS_ENDPOINT_URL",
            "AWS_ENDPOINT",
            "S3_ENDPOINT",
            "S3_DEFAULT_ENDPOINT",
        ]) {
            let entry = config.s3.entry("default".to_string()).or_default();
            entry.endpoint = Some(endpoint);
        }

        if let Some(region) = first_trimmed_env(&[
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
            "S3_REGION",
            "S3_DEFAULT_REGION",
        ]) {
            let entry = config.s3.entry("default".to_string()).or_default();
            entry.region = Some(region);
        }

        if let Some(bucket) =
            first_trimmed_env(&["AWS_S3_BUCKET", "S3_BUCKET", "S3_DEFAULT_BUCKET"])
        {
            let entry = config.s3.entry("default".to_string()).or_default();
            entry.bucket = Some(bucket);
        }

        if let Some(key) = first_trimmed_env(&[
            "AWS_ACCESS_KEY_ID",
            "AWS_ACCESS_KEY",
            "S3_ACCESS_KEY",
            "S3_DEFAULT_ACCESS_KEY",
        ]) {
            let entry = config.s3.entry("default".to_string()).or_default();
            entry.access_key = Some(key);
        }

        if let Some(secret) = first_trimmed_env(&[
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SECRET_KEY",
            "S3_SECRET_KEY",
            "S3_DEFAULT_SECRET_KEY",
        ]) {
            let entry = config.s3.entry("default".to_string()).or_default();
            entry.secret_key = Some(secret);
        }

        if let Some(token) = first_trimmed_env(&["AWS_SESSION_TOKEN", "S3_SESSION_TOKEN"]) {
            let entry = config.s3.entry("default".to_string()).or_default();
            entry.session_token = Some(token);
        }

        if let Some(ps) = first_raw_env(&["AWS_S3_PATH_STYLE", "S3_PATH_STYLE"]) {
            let entry = config.s3.entry("default".to_string()).or_default();
            entry.path_style = Some(parse_bool_flag(&ps));
        }

        // MCP global and solid_api server environment variable overrides
        if let Some(enabled_str) = first_raw_env(&["MCP_ENABLED", "APP_MCP_ENABLED"]) {
            config.mcp.enabled = parse_bool_flag(&enabled_str);
        }
        if let Some(timeout_str) =
            first_trimmed_env(&["MCP_DEFAULT_TIMEOUT_SECS", "APP_MCP_DEFAULT_TIMEOUT_SECS"])
            && let Ok(secs) = timeout_str.parse::<u64>()
            && secs > 0
        {
            config.mcp.default_timeout_secs = secs;
        }

        let solid_mcp_env_present = [
            "SOLID_API_MCP_ENABLED",
            "SOLID_API_MCP_URL",
            "SOLID_API_MCP_TRANSPORT",
            "SOLID_API_MCP_USERNAME",
            "SOLID_API_MCP_PASSWORD",
            "SOLID_API_MCP_BEARER_TOKEN",
            "SOLID_API_MCP_COMMAND",
            "SOLID_API_MCP_ARGS",
        ]
        .iter()
        .any(|k| first_trimmed_env(&[k]).is_some());

        if solid_mcp_env_present {
            let entry = config
                .mcp
                .servers
                .entry("solid_api".to_string())
                .or_default();
            if let Some(enabled_str) = first_raw_env(&["SOLID_API_MCP_ENABLED"]) {
                let flag = parse_bool_flag(&enabled_str);
                entry.enabled = flag;
                if flag {
                    config.mcp.enabled = true;
                }
            }
            if let Some(url) = first_trimmed_env(&["SOLID_API_MCP_URL"]) {
                entry.url = Some(url);
                if first_raw_env(&["SOLID_API_MCP_ENABLED"]).is_none() {
                    entry.enabled = true;
                }
            }
            if let Some(transport_str) = first_trimmed_env(&["SOLID_API_MCP_TRANSPORT"])
                && let Ok(transport) = transport_str.parse::<McpTransport>()
            {
                entry.transport = transport;
            }
            if let Some(user) = first_trimmed_env(&["SOLID_API_MCP_USERNAME"]) {
                entry.username = Some(user);
            }
            if let Some(pass) = first_trimmed_env(&["SOLID_API_MCP_PASSWORD"]) {
                entry.password = Some(pass);
            }
            if let Some(token) = first_trimmed_env(&["SOLID_API_MCP_BEARER_TOKEN"]) {
                entry.bearer_token = Some(token);
            }
            if let Some(command) = first_trimmed_env(&["SOLID_API_MCP_COMMAND"]) {
                entry.command = Some(command);
            }
            if let Some(raw_args) = first_trimmed_env(&["SOLID_API_MCP_ARGS"]) {
                entry.args = Self::parse_model_list(&[raw_args]);
            }
        }

        Ok(config)
    }

    /// Overwrites configuration values from a JSON map containing OpenBao/Vault secret fields.
    /// Returns the number of recognized fields overwritten.
    pub fn apply_secret_data(
        &mut self,
        secret_map: &serde_json::Map<String, serde_json::Value>,
    ) -> usize {
        let mut count = 0;

        let extract_str = |keys: &[String]| -> Option<String> {
            keys.iter()
                .find_map(|key| non_empty_trimmed_value(secret_map.get(key)))
        };

        if let Some(key) = extract_str(&self.vault.keys.gemini_api_key) {
            self.gemini_api_key = key;
            count += 1;
        }

        if let Some(key) = extract_str(&self.vault.keys.qwen_api_key) {
            self.qwen_api_key = key;
            count += 1;
        }

        let extract_model_list_val = |val: &serde_json::Value| -> Option<Vec<String>> {
            let parsed = match val {
                serde_json::Value::String(s) => Self::parse_model_list(&[s]),
                serde_json::Value::Array(arr) => {
                    let items: Vec<&str> = arr.iter().filter_map(|v| v.as_str()).collect();
                    Self::parse_model_list(&items)
                }
                _ => Vec::new(),
            };
            if parsed.is_empty() {
                None
            } else {
                Some(parsed)
            }
        };

        if let Some(url) = extract_str(&self.vault.keys.qwen_base_url) {
            self.qwen_base_url = url.trim().trim_end_matches('/').to_string();
            count += 1;
        }

        for key in &self.vault.keys.fallback_models {
            if let Some(val) = secret_map.get(key)
                && let Some(models) = extract_model_list_val(val)
            {
                self.fallback_models = models;
                count += 1;
                break;
            }
        }

        let apply_nested_search_provider = |obj: &serde_json::Map<String, serde_json::Value>,
                                            api_key: &mut String,
                                            base_url: &mut String|
         -> usize {
            let mut updated = 0;
            if api_key.is_empty()
                && let Some(key) = obj
                    .get("api_key")
                    .or_else(|| obj.get("key"))
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.trim().is_empty())
            {
                *api_key = key.trim().to_string();
                updated += 1;
            }
            if let Some(url) = obj
                .get("base_url")
                .or_else(|| obj.get("url"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.trim().is_empty())
            {
                *base_url = url.trim().trim_end_matches('/').to_string();
                updated += 1;
            }
            updated
        };

        if let Some(key) = extract_str(&self.vault.keys.exa_api_key) {
            self.exa_api_key = key.trim().to_string();
            count += 1;
        }
        if let Some(exa_val) = secret_map.get("exa").and_then(|v| v.as_object()) {
            count += apply_nested_search_provider(
                exa_val,
                &mut self.exa_api_key,
                &mut self.exa_base_url,
            );
        }

        if let Some(key) = extract_str(&self.vault.keys.octen_api_key) {
            self.octen_api_key = key.trim().to_string();
            count += 1;
        }
        if let Some(key) = extract_str(&self.vault.keys.openalex_api_key) {
            self.research.openalex_api_key = Some(key.trim().to_string());
            count += 1;
        }
        if let Some(octen_val) = secret_map.get("octen").and_then(|v| v.as_object()) {
            count += apply_nested_search_provider(
                octen_val,
                &mut self.octen_api_key,
                &mut self.octen_base_url,
            );
        }

        if let Some(ts) = secret_map
            .get("tool_search")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            self.tool_search = Some(ts.to_string());
            count += 1;
        }

        count += apply_local_llm_secrets(
            secret_map,
            &mut self.local1,
            &["local1_base_url", "custom1_base_url"],
            &["local1_api_key", "custom1_api_key"],
            &["local1_model", "custom1_model"],
        );
        count += apply_local_llm_secrets(
            secret_map,
            &mut self.local2,
            &["local2_base_url", "custom2_base_url"],
            &["local2_api_key", "custom2_api_key"],
            &["local2_model", "custom2_model"],
        );

        if let Some(pass) = extract_str(&self.vault.keys.ai_db_password) {
            self.db.password = Some(pass);
            count += 1;
        }

        if let Some(user) = extract_str(&self.vault.keys.ai_db_username) {
            self.db.username = Some(user);
            count += 1;
        }

        if let Some(endpoint) = extract_str(&self.vault.keys.ai_db_endpoint) {
            self.db.endpoint = endpoint;
            count += 1;
        }

        if let Some(ns) = extract_str(&self.vault.keys.ai_db_namespace) {
            self.db.namespace = ns;
            count += 1;
        }

        if let Some(database) = extract_str(&self.vault.keys.ai_db_database) {
            self.db.database = database;
            count += 1;
        }

        if let Some(db_val) = secret_map.get("db").and_then(|v| v.as_object()) {
            let extract_nested = |keys: &[String]| -> Option<String> {
                for key in keys {
                    let bare_key = key.strip_prefix("db_").unwrap_or(key.as_str());
                    if let Some(s) =
                        non_empty_trimmed_value(db_val.get(key).or_else(|| db_val.get(bare_key)))
                    {
                        return Some(s);
                    }
                }
                None
            };

            if self.db.password.is_none()
                && let Some(pass) = extract_nested(&self.vault.keys.ai_db_password)
            {
                self.db.password = Some(pass);
                count += 1;
            }
            if self.db.username.is_none()
                && let Some(user) = extract_nested(&self.vault.keys.ai_db_username)
            {
                self.db.username = Some(user);
                count += 1;
            }
            if let Some(endpoint) = extract_nested(&self.vault.keys.ai_db_endpoint) {
                self.db.endpoint = endpoint;
                count += 1;
            }
            if let Some(ns) = extract_nested(&self.vault.keys.ai_db_namespace) {
                self.db.namespace = ns;
                count += 1;
            }
            if let Some(database) = extract_nested(&self.vault.keys.ai_db_database) {
                self.db.database = database;
                count += 1;
            }
        }

        if let Some(admin_pw) = extract_str(&self.vault.keys.ai_grpc_admin_password) {
            self.grpc.auth.admin_password = Some(admin_pw);
            count += 1;
        }

        if let Some(client_id) = extract_str(&self.vault.keys.ai_grpc_oauth_client_id) {
            self.grpc.auth.oauth.client_id = Some(client_id);
            count += 1;
        }

        if let Some(pub_key) = [
            "oauth_jwt_public_key",
            "grpc_oauth_jwt_public_key",
            "jwt_public_key",
        ]
        .iter()
        .find_map(|k| non_empty_trimmed_value(secret_map.get(*k)))
        {
            self.grpc.auth.oauth.jwt_public_key = Some(pub_key);
            count += 1;
        }

        if let Some(oauth_secret) = extract_str(&self.vault.keys.ai_grpc_oauth_secret) {
            self.grpc.auth.oauth.client_secret = Some(oauth_secret.clone());
            if should_fallback_oauth_jwt_secret(&self.grpc.auth.oauth) {
                self.grpc.auth.oauth.jwt_secret = Some(oauth_secret);
            }
            count += 1;
        }

        if let Some(grpc_val) = secret_map.get("grpc").and_then(|v| v.as_object()) {
            let auth_val = grpc_val
                .get("auth")
                .and_then(|v| v.as_object())
                .unwrap_or(grpc_val);

            if !has_non_empty_str(self.grpc.auth.admin_password.as_deref()) {
                for key in &self.vault.keys.ai_grpc_admin_password {
                    let bare_key = key.strip_prefix("grpc_").unwrap_or(key.as_str());
                    if let Some(p) = non_empty_trimmed_value(
                        auth_val.get(key).or_else(|| auth_val.get(bare_key)),
                    ) {
                        self.grpc.auth.admin_password = Some(p);
                        count += 1;
                        break;
                    }
                }
            }

            if !has_non_empty_str(self.grpc.auth.oauth.client_id.as_deref()) {
                for key in &self.vault.keys.ai_grpc_oauth_client_id {
                    let bare_key = key
                        .strip_prefix("grpc_")
                        .or_else(|| key.strip_prefix("ai_grpc_"))
                        .or_else(|| key.strip_prefix("oauth_"))
                        .unwrap_or(key.as_str());
                    if let Some(s) = non_empty_trimmed_value(
                        auth_val.get(key).or_else(|| auth_val.get(bare_key)),
                    ) {
                        self.grpc.auth.oauth.client_id = Some(s);
                        count += 1;
                        break;
                    }
                }
            }

            if !has_non_empty_str(self.grpc.auth.oauth.jwt_public_key.as_deref())
                && let Some(pub_key) = ["oauth_jwt_public_key", "jwt_public_key"]
                    .iter()
                    .find_map(|k| non_empty_trimmed_value(auth_val.get(*k)))
            {
                self.grpc.auth.oauth.jwt_public_key = Some(pub_key);
                count += 1;
            }

            if !has_non_empty_str(self.grpc.auth.oauth.client_secret.as_deref()) {
                for key in &self.vault.keys.ai_grpc_oauth_secret {
                    let bare_key = key
                        .strip_prefix("grpc_")
                        .or_else(|| key.strip_prefix("ai_grpc_"))
                        .or_else(|| key.strip_prefix("oauth_"))
                        .unwrap_or(key.as_str());
                    if let Some(s) = non_empty_trimmed_value(
                        auth_val.get(key).or_else(|| auth_val.get(bare_key)),
                    ) {
                        self.grpc.auth.oauth.client_secret = Some(s.clone());
                        if should_fallback_oauth_jwt_secret(&self.grpc.auth.oauth) {
                            self.grpc.auth.oauth.jwt_secret = Some(s);
                        }
                        count += 1;
                        break;
                    }
                }
            }
        }

        if let Some(qwen_val) = secret_map
            .get("qwen")
            .or_else(|| secret_map.get("dashscope"))
            .and_then(|v| v.as_object())
        {
            let extract_nested = |keys: &[String]| -> Option<String> {
                for key in keys {
                    let bare_key = key
                        .strip_prefix("qwen_")
                        .or_else(|| key.strip_prefix("dashscope_"))
                        .unwrap_or(key.as_str());
                    if let Some(s) = non_empty_trimmed_value(
                        qwen_val
                            .get(key)
                            .or_else(|| qwen_val.get(bare_key))
                            .or_else(|| bare_key.strip_prefix("api_").and_then(|k| qwen_val.get(k)))
                            .or_else(|| {
                                bare_key.strip_prefix("base_").and_then(|k| qwen_val.get(k))
                            }),
                    ) {
                        return Some(s);
                    }
                }
                None
            };

            if self.qwen_api_key.is_empty()
                && let Some(key) = extract_nested(&self.vault.keys.qwen_api_key)
            {
                self.qwen_api_key = key;
                count += 1;
            }
            if let Some(url) = extract_nested(&self.vault.keys.qwen_base_url) {
                self.qwen_base_url = url.trim_end_matches('/').to_string();
                count += 1;
            }
            for key in &self.vault.keys.fallback_models {
                let bare_key = key
                    .strip_prefix("qwen_")
                    .or_else(|| key.strip_prefix("QWEN_"))
                    .unwrap_or(key.as_str());
                if let Some(val) = qwen_val.get(key).or_else(|| qwen_val.get(bare_key))
                    && let Some(models) = extract_model_list_val(val)
                {
                    let qwen_entry = self.qwen.get_or_insert_with(Default::default);
                    qwen_entry.fallback_models = Some(models.clone());
                    if self.fallback_models.is_empty() {
                        self.fallback_models = models;
                    }
                    count += 1;
                    break;
                }
            }
        }

        if let Some(s3_val) = secret_map.get("s3").and_then(|v| v.as_object()) {
            let entry = self.s3.entry("default".to_string()).or_default();
            if let Some(endpoint) =
                non_empty_trimmed_value(s3_val.get("endpoint").or_else(|| s3_val.get("url")))
            {
                entry.endpoint = Some(endpoint);
                count += 1;
            }
            if let Some(bucket) = non_empty_trimmed_value(s3_val.get("bucket")) {
                entry.bucket = Some(bucket);
                count += 1;
            }
            if let Some(key) =
                non_empty_trimmed_value(s3_val.get("access_key").or_else(|| s3_val.get("key")))
            {
                entry.access_key = Some(key);
                count += 1;
            }
            if let Some(secret) =
                non_empty_trimmed_value(s3_val.get("secret_key").or_else(|| s3_val.get("secret")))
            {
                entry.secret_key = Some(secret);
                count += 1;
            }
        }
        if let Some(key) = non_empty_trimmed_value(
            secret_map
                .get("s3_access_key")
                .or_else(|| secret_map.get("s3_key")),
        ) {
            let entry = self.s3.entry("default".to_string()).or_default();
            entry.access_key = Some(key);
            count += 1;
        }
        if let Some(secret) = non_empty_trimmed_value(
            secret_map
                .get("s3_secret_key")
                .or_else(|| secret_map.get("s3_secret")),
        ) {
            let entry = self.s3.entry("default".to_string()).or_default();
            entry.secret_key = Some(secret);
            count += 1;
        }

        if let Some(pass) = extract_str(&self.vault.keys.solid_api_mcp_password) {
            let entry = self.mcp.servers.entry("solid_api".to_string()).or_default();
            entry.password = Some(pass);
            count += 1;
        }
        if let Some(token) = extract_str(&self.vault.keys.solid_api_mcp_bearer_token) {
            let entry = self.mcp.servers.entry("solid_api".to_string()).or_default();
            entry.bearer_token = Some(token);
            count += 1;
        }

        count
    }

    /// When `vault.enabled` is true, connects to OpenBao/Vault using `vaultrs` and overwrites
    /// present secrets in `AppConfig`. If connection fails or no secret entries are found,
    /// returns an error so the server/application will not start.
    pub async fn apply_vault_secrets(&mut self) -> Result<(), ConfigError> {
        if !self.vault.enabled {
            return Ok(());
        }

        let secret_map = self
            .vault
            .fetch_secrets()
            .await
            .map_err(|e| ConfigError::Message(e.to_string()))?;

        let overwritten = self.apply_secret_data(&secret_map);
        if overwritten == 0 {
            return Err(ConfigError::Message(format!(
                "OpenBao/Vault is enabled, but no recognized secret entries (e.g. gemini_api_key, qwen_api_key, db_password, etc.) were found at '{}/{}'",
                self.vault.mount, self.vault.path
            )));
        }

        tracing::info!(
            "Successfully overwritten {} secret(s) from OpenBao/Vault ({}/{})",
            overwritten,
            self.vault.mount,
            self.vault.path
        );

        Ok(())
    }

    /// Loads application configuration from config-rs and, if Vault is enabled,
    /// overwrites secrets from OpenBao/Vault using vaultrs.
    pub async fn load() -> Result<Self, ConfigError> {
        let mut config = Self::load_from_config()?;
        config.apply_vault_secrets().await?;
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use config::FileFormat;

    #[test]
    fn test_deserialize_config_from_toml() {
        let toml_str = r#"
gemini_api_key = "test_key_123"
model = "gemini-3.5-flash-lite"
temperature = 0.5
preamble = "Custom preamble"
variant = "normal"

[prompt]
query = "Say hi"

[prompt_typed]
query = "Give GDP data"

[grpc]
host = "0.0.0.0"
port = 50052
"#;

        let c = Config::builder()
            .add_source(File::from_str(toml_str, FileFormat::Toml))
            .build()
            .unwrap();
        let config: AppConfig = c.try_deserialize().unwrap();

        assert_eq!(config.gemini_api_key, "test_key_123");
        assert_eq!(config.model, "gemini-3.5-flash-lite");
        assert_eq!(config.temperature, Some(0.5));
        assert_eq!(config.preamble.as_deref(), Some("Custom preamble"));
        assert_eq!(config.variant, ExecutionVariant::Normal);
        assert_eq!(config.prompt.query, "Say hi");
        assert_eq!(config.prompt_typed.query, "Give GDP data");
        assert_eq!(config.db.endpoint, "");
        assert_eq!(config.db.namespace, "data");
        assert_eq!(config.db.database, "ai");
        assert_eq!(config.grpc.host, "0.0.0.0");
        assert_eq!(config.grpc.port, 50052);
    }

    #[test]
    fn test_deserialize_config_with_custom_db() {
        let toml_str = r#"
gemini_api_key = "test_key_123"

[db]
endpoint = "ws://localhost:8000"
namespace = "production"
database = "analytics"
username = "root"
password = "secretpassword"
"#;

        let c = Config::builder()
            .add_source(File::from_str(toml_str, FileFormat::Toml))
            .build()
            .unwrap();
        let config: AppConfig = c.try_deserialize().unwrap();

        assert_eq!(config.db.endpoint, "ws://localhost:8000");
        assert_eq!(config.db.namespace, "production");
        assert_eq!(config.db.database, "analytics");
        assert_eq!(config.db.username.as_deref(), Some("root"));
        assert_eq!(config.db.password.as_deref(), Some("secretpassword"));
        assert_eq!(config.grpc.host, "127.0.0.1");
        assert_eq!(config.grpc.port, 50051);
    }

    #[test]
    fn test_deserialize_vault_config_from_toml() {
        let toml_str = r#"
gemini_api_key = "test_key_123"

[vault]
enabled = true
address = "http://openbao.internal:8200"
token = "test_token_root"
mount = "ai_secrets"
path = "service_config"
namespace = "corp_ns"
kv_version = 2
"#;

        let c = Config::builder()
            .add_source(File::from_str(toml_str, FileFormat::Toml))
            .build()
            .unwrap();
        let config: AppConfig = c.try_deserialize().unwrap();

        assert!(config.vault.enabled);
        assert_eq!(config.vault.address, "http://openbao.internal:8200");
        assert_eq!(config.vault.token.as_deref(), Some("test_token_root"));
        assert_eq!(config.vault.mount, "ai_secrets");
        assert_eq!(config.vault.path, "service_config");
        assert_eq!(config.vault.namespace.as_deref(), Some("corp_ns"));
        assert_eq!(config.vault.kv_version, 2);
    }

    #[test]
    fn test_deserialize_config_without_gemini_api_key() {
        let toml_str = r#"
[vault]
enabled = true
address = "http://127.0.0.1:8200"
"#;
        let c = Config::builder()
            .add_source(File::from_str(toml_str, FileFormat::Toml))
            .build()
            .unwrap();
        let config: AppConfig = c.try_deserialize().unwrap();
        assert_eq!(config.gemini_api_key, "");
        assert!(config.vault.enabled);
    }

    #[test]
    fn test_apply_secret_data_flat_and_selective_overwrite() {
        let mut config = AppConfig {
            gemini_api_key: "original_gemini_key".to_string(),
            model: "gemini-3.5-flash-lite".to_string(),
            db: DatabaseConfig {
                endpoint: "ws://localhost:8000".to_string(),
                namespace: "original_ns".to_string(),
                database: "original_db".to_string(),
                username: Some("orig_user".to_string()),
                password: Some("orig_pass".to_string()),
                auth_level: None,
            },
            ..Default::default()
        };

        let secret_json: serde_json::Value = serde_json::json!({
            "gemini_api_key": "overwritten_gemini_key",
            "db_password": "overwritten_password"
            // Note: db_username, db_endpoint, namespace, database are absent!
        });

        let map = secret_json.as_object().unwrap();
        let overwritten = config.apply_secret_data(map);

        assert_eq!(overwritten, 2);
        // Overwritten fields
        assert_eq!(config.gemini_api_key, "overwritten_gemini_key");
        assert_eq!(config.db.password.as_deref(), Some("overwritten_password"));
        // Preserved fields (not overwritten because absent from OpenBao)
        assert_eq!(config.db.username.as_deref(), Some("orig_user"));
        assert_eq!(config.db.endpoint, "ws://localhost:8000");
        assert_eq!(config.db.namespace, "original_ns");
        assert_eq!(config.db.database, "original_db");
    }

    #[test]
    fn test_apply_secret_data_nested_db() {
        let mut config = AppConfig {
            gemini_api_key: "original_key".to_string(),
            model: "gemini-3.5-flash-lite".to_string(),
            ..Default::default()
        };

        let secret_json: serde_json::Value = serde_json::json!({
            "api_key": "vault_api_key_123",
            "db": {
                "password": "vault_db_password_nested",
                "username": "vault_db_user_nested",
                "endpoint": "wss://vault-db.ux-ti.com/rpc"
            }
        });

        let map = secret_json.as_object().unwrap();
        let overwritten = config.apply_secret_data(map);

        assert_eq!(overwritten, 4);
        assert_eq!(config.gemini_api_key, "vault_api_key_123");
        assert_eq!(
            config.db.password.as_deref(),
            Some("vault_db_password_nested")
        );
        assert_eq!(config.db.username.as_deref(), Some("vault_db_user_nested"));
        assert_eq!(config.db.endpoint, "wss://vault-db.ux-ti.com/rpc");
    }

    #[test]
    fn test_apply_secret_data_returns_zero_when_no_known_secrets() {
        let mut config = AppConfig {
            gemini_api_key: "orig_key".to_string(),
            model: "gemini-3.5-flash-lite".to_string(),
            ..Default::default()
        };

        let secret_json: serde_json::Value = serde_json::json!({
            "unrelated_field": "some_value",
            "another_key": 12345
        });

        let map = secret_json.as_object().unwrap();
        let overwritten = config.apply_secret_data(map);

        assert_eq!(overwritten, 0);
        assert_eq!(config.gemini_api_key, "orig_key");
    }

    #[tokio::test]
    async fn test_apply_vault_secrets_fails_when_token_missing() {
        let mut config = AppConfig {
            gemini_api_key: "orig_key".to_string(),
            vault: VaultConfig {
                enabled: true,
                address: "http://127.0.0.1:8200".to_string(),
                role_id: None,
                secret_id: None,
                token: None, // No credentials!
                mount: "secret".to_string(),
                path: "ai".to_string(),
                namespace: None,
                kv_version: 2,
                ..Default::default()
            },
            ..Default::default()
        };

        let res = config.apply_vault_secrets().await;
        assert!(res.is_err());
        let err_msg = res.unwrap_err().to_string();
        assert!(err_msg.contains("no authentication credentials were provided"));
    }

    #[test]
    fn test_deserialize_vault_approle_config_from_toml() {
        let toml_str = r#"
[vault]
enabled = true
address = "https://openbao.internal:8200"
role_id = "role-abc"
secret_id = "secret-xyz"
auth_mount = "corp-approle"
"#;
        let c = Config::builder()
            .add_source(File::from_str(toml_str, FileFormat::Toml))
            .build()
            .unwrap();
        let config: AppConfig = c.try_deserialize().unwrap();
        assert_eq!(config.vault.role_id.as_deref(), Some("role-abc"));
        assert_eq!(config.vault.secret_id.as_deref(), Some("secret-xyz"));
        assert_eq!(config.vault.auth_mount, "corp-approle");

        // Verify approle_mount alias works without duplicate field errors
        let toml_alias = r#"
[vault]
enabled = true
role_id = "role-alias"
secret_id = "secret-alias"
approle_mount = "alias-mount"
"#;
        let c2 = Config::builder()
            .add_source(File::from_str(toml_alias, FileFormat::Toml))
            .build()
            .unwrap();
        let config2: AppConfig = c2.try_deserialize().unwrap();
        assert_eq!(config2.vault.auth_mount, "alias-mount");
    }

    #[tokio::test]
    async fn test_apply_vault_secrets_fails_when_partial_approle_even_with_token() {
        let mut config = AppConfig {
            vault: VaultConfig {
                enabled: true,
                address: "http://127.0.0.1:8200".to_string(),
                role_id: Some("role-only".to_string()),
                secret_id: None,
                token: Some("fallback_token".to_string()),
                ..Default::default()
            },
            ..Default::default()
        };

        let res = config.apply_vault_secrets().await;
        assert!(res.is_err());
        let err_msg = res.unwrap_err().to_string();
        assert!(
            err_msg.contains("Incomplete OpenBao/Vault AppRole credentials"),
            "Unexpected error: {err_msg}"
        );
    }

    #[tokio::test]
    async fn test_apply_vault_secrets_with_approle_caches_active_token() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            for idx in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let header_end = loop {
                    let n = stream.read(&mut chunk).await.unwrap();
                    assert!(n > 0);
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos;
                    }
                };
                let headers = String::from_utf8_lossy(&buf[..header_end]);
                let content_length = headers
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                let body_start = header_end + 4;
                while buf.len() - body_start < content_length {
                    let n = stream.read(&mut chunk).await.unwrap();
                    assert!(n > 0);
                    buf.extend_from_slice(&chunk[..n]);
                }

                let body = if idx == 0 {
                    r#"{"request_id":"r1","lease_id":"","renewable":false,"lease_duration":0,"data":null,"wrap_info":null,"warnings":null,"auth":{"client_token":"cached-approle-token","accessor":"a1","policies":["default"],"token_policies":["default"],"metadata":null,"lease_duration":1800,"renewable":true,"entity_id":"e1","token_type":"service","orphan":true}}"#
                } else {
                    r#"{"request_id":"r2","lease_id":"","renewable":false,"lease_duration":0,"data":{"data":{"gemini_api_key":"approle-loaded-gemini-key"},"metadata":{"created_time":"2026-01-01T00:00:00Z","deletion_time":"","custom_metadata":null,"destroyed":false,"version":1}},"wrap_info":null,"warnings":null,"auth":null}"#
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let mut config = AppConfig {
            gemini_api_key: "orig".to_string(),
            vault: VaultConfig {
                enabled: true,
                address: format!("http://{addr}"),
                role_id: Some("r-id".to_string()),
                secret_id: Some("s-id".to_string()),
                mount: "secret".to_string(),
                path: "ai".to_string(),
                kv_version: 2,
                ..Default::default()
            },
            ..Default::default()
        };

        config.apply_vault_secrets().await.unwrap();
        assert_eq!(config.gemini_api_key, "approle-loaded-gemini-key");
        assert_eq!(
            config.vault.active_token.as_deref(),
            Some("cached-approle-token")
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_apply_vault_secrets_fails_when_unreachable() {
        let mut config = AppConfig {
            gemini_api_key: "orig_key".to_string(),
            vault: VaultConfig {
                enabled: true,
                address: "http://127.0.0.1:59999".to_string(), // unreachable port
                token: Some("dummy_token".to_string()),
                mount: "secret".to_string(),
                path: "ai".to_string(),
                namespace: None,
                kv_version: 2,
                ..Default::default()
            },
            ..Default::default()
        };

        let res = config.apply_vault_secrets().await;
        assert!(res.is_err(), "Expected connection to fail when unreachable");
        let err_msg = res.unwrap_err().to_string();
        assert!(err_msg.contains("Failed to read secret from OpenBao/Vault"));
    }

    #[test]
    fn test_deserialize_grpc_auth_config() {
        let toml_str = r#"
[grpc]
host = "0.0.0.0"
port = 50051

[grpc.auth]
enabled = true
admin_user = "superuser"
admin_password = "secret_admin_pass"

[grpc.auth.oauth]
jwks_url = "https://auth.example.com/.well-known/jwks.json"
issuer = "https://auth.example.com"
audience = "test-service"
jwt_secret = "hmac_secret_key"
jwt_public_key = "-----BEGIN PUBLIC KEY-----\nMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE\n-----END PUBLIC KEY-----"
static_tokens = ["token1", "token2"]
"#;
        let c = Config::builder()
            .add_source(File::from_str(toml_str, FileFormat::Toml))
            .build()
            .unwrap();
        let config: AppConfig = c.try_deserialize().unwrap();

        assert_eq!(config.grpc.host, "0.0.0.0");
        assert_eq!(config.grpc.port, 50051);
        assert_eq!(config.grpc.auth.enabled, Some(true));
        assert_eq!(config.grpc.auth.admin_user, "superuser");
        assert_eq!(
            config.grpc.auth.admin_password.as_deref(),
            Some("secret_admin_pass")
        );
        assert_eq!(
            config.grpc.auth.oauth.jwks_url.as_deref(),
            Some("https://auth.example.com/.well-known/jwks.json")
        );
        assert_eq!(
            config.grpc.auth.oauth.issuer.as_deref(),
            Some("https://auth.example.com")
        );
        assert_eq!(
            config.grpc.auth.oauth.audience.as_deref(),
            Some("test-service")
        );
        assert_eq!(
            config.grpc.auth.oauth.jwt_secret.as_deref(),
            Some("hmac_secret_key")
        );
        assert_eq!(
            config.grpc.auth.oauth.static_tokens,
            vec!["token1", "token2"]
        );
        assert!(config.grpc.auth.is_active());
    }

    #[test]
    fn test_grpc_auth_is_active_auto_detection() {
        let mut auth = GrpcAuthConfig::default();
        assert!(!auth.is_active());

        // When admin_password is set, is_active() is true automatically
        auth.admin_password = Some("adminpass".to_string());
        assert!(auth.is_active());

        // When explicit enabled = false, is_active() is false even with password
        auth.enabled = Some(false);
        assert!(!auth.is_active());

        // When explicit enabled = true, is_active() is true
        auth.enabled = Some(true);
        assert!(auth.is_active());

        // When oauth is configured, is_active() is true
        let mut oauth_auth = GrpcAuthConfig::default();
        oauth_auth.oauth.jwt_secret = Some("secret".to_string());
        assert!(oauth_auth.is_active());
    }

    #[test]
    fn test_apply_secret_data_overwrites_grpc_auth() {
        let mut config = AppConfig::default();

        let secret_json = serde_json::json!({
            "admin_password": "overwritten_admin_password",
            "oauth_jwt_secret": "overwritten_jwt_secret"
        });

        let count = config.apply_secret_data(secret_json.as_object().unwrap());
        assert_eq!(count, 2);
        assert_eq!(
            config.grpc.auth.admin_password.as_deref(),
            Some("overwritten_admin_password")
        );
        assert_eq!(
            config.grpc.auth.oauth.jwt_secret.as_deref(),
            Some("overwritten_jwt_secret")
        );
        assert!(config.grpc.auth.is_active());
    }

    #[test]
    fn test_apply_secret_data_recognizes_ai_grpc_oauth_secret() {
        let mut config = AppConfig::default();

        let secret_json = serde_json::json!({
            "ai_grpc_oauth_secret": "my_super_secure_client_secret_from_openbao"
        });

        let count = config.apply_secret_data(secret_json.as_object().unwrap());
        assert_eq!(count, 1);
        assert_eq!(
            config.grpc.auth.oauth.jwt_secret.as_deref(),
            Some("my_super_secure_client_secret_from_openbao")
        );
        assert!(config.grpc.auth.oauth.is_configured());
        assert!(config.grpc.auth.is_active());
    }

    #[test]
    fn test_apply_secret_data_with_custom_configured_vault_keys() {
        let mut config = AppConfig {
            vault: VaultConfig {
                keys: VaultKeysConfig {
                    ai_grpc_oauth_secret: vec!["MY_CUSTOM_OAUTH_TOKEN_KEY".to_string()],
                    gemini_api_key: vec!["CUSTOM_AI_KEY".to_string()],
                    ..Default::default()
                },
                ..Default::default()
            },
            ..Default::default()
        };

        let secret_json = serde_json::json!({
            "MY_CUSTOM_OAUTH_TOKEN_KEY": "custom_jwt_token_123",
            "CUSTOM_AI_KEY": "custom_gemini_key_456"
        });

        let count = config.apply_secret_data(secret_json.as_object().unwrap());
        assert_eq!(count, 2);
        assert_eq!(
            config.grpc.auth.oauth.jwt_secret.as_deref(),
            Some("custom_jwt_token_123")
        );
        assert_eq!(config.gemini_api_key, "custom_gemini_key_456");
    }

    #[test]
    fn test_apply_secret_data_extracts_oauth_client_id_and_client_secret() {
        let mut config = AppConfig::default();

        // Uses the exact keys present in OpenBao
        let secret_json = serde_json::json!({
            "oauth-clientname": "ai_agent",
            "outh-secret": "gYOtfRgz4heSn9Ez"
        });

        let count = config.apply_secret_data(secret_json.as_object().unwrap());
        assert_eq!(count, 2);
        assert_eq!(
            config.grpc.auth.oauth.client_id.as_deref(),
            Some("ai_agent")
        );
        assert_eq!(
            config.grpc.auth.oauth.client_secret.as_deref(),
            Some("gYOtfRgz4heSn9Ez")
        );
        assert_eq!(
            config.grpc.auth.oauth.jwt_secret.as_deref(),
            Some("gYOtfRgz4heSn9Ez")
        );
        assert!(config.grpc.auth.oauth.is_configured());
        assert!(config.grpc.auth.is_active());
    }

    #[test]
    fn test_model_provider_parsing_and_display() {
        assert_eq!(
            "gemini".parse::<ModelProvider>().unwrap(),
            ModelProvider::Gemini
        );
        assert_eq!(
            "google".parse::<ModelProvider>().unwrap(),
            ModelProvider::Gemini
        );
        assert_eq!(
            "GEMINI".parse::<ModelProvider>().unwrap(),
            ModelProvider::Gemini
        );
        assert_eq!(
            "qwen".parse::<ModelProvider>().unwrap(),
            ModelProvider::Qwen
        );
        assert_eq!(
            "dashscope".parse::<ModelProvider>().unwrap(),
            ModelProvider::Qwen
        );
        assert_eq!(
            "aliyun".parse::<ModelProvider>().unwrap(),
            ModelProvider::Qwen
        );
        assert_eq!(
            "alibaba".parse::<ModelProvider>().unwrap(),
            ModelProvider::Qwen
        );
        assert_eq!(
            "QWEN".parse::<ModelProvider>().unwrap(),
            ModelProvider::Qwen
        );

        assert!("invalid_provider".parse::<ModelProvider>().is_err());

        assert_eq!(ModelProvider::Gemini.to_string(), "gemini");
        assert_eq!(ModelProvider::Qwen.to_string(), "qwen");
    }

    #[test]
    fn test_apply_secret_data_extracts_qwen_api_key_from_vault() {
        let mut config = AppConfig::default();

        let secret_json = serde_json::json!({
            "qwen_api_key": "sk-qwen-openbao-secret-key-12345",
            "db_password": "surreal_pass"
        });

        let count = config.apply_secret_data(secret_json.as_object().unwrap());
        assert_eq!(count, 2);
        assert_eq!(config.qwen_api_key, "sk-qwen-openbao-secret-key-12345");
        assert_eq!(config.db.password.as_deref(), Some("surreal_pass"));
    }

    #[test]
    fn test_apply_secret_data_extracts_dashscope_api_key_alias() {
        let mut config = AppConfig::default();

        let secret_json = serde_json::json!({
            "dashscope_api_key": "sk-dashscope-secret-999"
        });

        let count = config.apply_secret_data(secret_json.as_object().unwrap());
        assert_eq!(count, 1);
        assert_eq!(config.qwen_api_key, "sk-dashscope-secret-999");
    }

    #[test]
    fn test_deserialize_qwen_config_from_toml() {
        let toml_str = r#"
provider = "qwen"
qwen_api_key = "test_qwen_key_abc"
qwen_base_url = "https://dashscope-intl.aliyuncs.com/compatible-mode/v1"
qwen_model = "qwen-max"
model = "qwen-plus"
"#;

        let c = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap();
        let config: AppConfig = c.try_deserialize().unwrap();

        assert_eq!(config.provider, ModelProvider::Qwen);
        assert_eq!(config.qwen_api_key, "test_qwen_key_abc");
        assert_eq!(
            config.qwen_base_url,
            "https://dashscope-intl.aliyuncs.com/compatible-mode/v1"
        );
        assert_eq!(config.qwen_model, "qwen-max");
        assert_eq!(config.model, "qwen-plus");
    }

    #[test]
    fn test_deserialize_qwen_config_with_coding_plan_url_and_table_syntax() {
        let toml_str = r#"
provider = "qwen"

[qwen]
base_url = "https://coding.dashscope.aliyuncs.com/v1/"
model = "qwen-turbo"
api_key = "sk-coding-plan-key"
"#;

        let c = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap();
        let mut config: AppConfig = c.try_deserialize().unwrap();

        // Apply table overrides like load_from_config() does
        if let Some(ref qwen) = config.qwen {
            if let Some(ref url) = qwen.base_url {
                config.qwen_base_url = url.trim().trim_end_matches('/').to_string();
            }
            if let Some(ref key) = qwen.api_key {
                config.qwen_api_key = key.trim().to_string();
            }
            if let Some(ref m) = qwen.model {
                config.qwen_model = m.trim().to_string();
            }
        }

        assert_eq!(config.provider, ModelProvider::Qwen);
        assert_eq!(
            config.qwen_base_url,
            "https://coding.dashscope.aliyuncs.com/v1"
        );
        assert_eq!(config.qwen_model, "qwen-turbo");
        assert_eq!(config.qwen_api_key, "sk-coding-plan-key");
    }

    #[test]
    fn test_deserialize_qwen_url_aliases() {
        let toml_str = r#"
provider = "qwen"
qwen_url = "https://coding.dashscope.aliyuncs.com/v1"
"#;

        let c = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap();
        let config: AppConfig = c.try_deserialize().unwrap();
        assert_eq!(
            config.qwen_base_url,
            "https://coding.dashscope.aliyuncs.com/v1"
        );
    }

    #[test]
    fn test_apply_secret_data_extracts_qwen_base_url_and_nested() {
        let mut config = AppConfig::default();

        let secret_json = serde_json::json!({
            "qwen_api_key": "sk-flat-key",
            "dashscope_base_url": "https://coding.dashscope.aliyuncs.com/v1/"
        });

        let count = config.apply_secret_data(secret_json.as_object().unwrap());
        assert_eq!(count, 2);
        assert_eq!(config.qwen_api_key, "sk-flat-key");
        assert_eq!(
            config.qwen_base_url,
            "https://coding.dashscope.aliyuncs.com/v1"
        );

        // Nested qwen object
        let mut config2 = AppConfig::default();
        let nested_json = serde_json::json!({
            "qwen": {
                "key": "sk-nested-key",
                "base_url": "https://coding.dashscope.aliyuncs.com/v1"
            }
        });

        let count2 = config2.apply_secret_data(nested_json.as_object().unwrap());
        assert_eq!(count2, 2);
        assert_eq!(config2.qwen_api_key, "sk-nested-key");
        assert_eq!(
            config2.qwen_base_url,
            "https://coding.dashscope.aliyuncs.com/v1"
        );
    }

    #[test]
    fn test_exa_config_and_request_override_resolution() {
        let toml_str = r#"
exa_api_key = "config_exa_key_123"
exa_base_url = "https://api.exa.ai/"
"#;
        let c = Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap();
        let config: AppConfig = c.try_deserialize().unwrap();

        assert_eq!(
            config.resolve_exa_api_key(None).as_deref(),
            Some("config_exa_key_123")
        );
        assert_eq!(
            config.resolve_exa_api_key(Some("   ")).as_deref(),
            Some("config_exa_key_123")
        );
        assert_eq!(
            config
                .resolve_exa_api_key(Some("rpc_override_exa_key_999"))
                .as_deref(),
            Some("rpc_override_exa_key_999")
        );
        assert_eq!(config.resolve_exa_base_url(), "https://api.exa.ai");

        // Also test [exa] table and Vault secret resolution
        let mut config_vault = AppConfig::default();
        assert_eq!(config_vault.resolve_exa_api_key(None), None);

        let secret_json = serde_json::json!({
            "exa_api_key": "vault_exa_secret_key"
        });
        let count = config_vault.apply_secret_data(secret_json.as_object().unwrap());
        assert_eq!(count, 1);
        assert_eq!(
            config_vault.resolve_exa_api_key(None).as_deref(),
            Some("vault_exa_secret_key")
        );
        assert_eq!(
            config_vault
                .resolve_exa_api_key(Some("request_key_wins"))
                .as_deref(),
            Some("request_key_wins")
        );
    }

    #[test]
    fn test_octen_config_vault_and_tool_search_resolution() {
        let toml_str = r#"
tool_search = "octen.ai"

[octen]
api_key = "config_octen_key_123"
base_url = "https://api.octen.ai/"
"#;
        let c = Config::builder()
            .add_source(config::File::from_str(toml_str, FileFormat::Toml))
            .build()
            .unwrap();
        let config: AppConfig = c.try_deserialize().unwrap();

        assert_eq!(config.tool_search.as_deref(), Some("octen.ai"));
        assert_eq!(
            config.resolve_octen_api_key(None).as_deref(),
            Some("config_octen_key_123")
        );
        assert_eq!(
            config.resolve_octen_api_key(Some("  ")).as_deref(),
            Some("config_octen_key_123")
        );
        assert_eq!(
            config
                .resolve_octen_api_key(Some("rpc_octen_override"))
                .as_deref(),
            Some("rpc_octen_override")
        );
        assert_eq!(config.resolve_octen_base_url(), "https://api.octen.ai");

        let (use_exa, exa_key, use_octen, octen_key) = config
            .resolve_search_tools(None, None, None, None, None, None)
            .unwrap();
        assert!(!use_exa);
        assert_eq!(exa_key, None);
        assert!(use_octen);
        assert_eq!(octen_key.as_deref(), Some("config_octen_key_123"));

        // Vault nested octen + tool_search
        let mut config_vault = AppConfig::default();
        assert_eq!(config_vault.resolve_octen_api_key(None), None);
        let secret_json = serde_json::json!({
            "tool_search": "both",
            "octen": {
                "key": "vault_octen_nested",
                "url": "https://custom.octen.internal/"
            }
        });
        let count = config_vault.apply_secret_data(secret_json.as_object().unwrap());
        assert_eq!(count, 3);
        assert_eq!(config_vault.tool_search.as_deref(), Some("both"));
        assert_eq!(
            config_vault.resolve_octen_api_key(None).as_deref(),
            Some("vault_octen_nested")
        );
        assert_eq!(
            config_vault.resolve_octen_base_url(),
            "https://custom.octen.internal"
        );
    }

    #[test]
    fn test_deserialize_fallback_models_and_aliases() {
        // 1. Top-level TOML array
        let toml_arr = r#"
provider = "qwen"
fallback_models = ["qwen3.5-plus", "qwen3.5-flash", "qwen-turbo"]
"#;
        let cfg1: AppConfig = Config::builder()
            .add_source(File::from_str(toml_arr, FileFormat::Toml))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap();
        assert_eq!(
            cfg1.fallback_models,
            vec!["qwen3.5-plus", "qwen3.5-flash", "qwen-turbo"]
        );

        // 2. Top-level fall_back_models alias as comma-separated string with whitespace and quotes
        let toml_alias_str = r#"
fall_back_models = " qwen3.5-plus , \"qwen-plus\", 'qwen-turbo', , qwen3.5-plus "
"#;
        let cfg2: AppConfig = Config::builder()
            .add_source(File::from_str(toml_alias_str, FileFormat::Toml))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap();
        assert_eq!(
            cfg2.fallback_models,
            vec!["qwen3.5-plus", "qwen-plus", "qwen-turbo"]
        );

        // 3. [qwen].fallback_models and [local1].fall_back_models
        let toml_nested = r#"
provider = "qwen"

[qwen]
model = "qwen3.7-flash"
fallback_models = ["qwen3.5-flash", "qwen-plus"]

[local1]
base_url = "http://localhost:8000/v1"
model = "llama-primary"
fall_back_models = "llama-backup-1, llama-backup-2"
"#;
        let cfg3: AppConfig = Config::builder()
            .add_source(File::from_str(toml_nested, FileFormat::Toml))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap();
        assert_eq!(
            cfg3.qwen.as_ref().and_then(|q| q.fallback_models.as_ref()),
            Some(&vec!["qwen3.5-flash".to_string(), "qwen-plus".to_string()])
        );
        assert_eq!(
            cfg3.local1
                .as_ref()
                .and_then(|l| l.fallback_models.as_ref()),
            Some(&vec![
                "llama-backup-1".to_string(),
                "llama-backup-2".to_string()
            ])
        );

        // 4. qwen_fallback_models alias with bracketed JSON-array string
        let toml_qwen_alias = r#"
qwen_fallback_models = '["qwen3.5-plus", "qwen-turbo"]'
"#;
        let cfg4: AppConfig = Config::builder()
            .add_source(File::from_str(toml_qwen_alias, FileFormat::Toml))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap();
        assert_eq!(cfg4.fallback_models, vec!["qwen3.5-plus", "qwen-turbo"]);
    }

    #[test]
    fn test_parse_model_list_and_resolve_model_chain() {
        let parsed = AppConfig::parse_model_list(&[
            " [\"qwen3.7-flash\", \"qwen3.5-flash\"] ",
            "qwen3.5-flash, qwen-plus, , 'qwen-turbo'",
            "",
        ]);
        assert_eq!(
            parsed,
            vec!["qwen3.7-flash", "qwen3.5-flash", "qwen-plus", "qwen-turbo"]
        );

        let config = AppConfig {
            provider: ModelProvider::Qwen,
            model: "gemini-3.5-flash-lite".to_string(),
            qwen_model: "qwen3.7-flash".to_string(),
            fallback_models: vec!["qwen3.7-flash".to_string(), "qwen3.5-flash".to_string()],
            qwen: Some(QwenConfig {
                fallback_models: Some(vec!["qwen-turbo".to_string()]),
                ..Default::default()
            }),
            local1: Some(LocalLlmConfig {
                fallback_models: Some(vec!["local1-fb".to_string()]),
                ..Default::default()
            }),
            ..Default::default()
        };

        // Top-level fallback_models deduplicated with primary
        assert_eq!(
            config.resolve_model_chain(ModelProvider::Qwen, "qwen3.7-flash", &[]),
            vec!["qwen3.7-flash", "qwen3.5-flash"]
        );

        // Provider-specific [local1] overrides top-level fallback_models
        assert_eq!(
            config.resolve_model_chain(ModelProvider::Local1, "local1-main", &[]),
            vec!["local1-main", "local1-fb"]
        );

        // Per-request override takes precedence over both top-level and provider-specific config
        let overrides = vec![
            "qwen-plus, qwen3.7-flash".to_string(),
            "qwen-max".to_string(),
        ];
        assert_eq!(
            config.resolve_fallback_models(ModelProvider::Qwen, &overrides),
            vec!["qwen-plus", "qwen3.7-flash", "qwen-max"]
        );
        assert_eq!(
            config.resolve_model_chain(ModelProvider::Qwen, "qwen3.7-flash", &overrides),
            vec!["qwen3.7-flash", "qwen-plus", "qwen-max"]
        );

        // Empty top-level falls back to [qwen].fallback_models
        let mut qwen_only_cfg = config.clone();
        qwen_only_cfg.fallback_models.clear();
        assert_eq!(
            qwen_only_cfg.resolve_model_chain(ModelProvider::Qwen, "qwen3.7-flash", &[]),
            vec!["qwen3.7-flash", "qwen-turbo"]
        );
    }

    #[test]
    fn test_load_from_config_fallback_models_env_overrides() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        struct EnvReset;
        impl Drop for EnvReset {
            fn drop(&mut self) {
                unsafe {
                    for k in [
                        "FALLBACK_MODELS",
                        "FALL_BACK_MODELS",
                        "QWEN_FALLBACK_MODELS",
                        "APP_FALLBACK_MODELS",
                        "APP_QWEN_FALLBACK_MODELS",
                    ] {
                        std::env::remove_var(k);
                    }
                }
            }
        }
        let _reset = EnvReset;

        unsafe {
            std::env::set_var("FALLBACK_MODELS", "[\"qwen3.5-plus\", \"qwen-turbo\"]");
        }
        let cfg = AppConfig::load_from_config().unwrap();
        assert_eq!(cfg.fallback_models, vec!["qwen3.5-plus", "qwen-turbo"]);

        unsafe {
            std::env::remove_var("FALLBACK_MODELS");
            std::env::set_var("QWEN_FALLBACK_MODELS", "qwen3.5-plus,qwen-plus");
        }
        let cfg_qwen = AppConfig::load_from_config().unwrap();
        assert_eq!(cfg_qwen.fallback_models, vec!["qwen3.5-plus", "qwen-plus"]);

        unsafe {
            std::env::remove_var("QWEN_FALLBACK_MODELS");
            std::env::set_var("FALL_BACK_MODELS", "qwen-plus,qwen-turbo");
        }
        let cfg_alias = AppConfig::load_from_config().unwrap();
        assert_eq!(cfg_alias.fallback_models, vec!["qwen-plus", "qwen-turbo"]);

        unsafe {
            std::env::remove_var("FALL_BACK_MODELS");
            std::env::set_var("APP_QWEN_FALLBACK_MODELS", "qwen3.5-flash, qwen-plus");
        }
        let cfg2 = AppConfig::load_from_config().unwrap();
        assert_eq!(cfg2.fallback_models, vec!["qwen3.5-flash", "qwen-plus"]);
    }

    #[test]
    fn test_apply_secret_data_extracts_fallback_models() {
        let mut config = AppConfig::default();
        let secret_json = serde_json::json!({
            "fall_back_models": "qwen3.5-plus, qwen-turbo"
        });
        let count = config.apply_secret_data(secret_json.as_object().unwrap());
        assert_eq!(count, 1);
        assert_eq!(config.fallback_models, vec!["qwen3.5-plus", "qwen-turbo"]);

        let mut config_nested = AppConfig::default();
        let nested_json = serde_json::json!({
            "qwen": {
                "fallback_models": ["qwen3.5-flash", "qwen-plus"]
            }
        });
        let count_nested = config_nested.apply_secret_data(nested_json.as_object().unwrap());
        assert_eq!(count_nested, 1);
        assert_eq!(
            config_nested.fallback_models,
            vec!["qwen3.5-flash", "qwen-plus"]
        );
        assert_eq!(
            config_nested
                .qwen
                .as_ref()
                .and_then(|q| q.fallback_models.as_ref()),
            Some(&vec!["qwen3.5-flash".to_string(), "qwen-plus".to_string()])
        );
    }

    static TEST_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn test_load_from_config_trims_env_vars() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        struct EnvReset;
        impl Drop for EnvReset {
            fn drop(&mut self) {
                unsafe {
                    for k in [
                        "GEMINI_API_KEY",
                        "SURREAL_URL",
                        "SURREAL_NS",
                        "SURREAL_DB",
                        "SURREAL_USER",
                        "SURREAL_PASS",
                        "GRPC_HOST",
                        "GRPC_PORT",
                    ] {
                        std::env::remove_var(k);
                    }
                }
            }
        }
        let _reset = EnvReset;

        unsafe {
            std::env::set_var("GEMINI_API_KEY", "  gem-key\n");
            std::env::set_var("SURREAL_URL", " http://127.0.0.1:8000 \n");
            std::env::set_var("SURREAL_NS", "\tprod_ns ");
            std::env::set_var("SURREAL_DB", " prod_db\n");
            std::env::set_var("SURREAL_USER", " db_user ");
            std::env::set_var("SURREAL_PASS", " db_pass\n");
            std::env::set_var("GRPC_HOST", " 0.0.0.0 ");
            std::env::set_var("GRPC_PORT", " 50099\n");
        }

        let cfg = AppConfig::load_from_config().unwrap();
        assert_eq!(cfg.gemini_api_key, "gem-key");
        assert_eq!(cfg.db.endpoint, "http://127.0.0.1:8000");
        assert_eq!(cfg.db.namespace, "prod_ns");
        assert_eq!(cfg.db.database, "prod_db");
        assert_eq!(cfg.db.username.as_deref(), Some("db_user"));
        assert_eq!(cfg.db.password.as_deref(), Some("db_pass"));
        assert_eq!(cfg.grpc.host, "0.0.0.0");
        assert_eq!(cfg.grpc.port, 50099);
    }

    #[test]
    fn test_apply_secret_data_ignores_whitespace_and_handles_oauth_jwt_public_key() {
        let mut config = AppConfig {
            gemini_api_key: "existing-gemini".to_string(),
            qwen_api_key: "existing-qwen".to_string(),
            db: DatabaseConfig {
                endpoint: "http://existing:8000".to_string(),
                ..Default::default()
            },
            ..Default::default()
        };

        let whitespace_json = serde_json::json!({
            "gemini_api_key": "   \n\t ",
            "qwen_api_key": "   ",
            "local1_base_url": "  ",
            "local2_api_key": "\t",
            "db": { "endpoint": "   ", "password": "  " },
            "s3": { "endpoint": " ", "bucket": " ", "access_key": " ", "secret_key": " " },
            "s3_access_key": "  ",
            "s3_secret_key": "\n"
        });
        assert_eq!(
            config.apply_secret_data(whitespace_json.as_object().unwrap()),
            0
        );
        assert_eq!(config.gemini_api_key, "existing-gemini");
        assert_eq!(config.qwen_api_key, "existing-qwen");
        assert_eq!(config.db.endpoint, "http://existing:8000");
        assert!(config.local1.is_none());
        assert!(config.local2.is_none());

        // Whitespace-only well_known_url / jwks_url should NOT block client_secret -> jwt_secret fallback
        let mut cfg_blank_urls = AppConfig::default();
        cfg_blank_urls.grpc.auth.oauth.well_known_url = Some("   ".to_string());
        cfg_blank_urls.grpc.auth.oauth.jwks_url = Some("\t".to_string());
        let secret1 = serde_json::json!({
            "oauth_secret": "  my-oauth-secret \n"
        });
        assert_eq!(
            cfg_blank_urls.apply_secret_data(secret1.as_object().unwrap()),
            1
        );
        assert_eq!(
            cfg_blank_urls.grpc.auth.oauth.client_secret.as_deref(),
            Some("my-oauth-secret")
        );
        assert_eq!(
            cfg_blank_urls.grpc.auth.oauth.jwt_secret.as_deref(),
            Some("my-oauth-secret")
        );

        // Configured jwt_public_key (or provided in secret_map) prevents fallback to jwt_secret
        let mut cfg_pubkey = AppConfig::default();
        cfg_pubkey.grpc.auth.oauth.jwt_public_key =
            Some("-----BEGIN PUBLIC KEY-----\nABC\n-----END PUBLIC KEY-----".to_string());
        assert_eq!(
            cfg_pubkey.apply_secret_data(secret1.as_object().unwrap()),
            1
        );
        assert_eq!(
            cfg_pubkey.grpc.auth.oauth.client_secret.as_deref(),
            Some("my-oauth-secret")
        );
        assert_eq!(cfg_pubkey.grpc.auth.oauth.jwt_secret, None);

        let mut cfg_secret_pubkey = AppConfig::default();
        let secret_with_pubkey = serde_json::json!({
            "jwt_public_key": "  PEM_KEY_DATA  ",
            "oauth_secret": "client-sec"
        });
        assert_eq!(
            cfg_secret_pubkey.apply_secret_data(secret_with_pubkey.as_object().unwrap()),
            2
        );
        assert_eq!(
            cfg_secret_pubkey.grpc.auth.oauth.jwt_public_key.as_deref(),
            Some("PEM_KEY_DATA")
        );
        assert_eq!(cfg_secret_pubkey.grpc.auth.oauth.jwt_secret, None);
    }

    #[test]
    fn test_grpc_oauth_is_configured_whitespace_static_tokens() {
        let mut oauth = GrpcOauthConfig {
            static_tokens: vec!["   ".to_string()],
            ..Default::default()
        };
        assert!(!oauth.is_configured());
        oauth.static_tokens = vec!["valid-token".to_string()];
        assert!(oauth.is_configured());
    }

    #[test]
    fn test_mcp_config_toml_and_vault_secrets() {
        let toml_str = r#"
[mcp]
enabled = true
default_timeout_secs = 45

[mcp.servers.solid_api]
enabled = true
transport = "streamable_http"
url = "http://127.0.0.1:50052/mcp"
username = "admin"
allowed_tools = ["list_databases", "create_database"]
timeout_secs = 20

[mcp.servers.local_stdio]
enabled = false
transport = "stdio"
command = "solid-api"
args = ["mcp", "--profile", "research"]
"#;
        let builder =
            Config::builder().add_source(config::File::from_str(toml_str, FileFormat::Toml));
        let mut cfg: AppConfig = builder.build().unwrap().try_deserialize().unwrap();
        assert!(cfg.mcp.enabled);
        assert_eq!(cfg.mcp.default_timeout_secs, 45);
        let solid = cfg.mcp.servers.get("solid_api").unwrap();
        assert!(solid.enabled);
        assert_eq!(solid.transport, McpTransport::StreamableHttp);
        assert_eq!(solid.url.as_deref(), Some("http://127.0.0.1:50052/mcp"));
        assert_eq!(solid.timeout_secs, Some(20));
        assert_eq!(
            solid.allowed_tools,
            vec!["list_databases", "create_database"]
        );

        let stdio = cfg.mcp.servers.get("local_stdio").unwrap();
        assert_eq!(stdio.transport, McpTransport::Stdio);
        assert_eq!(stdio.command.as_deref(), Some("solid-api"));
        assert_eq!(stdio.args, vec!["mcp", "--profile", "research"]);

        let secret = serde_json::json!({
            "solid_api_mcp_password": "vault-mcp-pass",
            "solid_api_mcp_bearer_token": "vault-mcp-token"
        });
        assert_eq!(cfg.apply_secret_data(secret.as_object().unwrap()), 2);
        let solid = cfg.mcp.servers.get("solid_api").unwrap();
        assert_eq!(solid.password.as_deref(), Some("vault-mcp-pass"));
        assert_eq!(solid.bearer_token.as_deref(), Some("vault-mcp-token"));
    }

    #[test]
    fn test_mcp_transport_from_str() {
        assert_eq!(
            "streamable_http".parse::<McpTransport>().unwrap(),
            McpTransport::StreamableHttp
        );
        assert_eq!(
            "streamable-http".parse::<McpTransport>().unwrap(),
            McpTransport::StreamableHttp
        );
        assert_eq!(
            "http".parse::<McpTransport>().unwrap(),
            McpTransport::StreamableHttp
        );
        assert_eq!(
            "stdio".parse::<McpTransport>().unwrap(),
            McpTransport::Stdio
        );
        assert!("sse".parse::<McpTransport>().is_err());
    }

    #[test]
    fn test_db_auth_level_and_reflection_auth_defaults_and_toml() {
        let default_cfg = AppConfig::default();
        assert_eq!(default_cfg.db.auth_level.as_deref(), Some("auto"));
        assert!(default_cfg.grpc.auth.allow_unauthenticated_reflection);

        let toml_str = r#"
[db]
endpoint = "http://surrealdb:8000"
namespace = "solidflow"
database = "research"
auth_level = "root"

[grpc.auth]
enabled = true
admin_password = "pw"
allow_unauthenticated_reflection = false
"#;
        let builder =
            Config::builder().add_source(config::File::from_str(toml_str, FileFormat::Toml));
        let cfg: AppConfig = builder.build().unwrap().try_deserialize().unwrap();
        assert_eq!(cfg.db.auth_level.as_deref(), Some("root"));
        assert!(!cfg.grpc.auth.allow_unauthenticated_reflection);
        assert!(cfg.grpc.auth.is_active());
    }

    #[test]
    fn test_concurrency_and_keepalive_config_defaults_toml_and_env() {
        let _guard = TEST_ENV_LOCK.lock().unwrap();
        let default_cfg = AppConfig::default();
        assert_eq!(default_cfg.grpc.worker_threads, None);
        assert_eq!(default_cfg.grpc.http2_keepalive_interval_secs, 30);
        assert_eq!(default_cfg.grpc.http2_keepalive_timeout_secs, 10);
        assert_eq!(default_cfg.grpc.tcp_keepalive_secs, 60);
        assert_eq!(default_cfg.research.tool_concurrency, 4);
        assert_eq!(default_cfg.research.interval_max_parallel, 4);
        assert_eq!(default_cfg.research.fact_check_max_parallel, 4);
        assert_eq!(default_cfg.research.autonomous_max_parallel, 4);
        assert_eq!(default_cfg.research.max_parallel_topics, 2);

        let toml_str = r#"
[grpc]
worker_threads = 6
http2_keepalive_interval_secs = 20
http2_keepalive_timeout_secs = 5
tcp_keepalive_secs = 45

[research]
tool_concurrency = 8
interval_max_parallel = 3
fact_check_max_parallel = 5
autonomous_max_parallel = 6
max_parallel_topics = 3
"#;
        let builder =
            Config::builder().add_source(config::File::from_str(toml_str, FileFormat::Toml));
        let cfg: AppConfig = builder.build().unwrap().try_deserialize().unwrap();
        assert_eq!(cfg.grpc.worker_threads, Some(6));
        assert_eq!(cfg.grpc.http2_keepalive_interval_secs, 20);
        assert_eq!(cfg.grpc.http2_keepalive_timeout_secs, 5);
        assert_eq!(cfg.grpc.tcp_keepalive_secs, 45);
        assert_eq!(cfg.research.tool_concurrency, 8);
        assert_eq!(cfg.research.interval_max_parallel, 3);
        assert_eq!(cfg.research.fact_check_max_parallel, 5);
        assert_eq!(cfg.research.autonomous_max_parallel, 6);
        assert_eq!(cfg.research.max_parallel_topics, 3);

        let env_vars = [
            ("GRPC_WORKER_THREADS", "7"),
            ("GRPC_HTTP2_KEEPALIVE_INTERVAL_SECS", "15"),
            ("GRPC_HTTP2_KEEPALIVE_TIMEOUT_SECS", "4"),
            ("GRPC_TCP_KEEPALIVE_SECS", "0"),
            ("AGENT_TOOL_CONCURRENCY", "6"),
            ("INTERVAL_MAX_PARALLEL", "5"),
            ("FACT_CHECK_MAX_PARALLEL", "3"),
            ("AUTONOMOUS_MAX_PARALLEL", "9"),
            ("MAX_PARALLEL_TOPICS", "4"),
        ];
        let prev: Vec<(&str, Option<String>)> = env_vars
            .iter()
            .map(|(k, _)| (*k, std::env::var(k).ok()))
            .collect();
        unsafe {
            for (k, v) in env_vars {
                std::env::set_var(k, v);
            }
        }
        let loaded = AppConfig::load_from_config().expect("load_from_config should succeed");
        let resolved_workers = AppConfig::resolve_grpc_worker_threads();
        unsafe {
            for (k, v) in prev {
                match v {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
            }
        }

        assert_eq!(resolved_workers, 7);
        assert_eq!(loaded.grpc.worker_threads, Some(7));
        assert_eq!(loaded.grpc.http2_keepalive_interval_secs, 15);
        assert_eq!(loaded.grpc.http2_keepalive_timeout_secs, 4);
        assert_eq!(loaded.grpc.tcp_keepalive_secs, 0);
        assert_eq!(loaded.research.tool_concurrency, 6);
        assert_eq!(loaded.research.interval_max_parallel, 5);
        assert_eq!(loaded.research.fact_check_max_parallel, 3);
        assert_eq!(loaded.research.autonomous_max_parallel, 9);
        assert_eq!(loaded.research.max_parallel_topics, 4);
    }
}
