use serde::{Deserialize, Serialize};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use vaultrs::api::AuthInfo;
use vaultrs::api::token::responses::LookupTokenResponse;
use vaultrs::client::{Client, VaultClient, VaultClientSettingsBuilder};

#[derive(Debug, Error)]
pub enum VaultError {
    #[error("OpenBao/Vault client error: {0}")]
    Client(#[from] vaultrs::error::ClientError),

    #[error("Failed to build OpenBao/Vault client settings: {0}")]
    ClientBuild(String),

    #[error(
        "OpenBao/Vault integration is enabled, but no authentication credentials were provided. Please set VAULT_ROLE_ID / OPENBAO_ROLE_ID and VAULT_SECRET_ID / OPENBAO_SECRET_ID (or vault.role_id and vault.secret_id in config), or provide a fallback token via VAULT_TOKEN / OPENBAO_TOKEN or vault.token"
    )]
    MissingCredentials,

    #[error(
        "Incomplete OpenBao/Vault AppRole credentials: both role_id and secret_id are required (missing {missing}). Set both VAULT_ROLE_ID / OPENBAO_ROLE_ID and VAULT_SECRET_ID / OPENBAO_SECRET_ID (or vault.role_id and vault.secret_id)"
    )]
    IncompleteAppRoleCredentials { missing: &'static str },

    #[error(
        "Failed to authenticate to OpenBao/Vault using AppRole at mount '{auth_mount}': {source}"
    )]
    AppRoleLogin {
        auth_mount: String,
        #[source]
        source: vaultrs::error::ClientError,
    },

    #[error(
        "Failed to read secret from OpenBao/Vault (KV v{kv_version}) at mount '{mount}', path '{path}': {source}"
    )]
    SecretRead {
        mount: String,
        path: String,
        kv_version: u32,
        #[source]
        source: vaultrs::error::ClientError,
    },

    #[error("Secret payload at OpenBao/Vault '{mount}/{path}' is not a JSON object")]
    NotJsonObject { mount: String, path: String },

    #[error("OpenBao/Vault token lookup failed: {0}")]
    TokenLookup(String),

    #[error("OpenBao/Vault token renewal failed: {0}")]
    TokenRenewal(String),

    #[error("Unsupported OpenBao/Vault KV engine version '{0}': expected 1 or 2")]
    InvalidKvVersion(u32),
}

#[derive(Clone, Deserialize, Serialize)]
pub struct VaultConfig {
    #[serde(default = "default_vault_enabled")]
    pub enabled: bool,
    #[serde(default = "default_vault_address")]
    pub address: String,
    #[serde(default)]
    pub role_id: Option<String>,
    #[serde(default)]
    pub secret_id: Option<String>,
    #[serde(default = "default_vault_auth_mount", alias = "approle_mount")]
    pub auth_mount: String,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(skip)]
    pub active_token: Option<String>,
    #[serde(default = "default_vault_mount")]
    pub mount: String,
    #[serde(default = "default_vault_path")]
    pub path: String,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default = "default_vault_kv_version")]
    pub kv_version: u32,
    #[serde(default = "default_vault_auto_renew")]
    pub auto_renew: bool,
    #[serde(default)]
    pub renew_increment: Option<String>,
    #[serde(default)]
    pub keys: VaultKeysConfig,
}

impl std::fmt::Debug for VaultConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VaultConfig")
            .field("enabled", &self.enabled)
            .field("address", &self.address)
            .field("role_id", &self.role_id)
            .field("secret_id", &self.secret_id.as_ref().map(|_| "[REDACTED]"))
            .field("auth_mount", &self.auth_mount)
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .field(
                "active_token",
                &self.active_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("mount", &self.mount)
            .field("path", &self.path)
            .field("namespace", &self.namespace)
            .field("kv_version", &self.kv_version)
            .field("auto_renew", &self.auto_renew)
            .field("renew_increment", &self.renew_increment)
            .field("keys", &self.keys)
            .finish()
    }
}

impl Default for VaultConfig {
    fn default() -> Self {
        Self {
            enabled: default_vault_enabled(),
            address: default_vault_address(),
            role_id: None,
            secret_id: None,
            auth_mount: default_vault_auth_mount(),
            token: None,
            active_token: None,
            mount: default_vault_mount(),
            path: default_vault_path(),
            namespace: None,
            kv_version: default_vault_kv_version(),
            auto_renew: default_vault_auto_renew(),
            renew_increment: None,
            keys: VaultKeysConfig::default(),
        }
    }
}

/// Configurable mapping of secret key names expected from OpenBao.
/// Each entry can be either a single string or an array of strings in TOML.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct VaultKeysConfig {
    #[serde(
        default = "default_gemini_api_key_keys",
        alias = "api_key",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub gemini_api_key: Vec<String>,
    #[serde(
        default = "default_qwen_api_key_keys",
        alias = "qwen_key",
        alias = "dashscope_api_key",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub qwen_api_key: Vec<String>,
    #[serde(
        default = "default_qwen_base_url_keys",
        alias = "qwen_url",
        alias = "dashscope_base_url",
        alias = "dashscope_url",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub qwen_base_url: Vec<String>,
    #[serde(
        default = "default_fallback_models_keys",
        alias = "fall_back_models",
        alias = "qwen_fallback_models",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub fallback_models: Vec<String>,
    #[serde(
        default = "default_exa_api_key_keys",
        alias = "exa_key",
        alias = "exa",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub exa_api_key: Vec<String>,
    #[serde(
        default = "default_octen_api_key_keys",
        alias = "octen_key",
        alias = "octen",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub octen_api_key: Vec<String>,
    #[serde(
        default = "default_openalex_api_key_keys",
        alias = "openalex_key",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub openalex_api_key: Vec<String>,
    #[serde(
        default = "default_db_password_keys",
        alias = "db_password",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub ai_db_password: Vec<String>,
    #[serde(
        default = "default_db_username_keys",
        alias = "db_username",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub ai_db_username: Vec<String>,
    #[serde(
        default = "default_db_endpoint_keys",
        alias = "db_endpoint",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub ai_db_endpoint: Vec<String>,
    #[serde(
        default = "default_db_namespace_keys",
        alias = "db_namespace",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub ai_db_namespace: Vec<String>,
    #[serde(
        default = "default_db_database_keys",
        alias = "db_database",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub ai_db_database: Vec<String>,
    #[serde(
        default = "default_grpc_admin_password_keys",
        alias = "grpc_admin_password",
        alias = "admin_password",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub ai_grpc_admin_password: Vec<String>,
    #[serde(
        default = "default_grpc_oauth_client_id_keys",
        alias = "grpc_oauth_client_id",
        alias = "oauth_client_id",
        alias = "client_id",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub ai_grpc_oauth_client_id: Vec<String>,
    #[serde(
        default = "default_grpc_oauth_secret_keys",
        alias = "grpc_oauth_secret",
        alias = "oauth_secret",
        alias = "oauth_client_secret",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub ai_grpc_oauth_secret: Vec<String>,
    #[serde(
        default = "default_solid_api_mcp_password_keys",
        alias = "mcp_password",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub solid_api_mcp_password: Vec<String>,
    #[serde(
        default = "default_solid_api_mcp_bearer_token_keys",
        alias = "mcp_bearer_token",
        deserialize_with = "deserialize_string_or_vec"
    )]
    pub solid_api_mcp_bearer_token: Vec<String>,
}

impl Default for VaultKeysConfig {
    fn default() -> Self {
        Self {
            gemini_api_key: default_gemini_api_key_keys(),
            qwen_api_key: default_qwen_api_key_keys(),
            qwen_base_url: default_qwen_base_url_keys(),
            fallback_models: default_fallback_models_keys(),
            exa_api_key: default_exa_api_key_keys(),
            octen_api_key: default_octen_api_key_keys(),
            openalex_api_key: default_openalex_api_key_keys(),
            ai_db_password: default_db_password_keys(),
            ai_db_username: default_db_username_keys(),
            ai_db_endpoint: default_db_endpoint_keys(),
            ai_db_namespace: default_db_namespace_keys(),
            ai_db_database: default_db_database_keys(),
            ai_grpc_admin_password: default_grpc_admin_password_keys(),
            ai_grpc_oauth_client_id: default_grpc_oauth_client_id_keys(),
            ai_grpc_oauth_secret: default_grpc_oauth_secret_keys(),
            solid_api_mcp_password: default_solid_api_mcp_password_keys(),
            solid_api_mcp_bearer_token: default_solid_api_mcp_bearer_token_keys(),
        }
    }
}

pub fn default_gemini_api_key_keys() -> Vec<String> {
    vec!["gemini_api_key".to_string(), "api_key".to_string()]
}

pub fn default_qwen_api_key_keys() -> Vec<String> {
    vec![
        "qwen_api_key".to_string(),
        "dashscope_api_key".to_string(),
        "qwen".to_string(),
        "dashscope".to_string(),
        "DASHSCOPE_API_KEY".to_string(),
        "QWEN_API_KEY".to_string(),
        "api_key_qwen".to_string(),
    ]
}

pub fn default_qwen_base_url_keys() -> Vec<String> {
    vec![
        "qwen_base_url".to_string(),
        "qwen_url".to_string(),
        "dashscope_base_url".to_string(),
        "dashscope_url".to_string(),
        "QWEN_BASE_URL".to_string(),
        "DASHSCOPE_BASE_URL".to_string(),
    ]
}

pub fn default_fallback_models_keys() -> Vec<String> {
    vec![
        "fallback_models".to_string(),
        "fall_back_models".to_string(),
        "qwen_fallback_models".to_string(),
        "FALLBACK_MODELS".to_string(),
        "FALL_BACK_MODELS".to_string(),
        "QWEN_FALLBACK_MODELS".to_string(),
    ]
}

pub fn default_exa_api_key_keys() -> Vec<String> {
    vec![
        "exa_api_key".to_string(),
        "exa_key".to_string(),
        "exa".to_string(),
        "EXA_API_KEY".to_string(),
        "api_key_exa".to_string(),
    ]
}

pub fn default_octen_api_key_keys() -> Vec<String> {
    vec![
        "octen_api_key".to_string(),
        "octen_key".to_string(),
        "octen".to_string(),
        "OCTEN_API_KEY".to_string(),
        "api_key_octen".to_string(),
    ]
}

pub fn default_openalex_api_key_keys() -> Vec<String> {
    vec![
        "openalex_api_key".to_string(),
        "OPENALEX_API_KEY".to_string(),
        "openalex_key".to_string(),
    ]
}

pub fn default_db_password_keys() -> Vec<String> {
    vec![
        "db_password".to_string(),
        "password".to_string(),
        "SURREAL_PASS".to_string(),
    ]
}

pub fn default_db_username_keys() -> Vec<String> {
    vec![
        "db_user".to_string(),
        "db_username".to_string(),
        "username".to_string(),
        "SURREAL_USER".to_string(),
    ]
}

pub fn default_db_endpoint_keys() -> Vec<String> {
    vec![
        "db_endpoint".to_string(),
        "endpoint".to_string(),
        "SURREAL_URL".to_string(),
    ]
}

pub fn default_db_namespace_keys() -> Vec<String> {
    vec![
        "db_namespace".to_string(),
        "namespace".to_string(),
        "SURREAL_NS".to_string(),
    ]
}

pub fn default_db_database_keys() -> Vec<String> {
    vec![
        "db_database".to_string(),
        "database".to_string(),
        "SURREAL_DB".to_string(),
    ]
}

pub fn default_grpc_admin_password_keys() -> Vec<String> {
    vec![
        "ai_admin".to_string(),
        "grpc_admin_password".to_string(),
        "admin_password".to_string(),
        "ai_admin_password".to_string(),
    ]
}

pub fn default_grpc_oauth_client_id_keys() -> Vec<String> {
    vec![
        "oauth-clientname".to_string(),
        "oauth_clientname".to_string(),
        "oauth_client_id".to_string(),
        "client_id".to_string(),
        "clientname".to_string(),
    ]
}

pub fn default_grpc_oauth_secret_keys() -> Vec<String> {
    vec![
        "outh-secret".to_string(),
        "oauth-secret".to_string(),
        "oauth_secret".to_string(),
        "oauth_client_secret".to_string(),
        "client_secret".to_string(),
        "ai_grpc_oauth_secret".to_string(),
        "AI_GRPC_OAUTH_SECRET".to_string(),
        "oauth_jwt_secret".to_string(),
        "jwt_secret".to_string(),
    ]
}

pub fn default_solid_api_mcp_password_keys() -> Vec<String> {
    vec![
        "solid_api_mcp_password".to_string(),
        "SOLID_API_MCP_PASSWORD".to_string(),
        "mcp_password".to_string(),
    ]
}

pub fn default_solid_api_mcp_bearer_token_keys() -> Vec<String> {
    vec![
        "solid_api_mcp_bearer_token".to_string(),
        "SOLID_API_MCP_BEARER_TOKEN".to_string(),
        "mcp_bearer_token".to_string(),
    ]
}

/// Serde deserializer helper that accepts either a single string or a sequence of strings.
pub fn deserialize_string_or_vec<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct StringOrVecVisitor;

    impl<'de> serde::de::Visitor<'de> for StringOrVecVisitor {
        type Value = Vec<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a string or a list of strings")
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(vec![value.to_string()])
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(vec![value])
        }

        fn visit_seq<S>(self, mut seq: S) -> Result<Self::Value, S::Error>
        where
            S: serde::de::SeqAccess<'de>,
        {
            let mut vec = Vec::new();
            while let Some(elem) = seq.next_element::<String>()? {
                vec.push(elem);
            }
            Ok(vec)
        }
    }

    deserializer.deserialize_any(StringOrVecVisitor)
}

pub fn default_vault_enabled() -> bool {
    false
}

pub fn default_vault_address() -> String {
    "http://127.0.0.1:8200".to_string()
}

pub fn default_vault_auth_mount() -> String {
    "approle".to_string()
}

pub fn default_vault_mount() -> String {
    "secret".to_string()
}

pub fn default_vault_path() -> String {
    "ai".to_string()
}

pub fn default_vault_kv_version() -> u32 {
    2
}

pub fn default_vault_auto_renew() -> bool {
    true
}

fn clean_opt(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

fn normalized_auth_mount(auth_mount: &str) -> &str {
    let trimmed = auth_mount.trim().trim_matches('/');
    if trimmed.is_empty() {
        "approle"
    } else {
        trimmed
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VaultAuthMethod<'a> {
    AppRole {
        role_id: &'a str,
        secret_id: &'a str,
        auth_mount: &'a str,
    },
    Token(&'a str),
}

/// Resolves the OpenBao/Vault authentication method from `VaultConfig`.
///
/// Precedence:
/// 1. AppRole (`role_id` + `secret_id`) when both are present.
/// 2. Error (`IncompleteAppRoleCredentials`) when only one of `role_id` / `secret_id` is set.
/// 3. Static `token` fallback only when neither `role_id` nor `secret_id` is configured.
/// 4. Error (`MissingCredentials`) when no credentials are configured.
pub fn resolve_auth_method(config: &VaultConfig) -> Result<VaultAuthMethod<'_>, VaultError> {
    let role_id = clean_opt(config.role_id.as_deref());
    let secret_id = clean_opt(config.secret_id.as_deref());

    match (role_id, secret_id) {
        (Some(role_id), Some(secret_id)) => Ok(VaultAuthMethod::AppRole {
            role_id,
            secret_id,
            auth_mount: normalized_auth_mount(&config.auth_mount),
        }),
        (Some(_), None) => Err(VaultError::IncompleteAppRoleCredentials {
            missing: "secret_id",
        }),
        (None, Some(_)) => Err(VaultError::IncompleteAppRoleCredentials { missing: "role_id" }),
        (None, None) => clean_opt(config.token.as_deref())
            .map(VaultAuthMethod::Token)
            .ok_or(VaultError::MissingCredentials),
    }
}

fn build_vault_client(
    address: &str,
    token: &str,
    namespace: Option<&str>,
) -> Result<VaultClient, VaultError> {
    let mut builder = VaultClientSettingsBuilder::default();
    builder.address(address);
    // Always set token explicitly (even "") so vaultrs never silently reads $VAULT_TOKEN.
    builder.token(token);
    if let Some(ns) = clean_opt(namespace) {
        builder.namespace(Some(ns.to_string()));
    }

    let settings = builder
        .build()
        .map_err(|e| VaultError::ClientBuild(e.to_string()))?;

    VaultClient::new(settings).map_err(|e| VaultError::ClientBuild(e.to_string()))
}

impl VaultConfig {
    /// Connects a `VaultClient`, reusing `active_token` if already authenticated,
    /// otherwise authenticating via AppRole (primary) or static token (fallback)
    /// and caching the resulting token in `active_token`.
    pub async fn connect_client(&mut self) -> Result<VaultClient, VaultError> {
        if let Some(active) = clean_opt(self.active_token.as_deref()) {
            return build_vault_client(&self.address, active, self.namespace.as_deref());
        }

        let client = create_vault_client(self).await?;
        self.active_token = Some(client.settings().token.clone());
        Ok(client)
    }

    /// Fetches secret data from OpenBao/Vault and caches any acquired session token
    /// in `active_token` so `start_token_renewer()` can reuse it without logging in again.
    pub async fn fetch_secrets(
        &mut self,
    ) -> Result<serde_json::Map<String, serde_json::Value>, VaultError> {
        if !self.enabled {
            return Ok(serde_json::Map::new());
        }
        let client = self.connect_client().await?;
        fetch_secrets(&client, &self.mount, &self.path, self.kv_version).await
    }

    /// Starts the automated background token renewer if `enabled` and `auto_renew` are both true.
    /// Reuses `active_token` if already authenticated; otherwise authenticates via AppRole or
    /// static token fallback.
    /// Returns `Ok(Some(RenewerHandle))` if spawned, or `Ok(None)` if disabled.
    pub async fn start_token_renewer(&self) -> Result<Option<RenewerHandle>, VaultError> {
        if !self.enabled || !self.auto_renew {
            return Ok(None);
        }

        let client = if let Some(active) = clean_opt(self.active_token.as_deref()) {
            build_vault_client(&self.address, active, self.namespace.as_deref())?
        } else {
            create_vault_client(self).await?
        };

        let options = TokenRenewalOptions {
            increment: self.renew_increment.clone(),
            ..Default::default()
        };

        Ok(Some(spawn_token_renewer(client, options)))
    }
}

/// Builds and authenticates a `VaultClient` from the provided `VaultConfig`.
///
/// Uses AppRole (`role_id` + `secret_id`) as the primary authentication method and falls back
/// to static `token` only when neither `role_id` nor `secret_id` is configured.
pub async fn create_vault_client(config: &VaultConfig) -> Result<VaultClient, VaultError> {
    match resolve_auth_method(config)? {
        VaultAuthMethod::AppRole {
            role_id,
            secret_id,
            auth_mount,
        } => {
            tracing::info!(
                "Authenticating to OpenBao/Vault using AppRole (auth mount: '{auth_mount}')"
            );
            let mut client = build_vault_client(&config.address, "", config.namespace.as_deref())?;
            let auth_info = vaultrs::auth::approle::login(&client, auth_mount, role_id, secret_id)
                .await
                .map_err(|source| VaultError::AppRoleLogin {
                    auth_mount: auth_mount.to_string(),
                    source,
                })?;

            if auth_info.client_token.trim().is_empty() {
                return Err(VaultError::ClientBuild(
                    "OpenBao/Vault AppRole login succeeded but returned an empty client_token"
                        .to_string(),
                ));
            }

            client.set_token(&auth_info.client_token);
            tracing::info!(
                "OpenBao/Vault AppRole login succeeded (lease_duration: {}s, renewable: {})",
                auth_info.lease_duration,
                auth_info.renewable
            );
            Ok(client)
        }
        VaultAuthMethod::Token(token) => {
            tracing::info!(
                "Authenticating to OpenBao/Vault using static token fallback (role_id/secret_id not configured)"
            );
            build_vault_client(&config.address, token, config.namespace.as_deref())
        }
    }
}

/// Fetches secret data from OpenBao/Vault at the configured mount and path using KV v1 or KV v2.
pub async fn fetch_secrets(
    client: &VaultClient,
    mount: &str,
    path: &str,
    kv_version: u32,
) -> Result<serde_json::Map<String, serde_json::Value>, VaultError> {
    let map_secret_err = |source: vaultrs::error::ClientError| VaultError::SecretRead {
        mount: mount.to_string(),
        path: path.to_string(),
        kv_version,
        source,
    };

    let secret_value: serde_json::Value = match kv_version {
        1 => vaultrs::kv1::get(client, mount, path)
            .await
            .map_err(map_secret_err)?,
        2 => vaultrs::kv2::read(client, mount, path)
            .await
            .map_err(map_secret_err)?,
        other => return Err(VaultError::InvalidKvVersion(other)),
    };

    let secret_map =
        secret_value
            .as_object()
            .cloned()
            .ok_or_else(|| VaultError::NotJsonObject {
                mount: mount.to_string(),
                path: path.to_string(),
            })?;

    Ok(secret_map)
}

/// Helper to connect and retrieve secrets based directly on a `VaultConfig`.
pub async fn fetch_secrets_from_config(
    config: &VaultConfig,
) -> Result<serde_json::Map<String, serde_json::Value>, VaultError> {
    if !config.enabled {
        return Ok(serde_json::Map::new());
    }
    let client = if let Some(active) = clean_opt(config.active_token.as_deref()) {
        build_vault_client(&config.address, active, config.namespace.as_deref())?
    } else {
        create_vault_client(config).await?
    };
    fetch_secrets(&client, &config.mount, &config.path, config.kv_version).await
}

/// Looks up the current token metadata from OpenBao/Vault (`/v1/auth/token/lookup-self`).
pub async fn lookup_token(client: &VaultClient) -> Result<LookupTokenResponse, VaultError> {
    vaultrs::token::lookup_self(client)
        .await
        .map_err(|e| VaultError::TokenLookup(e.to_string()))
}

/// Renews the current token lease on OpenBao/Vault (`/v1/auth/token/renew-self`).
pub async fn renew_token(
    client: &VaultClient,
    increment: Option<&str>,
) -> Result<AuthInfo, VaultError> {
    vaultrs::token::renew_self(client, increment)
        .await
        .map_err(|e| VaultError::TokenRenewal(e.to_string()))
}

/// Configuration options for the automated token renewal background task.
#[derive(Debug, Clone)]
pub struct TokenRenewalOptions {
    /// Fraction of remaining lease TTL to wait before attempting renewal (e.g. 0.66 = 2/3 of lease duration).
    /// Defaults to 0.66.
    pub renewal_fraction: f64,
    /// Minimum sleep duration between renewal attempts to avoid rapid polling.
    /// Defaults to 5 seconds.
    pub min_interval: Duration,
    /// Retry interval after a failed renewal call.
    /// Defaults to 10 seconds.
    pub retry_interval: Duration,
    /// Max retries after consecutive failures before giving up.
    /// Defaults to 5.
    pub max_retries: u32,
    /// Optional renewal increment string (e.g. "1h", "24h") passed to OpenBao.
    pub increment: Option<String>,
}

impl Default for TokenRenewalOptions {
    fn default() -> Self {
        Self {
            renewal_fraction: 0.66,
            min_interval: Duration::from_secs(5),
            retry_interval: Duration::from_secs(10),
            max_retries: 5,
            increment: None,
        }
    }
}

/// Computes the duration to sleep before the next token renewal attempt.
pub fn calculate_sleep_duration(ttl_secs: u64, options: &TokenRenewalOptions) -> Duration {
    if ttl_secs <= 1 {
        return Duration::from_secs(1);
    }
    let fraction = if options.renewal_fraction > 0.0 && options.renewal_fraction < 1.0 {
        options.renewal_fraction
    } else {
        0.66
    };

    let target_secs = (ttl_secs as f64 * fraction).round() as u64;
    let max_safe_secs = ttl_secs.saturating_sub(1).max(1);
    let clamped_secs = target_secs
        .max(options.min_interval.as_secs())
        .min(max_safe_secs);
    Duration::from_secs(clamped_secs)
}

/// Handle to the background automated token renewal task.
/// Supports RAII cleanup on drop, manual graceful stop, and detaching.
#[derive(Debug)]
pub struct RenewerHandle {
    shutdown_tx: Option<oneshot::Sender<()>>,
    join_handle: Option<JoinHandle<()>>,
}

impl RenewerHandle {
    /// Signals the background renewal task to cleanly terminate.
    pub fn stop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }

    /// Aborts the underlying tokio task immediately.
    pub fn abort(&self) {
        if let Some(ref handle) = self.join_handle {
            handle.abort();
        }
    }

    /// Checks if the renewal task has finished.
    pub fn is_finished(&self) -> bool {
        self.join_handle
            .as_ref()
            .map(|h| h.is_finished())
            .unwrap_or(true)
    }

    /// Detaches the renewal task, allowing it to run in the background indefinitely
    /// without stopping when this handle is dropped.
    pub fn detach(mut self) -> Option<JoinHandle<()>> {
        self.shutdown_tx.take();
        self.join_handle.take()
    }

    /// Awaits completion of the background task.
    pub async fn wait_for_completion(mut self) -> Result<(), tokio::task::JoinError> {
        if let Some(handle) = self.join_handle.take() {
            handle.await
        } else {
            Ok(())
        }
    }
}

impl Drop for RenewerHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Spawns an asynchronous background task that monitors and renews the OpenBao token.
pub fn spawn_token_renewer(client: VaultClient, options: TokenRenewalOptions) -> RenewerHandle {
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel();

    let join_handle = tokio::spawn(async move {
        tracing::info!("Starting OpenBao/Vault automated token renewal task");

        // Step 1: Initial token lookup
        let mut next_sleep = match lookup_token(&client).await {
            Ok(lookup) => {
                let renewable = lookup.renewable.unwrap_or(true);
                if !renewable {
                    tracing::warn!(
                        "OpenBao/Vault token is not renewable (renewable=false). Automated renewal will not run."
                    );
                    return;
                }
                if lookup.ttl == 0 {
                    tracing::info!(
                        "OpenBao/Vault token has no expiration (ttl=0). Automated renewal will not run."
                    );
                    return;
                }
                tracing::info!(
                    "OpenBao/Vault initial token lookup succeeded: TTL is {}s (creation_ttl: {}s)",
                    lookup.ttl,
                    lookup.creation_ttl
                );
                calculate_sleep_duration(lookup.ttl, &options)
            }
            Err(err) => {
                tracing::warn!(
                    "Failed to perform initial OpenBao/Vault token lookup: {err}. Retrying renewal in {}ms.",
                    options.retry_interval.as_millis()
                );
                options.retry_interval
            }
        };

        let mut consecutive_failures = 0;

        loop {
            tracing::debug!(
                "OpenBao/Vault token renewer sleeping for {}s until next renewal attempt",
                next_sleep.as_secs()
            );

            tokio::select! {
                _ = &mut shutdown_rx => {
                    tracing::info!("OpenBao/Vault token renewer task received shutdown signal; stopping.");
                    break;
                }
                _ = tokio::time::sleep(next_sleep) => {
                    tracing::debug!("Initiating OpenBao/Vault token renewal...");
                    match renew_token(&client, options.increment.as_deref()).await {
                        Ok(auth_info) => {
                            consecutive_failures = 0;
                            let lease = auth_info.lease_duration;
                            tracing::info!(
                                "Successfully renewed OpenBao/Vault token! New lease duration: {}s (renewable: {})",
                                lease,
                                auth_info.renewable
                            );

                            if !auth_info.renewable {
                                tracing::warn!(
                                    "OpenBao/Vault token indicates it is no longer renewable; stopping renewer."
                                );
                                break;
                            }

                            if lease == 0 {
                                tracing::info!(
                                    "OpenBao/Vault renewed token has no expiration (lease_duration=0); stopping renewer."
                                );
                                break;
                            }

                            next_sleep = calculate_sleep_duration(lease, &options);
                        }
                        Err(err) => {
                            consecutive_failures += 1;
                            tracing::error!(
                                "Failed to renew OpenBao/Vault token (failure {}/{}): {}",
                                consecutive_failures,
                                options.max_retries,
                                err
                            );

                            if consecutive_failures >= options.max_retries {
                                tracing::error!(
                                    "OpenBao/Vault token renewal exceeded max retries ({}); stopping renewer task.",
                                    options.max_retries
                                );
                                break;
                            }

                            next_sleep = options.retry_interval;
                        }
                    }
                }
            }
        }
    });

    RenewerHandle {
        shutdown_tx: Some(shutdown_tx),
        join_handle: Some(join_handle),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_vault_config() {
        let config = VaultConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.address, "http://127.0.0.1:8200");
        assert!(config.role_id.is_none());
        assert!(config.secret_id.is_none());
        assert_eq!(config.auth_mount, "approle");
        assert!(config.token.is_none());
        assert!(config.active_token.is_none());
        assert_eq!(config.mount, "secret");
        assert_eq!(config.path, "ai");
        assert_eq!(config.kv_version, 2);
        assert!(config.auto_renew);
        assert_eq!(config.renew_increment, None);
    }

    #[test]
    fn test_calculate_sleep_duration_standard() {
        let options = TokenRenewalOptions {
            renewal_fraction: 0.66,
            min_interval: Duration::from_secs(5),
            retry_interval: Duration::from_secs(10),
            max_retries: 5,
            increment: None,
        };

        // 8 hours = 28800s -> ~19008s
        let sleep_8h = calculate_sleep_duration(28800, &options);
        assert_eq!(sleep_8h.as_secs(), 19008);

        // 1 hour = 3600s -> ~2376s
        let sleep_1h = calculate_sleep_duration(3600, &options);
        assert_eq!(sleep_1h.as_secs(), 2376);

        // 60s -> ~40s
        let sleep_60s = calculate_sleep_duration(60, &options);
        assert_eq!(sleep_60s.as_secs(), 40);
    }

    #[test]
    fn test_calculate_sleep_duration_clamps_and_bounds() {
        let options = TokenRenewalOptions {
            renewal_fraction: 0.5,
            min_interval: Duration::from_secs(10),
            retry_interval: Duration::from_secs(5),
            max_retries: 3,
            increment: None,
        };

        // Small TTL = 12s -> fraction gives 6s, clamped by min_interval (10s) -> 10s, max safe is 11s -> 10s
        assert_eq!(calculate_sleep_duration(12, &options).as_secs(), 10);

        // Tiny TTL = 4s -> max safe is 3s -> clamped to 3s (never exceeding ttl-1)
        assert_eq!(calculate_sleep_duration(4, &options).as_secs(), 3);

        // Edge case: TTL <= 1s
        assert_eq!(calculate_sleep_duration(1, &options).as_secs(), 1);
        assert_eq!(calculate_sleep_duration(0, &options).as_secs(), 1);
    }

    #[tokio::test]
    async fn test_create_vault_client_missing_credentials() {
        let config = VaultConfig {
            enabled: true,
            address: "http://127.0.0.1:8200".to_string(),
            role_id: None,
            secret_id: None,
            token: None,
            ..Default::default()
        };
        let res = create_vault_client(&config).await;
        assert!(matches!(res, Err(VaultError::MissingCredentials)));
    }

    #[tokio::test]
    async fn test_create_vault_client_with_valid_settings() {
        let config = VaultConfig {
            enabled: true,
            address: "http://127.0.0.1:8200".to_string(),
            token: Some("dummy_token".to_string()),
            namespace: Some("test_ns".to_string()),
            ..Default::default()
        };
        let res = create_vault_client(&config).await;
        assert!(res.is_ok());
    }

    #[test]
    fn test_resolve_auth_method_precedence_and_partial_errors() {
        // AppRole only
        let cfg = VaultConfig {
            role_id: Some("role-1".to_string()),
            secret_id: Some("secret-1".to_string()),
            auth_mount: "/custom_approle/".to_string(),
            ..Default::default()
        };
        assert_eq!(
            resolve_auth_method(&cfg).unwrap(),
            VaultAuthMethod::AppRole {
                role_id: "role-1",
                secret_id: "secret-1",
                auth_mount: "custom_approle",
            }
        );

        // AppRole takes precedence over fallback token; blank auth_mount defaults to "approle"
        let cfg = VaultConfig {
            role_id: Some("  role-2  ".to_string()),
            secret_id: Some("  secret-2  ".to_string()),
            auth_mount: "   ".to_string(),
            token: Some("fallback-tok".to_string()),
            ..Default::default()
        };
        assert_eq!(
            resolve_auth_method(&cfg).unwrap(),
            VaultAuthMethod::AppRole {
                role_id: "role-2",
                secret_id: "secret-2",
                auth_mount: "approle",
            }
        );

        // Only role_id (without token)
        let cfg = VaultConfig {
            role_id: Some("role-only".to_string()),
            ..Default::default()
        };
        assert!(matches!(
            resolve_auth_method(&cfg),
            Err(VaultError::IncompleteAppRoleCredentials {
                missing: "secret_id"
            })
        ));

        // Only role_id (even with fallback token)
        let cfg = VaultConfig {
            role_id: Some("role-only".to_string()),
            secret_id: Some("   ".to_string()),
            token: Some("fallback-tok".to_string()),
            ..Default::default()
        };
        assert!(matches!(
            resolve_auth_method(&cfg),
            Err(VaultError::IncompleteAppRoleCredentials {
                missing: "secret_id"
            })
        ));

        // Only secret_id (without token)
        let cfg = VaultConfig {
            secret_id: Some("secret-only".to_string()),
            ..Default::default()
        };
        assert!(matches!(
            resolve_auth_method(&cfg),
            Err(VaultError::IncompleteAppRoleCredentials { missing: "role_id" })
        ));

        // Only secret_id (even with fallback token)
        let cfg = VaultConfig {
            role_id: Some("   ".to_string()),
            secret_id: Some("secret-only".to_string()),
            token: Some("fallback-tok".to_string()),
            ..Default::default()
        };
        assert!(matches!(
            resolve_auth_method(&cfg),
            Err(VaultError::IncompleteAppRoleCredentials { missing: "role_id" })
        ));

        // Static token fallback
        let cfg = VaultConfig {
            token: Some("  fallback-tok  ".to_string()),
            ..Default::default()
        };
        assert_eq!(
            resolve_auth_method(&cfg).unwrap(),
            VaultAuthMethod::Token("fallback-tok")
        );

        // None / whitespace-only
        let cfg = VaultConfig {
            role_id: Some("   ".to_string()),
            secret_id: Some("".to_string()),
            token: Some("   ".to_string()),
            ..Default::default()
        };
        assert!(matches!(
            resolve_auth_method(&cfg),
            Err(VaultError::MissingCredentials)
        ));
    }

    #[test]
    fn test_vault_config_debug_redacts_secrets() {
        let cfg = VaultConfig {
            enabled: true,
            role_id: Some("public-role-id".to_string()),
            secret_id: Some("super-secret-id".to_string()),
            token: Some("static-fallback-token".to_string()),
            active_token: Some("active-session-token".to_string()),
            ..Default::default()
        };
        let dbg = format!("{cfg:?}");
        assert!(dbg.contains("public-role-id"));
        assert!(!dbg.contains("super-secret-id"));
        assert!(!dbg.contains("static-fallback-token"));
        assert!(!dbg.contains("active-session-token"));
        assert!(dbg.contains("[REDACTED]"));
    }

    #[tokio::test]
    async fn test_renewer_handle_lifecycle() {
        let (tx, rx) = oneshot::channel();
        let join_handle = tokio::spawn(async move {
            let _ = rx.await;
        });

        let mut handle = RenewerHandle {
            shutdown_tx: Some(tx),
            join_handle: Some(join_handle),
        };

        assert!(!handle.is_finished());
        handle.stop();
        // Await completion
        let res = handle.wait_for_completion().await;
        assert!(res.is_ok());
    }

    #[tokio::test]
    async fn test_renewer_handle_drop_cleans_up() {
        let (tx, rx) = oneshot::channel();
        let join_handle = tokio::spawn(async move {
            let _ = rx.await;
        });

        {
            let _handle = RenewerHandle {
                shutdown_tx: Some(tx),
                join_handle: Some(join_handle),
            };
            // _handle dropped here, sends stop signal
        }
    }

    #[test]
    fn test_deserialize_vault_keys_config_single_string_and_array() {
        let json_str = r#"{
            "gemini_api_key": "MY_GEMINI_KEY",
            "grpc_oauth_client_id": "oauth-clientname",
            "grpc_oauth_secret": ["AI_GRPC_OAUTH_SECRET", "oauth_jwt_secret"],
            "db_password": "PROD_SURREAL_PASSWORD"
        }"#;
        let keys: VaultKeysConfig = serde_json::from_str(json_str).unwrap();
        assert_eq!(keys.gemini_api_key, vec!["MY_GEMINI_KEY".to_string()]);
        assert_eq!(
            keys.ai_grpc_oauth_client_id,
            vec!["oauth-clientname".to_string()]
        );
        assert_eq!(
            keys.ai_grpc_oauth_secret,
            vec![
                "AI_GRPC_OAUTH_SECRET".to_string(),
                "oauth_jwt_secret".to_string()
            ]
        );
        assert_eq!(
            keys.ai_db_password,
            vec!["PROD_SURREAL_PASSWORD".to_string()]
        );
        // Default fields should be populated
        assert_eq!(keys.qwen_api_key, default_qwen_api_key_keys());
        assert_eq!(keys.qwen_base_url, default_qwen_base_url_keys());
        assert_eq!(keys.fallback_models, default_fallback_models_keys());
        assert_eq!(keys.octen_api_key, default_octen_api_key_keys());
        assert_eq!(keys.ai_db_username, default_db_username_keys());
    }

    #[test]
    fn test_deserialize_vault_keys_fallback_models_override() {
        let json_str = r#"{
            "fall_back_models": "CUSTOM_FALLBACK_CHAIN"
        }"#;
        let keys: VaultKeysConfig = serde_json::from_str(json_str).unwrap();
        assert_eq!(
            keys.fallback_models,
            vec!["CUSTOM_FALLBACK_CHAIN".to_string()]
        );

        let json_arr = r#"{
            "qwen_fallback_models": ["CUSTOM_FB_1", "CUSTOM_FB_2"]
        }"#;
        let keys2: VaultKeysConfig = serde_json::from_str(json_arr).unwrap();
        assert_eq!(
            keys2.fallback_models,
            vec!["CUSTOM_FB_1".to_string(), "CUSTOM_FB_2".to_string()]
        );
    }

    #[test]
    fn test_deserialize_vault_config_with_keys_section() {
        let json_str = r#"{
            "enabled": true,
            "address": "https://secrets.example.com",
            "keys": {
                "grpc_oauth_client_id": "oauth-clientname",
                "grpc_oauth_secret": "AI_GRPC_OAUTH_SECRET"
            }
        }"#;
        let vault: VaultConfig = serde_json::from_str(json_str).unwrap();
        assert!(vault.enabled);
        assert_eq!(
            vault.keys.ai_grpc_oauth_client_id,
            vec!["oauth-clientname".to_string()]
        );
        assert_eq!(
            vault.keys.ai_grpc_oauth_secret,
            vec!["AI_GRPC_OAUTH_SECRET".to_string()]
        );
    }

    #[tokio::test]
    async fn test_fetch_secrets_rejects_invalid_kv_version() {
        let client = create_vault_client(&VaultConfig {
            enabled: true,
            address: "http://127.0.0.1:1".to_string(),
            token: Some("dummy_token".to_string()),
            ..Default::default()
        })
        .await
        .unwrap();

        for invalid_ver in [0, 3, 99] {
            let err = fetch_secrets(&client, "secret", "ai", invalid_ver)
                .await
                .unwrap_err();
            assert!(
                matches!(err, VaultError::InvalidKvVersion(v) if v == invalid_ver),
                "Expected InvalidKvVersion({invalid_ver}), got: {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_renewer_handle_implements_debug() {
        let (tx, rx) = oneshot::channel();
        let join_handle = tokio::spawn(async move {
            let _ = rx.await;
        });
        let handle = RenewerHandle {
            shutdown_tx: Some(tx),
            join_handle: Some(join_handle),
        };
        let dbg = format!("{handle:?}");
        assert!(dbg.contains("RenewerHandle"));
    }

    #[tokio::test]
    async fn test_spawn_token_renewer_retries_on_lookup_failure_and_stops_on_zero_lease() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let mut paths = Vec::new();
            for idx in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let first_line = req.lines().next().unwrap_or_default().to_string();
                paths.push(first_line);

                let (status, reason, body) = if idx == 0 {
                    (
                        500,
                        "Internal Server Error",
                        r#"{"errors":["lookup temporarily unavailable"]}"#,
                    )
                } else {
                    (
                        200,
                        "OK",
                        r#"{"auth":{"client_token":"tok","accessor":"acc","policies":["default"],"token_policies":["default"],"metadata":null,"lease_duration":0,"renewable":true,"entity_id":"ent","token_type":"service","orphan":true}}"#,
                    )
                };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(resp.as_bytes()).await.unwrap();
            }
            paths
        });

        let client = create_vault_client(&VaultConfig {
            enabled: true,
            address: format!("http://{addr}"),
            token: Some("dummy_token".to_string()),
            ..Default::default()
        })
        .await
        .unwrap();

        let options = TokenRenewalOptions {
            retry_interval: Duration::from_millis(50),
            min_interval: Duration::from_millis(10),
            max_retries: 2,
            ..Default::default()
        };

        let started = std::time::Instant::now();
        let handle = spawn_token_renewer(client, options);
        tokio::time::timeout(Duration::from_secs(2), handle.wait_for_completion())
            .await
            .expect("Renewer should retry quickly and exit on lease_duration=0")
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));

        let paths = server.await.unwrap();
        assert_eq!(paths.len(), 2);
        assert!(paths[0].contains("/v1/auth/token/lookup-self"));
        assert!(paths[1].contains("/v1/auth/token/renew-self"));
    }

    async fn read_http_request(
        stream: &mut tokio::net::TcpStream,
    ) -> (String, Vec<(String, String)>, Vec<u8>) {
        use tokio::io::AsyncReadExt;

        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let header_end = loop {
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "Unexpected EOF before HTTP headers finished");
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
        };

        let header_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let mut lines = header_str.lines();
        let request_line = lines.next().unwrap_or_default().to_string();
        let mut headers = Vec::new();
        let mut content_length = 0usize;
        for line in lines {
            if let Some((name, value)) = line.split_once(':') {
                let name_lower = name.trim().to_ascii_lowercase();
                let val_trimmed = value.trim().to_string();
                if name_lower == "content-length" {
                    content_length = val_trimmed.parse::<usize>().unwrap_or(0);
                }
                headers.push((name_lower, val_trimmed));
            }
        }

        let body_start = header_end + 4;
        while buf.len() - body_start < content_length {
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "Unexpected EOF before HTTP body finished");
            buf.extend_from_slice(&chunk[..n]);
        }

        let body = buf[body_start..body_start + content_length].to_vec();
        (request_line, headers, body)
    }

    async fn write_http_json_response(
        stream: &mut tokio::net::TcpStream,
        status: u16,
        reason: &str,
        body: &str,
    ) {
        use tokio::io::AsyncWriteExt;

        let resp = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(resp.as_bytes()).await.unwrap();
    }

    fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    #[tokio::test]
    async fn test_approle_login_fetch_secrets_and_renewer_reuses_token() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let mut recorded = Vec::new();
            for idx in 0..3 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let req = read_http_request(&mut stream).await;
                recorded.push(req);

                let body = match idx {
                    0 => {
                        r#"{"request_id":"req-1","lease_id":"","renewable":false,"lease_duration":0,"data":null,"wrap_info":null,"warnings":null,"auth":{"client_token":"hvs.approle-session-token","accessor":"acc-1","policies":["default"],"token_policies":["default"],"metadata":{"role_name":"ai"},"lease_duration":3600,"renewable":true,"entity_id":"ent-1","token_type":"service","orphan":true}}"#
                    }
                    1 => {
                        r#"{"request_id":"req-2","lease_id":"","renewable":false,"lease_duration":0,"data":{"data":{"gemini_api_key":"secret_from_approle"},"metadata":{"created_time":"2026-01-01T00:00:00Z","deletion_time":"","custom_metadata":null,"destroyed":false,"version":1}},"wrap_info":null,"warnings":null,"auth":null}"#
                    }
                    2 => {
                        r#"{"request_id":"req-3","lease_id":"","renewable":false,"lease_duration":0,"data":{"accessor":"acc-1","creation_time":1,"creation_ttl":3600,"display_name":"approle","entity_id":"ent-1","expire_time":null,"explicit_max_ttl":0,"id":"hvs.approle-session-token","identity_policies":null,"issue_time":null,"meta":null,"num_uses":0,"orphan":true,"path":"auth/custom_approle/login","policies":["default"],"renewable":true,"role":"ai","ttl":0},"wrap_info":null,"warnings":null,"auth":null}"#
                    }
                    _ => unreachable!(),
                };
                write_http_json_response(&mut stream, 200, "OK", body).await;
            }
            recorded
        });

        let mut config = VaultConfig {
            enabled: true,
            address: format!("http://{addr}"),
            role_id: Some("my-role-id".to_string()),
            secret_id: Some("my-secret-id".to_string()),
            auth_mount: "custom_approle".to_string(),
            token: Some("unused_fallback_token".to_string()),
            namespace: Some("civo".to_string()),
            mount: "kv".to_string(),
            path: "ai/config".to_string(),
            kv_version: 2,
            auto_renew: true,
            ..Default::default()
        };

        let secrets = config.fetch_secrets().await.unwrap();
        assert_eq!(
            secrets.get("gemini_api_key").and_then(|v| v.as_str()),
            Some("secret_from_approle")
        );
        assert_eq!(
            config.active_token.as_deref(),
            Some("hvs.approle-session-token")
        );

        let renewer = config
            .start_token_renewer()
            .await
            .unwrap()
            .expect("Expected renewer handle");
        tokio::time::timeout(Duration::from_secs(2), renewer.wait_for_completion())
            .await
            .expect("Renewer should exit cleanly on ttl=0")
            .unwrap();

        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 3);

        // Request 1: AppRole login with namespace and NO X-Vault-Token header
        let (line0, headers0, body0) = &requests[0];
        assert!(
            line0.starts_with("POST /v1/auth/custom_approle/login "),
            "{line0}"
        );
        assert_eq!(header_value(headers0, "x-vault-namespace"), Some("civo"));
        assert_eq!(header_value(headers0, "x-vault-token"), None);
        let login_json: serde_json::Value = serde_json::from_slice(body0).unwrap();
        assert_eq!(login_json["role_id"], "my-role-id");
        assert_eq!(login_json["secret_id"], "my-secret-id");

        // Request 2: KV v2 read using the AppRole-issued token
        let (line1, headers1, _) = &requests[1];
        let target1 = line1.split_whitespace().nth(1).unwrap_or_default();
        assert_eq!(line1.split_whitespace().next(), Some("GET"));
        assert_eq!(target1.trim_end_matches('?'), "/v1/kv/data/ai/config");
        assert_eq!(
            header_value(headers1, "x-vault-token"),
            Some("hvs.approle-session-token")
        );
        assert_eq!(header_value(headers1, "x-vault-namespace"), Some("civo"));

        // Request 3: token lookup-self reusing the cached AppRole token (no second login)
        let (line2, headers2, _) = &requests[2];
        let target2 = line2.split_whitespace().nth(1).unwrap_or_default();
        assert_eq!(line2.split_whitespace().next(), Some("GET"));
        assert_eq!(target2.trim_end_matches('?'), "/v1/auth/token/lookup-self");
        assert_eq!(
            header_value(headers2, "x-vault-token"),
            Some("hvs.approle-session-token")
        );
    }

    #[tokio::test]
    async fn test_approle_login_failure_fails_fast_without_token_fallback() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let req = read_http_request(&mut stream).await;
            write_http_json_response(
                &mut stream,
                400,
                "Bad Request",
                r#"{"errors":["invalid secret id"]}"#,
            )
            .await;
            // Ensure no fallback KV request arrives
            let second = tokio::time::timeout(Duration::from_millis(150), listener.accept()).await;
            assert!(
                second.is_err(),
                "Expected no fallback request after AppRole login failure"
            );
            req
        });

        let mut config = VaultConfig {
            enabled: true,
            address: format!("http://{addr}"),
            role_id: Some("bad-role".to_string()),
            secret_id: Some("bad-secret".to_string()),
            token: Some("valid_looking_fallback_token".to_string()),
            ..Default::default()
        };

        let err = config.fetch_secrets().await.unwrap_err();
        assert!(
            matches!(err, VaultError::AppRoleLogin { .. }),
            "Expected AppRoleLogin error, got: {err:?}"
        );
        assert!(config.active_token.is_none());

        let (line, _, _) = server.await.unwrap();
        assert!(line.starts_with("POST /v1/auth/approle/login "), "{line}");
    }

    #[tokio::test]
    async fn test_static_token_fallback_fetches_secrets() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let req = read_http_request(&mut stream).await;
            let body = r#"{"request_id":"req-fb","lease_id":"","renewable":false,"lease_duration":0,"data":{"data":{"gemini_api_key":"secret_from_fallback_token"},"metadata":{"created_time":"2026-01-01T00:00:00Z","deletion_time":"","custom_metadata":null,"destroyed":false,"version":1}},"wrap_info":null,"warnings":null,"auth":null}"#;
            write_http_json_response(&mut stream, 200, "OK", body).await;
            req
        });

        let mut config = VaultConfig {
            enabled: true,
            address: format!("http://{addr}"),
            role_id: None,
            secret_id: None,
            token: Some("fallback_static_tok".to_string()),
            mount: "secret".to_string(),
            path: "ai".to_string(),
            kv_version: 2,
            ..Default::default()
        };

        let secrets = config.fetch_secrets().await.unwrap();
        assert_eq!(
            secrets.get("gemini_api_key").and_then(|v| v.as_str()),
            Some("secret_from_fallback_token")
        );
        assert_eq!(config.active_token.as_deref(), Some("fallback_static_tok"));

        let (line, headers, _) = server.await.unwrap();
        let target = line.split_whitespace().nth(1).unwrap_or_default();
        assert_eq!(line.split_whitespace().next(), Some("GET"));
        assert_eq!(target.trim_end_matches('?'), "/v1/secret/data/ai");
        assert_eq!(
            header_value(&headers, "x-vault-token"),
            Some("fallback_static_tok")
        );
    }
}
