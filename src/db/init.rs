use crate::config::DatabaseConfig;
use crate::db::format_surreal_ident;
use std::sync::Arc;
use std::time::Duration;
use surrealdb::engine::local::{Db, Mem};
use surrealdb::{Result as SurrealResult, Surreal};
use tokio::sync::RwLock;

/// Type alias for local SurrealDB instance.
pub type LocalDb = Surreal<Db>;

/// Normalizes database endpoint URLs by converting WebSocket schemes (`ws://`, `wss://`)
/// to HTTP schemes (`http://`, `https://`) and stripping trailing `/rpc` or `/sql` paths.
pub fn normalize_base_url(endpoint: &str) -> String {
    let ep = endpoint.trim().trim_end_matches('/');
    let mut url_str = if let Some(stripped) = ep.strip_prefix("wss://") {
        format!("https://{stripped}")
    } else if let Some(stripped) = ep.strip_prefix("ws://") {
        format!("http://{stripped}")
    } else {
        ep.to_string()
    };

    if url_str.ends_with("/rpc") || url_str.ends_with("/sql") {
        url_str.truncate(url_str.len() - 4);
    }
    url_str.trim_end_matches('/').to_string()
}

/// SurrealDB signin scope level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DbAuthLevel {
    /// Attempt database, then namespace, then root signin until one succeeds.
    #[default]
    Auto,
    /// Root-level signin (`{"user", "pass"}` without `ns`/`db`).
    Root,
    /// Namespace-level signin (`{"user", "pass", "ns"}`).
    Namespace,
    /// Database-level signin (`{"user", "pass", "ns", "db"}`).
    Database,
}

impl DbAuthLevel {
    /// Parses an optional auth-level string (`"auto"`, `"root"`, `"namespace"`/`"ns"`, `"database"`/`"db"`).
    pub fn parse(raw: Option<&str>) -> Result<Self, String> {
        match raw.map(str::trim).filter(|s| !s.is_empty()) {
            None => Ok(Self::Auto),
            Some(v) => match v.to_ascii_lowercase().as_str() {
                "auto" => Ok(Self::Auto),
                "root" => Ok(Self::Root),
                "namespace" | "ns" => Ok(Self::Namespace),
                "database" | "db" => Ok(Self::Database),
                other => Err(format!(
                    "Unsupported db.auth_level '{other}': allowed values are 'auto', 'root', 'namespace', or 'database'."
                )),
            },
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Root => "root",
            Self::Namespace => "namespace",
            Self::Database => "database",
        }
    }
}

/// Returns the ordered sequence of signin scopes to attempt for a configured [`DbAuthLevel`].
pub fn signin_attempt_levels(level: DbAuthLevel) -> &'static [DbAuthLevel] {
    match level {
        DbAuthLevel::Auto => &[
            DbAuthLevel::Database,
            DbAuthLevel::Namespace,
            DbAuthLevel::Root,
        ],
        DbAuthLevel::Root => &[DbAuthLevel::Root],
        DbAuthLevel::Namespace => &[DbAuthLevel::Namespace],
        DbAuthLevel::Database => &[DbAuthLevel::Database],
    }
}

/// Builds the SurrealDB `/rpc` `signin` JSON payload for a given authentication scope.
pub fn build_signin_payload(
    level: DbAuthLevel,
    username: &str,
    password: &str,
    namespace: &str,
    database: &str,
) -> serde_json::Value {
    match level {
        DbAuthLevel::Root => serde_json::json!({
            "method": "signin",
            "params": [{
                "user": username,
                "pass": password,
            }]
        }),
        DbAuthLevel::Namespace => serde_json::json!({
            "method": "signin",
            "params": [{
                "user": username,
                "pass": password,
                "ns": namespace,
            }]
        }),
        DbAuthLevel::Database | DbAuthLevel::Auto => serde_json::json!({
            "method": "signin",
            "params": [{
                "user": username,
                "pass": password,
                "ns": namespace,
                "db": database,
            }]
        }),
    }
}

/// HTTP client for remote SurrealDB instances (supports SurrealDB 2.x Cloud and 3.x).
#[derive(Clone, Debug)]
pub struct HttpDbClient {
    pub endpoint: String,
    pub namespace: String,
    pub database: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub auth_level: Option<String>,
    pub client: reqwest::Client,
    pub auth_token: Arc<RwLock<Option<String>>>,
}

impl HttpDbClient {
    pub fn new(config: &DatabaseConfig) -> Self {
        Self::with_timeouts(config, Duration::from_secs(10), Duration::from_secs(60))
    }

    pub(crate) fn with_timeouts(
        config: &DatabaseConfig,
        connect_timeout: Duration,
        timeout: Duration,
    ) -> Self {
        let base_url = normalize_base_url(&config.endpoint);
        let client = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .timeout(timeout)
            .build()
            .unwrap_or_else(|err| {
                tracing::warn!(
                    error = %err,
                    "Failed to build configured reqwest client for HttpDbClient, falling back to default"
                );
                reqwest::Client::new()
            });
        Self {
            endpoint: base_url,
            namespace: config.namespace.clone(),
            database: config.database.clone(),
            username: config.username.clone(),
            password: config.password.clone(),
            auth_level: config.auth_level.clone(),
            client,
            auth_token: Arc::new(RwLock::new(None)),
        }
    }

    /// Performs authentication against the remote SurrealDB instance via the `/rpc` signin method.
    /// Supports root, namespace, database, and automatic fallback signin scopes.
    /// Obtains a JWT token and caches it in `self.auth_token`.
    pub async fn signin(&self) -> Result<String, Box<dyn std::error::Error>> {
        let (username, password) =
            match (&self.username, &self.password) {
                (Some(u), Some(p)) => (u.as_str(), p.as_str()),
                _ => return Err(
                    "Database credentials (username and password) are required for authentication"
                        .into(),
                ),
            };

        let configured_level = DbAuthLevel::parse(self.auth_level.as_deref())
            .map_err(|e| -> Box<dyn std::error::Error> { e.into() })?;
        let attempt_levels = signin_attempt_levels(configured_level);
        let rpc_url = format!("{}/rpc", self.endpoint);
        let mut last_auth_error: Option<String> = None;

        for (idx, &level) in attempt_levels.iter().enumerate() {
            let payload =
                build_signin_payload(level, username, password, &self.namespace, &self.database);

            let response = match self
                .client
                .post(&rpc_url)
                .header("Content-Type", "application/json")
                .json(&payload)
                .send()
                .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    if let Some(prev_err) = last_auth_error {
                        return Err(prev_err.into());
                    }
                    return Err(format!(
                        "Failed to connect to SurrealDB endpoint at {rpc_url}: {e}"
                    )
                    .into());
                }
            };

            let status = response.status();
            let text = response
                .text()
                .await
                .map_err(|e| -> Box<dyn std::error::Error> {
                    format!("Failed to read response from SurrealDB RPC at {rpc_url}: {e}").into()
                })?;

            if !status.is_success() {
                let err_msg = format!("SurrealDB authentication HTTP error {status}: {text}");
                tracing::debug!(
                    auth_level = level.as_str(),
                    status = %status,
                    "SurrealDB signin attempt failed with HTTP error"
                );
                last_auth_error = Some(err_msg);
                continue;
            }

            let body: serde_json::Value =
                serde_json::from_str(&text).map_err(|e| -> Box<dyn std::error::Error> {
                    format!("Invalid JSON response from SurrealDB RPC at {rpc_url}: {e}").into()
                })?;

            if let Some(err) = body.get("error") {
                let msg = err
                    .get("message")
                    .and_then(|m| m.as_str())
                    .unwrap_or("Authentication failed");
                let err_msg = format!("Database authentication failed: {msg}");
                tracing::debug!(
                    auth_level = level.as_str(),
                    error = %msg,
                    "SurrealDB signin attempt rejected by RPC"
                );
                last_auth_error = Some(err_msg);
                continue;
            }

            let Some(token) = body
                .get("result")
                .and_then(|r| r.as_str())
                .filter(|t| !t.trim().is_empty())
                .map(ToString::to_string)
            else {
                last_auth_error =
                    Some("Failed to obtain auth token from SurrealDB signin response".to_string());
                continue;
            };

            if idx > 0 {
                tracing::debug!(
                    auth_level = level.as_str(),
                    namespace = %self.namespace,
                    database = %self.database,
                    "SurrealDB signin succeeded using fallback auth level"
                );
            }

            let mut token_lock = self.auth_token.write().await;
            *token_lock = Some(token.clone());

            return Ok(token);
        }

        Err(last_auth_error
            .unwrap_or_else(|| "Database authentication failed".to_string())
            .into())
    }

    /// Verifies authentication and authorization against the target SurrealDB instance.
    pub async fn check_auth(&self) -> Result<(), Box<dyn std::error::Error>> {
        if self.username.is_some() && self.password.is_some() {
            self.signin().await?;
        }

        // Test database access with an introspection query
        let res =
            self.query_raw("INFO FOR DB")
                .await
                .map_err(|e| -> Box<dyn std::error::Error> {
                    format!("Database authentication check failed: {e}").into()
                })?;

        if res.is_null() {
            let _ =
                self.query_raw("RETURN 1;")
                    .await
                    .map_err(|e| -> Box<dyn std::error::Error> {
                        format!("Database authentication check failed: {e}").into()
                    })?;
        }

        Ok(())
    }

    /// Executes a SurrealQL query against the remote `/sql` endpoint.
    pub async fn query_raw(
        &self,
        sql: &str,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
        let safe_ns = format_surreal_ident(&self.namespace)?;
        let safe_db = format_surreal_ident(&self.database)?;
        let url = format!("{}/sql", self.endpoint);
        let full_query = format!("USE NS {safe_ns} DB {safe_db}; {sql}");

        let make_request = |token: Option<String>| {
            let mut req = self
                .client
                .post(&url)
                .header("surreal-ns", &self.namespace)
                .header("surreal-db", &self.database)
                .header("Accept", "application/json")
                .body(full_query.clone());

            if let Some(t) = token {
                req = req.bearer_auth(t);
            } else if let (Some(u), Some(p)) = (&self.username, &self.password) {
                req = req.basic_auth(u, Some(p));
            }
            req
        };

        let current_token = self.auth_token.read().await.clone();
        let mut response = make_request(current_token).send().await?;

        // If unauthorized and we have credentials, attempt signin refresh once
        if response.status() == reqwest::StatusCode::UNAUTHORIZED
            && self.username.is_some()
            && self.password.is_some()
        {
            let new_token = self
                .signin()
                .await
                .map_err(|e| -> Box<dyn std::error::Error> {
                    tracing::warn!(
                        error = %e,
                        "Failed to refresh SurrealDB auth token after 401 response"
                    );
                    format!("SurrealDB HTTP 401 Unauthorized and token refresh signin failed: {e}")
                        .into()
                })?;
            response = make_request(Some(new_token)).send().await?;
        }

        let status = response.status();
        let text = response.text().await?;
        if !status.is_success() {
            return Err(format!("SurrealDB HTTP error {status}: {text}").into());
        }

        let parsed: serde_json::Value = serde_json::from_str(&text)?;
        if let Some(arr) = parsed.as_array() {
            for item in arr {
                if item.get("status").and_then(|s| s.as_str()) == Some("ERR") {
                    let err_msg = item
                        .get("result")
                        .and_then(|r| r.as_str())
                        .unwrap_or("Unknown SurrealDB error");
                    return Err(format!("SurrealDB Query Error: {err_msg}").into());
                }
            }
            if let Some(last) = arr.last() {
                return Ok(last
                    .get("result")
                    .cloned()
                    .unwrap_or(serde_json::Value::Null));
            }
        }
        Ok(parsed)
    }
}

/// Unified database enum supporting local in-memory SurrealDB and remote HTTP SurrealDB.
#[derive(Clone)]
pub enum AppDb {
    Local(LocalDb),
    Remote(HttpDbClient),
}

impl AppDb {
    /// Checks authentication and connectivity for either local or remote SurrealDB instance.
    pub async fn check_auth(&self) -> Result<(), Box<dyn std::error::Error>> {
        match self {
            AppDb::Local(local) => {
                let mut response = local.query("INFO FOR DB").await?;
                let _: Option<serde_json::Value> = response.take(0)?;
                Ok(())
            }
            AppDb::Remote(remote) => remote.check_auth().await,
        }
    }
}

/// Initializes an in-memory SurrealDB database instance with a given namespace and database.
pub async fn init_memory_db(namespace: &str, database: &str) -> SurrealResult<LocalDb> {
    let db = Surreal::new::<Mem>(()).await?;
    db.use_ns(namespace).use_db(database).await?;
    Ok(db)
}

/// Initializes an AppDb connection based on DatabaseConfig.
/// Uses in-memory embedded SurrealDB if endpoint starts with "mem", or HTTP client for remote endpoints.
/// Performs authentication and connectivity check against the target database.
pub async fn init_db_from_config(
    config: &DatabaseConfig,
) -> Result<AppDb, Box<dyn std::error::Error>> {
    let endpoint = config.endpoint.trim();
    if endpoint.is_empty() {
        return Err("Database endpoint is not configured. Please specify 'db.endpoint' in config.toml or set SURREAL_URL (or explicitly set 'mem://' for in-memory embedded DB).".into());
    }
    let db = if endpoint.starts_with("mem") {
        let db = init_memory_db(&config.namespace, &config.database).await?;
        AppDb::Local(db)
    } else {
        let http_client = HttpDbClient::new(config);
        AppDb::Remote(http_client)
    };
    db.check_auth().await?;
    Ok(db)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::test_support::spawn_sequence_http_server;
    use tokio::net::TcpListener;

    fn remote_cfg(addr: std::net::SocketAddr, ns: &str, db: &str) -> DatabaseConfig {
        DatabaseConfig {
            endpoint: format!("http://{addr}"),
            namespace: ns.to_string(),
            database: db.to_string(),
            username: Some("admin".to_string()),
            password: Some("secret".to_string()),
            auth_level: None,
        }
    }

    #[tokio::test]
    async fn test_http_db_client_401_refreshes_token_and_retries() {
        let (addr, server) = spawn_sequence_http_server(3, |idx, req| match idx {
            0 => {
                assert!(req.starts_with("POST /sql "));
                (401, "expired token".to_string())
            }
            1 => {
                assert!(req.starts_with("POST /rpc "));
                (200, r#"{"result":"fresh-jwt-token"}"#.to_string())
            }
            2 => {
                assert!(req.starts_with("POST /sql "));
                assert!(
                    req.contains("Authorization: Bearer fresh-jwt-token")
                        || req.contains("authorization: Bearer fresh-jwt-token")
                );
                (
                    200,
                    r#"[{"status":"OK","result":[{"ok":true}]}]"#.to_string(),
                )
            }
            _ => unreachable!(),
        })
        .await;

        let client = HttpDbClient::new(&remote_cfg(addr, "my-ns", "my_db"));
        let res = client.query_raw("RETURN 1;").await.unwrap();
        assert_eq!(res, serde_json::json!([{"ok": true}]));

        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 3);
        assert!(requests[0].contains("USE NS `my-ns` DB my_db; RETURN 1;"));
        assert_eq!(
            client.auth_token.read().await.as_deref(),
            Some("fresh-jwt-token")
        );
    }

    #[tokio::test]
    async fn test_http_db_client_401_propagates_signin_error() {
        let (addr, server) = spawn_sequence_http_server(2, |idx, _req| match idx {
            0 => (401, "unauthorized".to_string()),
            1 => (
                403,
                r#"{"error":{"message":"invalid credentials"}}"#.to_string(),
            ),
            _ => unreachable!(),
        })
        .await;

        let client = HttpDbClient::new(&remote_cfg(addr, "data", "ai"));
        let err = client.query_raw("INFO FOR DB").await.unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("token refresh signin failed") && msg.contains("403"),
            "Expected signin error details to propagate, got: {msg}"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_http_db_client_rejects_invalid_ns_or_db_identifier() {
        let client = HttpDbClient::new(&DatabaseConfig {
            endpoint: "http://127.0.0.1:1".to_string(),
            namespace: "bad; DROP TABLE users".to_string(),
            database: "ai".to_string(),
            username: None,
            password: None,
            auth_level: None,
        });
        let err = client.query_raw("INFO FOR DB").await.unwrap_err();
        assert!(err.to_string().contains("Invalid SurrealQL identifier"));
    }

    #[tokio::test]
    async fn test_http_db_client_enforces_request_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _stalled = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
        });

        let client = HttpDbClient::with_timeouts(
            &remote_cfg(addr, "data", "ai"),
            Duration::from_millis(200),
            Duration::from_millis(100),
        );
        let started = std::time::Instant::now();
        let err = client.query_raw("INFO FOR DB").await.unwrap_err();
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(1),
            "Timeout should fire quickly, took {elapsed:?}"
        );
        let is_timeout = err
            .downcast_ref::<reqwest::Error>()
            .is_some_and(|re| re.is_timeout());
        assert!(is_timeout, "Expected reqwest timeout error, got: {err:?}");
    }

    #[test]
    fn test_db_auth_level_parsing_and_signin_payload_builder() {
        assert_eq!(DbAuthLevel::parse(None).unwrap(), DbAuthLevel::Auto);
        assert_eq!(DbAuthLevel::parse(Some("")).unwrap(), DbAuthLevel::Auto);
        assert_eq!(DbAuthLevel::parse(Some("auto")).unwrap(), DbAuthLevel::Auto);
        assert_eq!(DbAuthLevel::parse(Some("ROOT")).unwrap(), DbAuthLevel::Root);
        assert_eq!(
            DbAuthLevel::parse(Some("namespace")).unwrap(),
            DbAuthLevel::Namespace
        );
        assert_eq!(
            DbAuthLevel::parse(Some("ns")).unwrap(),
            DbAuthLevel::Namespace
        );
        assert_eq!(
            DbAuthLevel::parse(Some("database")).unwrap(),
            DbAuthLevel::Database
        );
        assert_eq!(
            DbAuthLevel::parse(Some("db")).unwrap(),
            DbAuthLevel::Database
        );
        assert!(DbAuthLevel::parse(Some("invalid")).is_err());

        assert_eq!(
            signin_attempt_levels(DbAuthLevel::Auto),
            &[
                DbAuthLevel::Database,
                DbAuthLevel::Namespace,
                DbAuthLevel::Root
            ]
        );
        assert_eq!(
            signin_attempt_levels(DbAuthLevel::Root),
            &[DbAuthLevel::Root]
        );

        let root_payload =
            build_signin_payload(DbAuthLevel::Root, "root", "pass", "solidflow", "research");
        assert_eq!(
            root_payload,
            serde_json::json!({
                "method": "signin",
                "params": [{"user": "root", "pass": "pass"}]
            })
        );

        let ns_payload = build_signin_payload(
            DbAuthLevel::Namespace,
            "ns_user",
            "pass",
            "solidflow",
            "research",
        );
        assert_eq!(
            ns_payload,
            serde_json::json!({
                "method": "signin",
                "params": [{"user": "ns_user", "pass": "pass", "ns": "solidflow"}]
            })
        );

        let db_payload = build_signin_payload(
            DbAuthLevel::Database,
            "db_user",
            "pass",
            "solidflow",
            "research",
        );
        assert_eq!(
            db_payload,
            serde_json::json!({
                "method": "signin",
                "params": [{"user": "db_user", "pass": "pass", "ns": "solidflow", "db": "research"}]
            })
        );
    }

    #[tokio::test]
    async fn test_http_db_client_auto_auth_falls_back_from_db_to_ns_to_root() {
        let (addr, server) = spawn_sequence_http_server(3, |idx, req| match idx {
            0 => {
                assert!(req.contains("\"ns\":\"solidflow\""));
                assert!(req.contains("\"db\":\"research\""));
                (
                    200,
                    r#"{"error":{"code":-32000,"message":"There was a problem with authentication"}}"#
                        .to_string(),
                )
            }
            1 => {
                assert!(req.contains("\"ns\":\"solidflow\""));
                assert!(!req.contains("\"db\":\"research\""));
                (
                    200,
                    r#"{"error":{"code":-32000,"message":"There was a problem with authentication"}}"#
                        .to_string(),
                )
            }
            2 => {
                assert!(!req.contains("\"ns\""));
                assert!(!req.contains("\"db\""));
                (200, r#"{"result":"root-jwt-token"}"#.to_string())
            }
            _ => unreachable!(),
        })
        .await;

        let client = HttpDbClient::new(&DatabaseConfig {
            endpoint: format!("http://{addr}"),
            namespace: "solidflow".to_string(),
            database: "research".to_string(),
            username: Some("root".to_string()),
            password: Some("rootpass".to_string()),
            auth_level: Some("auto".to_string()),
        });

        let token = client.signin().await.unwrap();
        assert_eq!(token, "root-jwt-token");
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 3);
    }

    #[tokio::test]
    async fn test_http_db_client_explicit_root_signin_uses_single_request() {
        let (addr, server) = spawn_sequence_http_server(1, |_idx, req| {
            assert!(req.starts_with("POST /rpc "));
            assert!(req.contains("\"user\":\"root\""));
            assert!(!req.contains("\"ns\""));
            assert!(!req.contains("\"db\""));
            (200, r#"{"result":"direct-root-jwt"}"#.to_string())
        })
        .await;

        let client = HttpDbClient::new(&DatabaseConfig {
            endpoint: format!("http://{addr}"),
            namespace: "solidflow".to_string(),
            database: "research".to_string(),
            username: Some("root".to_string()),
            password: Some("rootpass".to_string()),
            auth_level: Some("root".to_string()),
        });

        let token = client.signin().await.unwrap();
        assert_eq!(token, "direct-root-jwt");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_http_db_client_auto_auth_falls_back_on_plain_text_http_403() {
        let (addr, server) = spawn_sequence_http_server(3, |idx, _req| match idx {
            0 => (403, "There was a problem with authentication".to_string()),
            1 => (401, "Unauthorized namespace credentials".to_string()),
            2 => (200, r#"{"result":"fallback-root-jwt"}"#.to_string()),
            _ => unreachable!(),
        })
        .await;

        let client = HttpDbClient::new(&DatabaseConfig {
            endpoint: format!("http://{addr}"),
            namespace: "solidflow".to_string(),
            database: "research".to_string(),
            username: Some("root".to_string()),
            password: Some("rootpass".to_string()),
            auth_level: Some("auto".to_string()),
        });

        let token = client.signin().await.unwrap();
        assert_eq!(token, "fallback-root-jwt");
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 3);
    }
}
