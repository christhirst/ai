use crate::agents::error::AgentError;
use crate::config::{AppConfig, McpServerConfig, McpTransport};
use async_trait::async_trait;
use base64::Engine;
use rig::tool::{DynamicTool, PortableDynamicTool, ToolErrorKind, ToolExecutionError, ToolOutput};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex, RwLock, oneshot};
use tokio::task::{JoinHandle, JoinSet};

const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const DEFAULT_MCP_TIMEOUT_SECS: u64 = 30;
const MCP_HEADER_SESSION_ID: &str = "mcp-session-id";

/// Error type for MCP client connections, protocol framing, and tool invocations.
#[derive(Debug, thiserror::Error)]
pub enum McpToolError {
    #[error("Invalid MCP configuration: {0}")]
    InvalidConfig(String),

    #[error("MCP authentication/authorization failed (HTTP {status}): {body}")]
    Auth { status: u16, body: String },

    #[error("MCP transport error: {0}")]
    Transport(String),

    #[error("MCP call timed out after {0:?}")]
    Timeout(Duration),

    #[error("MCP protocol error: {0}")]
    Protocol(String),

    #[error("MCP JSON-RPC error ({code}): {message}")]
    JsonRpc {
        code: i64,
        message: String,
        data: Option<Value>,
    },

    #[error("MCP tool execution failed: {0}")]
    ToolError(String),
}

impl From<reqwest::Error> for McpToolError {
    fn from(err: reqwest::Error) -> Self {
        if err.is_timeout() {
            Self::Timeout(Duration::from_secs(DEFAULT_MCP_TIMEOUT_SECS))
        } else {
            Self::Transport(err.to_string())
        }
    }
}

fn map_mcp_error(error: McpToolError) -> ToolExecutionError {
    let msg = error.to_string();
    let kind = match error {
        McpToolError::InvalidConfig(_) => ToolErrorKind::InvalidArgs,
        McpToolError::Auth { .. } => ToolErrorKind::PermissionDenied,
        McpToolError::Transport(_) => ToolErrorKind::Network,
        McpToolError::Timeout(_) => ToolErrorKind::Timeout,
        McpToolError::Protocol(_) | McpToolError::JsonRpc { .. } | McpToolError::ToolError(_) => {
            ToolErrorKind::Provider
        }
    };
    ToolExecutionError::new(kind, msg)
}

/// Tool definition returned by an MCP server from `tools/list`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct McpToolDef {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default, alias = "inputSchema")]
    pub input_schema: Option<Value>,
}

impl McpToolDef {
    fn normalized_schema(&self) -> Value {
        match &self.input_schema {
            Some(Value::Object(map)) if !map.is_empty() => {
                let mut cloned = map.clone();
                cloned
                    .entry("type".to_string())
                    .or_insert_with(|| json!("object"));
                if cloned.get("type").and_then(Value::as_str) == Some("object") {
                    cloned
                        .entry("properties".to_string())
                        .or_insert_with(|| json!({}));
                }
                Value::Object(cloned)
            }
            _ => json!({
                "type": "object",
                "properties": {}
            }),
        }
    }
}

/// Optional per-request overrides selecting and configuring MCP tool access.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct McpSelection {
    pub enabled: Option<bool>,
    pub server_url: Option<String>,
    pub auth_username: Option<String>,
    pub auth_password: Option<String>,
    pub bearer_token: Option<String>,
    pub allowed_tools: Vec<String>,
    pub target_database: Option<String>,
}

impl McpSelection {
    /// Returns `true` when any explicit MCP request field requests MCP activation.
    pub fn has_explicit_override(&self) -> bool {
        self.enabled.is_some()
            || non_empty(self.server_url.as_deref()).is_some()
            || non_empty(self.bearer_token.as_deref()).is_some()
            || non_empty(self.auth_username.as_deref()).is_some()
            || non_empty(self.auth_password.as_deref()).is_some()
            || !self.allowed_tools.is_empty()
    }
}

fn non_empty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

#[async_trait]
pub trait McpTransportClient: Send + Sync {
    async fn initialize(&self, timeout: Duration) -> Result<Option<String>, McpToolError>;
    async fn list_tools(&self, timeout: Duration) -> Result<Vec<McpToolDef>, McpToolError>;
    async fn call_tool(
        &self,
        name: &str,
        arguments: Value,
        timeout: Duration,
    ) -> Result<Value, McpToolError>;
    async fn close(&self) {}
}

/// MCP client using the Streamable HTTP JSON-RPC 2.0 transport (`POST` + optional SSE response parsing).
pub struct StreamableHttpMcpClient {
    client: reqwest::Client,
    url: String,
    auth_header: Option<String>,
    custom_headers: HashMap<String, String>,
    session_id: Arc<RwLock<Option<String>>>,
    next_id: AtomicU64,
}

impl StreamableHttpMcpClient {
    pub fn new(config: &McpServerConfig, default_timeout: Duration) -> Result<Self, McpToolError> {
        let url = non_empty(config.url.as_deref())
            .ok_or_else(|| {
                McpToolError::InvalidConfig(
                    "streamable_http MCP server requires a non-empty 'url'".to_string(),
                )
            })?
            .to_string();

        let timeout = config
            .timeout_secs
            .filter(|&s| s > 0)
            .map(Duration::from_secs)
            .unwrap_or(default_timeout);

        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(timeout)
            .build()
            .map_err(|e| McpToolError::Transport(format!("Failed to build HTTP client: {e}")))?;

        let auth_header = build_auth_header(
            config.bearer_token.as_deref(),
            config.username.as_deref(),
            config.password.as_deref(),
        );

        Ok(Self {
            client,
            url,
            auth_header,
            custom_headers: config.headers.clone(),
            session_id: Arc::new(RwLock::new(None)),
            next_id: AtomicU64::new(1),
        })
    }

    pub async fn session_id(&self) -> Option<String> {
        self.session_id.read().await.clone()
    }

    fn apply_headers(
        &self,
        mut req: reqwest::RequestBuilder,
        session: Option<&str>,
    ) -> reqwest::RequestBuilder {
        req = req
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream");

        if let Some(auth) = &self.auth_header {
            req = req.header("Authorization", auth);
        }
        if let Some(sid) = session {
            req = req.header("Mcp-Session-Id", sid);
        }
        for (key, value) in &self.custom_headers {
            let trimmed_key = key.trim();
            if !trimmed_key.is_empty() {
                req = req.header(trimmed_key, value);
            }
        }
        req
    }

    async fn post_json_rpc(
        &self,
        payload: &Value,
        expect_id: Option<u64>,
        timeout: Duration,
    ) -> Result<Option<Value>, McpToolError> {
        let session = self.session_id.read().await.clone();
        let req = self
            .apply_headers(self.client.post(&self.url), session.as_deref())
            .timeout(timeout)
            .json(payload);

        let resp = tokio::time::timeout(timeout, req.send())
            .await
            .map_err(|_| McpToolError::Timeout(timeout))?
            .map_err(|e| {
                if e.is_timeout() {
                    McpToolError::Timeout(timeout)
                } else {
                    McpToolError::Transport(e.to_string())
                }
            })?;

        let status = resp.status();
        let response_session_id = resp
            .headers()
            .get(MCP_HEADER_SESSION_ID)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);

        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();

        if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
            let body = resp.text().await.unwrap_or_default();
            return Err(McpToolError::Auth {
                status: status.as_u16(),
                body,
            });
        }

        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(McpToolError::Transport(format!(
                "MCP HTTP {status} from {}: {body}",
                self.url
            )));
        }

        if let Some(sid) = response_session_id {
            let mut guard = self.session_id.write().await;
            *guard = Some(sid);
        }

        if expect_id.is_none()
            || status == reqwest::StatusCode::ACCEPTED
            || status == reqwest::StatusCode::NO_CONTENT
        {
            return Ok(None);
        }

        let body = resp.text().await.map_err(|e| {
            if e.is_timeout() {
                McpToolError::Timeout(timeout)
            } else {
                McpToolError::Transport(format!("Failed reading MCP response body: {e}"))
            }
        })?;

        if body.trim().is_empty() {
            return Err(McpToolError::Protocol(
                "MCP server returned an empty body for a JSON-RPC request".to_string(),
            ));
        }

        let expected = expect_id.unwrap_or(0);
        let msg = if content_type.contains("text/event-stream") {
            parse_sse_json_rpc_message(&body, expected)?
        } else {
            parse_json_rpc_body(&body, expected)?
        };

        Ok(Some(extract_json_rpc_result(msg)?))
    }

    async fn send_request(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, McpToolError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        self.post_json_rpc(&payload, Some(id), timeout)
            .await?
            .ok_or_else(|| {
                McpToolError::Protocol(format!(
                    "MCP server did not return a response payload for '{method}'"
                ))
            })
    }

    async fn send_notification(
        &self,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<(), McpToolError> {
        let mut payload = serde_json::Map::new();
        payload.insert("jsonrpc".to_string(), json!("2.0"));
        payload.insert("method".to_string(), json!(method));
        if let Some(p) = params {
            payload.insert("params".to_string(), p);
        }
        let _ = self
            .post_json_rpc(&Value::Object(payload), None, timeout)
            .await?;
        Ok(())
    }
}

#[async_trait]
impl McpTransportClient for StreamableHttpMcpClient {
    async fn initialize(&self, timeout: Duration) -> Result<Option<String>, McpToolError> {
        let init_result = self
            .send_request(
                "initialize",
                json!({
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": {
                        "name": "ai-agent",
                        "version": env!("CARGO_PKG_VERSION"),
                    }
                }),
                timeout,
            )
            .await?;

        let negotiated = init_result
            .get("protocolVersion")
            .and_then(Value::as_str)
            .map(ToString::to_string);

        self.send_notification("notifications/initialized", Some(json!({})), timeout)
            .await?;

        Ok(negotiated)
    }

    async fn list_tools(&self, timeout: Duration) -> Result<Vec<McpToolDef>, McpToolError> {
        let mut all_tools = Vec::new();
        let mut cursor: Option<String> = None;

        for _ in 0..50 {
            let params = match &cursor {
                Some(c) => json!({ "cursor": c }),
                None => json!({}),
            };
            let result = self.send_request("tools/list", params, timeout).await?;
            let page_tools: Vec<McpToolDef> = result
                .get("tools")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| McpToolError::Protocol(format!("Invalid tools/list payload: {e}")))?
                .unwrap_or_default();
            all_tools.extend(page_tools);

            cursor = result
                .get("nextCursor")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            if cursor.is_none() {
                break;
            }
        }

        Ok(all_tools)
    }

    async fn call_tool(
        &self,
        name: &str,
        arguments: Value,
        timeout: Duration,
    ) -> Result<Value, McpToolError> {
        let result = self
            .send_request(
                "tools/call",
                json!({
                    "name": name,
                    "arguments": arguments,
                }),
                timeout,
            )
            .await?;
        format_tool_call_result(result)
    }

    async fn close(&self) {
        let Some(sid) = self.session_id.read().await.clone() else {
            return;
        };
        let req = self
            .apply_headers(self.client.delete(&self.url), Some(&sid))
            .timeout(Duration::from_secs(5));
        if let Err(err) = req.send().await {
            tracing::debug!(url = %self.url, error = %err, "Best-effort MCP DELETE session failed");
        }
    }
}

type PendingMap = HashMap<u64, oneshot::Sender<Result<Value, McpToolError>>>;

/// MCP client communicating over newline-delimited JSON-RPC 2.0 on child process stdin/stdout,
/// multiplexing concurrent in-flight requests by JSON-RPC `id` via a dedicated stdout reader task.
pub struct StdioMcpClient {
    stdin: Mutex<ChildStdin>,
    child: Mutex<Child>,
    pending: Arc<Mutex<PendingMap>>,
    reader_task: JoinHandle<()>,
    next_id: AtomicU64,
}

impl Drop for StdioMcpClient {
    fn drop(&mut self) {
        self.reader_task.abort();
    }
}

impl StdioMcpClient {
    pub fn spawn(config: &McpServerConfig) -> Result<Self, McpToolError> {
        let command = non_empty(config.command.as_deref()).ok_or_else(|| {
            McpToolError::InvalidConfig(
                "stdio MCP server requires a non-empty 'command'".to_string(),
            )
        })?;

        let mut cmd = Command::new(command);
        cmd.args(&config.args)
            .envs(&config.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);

        let mut child = cmd.spawn().map_err(|e| {
            McpToolError::Transport(format!(
                "Failed to spawn MCP stdio command '{command}': {e}"
            ))
        })?;

        let stdin = child.stdin.take().ok_or_else(|| {
            McpToolError::Transport("Failed to open stdin pipe for MCP stdio process".to_string())
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            McpToolError::Transport("Failed to open stdout pipe for MCP stdio process".to_string())
        })?;

        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));
        let reader_pending = Arc::clone(&pending);
        let reader_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            let disconnect_reason = loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => {
                        break "MCP stdio process closed stdout unexpectedly".to_string();
                    }
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let msg: Value = match serde_json::from_str(trimmed) {
                            Ok(v) => v,
                            Err(err) => {
                                tracing::debug!(
                                    line = %trimmed,
                                    error = %err,
                                    "Ignoring non-JSON line on MCP stdout"
                                );
                                continue;
                            }
                        };
                        let Some(id) = msg.get("id").and_then(Value::as_u64) else {
                            continue;
                        };
                        let sender = reader_pending.lock().await.remove(&id);
                        if let Some(tx) = sender {
                            let _ = tx.send(extract_json_rpc_result(msg));
                        }
                    }
                    Err(e) => {
                        break format!("Failed reading from MCP stdout: {e}");
                    }
                }
            };

            let mut remaining = reader_pending.lock().await;
            for (_, tx) in remaining.drain() {
                let _ = tx.send(Err(McpToolError::Transport(disconnect_reason.clone())));
            }
        });

        Ok(Self {
            stdin: Mutex::new(stdin),
            child: Mutex::new(child),
            pending,
            reader_task,
            next_id: AtomicU64::new(1),
        })
    }

    async fn write_message(stdin: &mut ChildStdin, payload: &Value) -> Result<(), McpToolError> {
        let mut line = serde_json::to_string(payload)
            .map_err(|e| McpToolError::Protocol(format!("Failed to encode JSON-RPC: {e}")))?;
        line.push('\n');
        stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| McpToolError::Transport(format!("Failed writing to MCP stdin: {e}")))?;
        stdin
            .flush()
            .await
            .map_err(|e| McpToolError::Transport(format!("Failed flushing MCP stdin: {e}")))?;
        Ok(())
    }

    async fn send_request(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, McpToolError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });

        let (tx, rx) = oneshot::channel();
        {
            self.pending.lock().await.insert(id, tx);
        }

        let write_res = {
            let mut stdin = self.stdin.lock().await;
            Self::write_message(&mut stdin, &payload).await
        };
        if let Err(err) = write_res {
            self.pending.lock().await.remove(&id);
            return Err(err);
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(McpToolError::Transport(
                "MCP stdio reader closed before delivering response".to_string(),
            )),
            Err(_) => {
                self.pending.lock().await.remove(&id);
                Err(McpToolError::Timeout(timeout))
            }
        }
    }

    async fn send_notification(
        &self,
        method: &str,
        params: Option<Value>,
    ) -> Result<(), McpToolError> {
        let mut payload = serde_json::Map::new();
        payload.insert("jsonrpc".to_string(), json!("2.0"));
        payload.insert("method".to_string(), json!(method));
        if let Some(p) = params {
            payload.insert("params".to_string(), p);
        }
        let mut stdin = self.stdin.lock().await;
        Self::write_message(&mut stdin, &Value::Object(payload)).await
    }
}

#[async_trait]
impl McpTransportClient for StdioMcpClient {
    async fn initialize(&self, timeout: Duration) -> Result<Option<String>, McpToolError> {
        let init_result = self
            .send_request(
                "initialize",
                json!({
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": {
                        "name": "ai-agent",
                        "version": env!("CARGO_PKG_VERSION"),
                    }
                }),
                timeout,
            )
            .await?;

        let negotiated = init_result
            .get("protocolVersion")
            .and_then(Value::as_str)
            .map(ToString::to_string);

        self.send_notification("notifications/initialized", Some(json!({})))
            .await?;

        Ok(negotiated)
    }

    async fn list_tools(&self, timeout: Duration) -> Result<Vec<McpToolDef>, McpToolError> {
        let mut all_tools = Vec::new();
        let mut cursor: Option<String> = None;

        for _ in 0..50 {
            let params = match &cursor {
                Some(c) => json!({ "cursor": c }),
                None => json!({}),
            };
            let result = self.send_request("tools/list", params, timeout).await?;
            let page_tools: Vec<McpToolDef> = result
                .get("tools")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| McpToolError::Protocol(format!("Invalid tools/list payload: {e}")))?
                .unwrap_or_default();
            all_tools.extend(page_tools);

            cursor = result
                .get("nextCursor")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            if cursor.is_none() {
                break;
            }
        }

        Ok(all_tools)
    }

    async fn call_tool(
        &self,
        name: &str,
        arguments: Value,
        timeout: Duration,
    ) -> Result<Value, McpToolError> {
        let result = self
            .send_request(
                "tools/call",
                json!({
                    "name": name,
                    "arguments": arguments,
                }),
                timeout,
            )
            .await?;
        format_tool_call_result(result)
    }

    async fn close(&self) {
        let mut child = self.child.lock().await;
        let _ = child.start_kill();
        drop(child);
        self.reader_task.abort();
        let mut remaining = self.pending.lock().await;
        for (_, tx) in remaining.drain() {
            let _ = tx.send(Err(McpToolError::Transport(
                "MCP stdio client closed".to_string(),
            )));
        }
    }
}

fn build_auth_header(
    bearer_token: Option<&str>,
    username: Option<&str>,
    password: Option<&str>,
) -> Option<String> {
    if let Some(token) = non_empty(bearer_token) {
        let value = if token.to_ascii_lowercase().starts_with("bearer ") {
            token.to_string()
        } else {
            format!("Bearer {token}")
        };
        return Some(value);
    }

    match (non_empty(username), non_empty(password)) {
        (Some(user), Some(pass)) => {
            let encoded =
                base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
            Some(format!("Basic {encoded}"))
        }
        _ => None,
    }
}

fn parse_json_rpc_body(body: &str, expected_id: u64) -> Result<Value, McpToolError> {
    let parsed: Value = serde_json::from_str(body)
        .map_err(|e| McpToolError::Protocol(format!("Invalid JSON-RPC response: {e} | {body}")))?;

    match parsed {
        Value::Array(items) => items
            .into_iter()
            .find(|item| item.get("id").and_then(Value::as_u64) == Some(expected_id))
            .ok_or_else(|| {
                McpToolError::Protocol(format!(
                    "JSON-RPC batch response missing reply for id={expected_id}"
                ))
            }),
        other => Ok(other),
    }
}

fn parse_sse_json_rpc_message(body: &str, expected_id: u64) -> Result<Value, McpToolError> {
    let mut fallback: Option<Value> = None;
    let mut data_lines: Vec<&str> = Vec::new();

    for raw_line in body.lines().chain(std::iter::once("")) {
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() {
            if !data_lines.is_empty() {
                let data = data_lines.join("\n");
                data_lines.clear();
                let trimmed = data.trim();
                if trimmed.is_empty() || trimmed == "[DONE]" {
                    continue;
                }
                if let Ok(msg) = serde_json::from_str::<Value>(trimmed) {
                    if msg.get("id").and_then(Value::as_u64) == Some(expected_id) {
                        return Ok(msg);
                    }
                    if msg.get("result").is_some() || msg.get("error").is_some() {
                        fallback = Some(msg);
                    }
                }
            }
            continue;
        }
        if let Some(rest) = line.strip_prefix("data:") {
            data_lines.push(rest.trim_start());
        }
    }

    fallback.ok_or_else(|| {
        McpToolError::Protocol(format!(
            "SSE response did not contain a JSON-RPC reply for id={expected_id}"
        ))
    })
}

fn extract_json_rpc_result(msg: Value) -> Result<Value, McpToolError> {
    if let Some(err) = msg.get("error") {
        let code = err.get("code").and_then(Value::as_i64).unwrap_or(-32000);
        let message = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("Unknown MCP JSON-RPC error")
            .to_string();
        let data = err.get("data").cloned();
        return Err(McpToolError::JsonRpc {
            code,
            message,
            data,
        });
    }

    Ok(msg.get("result").cloned().unwrap_or(Value::Null))
}

fn format_tool_call_result(result: Value) -> Result<Value, McpToolError> {
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    if is_error {
        let message = extract_content_text(&result).unwrap_or_else(|| result.to_string());
        return Err(McpToolError::ToolError(message));
    }

    if let Some(structured) = result.get("structuredContent")
        && !structured.is_null()
    {
        return Ok(structured.clone());
    }

    if let Some(text) = extract_content_text(&result) {
        if let Ok(parsed) = serde_json::from_str::<Value>(&text) {
            return Ok(parsed);
        }
        return Ok(Value::String(text));
    }

    Ok(result)
}

fn extract_content_text(result: &Value) -> Option<String> {
    let content = result.get("content")?.as_array()?;
    let parts: Vec<&str> = content
        .iter()
        .filter_map(|block| block.get("text").and_then(Value::as_str))
        .collect();
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n"))
    }
}

/// A single resolved MCP tool bound to an active MCP client session.
#[derive(Clone)]
pub struct ResolvedMcpTool {
    pub server_name: String,
    pub exposed_name: String,
    pub remote_name: String,
    pub description: String,
    pub parameters: Value,
    pub timeout: Duration,
    client: Arc<dyn McpTransportClient>,
}

impl std::fmt::Debug for ResolvedMcpTool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedMcpTool")
            .field("server_name", &self.server_name)
            .field("exposed_name", &self.exposed_name)
            .field("remote_name", &self.remote_name)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl ResolvedMcpTool {
    /// Adapts this MCP tool into a Rig [`DynamicTool`] backed by [`PortableDynamicTool`].
    pub fn to_dynamic_tool(&self) -> DynamicTool {
        let client = Arc::clone(&self.client);
        let remote_name = self.remote_name.clone();
        let server_name = self.server_name.clone();
        let timeout = self.timeout;
        let description = self.description.clone();
        let parameters = self.parameters.clone();
        let exposed_name = self.exposed_name.clone();

        let portable = PortableDynamicTool::new(
            exposed_name.clone(),
            description,
            parameters,
            move |args: Value| {
                let client = Arc::clone(&client);
                let remote_name = remote_name.clone();
                let server_name = server_name.clone();
                let exposed_name = exposed_name.clone();
                Box::pin(async move {
                    let started_at = std::time::Instant::now();
                    let arguments = if args.is_null() { json!({}) } else { args };
                    tracing::info!(
                        server = %server_name,
                        tool = %exposed_name,
                        remote_tool = %remote_name,
                        "MCP tool call started"
                    );
                    match client.call_tool(&remote_name, arguments, timeout).await {
                        Ok(value) => {
                            tracing::info!(
                                server = %server_name,
                                tool = %exposed_name,
                                duration_ms = started_at.elapsed().as_millis() as u64,
                                "MCP tool call completed"
                            );
                            Ok(match value {
                                Value::String(text) => ToolOutput::text(text),
                                other => ToolOutput::json(other),
                            })
                        }
                        Err(err) => {
                            tracing::warn!(
                                server = %server_name,
                                tool = %exposed_name,
                                duration_ms = started_at.elapsed().as_millis() as u64,
                                error = %err,
                                "MCP tool call failed"
                            );
                            Err(map_mcp_error(err))
                        }
                    }
                })
            },
        );

        DynamicTool::from_portable(portable)
    }
}

/// Reusable collection of connected MCP tools shared safely across agent turns and sub-agent spawns.
#[derive(Clone, Default)]
pub struct ResolvedMcpTools {
    tools: Arc<Vec<ResolvedMcpTool>>,
    clients: Arc<Vec<Arc<dyn McpTransportClient>>>,
}

impl std::fmt::Debug for ResolvedMcpTools {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedMcpTools")
            .field("tools", &self.tools)
            .field("clients_count", &self.clients.len())
            .finish()
    }
}

impl ResolvedMcpTools {
    /// Returns an empty [`ResolvedMcpTools`] set with no active MCP connections.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Creates a [`ResolvedMcpTools`] collection from resolved tools and owning clients.
    pub fn new(tools: Vec<ResolvedMcpTool>, clients: Vec<Arc<dyn McpTransportClient>>) -> Self {
        Self {
            tools: Arc::new(tools),
            clients: Arc::new(clients),
        }
    }

    /// Returns `true` when at least one MCP tool is available.
    pub fn has_any(&self) -> bool {
        !self.tools.is_empty()
    }

    /// Returns the list of exposed MCP tool names in deterministic order.
    pub fn tool_names(&self) -> Vec<String> {
        self.tools.iter().map(|t| t.exposed_name.clone()).collect()
    }

    /// Returns the resolved tool metadata slice.
    pub fn tools(&self) -> &[ResolvedMcpTool] {
        &self.tools
    }

    /// Converts all resolved MCP tools into Rig [`DynamicTool`] instances.
    pub fn to_dynamic_tools(&self) -> Vec<DynamicTool> {
        self.tools
            .iter()
            .map(ResolvedMcpTool::to_dynamic_tool)
            .collect()
    }

    /// Performs best-effort cleanup on all connected MCP sessions.
    pub async fn close_all(&self) {
        for client in self.clients.iter() {
            client.close().await;
        }
    }
}

fn filter_tools_by_allowlist(tools: Vec<McpToolDef>, allowlist: &[String]) -> Vec<McpToolDef> {
    let normalized: HashSet<String> = allowlist
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    if normalized.is_empty() {
        return tools;
    }

    tools
        .into_iter()
        .filter(|tool| normalized.contains(&tool.name.trim().to_ascii_lowercase()))
        .collect()
}

/// Connects to an MCP server, runs `initialize` + `notifications/initialized`, lists tools,
/// applies `allowed_tools` filtering, and returns the bound [`ResolvedMcpTools`].
pub async fn connect_mcp_server(
    server_name: &str,
    server_cfg: &McpServerConfig,
    default_timeout: Duration,
    allowed_tools_override: &[String],
) -> Result<(Vec<ResolvedMcpTool>, Arc<dyn McpTransportClient>), AgentError> {
    let timeout = server_cfg
        .timeout_secs
        .filter(|&s| s > 0)
        .map(Duration::from_secs)
        .unwrap_or(default_timeout);

    let client: Arc<dyn McpTransportClient> = match server_cfg.transport {
        McpTransport::StreamableHttp => Arc::new(
            StreamableHttpMcpClient::new(server_cfg, timeout)
                .map_err(|e| AgentError::Tool(format!("MCP server '{server_name}': {e}")))?,
        ),
        McpTransport::Stdio => Arc::new(
            StdioMcpClient::spawn(server_cfg)
                .map_err(|e| AgentError::Tool(format!("MCP server '{server_name}': {e}")))?,
        ),
    };

    let negotiated = client
        .initialize(timeout)
        .await
        .map_err(|e| AgentError::Tool(format!("MCP initialize failed for '{server_name}': {e}")))?;

    let raw_tools = client
        .list_tools(timeout)
        .await
        .map_err(|e| AgentError::Tool(format!("MCP tools/list failed for '{server_name}': {e}")))?;

    let effective_allowlist = if !allowed_tools_override.is_empty() {
        allowed_tools_override
    } else {
        &server_cfg.allowed_tools
    };
    let filtered = filter_tools_by_allowlist(raw_tools, effective_allowlist);

    tracing::info!(
        server = %server_name,
        transport = %server_cfg.transport,
        protocol_version = ?negotiated,
        tools_count = filtered.len(),
        tools = ?filtered.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        "Connected to MCP server and loaded tools"
    );

    let resolved = filtered
        .into_iter()
        .map(|tool| ResolvedMcpTool {
            server_name: server_name.to_string(),
            exposed_name: tool.name.clone(),
            remote_name: tool.name.clone(),
            description: tool
                .description
                .clone()
                .unwrap_or_else(|| format!("MCP tool '{}' from server '{server_name}'", tool.name)),
            parameters: tool.normalized_schema(),
            timeout,
            client: Arc::clone(&client),
        })
        .collect();

    Ok((resolved, client))
}

/// Resolves and connects enabled MCP servers based on [`AppConfig`] and per-request [`McpSelection`].
pub async fn resolve_mcp_tools(
    config: &AppConfig,
    selection: &McpSelection,
) -> Result<ResolvedMcpTools, AgentError> {
    if selection.enabled == Some(false) {
        return Ok(ResolvedMcpTools::empty());
    }

    let wants_mcp = selection
        .enabled
        .unwrap_or_else(|| selection.has_explicit_override() || config.mcp.enabled);

    if !wants_mcp {
        return Ok(ResolvedMcpTools::empty());
    }

    let default_timeout = Duration::from_secs(config.mcp.default_timeout_secs.max(1));
    let mut server_entries: Vec<(String, McpServerConfig)> = Vec::new();

    for (name, cfg) in &config.mcp.servers {
        let include = cfg.enabled
            || (selection.enabled == Some(true) && name.eq_ignore_ascii_case("solid_api"))
            || (non_empty(selection.server_url.as_deref()).is_some()
                && name.eq_ignore_ascii_case("solid_api"));
        if include {
            server_entries.push((name.clone(), cfg.clone()));
        }
    }

    // Sort deterministically by server name.
    server_entries.sort_by(|a, b| a.0.cmp(&b.0));

    // Apply per-request overrides to `solid_api` (or create a transient server entry if URL provided).
    let has_override_url = non_empty(selection.server_url.as_deref()).is_some();
    let target_idx = server_entries
        .iter()
        .position(|(name, _)| name.eq_ignore_ascii_case("solid_api"))
        .or_else(|| (server_entries.len() == 1).then_some(0));

    if let Some(idx) = target_idx {
        let solid_cfg = &mut server_entries[idx].1;
        if let Some(url) = non_empty(selection.server_url.as_deref()) {
            solid_cfg.transport = McpTransport::StreamableHttp;
            solid_cfg.url = Some(url.to_string());
        }
        if let Some(user) = non_empty(selection.auth_username.as_deref()) {
            solid_cfg.username = Some(user.to_string());
        }
        if let Some(pass) = non_empty(selection.auth_password.as_deref()) {
            solid_cfg.password = Some(pass.to_string());
        }
        if let Some(token) = non_empty(selection.bearer_token.as_deref()) {
            solid_cfg.bearer_token = Some(token.to_string());
        }
        solid_cfg.enabled = true;
    } else if has_override_url {
        server_entries.push((
            "solid_api".to_string(),
            McpServerConfig {
                enabled: true,
                transport: McpTransport::StreamableHttp,
                url: selection.server_url.clone().map(|u| u.trim().to_string()),
                username: selection
                    .auth_username
                    .clone()
                    .map(|u| u.trim().to_string()),
                password: selection
                    .auth_password
                    .clone()
                    .map(|p| p.trim().to_string()),
                bearer_token: selection.bearer_token.clone().map(|t| t.trim().to_string()),
                headers: HashMap::new(),
                command: None,
                args: Vec::new(),
                env: HashMap::new(),
                allowed_tools: selection.allowed_tools.clone(),
                timeout_secs: Some(config.mcp.default_timeout_secs.max(1)),
            },
        ));
    }

    if server_entries.is_empty() {
        return Err(AgentError::Config(
            "MCP is enabled, but no MCP servers are configured. Set [mcp.servers.solid_api] in config.toml, SOLID_API_MCP_URL env var, or pass mcp_server_url in the request.".to_string(),
        ));
    }

    let mut all_tools: Vec<ResolvedMcpTool> = Vec::new();
    let mut all_clients: Vec<Arc<dyn McpTransportClient>> = Vec::new();
    let mut seen_names: HashSet<String> = HashSet::new();

    if server_entries.len() <= 1 {
        for (server_name, cfg) in &server_entries {
            let (mut tools, client) =
                connect_mcp_server(server_name, cfg, default_timeout, &selection.allowed_tools)
                    .await?;

            for tool in &mut tools {
                if !seen_names.insert(tool.exposed_name.clone()) {
                    let prefixed = format!("{server_name}__{}", tool.remote_name);
                    seen_names.insert(prefixed.clone());
                    tool.exposed_name = prefixed;
                }
            }

            all_tools.extend(tools);
            all_clients.push(client);
        }
    } else {
        let mut join_set = JoinSet::new();
        for (idx, (server_name, cfg)) in server_entries.into_iter().enumerate() {
            let allowlist = selection.allowed_tools.clone();
            join_set.spawn(async move {
                let (tools, client) =
                    connect_mcp_server(&server_name, &cfg, default_timeout, &allowlist).await?;
                Ok::<
                    (
                        usize,
                        String,
                        Vec<ResolvedMcpTool>,
                        Arc<dyn McpTransportClient>,
                    ),
                    AgentError,
                >((idx, server_name, tools, client))
            });
        }

        let mut connected = Vec::new();
        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok(Ok(entry)) => connected.push(entry),
                Ok(Err(err)) => {
                    join_set.abort_all();
                    for (_, _, _, client) in connected {
                        client.close().await;
                    }
                    return Err(err);
                }
                Err(err) => {
                    join_set.abort_all();
                    for (_, _, _, client) in connected {
                        client.close().await;
                    }
                    return Err(AgentError::Tool(format!(
                        "MCP server connection task failed: {err}"
                    )));
                }
            }
        }
        connected.sort_by_key(|(idx, _, _, _)| *idx);

        for (_, server_name, mut tools, client) in connected {
            for tool in &mut tools {
                if !seen_names.insert(tool.exposed_name.clone()) {
                    let prefixed = format!("{server_name}__{}", tool.remote_name);
                    seen_names.insert(prefixed.clone());
                    tool.exposed_name = prefixed;
                }
            }
            all_tools.extend(tools);
            all_clients.push(client);
        }
    }

    Ok(ResolvedMcpTools::new(all_tools, all_clients))
}

/// Builds concise system-prompt instructions describing the attached MCP tools.
pub fn build_mcp_tool_instructions(
    mcp_tools: &ResolvedMcpTools,
    target_database: Option<&str>,
) -> String {
    if !mcp_tools.has_any() {
        return String::new();
    }

    let names = mcp_tools.tool_names().join(", ");
    let db_clause = match non_empty(target_database) {
        Some(db) => format!(
            "\nTARGET DATABASE: Use or create database '{db}' (NEVER modify or target 'main')."
        ),
        None => {
            "\nDATABASE SAFETY: NEVER modify, overwrite, or target the protected 'main' database."
                .to_string()
        }
    };

    format!(
        "\n\nMCP DATABASE TOOLS:\n\
        You have access to MCP tools: {names}.{db_clause}\n\
        Follow a safe schema-first workflow:\n\
        1. Inspect existing databases (`list_databases`) and create the target database if needed (`create_database`).\n\
        2. Design clean `SCHEMAFULL` tables with typed fields (`create_table`, `define_field`) and unique indexes (`define_index`) where appropriate.\n\
        3. Verify the created schema with `describe_table` before inserting data.\n\
        4. Store researched records with `upsert_records` (use ISO-8601/RFC3339 timestamps for datetime fields and omit or null optional fields safely).\n\
        5. Verify stored row counts/samples using `query_records` and report the exact database, tables, fields, indexes, and row counts."
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn read_http_req(stream: &mut tokio::net::TcpStream) -> (String, String, String) {
        let mut buf = Vec::with_capacity(4096);
        let mut tmp = [0u8; 2048];
        let header_end = loop {
            let n = stream.read(&mut tmp).await.unwrap();
            assert!(n > 0, "Unexpected EOF reading HTTP headers");
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let headers = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let content_length = headers
            .lines()
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        while buf.len() < header_end + content_length {
            let n = stream.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let body =
            String::from_utf8_lossy(&buf[header_end..header_end + content_length]).to_string();
        let request_line = headers.lines().next().unwrap_or("").to_string();
        (request_line, headers, body)
    }

    async fn write_http_resp(
        stream: &mut tokio::net::TcpStream,
        status: &str,
        extra_headers: &[(&str, &str)],
        content_type: &str,
        body: &str,
    ) {
        let mut resp = format!("HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\n");
        for (k, v) in extra_headers {
            resp.push_str(&format!("{k}: {v}\r\n"));
        }
        resp.push_str(&format!(
            "Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ));
        stream.write_all(resp.as_bytes()).await.unwrap();
    }

    #[tokio::test]
    async fn test_streamable_http_mcp_handshake_auth_filter_call_and_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let expected_basic = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("admin:secret")
        );

        let server = tokio::spawn(async move {
            // 1. initialize
            let (mut s, _) = listener.accept().await.unwrap();
            let (line, headers, body) = read_http_req(&mut s).await;
            assert!(line.starts_with("POST /mcp "));
            assert!(headers.to_ascii_lowercase().contains(&format!(
                "authorization: {}",
                expected_basic.to_ascii_lowercase()
            )));
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("accept: application/json, text/event-stream")
            );
            let init_json: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(init_json["method"], "initialize");
            write_http_resp(
                &mut s,
                "200 OK",
                &[("Mcp-Session-Id", "sess-123")],
                "application/json",
                &json!({
                    "jsonrpc": "2.0",
                    "id": init_json["id"],
                    "result": { "protocolVersion": "2025-03-26", "capabilities": { "tools": {} } }
                })
                .to_string(),
            )
            .await;

            // 2. notifications/initialized -> 202 Accepted
            let (mut s, _) = listener.accept().await.unwrap();
            let (_, headers, body) = read_http_req(&mut s).await;
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("mcp-session-id: sess-123")
            );
            let notif: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(notif["method"], "notifications/initialized");
            assert!(notif.get("id").is_none());
            write_http_resp(&mut s, "202 Accepted", &[], "application/json", "").await;

            // 3. tools/list
            let (mut s, _) = listener.accept().await.unwrap();
            let (_, headers, body) = read_http_req(&mut s).await;
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("mcp-session-id: sess-123")
            );
            let req: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(req["method"], "tools/list");
            write_http_resp(
                &mut s,
                "200 OK",
                &[("Mcp-Session-Id", "sess-123")],
                "application/json",
                &json!({
                    "jsonrpc": "2.0",
                    "id": req["id"],
                    "result": {
                        "tools": [
                            { "name": "list_databases", "description": "List DBs", "inputSchema": { "type": "object", "properties": {} } },
                            { "name": "delete_records", "description": "Delete rows", "inputSchema": { "type": "object", "properties": {} } }
                        ]
                    }
                })
                .to_string(),
            )
            .await;

            // 4. tools/call (success JSON)
            let (mut s, _) = listener.accept().await.unwrap();
            let (_, headers, body) = read_http_req(&mut s).await;
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("mcp-session-id: sess-123")
            );
            let req: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(req["method"], "tools/call");
            assert_eq!(req["params"]["name"], "list_databases");
            write_http_resp(
                &mut s,
                "200 OK",
                &[],
                "text/event-stream",
                &format!(
                    "event: message\ndata: {}\n\n",
                    json!({
                        "jsonrpc": "2.0",
                        "id": req["id"],
                        "result": {
                            "content": [{ "type": "text", "text": "{\"databases\":[\"main\",\"research_demo\"]}" }]
                        }
                    })
                ),
            )
            .await;

            // 5. tools/call (isError -> error propagation)
            let (mut s, _) = listener.accept().await.unwrap();
            let (_, _, body) = read_http_req(&mut s).await;
            let req: Value = serde_json::from_str(&body).unwrap();
            write_http_resp(
                &mut s,
                "200 OK",
                &[],
                "application/json",
                &json!({
                    "jsonrpc": "2.0",
                    "id": req["id"],
                    "result": {
                        "isError": true,
                        "content": [{ "type": "text", "text": "Protected database 'main' denied" }]
                    }
                })
                .to_string(),
            )
            .await;
        });

        let cfg = McpServerConfig {
            enabled: true,
            transport: McpTransport::StreamableHttp,
            url: Some(format!("http://{addr}/mcp")),
            username: Some("admin".to_string()),
            password: Some("secret".to_string()),
            allowed_tools: vec!["list_databases".to_string()],
            timeout_secs: Some(5),
            ..Default::default()
        };

        let (tools, client) = connect_mcp_server("solid_api", &cfg, Duration::from_secs(5), &[])
            .await
            .expect("MCP connect should succeed");
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].exposed_name, "list_databases");

        let ok = client
            .call_tool("list_databases", json!({}), Duration::from_secs(5))
            .await
            .expect("list_databases call should succeed");
        assert_eq!(ok["databases"][1], "research_demo");

        let err = client
            .call_tool("list_databases", json!({}), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(matches!(err, McpToolError::ToolError(_)));
        assert!(err.to_string().contains("Protected database 'main' denied"));

        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_streamable_http_mcp_bearer_auth_and_401_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let (_, headers, _) = read_http_req(&mut s).await;
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("authorization: bearer my-jwt-token")
            );
            write_http_resp(
                &mut s,
                "401 Unauthorized",
                &[],
                "application/json",
                r#"{"error":"invalid token"}"#,
            )
            .await;
        });

        let cfg = McpServerConfig {
            enabled: true,
            transport: McpTransport::StreamableHttp,
            url: Some(format!("http://{addr}/mcp")),
            bearer_token: Some("my-jwt-token".to_string()),
            timeout_secs: Some(5),
            ..Default::default()
        };
        let err = connect_mcp_server("solid_api", &cfg, Duration::from_secs(5), &[])
            .await
            .err()
            .expect("Expected 401 auth error");
        assert!(err.to_string().contains("401"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn test_stdio_mcp_client_handshake_list_and_call() {
        // Minimal POSIX sh script implementing initialize, notifications/initialized, tools/list, tools/call.
        let script = r#"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-03-26","capabilities":{"tools":{}}}}\n' "$id"
      ;;
    *'"method":"notifications/initialized"'*)
      ;;
    *'"method":"tools/list"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"tools":[{"name":"echo","description":"Echo back","inputSchema":{"type":"object","properties":{"msg":{"type":"string"}}}}]}}\n' "$id"
      ;;
    *'"method":"tools/call"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"content":[{"type":"text","text":"{\"echoed\":true}"}]}}\n' "$id"
      ;;
  esac
done
"#;

        let cfg = McpServerConfig {
            enabled: true,
            transport: McpTransport::Stdio,
            command: Some("sh".to_string()),
            args: vec!["-c".to_string(), script.to_string()],
            timeout_secs: Some(5),
            ..Default::default()
        };

        let (tools, client) = connect_mcp_server("stdio_test", &cfg, Duration::from_secs(5), &[])
            .await
            .expect("stdio MCP connect should succeed");
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].exposed_name, "echo");

        let res = client
            .call_tool("echo", json!({"msg": "hi"}), Duration::from_secs(5))
            .await
            .expect("stdio call_tool should succeed");
        assert_eq!(res["echoed"], true);
        client.close().await;
    }

    #[test]
    fn test_build_mcp_tool_instructions_and_target_db() {
        assert_eq!(
            build_mcp_tool_instructions(&ResolvedMcpTools::empty(), Some("ai_db")),
            ""
        );
        let cfg = McpServerConfig::default();
        let client: Arc<dyn McpTransportClient> = Arc::new(
            StreamableHttpMcpClient::new(
                &McpServerConfig {
                    url: Some("http://127.0.0.1:50052/mcp".to_string()),
                    ..cfg
                },
                Duration::from_secs(5),
            )
            .unwrap(),
        );
        let tools = ResolvedMcpTools::new(
            vec![ResolvedMcpTool {
                server_name: "solid_api".to_string(),
                exposed_name: "create_database".to_string(),
                remote_name: "create_database".to_string(),
                description: "Create DB".to_string(),
                parameters: json!({"type": "object", "properties": {}}),
                timeout: Duration::from_secs(5),
                client: Arc::clone(&client),
            }],
            vec![client],
        );
        let text = build_mcp_tool_instructions(&tools, Some("climate_research"));
        assert!(text.contains("create_database"));
        assert!(text.contains("climate_research"));
        assert!(text.contains("NEVER modify or target 'main'"));
    }

    #[tokio::test]
    async fn test_stdio_mcp_client_concurrent_out_of_order_responses() {
        let script = r#"
slow_id=""
while IFS= read -r line; do
  case "$line" in
    *'"slow"'*)
      slow_id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      ;;
    *'"fast"'*)
      fast_id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"content":[{"type":"text","text":"{\"which\":\"fast\"}"}]}}\n' "$fast_id"
      if [ -n "$slow_id" ]; then
        printf '{"jsonrpc":"2.0","id":%s,"result":{"content":[{"type":"text","text":"{\"which\":\"slow\"}"}]}}\n' "$slow_id"
      fi
      ;;
  esac
done
"#;

        let cfg = McpServerConfig {
            enabled: true,
            transport: McpTransport::Stdio,
            command: Some("sh".to_string()),
            args: vec!["-c".to_string(), script.to_string()],
            timeout_secs: Some(5),
            ..Default::default()
        };

        let client = StdioMcpClient::spawn(&cfg).expect("stdio spawn should succeed");
        let slow_fut = client.call_tool("slow", json!({}), Duration::from_secs(5));
        let fast_fut = client.call_tool("fast", json!({}), Duration::from_secs(5));
        let (slow_res, fast_res) = tokio::join!(slow_fut, fast_fut);
        assert_eq!(slow_res.unwrap()["which"], "slow");
        assert_eq!(fast_res.unwrap()["which"], "fast");
        client.close().await;
    }
}
