use super::{build_tool_http_client, send_with_429_retry};
use crate::agents::evidence::EvidenceLedger;
use rig::tool::{PortableTool, ToolErrorKind, ToolExecutionError};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const DEFAULT_OCTEN_BASE_URL: &str = "https://api.octen.ai";

/// Error type for Octen.ai tool invocations.
#[derive(Debug, thiserror::Error)]
pub enum OctenToolError {
    #[error("Invalid Octen tool arguments: {0}")]
    InvalidArgs(String),

    #[error("Octen HTTP request error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("Octen API returned HTTP {status}: {body}")]
    Api { status: u16, body: String },
}

fn map_octen_error(error: OctenToolError) -> ToolExecutionError {
    match &error {
        OctenToolError::InvalidArgs(msg) => {
            ToolExecutionError::new(ToolErrorKind::InvalidArgs, msg.clone())
        }
        OctenToolError::Http(err) => ToolExecutionError::new(
            ToolErrorKind::Network,
            format!("Octen network error: {err}"),
        ),
        OctenToolError::Api { status, body } => ToolExecutionError::new(
            ToolErrorKind::Provider,
            format!("Octen API error (HTTP {status}): {body}"),
        ),
    }
}

/// Arguments for the `octen_search` tool.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OctenSearchArgs {
    /// The search query string.
    pub query: String,
    /// Number of search results to return (default: 10, clamped 1..=25).
    #[serde(default, alias = "num_results")]
    pub count: Option<u32>,
    /// Whether to include highlighted snippets (default: true).
    #[serde(default)]
    pub highlight_enabled: Option<bool>,
    /// Whether to include full page content (default: true).
    #[serde(default)]
    pub full_content_enabled: Option<bool>,
    /// Optional start time filter (e.g. "2024-01-01" or ISO-8601).
    #[serde(default)]
    pub start_time: Option<String>,
    /// Optional end time filter (e.g. "2024-12-31" or ISO-8601).
    #[serde(default)]
    pub end_time: Option<String>,
    /// Optional relative time range filter (e.g. "day", "week", "month", "year").
    #[serde(default)]
    pub time_range: Option<String>,
    /// Optional list of domains to include.
    #[serde(default)]
    pub include_domains: Option<Vec<String>>,
    /// Optional list of domains to exclude.
    #[serde(default)]
    pub exclude_domains: Option<Vec<String>>,
}

/// A single search or extracted content item returned by Octen.ai.
#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq)]
pub struct OctenResultItem {
    #[serde(default)]
    pub title: Option<String>,
    pub url: String,
    #[serde(default)]
    pub published_date: Option<String>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub highlights: Option<Vec<String>>,
    #[serde(default)]
    pub score: Option<f64>,
}

/// Output returned by `OctenSearchTool`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OctenSearchOutput {
    pub query: String,
    pub results: Vec<OctenResultItem>,
}

/// Arguments for the `octen_extract` tool.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OctenExtractArgs {
    /// List of URLs to extract content from.
    pub urls: Vec<String>,
    /// Extraction mode (default: "auto").
    #[serde(default)]
    pub mode: Option<String>,
    /// Output format (default: "markdown").
    #[serde(default)]
    pub format: Option<String>,
    /// Optional query focus for targeted extraction.
    #[serde(default)]
    pub query: Option<String>,
}

/// Output returned by `OctenExtractTool`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OctenExtractOutput {
    pub results: Vec<OctenResultItem>,
}

fn normalize_base_url(base_url: impl Into<String>) -> String {
    let trimmed = base_url.into().trim().trim_end_matches('/').to_string();
    if trimmed.is_empty() {
        DEFAULT_OCTEN_BASE_URL.to_string()
    } else {
        trimmed
    }
}

fn first_non_empty_field(obj: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| {
        obj.get(*k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
    })
}

fn parse_octen_item(val: &Value) -> Option<OctenResultItem> {
    let obj = val.as_object()?;
    let metadata = obj.get("metadata").and_then(Value::as_object);

    let url = first_non_empty_field(obj, &["url", "link", "source_url"])
        .or_else(|| metadata.and_then(|m| first_non_empty_field(m, &["url", "link"])))
        .unwrap_or_default();

    let title = first_non_empty_field(obj, &["title"])
        .or_else(|| metadata.and_then(|m| first_non_empty_field(m, &["title"])));

    let date_keys = &[
        "published_date",
        "publishedDate",
        "timestamp",
        "crawled_at",
        "date",
    ];
    let published_date = first_non_empty_field(obj, date_keys)
        .or_else(|| metadata.and_then(|m| first_non_empty_field(m, date_keys)));

    let text = first_non_empty_field(
        obj,
        &["full_content", "content", "text", "markdown", "snippet"],
    );

    let highlights = obj
        .get("highlights")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    item.as_str()
                        .or_else(|| item.get("text").and_then(Value::as_str))
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string)
                })
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty());

    let score = obj.get("score").and_then(Value::as_f64);

    Some(OctenResultItem {
        title,
        url,
        published_date,
        text,
        highlights,
        score,
    })
}

/// Flexibly parses Octen API responses across `results: [...]`, `data: { results: [...] }`,
/// `data: [...]`, or top-level `[...]`.
pub fn parse_octen_results(raw: &Value) -> Vec<OctenResultItem> {
    let items_slice: Option<&[Value]> = match raw {
        Value::Array(arr) => Some(arr.as_slice()),
        Value::Object(map) => map
            .get("results")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .or_else(|| {
                map.get("data").and_then(|d| match d {
                    Value::Array(arr) => Some(arr.as_slice()),
                    Value::Object(inner) => inner
                        .get("results")
                        .and_then(Value::as_array)
                        .map(Vec::as_slice),
                    _ => None,
                })
            }),
        _ => None,
    };

    if let Some(items) = items_slice {
        items.iter().filter_map(parse_octen_item).collect()
    } else if let Some(single) = parse_octen_item(raw)
        && (!single.url.is_empty() || single.text.is_some())
    {
        vec![single]
    } else {
        Vec::new()
    }
}

async fn post_octen_json(
    client: &reqwest::Client,
    base_url: &str,
    api_key: &str,
    path: &str,
    payload: &Value,
) -> Result<Value, OctenToolError> {
    let url = format!("{base_url}{path}");
    let resp = send_with_429_retry("Octen", 3, 5, || {
        client
            .post(&url)
            .header("x-api-key", api_key)
            .header("Content-Type", "application/json")
            .json(payload)
    })
    .await?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        tracing::warn!(
            status = status.as_u16(),
            url = %url,
            body = %body,
            "Octen tool API returned non-success status"
        );
        return Err(OctenToolError::Api {
            status: status.as_u16(),
            body,
        });
    }

    Ok(resp.json::<Value>().await?)
}

/// Rig tool that searches the web using Octen.ai (`/search`) and returns snippets, full content, and highlights.
#[derive(Clone)]
pub struct OctenSearchTool {
    client: reqwest::Client,
    api_key: String,
    base_url: String,
    evidence_ledger: Option<EvidenceLedger>,
}

impl OctenSearchTool {
    pub fn new(api_key: impl Into<String>, base_url: impl Into<String>) -> Self {
        Self::new_with_client(api_key, base_url, build_tool_http_client("Octen"))
    }

    pub fn new_with_client(
        api_key: impl Into<String>,
        base_url: impl Into<String>,
        client: reqwest::Client,
    ) -> Self {
        Self {
            client,
            api_key: api_key.into().trim().to_string(),
            base_url: normalize_base_url(base_url),
            evidence_ledger: None,
        }
    }

    pub fn with_http_client(mut self, client: reqwest::Client) -> Self {
        self.client = client;
        self
    }

    pub fn with_evidence_ledger(mut self, ledger: EvidenceLedger) -> Self {
        self.evidence_ledger = Some(ledger);
        self
    }
}

impl PortableTool for OctenSearchTool {
    const NAME: &'static str = "octen_search";
    type Args = OctenSearchArgs;
    type Output = OctenSearchOutput;
    type Error = OctenToolError;

    fn description(&self) -> String {
        "Search the web using Octen.ai (/search) for primary news reports, articles, official releases, and documents. \
         Returns URLs, titles, timestamps, text/full content, and key highlights."
            .to_string()
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "The search query string to execute on Octen.ai."
                },
                "count": {
                    "type": "integer",
                    "description": "Number of results to return (default: 10, max: 25)."
                },
                "highlight_enabled": {
                    "type": "boolean",
                    "description": "Whether to return highlighted matching excerpts (default: true)."
                },
                "full_content_enabled": {
                    "type": "boolean",
                    "description": "Whether to include full page content in search results (default: true)."
                },
                "start_time": {
                    "type": "string",
                    "description": "Optional start date/time filter (e.g. '2024-01-01' or ISO-8601)."
                },
                "end_time": {
                    "type": "string",
                    "description": "Optional end date/time filter (e.g. '2024-12-31' or ISO-8601)."
                },
                "time_range": {
                    "type": "string",
                    "description": "Optional relative time range filter (e.g. 'day', 'week', 'month', 'year')."
                },
                "include_domains": {
                    "type": "array",
                    "items": { "type": "string" },
                    "description": "Optional list of domains to restrict search results to."
                },
                "exclude_domains": {
                    "type": "array",
                    "items": { "type": "string" },
                    "description": "Optional list of domains to exclude from search results."
                }
            },
            "required": ["query"]
        })
    }

    fn map_error(&self, error: Self::Error) -> ToolExecutionError {
        map_octen_error(error)
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let query = args.query.trim().to_string();
        if query.is_empty() {
            return Err(OctenToolError::InvalidArgs(
                "query must not be empty".to_string(),
            ));
        }

        let count = args.count.unwrap_or(10).clamp(1, 25);
        let highlight_enabled = args.highlight_enabled.unwrap_or(true);
        let full_content_enabled = args.full_content_enabled.unwrap_or(true);

        let mut payload = serde_json::Map::new();
        payload.insert("query".to_string(), json!(query));
        payload.insert("count".to_string(), json!(count));
        payload.insert("highlight_enabled".to_string(), json!(highlight_enabled));
        payload.insert(
            "full_content_enabled".to_string(),
            json!(full_content_enabled),
        );

        if let Some(start) = args
            .start_time
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            payload.insert("start_time".to_string(), json!(start));
        }
        if let Some(end) = args
            .end_time
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            payload.insert("end_time".to_string(), json!(end));
        }
        if let Some(range) = args
            .time_range
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            payload.insert("time_range".to_string(), json!(range));
        }
        if let Some(domains) = args
            .include_domains
            .map(|list| {
                list.into_iter()
                    .map(|d| d.trim().to_string())
                    .filter(|d| !d.is_empty())
                    .collect::<Vec<_>>()
            })
            .filter(|d| !d.is_empty())
        {
            payload.insert("include_domains".to_string(), json!(domains));
        }
        if let Some(domains) = args
            .exclude_domains
            .map(|list| {
                list.into_iter()
                    .map(|d| d.trim().to_string())
                    .filter(|d| !d.is_empty())
                    .collect::<Vec<_>>()
            })
            .filter(|d| !d.is_empty())
        {
            payload.insert("exclude_domains".to_string(), json!(domains));
        }

        let started_at = std::time::Instant::now();
        tracing::info!(
            query = %query,
            count = count,
            base_url = %self.base_url,
            "OctenSearchTool: executing web search"
        );

        let raw = post_octen_json(
            &self.client,
            &self.base_url,
            &self.api_key,
            "/search",
            &Value::Object(payload),
        )
        .await
        .inspect_err(|err| {
            let duration_ms = started_at.elapsed().as_millis() as u64;
            tracing::warn!(
                query = %query,
                count = count,
                duration_ms = duration_ms,
                error = %err,
                "OctenSearchTool: web search failed"
            );
        })?;

        let results = parse_octen_results(&raw);
        let duration_ms = started_at.elapsed().as_millis() as u64;
        tracing::info!(
            query = %query,
            results_count = results.len(),
            duration_ms = duration_ms,
            "OctenSearchTool: search completed"
        );

        if let Some(ref ledger) = self.evidence_ledger {
            ledger.record_query(Self::NAME, &query, results.len());
            for item in &results {
                ledger.record_discovered_url(&item.url);
            }
        }

        Ok(OctenSearchOutput { query, results })
    }
}

/// Rig tool that extracts page content for specific URLs via Octen.ai (`/extract`).
#[derive(Clone)]
pub struct OctenExtractTool {
    client: reqwest::Client,
    api_key: String,
    base_url: String,
    evidence_ledger: Option<EvidenceLedger>,
}

impl OctenExtractTool {
    pub fn new(api_key: impl Into<String>, base_url: impl Into<String>) -> Self {
        Self::new_with_client(api_key, base_url, build_tool_http_client("Octen"))
    }

    pub fn new_with_client(
        api_key: impl Into<String>,
        base_url: impl Into<String>,
        client: reqwest::Client,
    ) -> Self {
        Self {
            client,
            api_key: api_key.into().trim().to_string(),
            base_url: normalize_base_url(base_url),
            evidence_ledger: None,
        }
    }

    pub fn with_http_client(mut self, client: reqwest::Client) -> Self {
        self.client = client;
        self
    }

    pub fn with_evidence_ledger(mut self, ledger: EvidenceLedger) -> Self {
        self.evidence_ledger = Some(ledger);
        self
    }
}

impl PortableTool for OctenExtractTool {
    const NAME: &'static str = "octen_extract";
    type Args = OctenExtractArgs;
    type Output = OctenExtractOutput;
    type Error = OctenToolError;

    fn description(&self) -> String {
        "Extract clean page content and metadata for one or more URLs using Octen.ai (/extract). \
         Use this tool to read the full content of promising URLs discovered via octen_search."
            .to_string()
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "urls": {
                    "type": "array",
                    "items": { "type": "string" },
                    "description": "List of URLs to extract content from."
                },
                "mode": {
                    "type": "string",
                    "description": "Extraction mode (default: 'auto')."
                },
                "format": {
                    "type": "string",
                    "description": "Output format such as 'markdown' or 'text' (default: 'markdown')."
                },
                "query": {
                    "type": "string",
                    "description": "Optional query focus for targeted content extraction."
                }
            },
            "required": ["urls"]
        })
    }

    fn map_error(&self, error: Self::Error) -> ToolExecutionError {
        map_octen_error(error)
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let urls: Vec<String> = args
            .urls
            .into_iter()
            .map(|u| u.trim().to_string())
            .filter(|u| !u.is_empty())
            .collect();

        if urls.is_empty() {
            return Err(OctenToolError::InvalidArgs(
                "urls list must not be empty".to_string(),
            ));
        }

        let mode = args
            .mode
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("auto");
        let format = args
            .format
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("markdown");

        let mut payload = serde_json::Map::new();
        payload.insert("urls".to_string(), json!(urls));
        payload.insert("mode".to_string(), json!(mode));
        payload.insert("format".to_string(), json!(format));

        if let Some(q) = args
            .query
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            payload.insert("query".to_string(), json!(q));
        }

        let started_at = std::time::Instant::now();
        let urls_count = urls.len();
        tracing::info!(
            urls_count = urls_count,
            mode = %mode,
            format = %format,
            base_url = %self.base_url,
            "OctenExtractTool: extracting URL contents"
        );

        let raw = post_octen_json(
            &self.client,
            &self.base_url,
            &self.api_key,
            "/extract",
            &Value::Object(payload),
        )
        .await
        .inspect_err(|err| {
            let duration_ms = started_at.elapsed().as_millis() as u64;
            tracing::warn!(
                urls_count = urls_count,
                duration_ms = duration_ms,
                error = %err,
                "OctenExtractTool: content extraction failed"
            );
        })?;

        let results = parse_octen_results(&raw);
        let duration_ms = started_at.elapsed().as_millis() as u64;
        tracing::info!(
            urls_count = urls_count,
            results_count = results.len(),
            duration_ms = duration_ms,
            "OctenExtractTool: extraction completed"
        );

        if let Some(ref ledger) = self.evidence_ledger {
            for item in &results {
                ledger.record_read_url(&item.url);
            }
        }

        Ok(OctenExtractOutput { results })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rig::tool::portable_tool_definition;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn test_octen_tool_definitions() {
        let search_tool = OctenSearchTool::new("test_key", "https://api.octen.ai");
        let search_def = portable_tool_definition(&search_tool);
        assert_eq!(search_def.name, "octen_search");
        assert!(search_def.description.contains("Octen.ai"));
        assert_eq!(search_def.parameters["required"], json!(["query"]));

        let extract_tool = OctenExtractTool::new("test_key", "");
        let extract_def = portable_tool_definition(&extract_tool);
        assert_eq!(extract_def.name, "octen_extract");
        assert!(extract_def.description.contains("Octen.ai"));
        assert_eq!(extract_def.parameters["required"], json!(["urls"]));
    }

    #[test]
    fn test_parse_octen_results_flexible_shapes() {
        // 1. Nested data.results with metadata.title, metadata.crawled_at, full_content, highlights
        let nested = json!({
            "data": {
                "results": [{
                    "url": "https://news.de/article-1",
                    "metadata": {
                        "title": "Nested Title",
                        "crawled_at": "2025-02-01T12:00:00Z"
                    },
                    "snippet": "Short snippet",
                    "full_content": "Full body content here.",
                    "highlights": ["Highlight A", "Highlight B"],
                    "score": 0.98
                }]
            }
        });
        let items = parse_octen_results(&nested);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].url, "https://news.de/article-1");
        assert_eq!(items[0].title.as_deref(), Some("Nested Title"));
        assert_eq!(
            items[0].published_date.as_deref(),
            Some("2025-02-01T12:00:00Z")
        );
        assert_eq!(items[0].text.as_deref(), Some("Full body content here."));
        assert_eq!(
            items[0].highlights.as_deref(),
            Some(&["Highlight A".to_string(), "Highlight B".to_string()][..])
        );
        assert_eq!(items[0].score, Some(0.98));

        // 2. Top-level array with timestamp & content
        let top_array = json!([
            {
                "title": "Array Item",
                "url": "https://example.org/2",
                "timestamp": "2024-05-10T08:30:00Z",
                "content": "Extracted markdown body"
            }
        ]);
        let items2 = parse_octen_results(&top_array);
        assert_eq!(items2.len(), 1);
        assert_eq!(items2[0].title.as_deref(), Some("Array Item"));
        assert_eq!(
            items2[0].published_date.as_deref(),
            Some("2024-05-10T08:30:00Z")
        );
        assert_eq!(items2[0].text.as_deref(), Some("Extracted markdown body"));

        // 3. Direct results array with publishedDate & snippet
        let direct = json!({
            "results": [{
                "title": "Direct Item",
                "url": "https://example.org/3",
                "publishedDate": "2023-11-20",
                "snippet": "Snippet fallback text"
            }]
        });
        let items3 = parse_octen_results(&direct);
        assert_eq!(items3.len(), 1);
        assert_eq!(items3[0].published_date.as_deref(), Some("2023-11-20"));
        assert_eq!(items3[0].text.as_deref(), Some("Snippet fallback text"));
    }

    #[tokio::test]
    async fn test_octen_tools_reject_empty_inputs() {
        let search_tool = OctenSearchTool::new("k", "http://127.0.0.1:1");
        let err = search_tool
            .call(OctenSearchArgs {
                query: "   ".to_string(),
                count: None,
                highlight_enabled: None,
                full_content_enabled: None,
                start_time: None,
                end_time: None,
                time_range: None,
                include_domains: None,
                exclude_domains: None,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, OctenToolError::InvalidArgs(_)));

        let extract_tool = OctenExtractTool::new("k", "http://127.0.0.1:1");
        let err = extract_tool
            .call(OctenExtractArgs {
                urls: vec!["  ".to_string()],
                mode: None,
                format: None,
                query: None,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, OctenToolError::InvalidArgs(_)));
    }

    #[tokio::test]
    async fn test_octen_search_and_extract_tools_against_mock_server() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_handle = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap();
                let req_str = String::from_utf8_lossy(&buf[..n]);

                assert!(
                    req_str
                        .to_lowercase()
                        .contains("x-api-key: test-octen-secret-key"),
                    "Expected x-api-key header in request: {req_str}"
                );

                let response_body = if req_str.starts_with("POST /search") {
                    assert!(req_str.contains("\"count\":25"));
                    assert!(req_str.contains("\"highlight_enabled\":true"));
                    assert!(req_str.contains("\"full_content_enabled\":true"));
                    assert!(req_str.contains("\"start_time\":\"2000-04-01\""));
                    assert!(req_str.contains("\"end_time\":\"2000-04-30\""));
                    assert!(req_str.contains("\"include_domains\":[\"example.de\"]"));
                    r#"{"data":{"results":[{"url":"https://example.de/octen-1","metadata":{"title":"Berlin Report","crawled_at":"2000-04-12T00:00:00Z"},"text":"Incident summary.","highlights":["Incident summary."]}]}}"#
                } else {
                    assert!(req_str.starts_with("POST /extract"));
                    assert!(req_str.contains("\"mode\":\"auto\""));
                    assert!(req_str.contains("\"format\":\"markdown\""));
                    assert!(req_str.contains("\"query\":\"Berlin details\""));
                    r#"{"results":[{"title":"Berlin Report Full","url":"https://example.de/octen-1","date":"2000-04-12","full_content":"Full markdown content from Octen."}]}"#
                };

                let http_resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response_body.len(),
                    response_body
                );
                stream.write_all(http_resp.as_bytes()).await.unwrap();
            }
        });

        let base_url = format!("http://{addr}");
        let search_tool = OctenSearchTool::new("test-octen-secret-key", &base_url);
        let search_out = search_tool
            .call(OctenSearchArgs {
                query: "Berlin homicide April 2000".to_string(),
                count: Some(99), // clamped to 25
                highlight_enabled: None,
                full_content_enabled: None,
                start_time: Some("2000-04-01".to_string()),
                end_time: Some("2000-04-30".to_string()),
                time_range: None,
                include_domains: Some(vec!["example.de".to_string()]),
                exclude_domains: None,
            })
            .await
            .expect("OctenSearchTool call failed");

        assert_eq!(search_out.results.len(), 1);
        assert_eq!(search_out.results[0].url, "https://example.de/octen-1");
        assert_eq!(
            search_out.results[0].title.as_deref(),
            Some("Berlin Report")
        );
        assert_eq!(
            search_out.results[0].published_date.as_deref(),
            Some("2000-04-12T00:00:00Z")
        );

        let extract_tool = OctenExtractTool::new("test-octen-secret-key", &base_url);
        let extract_out = extract_tool
            .call(OctenExtractArgs {
                urls: vec!["https://example.de/octen-1".to_string()],
                mode: None,
                format: None,
                query: Some("Berlin details".to_string()),
            })
            .await
            .expect("OctenExtractTool call failed");

        assert_eq!(extract_out.results.len(), 1);
        assert_eq!(
            extract_out.results[0].text.as_deref(),
            Some("Full markdown content from Octen.")
        );

        server_handle.await.unwrap();
    }
}
