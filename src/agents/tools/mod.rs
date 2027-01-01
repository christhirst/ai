pub mod exa;
pub mod literature;
pub mod mcp;
pub mod octen;

pub use exa::{
    ExaContentsArgs, ExaContentsOutput, ExaContentsTool, ExaResultItem, ExaSearchArgs,
    ExaSearchOutput, ExaSearchTool, ExaToolError, normalize_exa_date,
};
pub use literature::{
    LiteratureClientConfig, LiteratureHit, LiteratureSnippet, LiteratureToolError,
    PaperDiscoverArgs, PaperDiscoverOutput, PaperDiscoverTool, PaperReadArgs, PaperReadOutput,
    PaperReadTool, deduplicate_literature_hits, extract_acronym_query, parse_pubmed_xml,
    reconstruct_openalex_abstract, versionless_paper_id,
};
pub use mcp::{
    McpSelection, McpToolDef, McpToolError, McpTransportClient, ResolvedMcpTool, ResolvedMcpTools,
    StdioMcpClient, StreamableHttpMcpClient, build_mcp_tool_instructions, connect_mcp_server,
    resolve_mcp_tools,
};
pub use octen::{
    OctenExtractArgs, OctenExtractOutput, OctenExtractTool, OctenResultItem, OctenSearchArgs,
    OctenSearchOutput, OctenSearchTool, OctenToolError, parse_octen_results,
};

use crate::agents::error::AgentError;
use crate::agents::evidence::EvidenceLedger;
use crate::config::AppConfig;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Builds a shared HTTP client with standard timeouts for external search and literature tools.
pub fn build_shared_tool_http_client() -> reqwest::Client {
    build_tool_http_client("SharedTools")
}

pub(super) fn build_tool_http_client(tool_name: &str) -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|err| {
            tracing::warn!(error = %err, tool = %tool_name, "Failed to build configured reqwest client, falling back to default");
            reqwest::Client::new()
        })
}

/// Parses an HTTP `Retry-After` header value as integer seconds or RFC-2822 HTTP-date.
pub fn parse_retry_after_secs(value: &str) -> Option<u64> {
    let trimmed = value.trim();
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(secs);
    }
    let dt = chrono::DateTime::parse_from_rfc2822(trimmed).ok()?;
    let now = chrono::Utc::now();
    let diff = dt.with_timezone(&chrono::Utc).signed_duration_since(now);
    Some(diff.num_seconds().max(0) as u64)
}

/// Executes an HTTP request with bounded retry on `429 Too Many Requests`,
/// honoring `Retry-After` (seconds or RFC-2822 date) plus small jitter.
pub(super) async fn send_with_429_retry<F>(
    service: &str,
    max_attempts: u32,
    max_retry_wait_secs: u64,
    mut make_request: F,
) -> Result<reqwest::Response, reqwest::Error>
where
    F: FnMut() -> reqwest::RequestBuilder,
{
    let attempts = max_attempts.max(1);
    for attempt in 1..=attempts {
        let resp = make_request().send().await?;
        if resp.status() != reqwest::StatusCode::TOO_MANY_REQUESTS {
            return Ok(resp);
        }

        let retry_after = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_retry_after_secs);

        if attempt == attempts || retry_after.is_some_and(|secs| secs > max_retry_wait_secs) {
            return Ok(resp);
        }

        let wait_secs = retry_after
            .unwrap_or(attempt as u64)
            .min(max_retry_wait_secs);
        let jitter_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| (d.subsec_nanos() % 500) as u64)
            .unwrap_or(0);
        let delay = Duration::from_secs(wait_secs) + Duration::from_millis(jitter_ms);
        tracing::warn!(
            service = %service,
            attempt = attempt,
            max_attempts = attempts,
            delay_ms = delay.as_millis() as u64,
            "HTTP 429 received; backing off before retry"
        );
        drop(resp);
        tokio::time::sleep(delay).await;
    }
    unreachable!("attempts >= 1 guarantees loop returns")
}

/// Selection of external search & literature tools (Exa.ai, Octen.ai, and/or keyless scholarly APIs).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SearchToolsSelection {
    pub enable_exa: bool,
    pub exa_api_key: Option<String>,
    pub enable_octen: bool,
    pub octen_api_key: Option<String>,
    pub enable_literature: bool,
}

/// Concrete search & literature tool instances resolved for an agent execution.
#[derive(Clone, Default)]
pub struct ResolvedSearchTools {
    pub exa: Option<(ExaSearchTool, ExaContentsTool)>,
    pub octen: Option<(OctenSearchTool, OctenExtractTool)>,
    pub literature: Option<(PaperDiscoverTool, PaperReadTool)>,
}

impl ResolvedSearchTools {
    /// Returns `true` when at least one external search or literature toolset is enabled.
    pub fn has_any(&self) -> bool {
        self.exa.is_some() || self.octen.is_some() || self.literature.is_some()
    }
}

/// Resolves enabled external search & literature tool instances without an evidence ledger.
pub fn resolve_search_tool_instances(
    config: &AppConfig,
    selection: &SearchToolsSelection,
) -> Result<ResolvedSearchTools, AgentError> {
    resolve_search_tool_instances_with_options(config, selection, None, None)
}

/// Resolves enabled external search & literature tool instances, optionally wiring a shared [`EvidenceLedger`].
pub fn resolve_search_tool_instances_with_ledger(
    config: &AppConfig,
    selection: &SearchToolsSelection,
    evidence_ledger: Option<EvidenceLedger>,
) -> Result<ResolvedSearchTools, AgentError> {
    resolve_search_tool_instances_with_options(config, selection, evidence_ledger, None)
}

/// Resolves enabled external search & literature tool instances, reusing a single shared
/// `reqwest::Client` across all tool instances and optionally wiring a shared [`EvidenceLedger`].
pub fn resolve_search_tool_instances_with_options(
    config: &AppConfig,
    selection: &SearchToolsSelection,
    evidence_ledger: Option<EvidenceLedger>,
    http_client: Option<reqwest::Client>,
) -> Result<ResolvedSearchTools, AgentError> {
    let any_enabled = selection.enable_exa || selection.enable_octen || selection.enable_literature;
    let shared_client =
        any_enabled.then(|| http_client.unwrap_or_else(build_shared_tool_http_client));

    let exa = if selection.enable_exa {
        let exa_key = config
            .resolve_exa_api_key(selection.exa_api_key.as_deref())
            .ok_or_else(|| {
                AgentError::Config(
                    "Exa API key is not configured. Please set EXA_API_KEY, exa_api_key in config.toml, OpenBao/Vault, or pass exa_api_key / tool_search_api_key in the gRPC request.".to_string(),
                )
            })?;
        let exa_base_url = config.resolve_exa_base_url();
        let client = shared_client
            .as_ref()
            .cloned()
            .unwrap_or_else(build_shared_tool_http_client);
        let mut search =
            ExaSearchTool::new_with_client(exa_key.clone(), exa_base_url.clone(), client.clone());
        let mut contents = ExaContentsTool::new_with_client(exa_key, exa_base_url, client);
        if let Some(ref ledger) = evidence_ledger {
            search = search.with_evidence_ledger(ledger.clone());
            contents = contents.with_evidence_ledger(ledger.clone());
        }
        Some((search, contents))
    } else {
        None
    };

    let octen = if selection.enable_octen {
        let octen_key = config
            .resolve_octen_api_key(selection.octen_api_key.as_deref())
            .ok_or_else(|| {
                AgentError::Config(
                    "Octen API key is not configured. Please set OCTEN_API_KEY, octen_api_key in config.toml, OpenBao/Vault, or pass octen_api_key / tool_search_api_key in the gRPC request.".to_string(),
                )
            })?;
        let octen_base_url = config.resolve_octen_base_url();
        let client = shared_client
            .as_ref()
            .cloned()
            .unwrap_or_else(build_shared_tool_http_client);
        let mut search = OctenSearchTool::new_with_client(
            octen_key.clone(),
            octen_base_url.clone(),
            client.clone(),
        );
        let mut extract = OctenExtractTool::new_with_client(octen_key, octen_base_url, client);
        if let Some(ref ledger) = evidence_ledger {
            search = search.with_evidence_ledger(ledger.clone());
            extract = extract.with_evidence_ledger(ledger.clone());
        }
        Some((search, extract))
    } else {
        None
    };

    let literature = if selection.enable_literature {
        let lit_cfg = LiteratureClientConfig::from(&config.research);
        let client = shared_client
            .as_ref()
            .cloned()
            .unwrap_or_else(build_shared_tool_http_client);
        let mut discover = PaperDiscoverTool::new_with_client(lit_cfg.clone(), client.clone());
        let mut read = PaperReadTool::new_with_client(lit_cfg, client);
        if let Some(ref ledger) = evidence_ledger {
            discover = discover.with_evidence_ledger(ledger.clone());
            read = read.with_evidence_ledger(ledger.clone());
        }
        Some((discover, read))
    } else {
        None
    };

    Ok(ResolvedSearchTools {
        exa,
        octen,
        literature,
    })
}

/// Builds system prompt instructions describing the enabled Exa.ai and/or Octen.ai tools.
pub fn build_search_tool_instructions(
    enable_exa: bool,
    enable_octen: bool,
    for_fact_check: bool,
) -> String {
    build_search_tool_instructions_with_literature(enable_exa, enable_octen, false, for_fact_check)
}

/// Builds system prompt instructions describing enabled Exa.ai, Octen.ai, and scientific literature tools.
pub fn build_search_tool_instructions_with_literature(
    enable_exa: bool,
    enable_octen: bool,
    enable_literature: bool,
    for_fact_check: bool,
) -> String {
    let mut sections = String::new();
    if enable_exa {
        if for_fact_check {
            sections.push_str(
                "\n\nEXA.AI RESEARCH TOOLS:\n\
                You have access to `exa_search` and `exa_get_contents` tools for real-time web verification:\n\
                1. Call `exa_search` with targeted queries (and optional `start_published_date` / `end_published_date` in YYYY-MM-DD format) to locate primary reporting or official releases.\n\
                2. Optionally call `exa_get_contents` on promising URLs when you need full article text to verify specific facts.\n\
                3. Include ONLY verified supporting or contradicting URLs returned by tools in `sources`.",
            );
        } else {
            sections.push_str(
                "\n\nEXA.AI RESEARCH TOOLS:\n\
                You have access to `exa_search` and `exa_get_contents` tools for real-time web research:\n\
                1. Call `exa_search` with targeted queries (and optional `start_published_date` / `end_published_date` in YYYY-MM-DD format) to discover relevant primary sources.\n\
                2. Optionally call `exa_get_contents` on promising URLs when you need full article text.\n\
                3. Record the exact search query used in `discovery_query` (if present in the schema) and ONLY verified URLs returned by tools in `url`.",
            );
        }
    }
    if enable_octen {
        if for_fact_check {
            sections.push_str(
                "\n\nOCTEN.AI RESEARCH TOOLS:\n\
                You have access to `octen_search` and `octen_extract` tools for real-time web verification:\n\
                1. Call `octen_search` with targeted queries (and optional `start_time` / `end_time` or `time_range`) to locate primary reporting or official releases.\n\
                2. Optionally call `octen_extract` on promising URLs when you need full extracted page content to verify specific facts.\n\
                3. Include ONLY verified supporting or contradicting URLs returned by tools in `sources`.",
            );
        } else {
            sections.push_str(
                "\n\nOCTEN.AI RESEARCH TOOLS:\n\
                You have access to `octen_search` and `octen_extract` tools for real-time web research:\n\
                1. Call `octen_search` with targeted queries (and optional `start_time` / `end_time` or `time_range`) to discover relevant primary sources.\n\
                2. Optionally call `octen_extract` on promising URLs when you need full extracted page content.\n\
                3. Record the exact search query used in `discovery_query` (if present in the schema) and ONLY verified URLs returned by tools in `url`.",
            );
        }
    }
    if enable_literature {
        sections.push_str(
            "\n\nSCIENTIFIC LITERATURE TOOLS (alphaXiv, OpenAlex, bioRxiv, PubMed):\n\
            You have access to `paper_discover` and `paper_read` tools for scholarly literature retrieval:\n\
            1. Call `paper_discover` with a faithful scientific query (and optional `sources`, `published_after`, `published_before`, `prioritize`) to find candidate papers.\n\
            2. Always call `paper_read` on the most load-bearing candidate paper IDs before making claim-level assertions or quoting passages (set `full: true` for verbatim text).\n\
            3. Cite ONLY paper URLs/IDs actually returned by `paper_discover` or `paper_read`. Never invent or recall paper IDs from memory.",
        );
    }
    sections
}

/// Attaches resolved search tools and configurable `default_max_turns` (defaulting to 10 when tools are attached)
/// to a Rig `AgentBuilder` and builds the final `Agent`.
pub fn build_agent_with_search_tools<M>(
    builder: rig::agent::AgentBuilder<M>,
    tools: ResolvedSearchTools,
    max_turns: Option<usize>,
) -> rig::agent::Agent<M>
where
    M: rig::completion::CompletionModel + 'static,
{
    build_agent_with_tools(builder, tools, ResolvedMcpTools::empty(), max_turns)
}

/// Attaches any combination of resolved external search/literature tools and dynamic MCP tools
/// to a Rig `AgentBuilder`, configuring `default_max_turns` (defaulting to 10 when tools are attached).
pub fn build_agent_with_tools<M>(
    mut builder: rig::agent::AgentBuilder<M>,
    search_tools: ResolvedSearchTools,
    mcp_tools: ResolvedMcpTools,
    max_turns: Option<usize>,
) -> rig::agent::Agent<M>
where
    M: rig::completion::CompletionModel + 'static,
{
    let has_any_tool = search_tools.has_any() || mcp_tools.has_any();
    if has_any_tool {
        builder = builder.default_max_turns(max_turns.unwrap_or(10));
    } else if let Some(turns) = max_turns {
        builder = builder.default_max_turns(turns);
    }

    if !has_any_tool {
        return builder.build();
    }

    let dynamic_mcp_tools = mcp_tools.to_dynamic_tools();
    let mut b = builder.dynamic_tools(dynamic_mcp_tools);
    if let Some((es, ec)) = search_tools.exa {
        b = b.tool(es).tool(ec);
    }
    if let Some((os, oe)) = search_tools.octen {
        b = b.tool(os).tool(oe);
    }
    if let Some((pd, pr)) = search_tools.literature {
        b = b.tool(pd).tool(pr);
    }
    b.build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn test_resolve_search_tool_instances_missing_keys() {
        let cfg = AppConfig::default();

        let err_exa = resolve_search_tool_instances(
            &cfg,
            &SearchToolsSelection {
                enable_exa: true,
                exa_api_key: None,
                enable_octen: false,
                octen_api_key: None,
                enable_literature: false,
            },
        )
        .err()
        .expect("Missing Exa key should fail");
        assert!(matches!(err_exa, AgentError::Config(_)));
        assert!(
            err_exa
                .to_string()
                .contains("Exa API key is not configured")
        );

        let err_octen = resolve_search_tool_instances(
            &cfg,
            &SearchToolsSelection {
                enable_exa: false,
                exa_api_key: None,
                enable_octen: true,
                octen_api_key: None,
                enable_literature: false,
            },
        )
        .err()
        .expect("Missing Octen key should fail");
        assert!(matches!(err_octen, AgentError::Config(_)));
        assert!(
            err_octen
                .to_string()
                .contains("Octen API key is not configured")
        );
    }

    #[test]
    fn test_resolve_search_tool_instances_success() {
        let cfg = AppConfig::default();
        let resolved = resolve_search_tool_instances(
            &cfg,
            &SearchToolsSelection {
                enable_exa: true,
                exa_api_key: Some("exa-k".to_string()),
                enable_octen: true,
                octen_api_key: Some("octen-k".to_string()),
                enable_literature: true,
            },
        )
        .expect("Should resolve all search and literature toolsets");

        assert!(resolved.has_any());
        assert!(resolved.exa.is_some());
        assert!(resolved.octen.is_some());
        assert!(resolved.literature.is_some());
    }

    #[test]
    fn test_parse_retry_after_secs() {
        assert_eq!(parse_retry_after_secs("3"), Some(3));
        assert_eq!(parse_retry_after_secs(" 0 "), Some(0));
        assert_eq!(parse_retry_after_secs("not-a-date"), None);
        let future = (chrono::Utc::now() + chrono::Duration::seconds(10)).to_rfc2822();
        let parsed = parse_retry_after_secs(&future).expect("RFC2822 should parse");
        assert!(parsed <= 11);
    }

    #[tokio::test]
    async fn test_send_with_429_retry_retries_and_short_circuits_long_wait() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Request 1 -> 429 with Retry-After: 0
            // Request 2 -> 200 OK
            // Request 3 -> 429 with Retry-After: 60 (exceeds cap -> no retry)
            for idx in 0..3 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await.unwrap();
                let resp = match idx {
                    0 => {
                        "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 4\r\nConnection: close\r\n\r\nwait"
                    }
                    1 => "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    _ => {
                        "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 60\r\nContent-Length: 4\r\nConnection: close\r\n\r\nlong"
                    }
                };
                stream.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let client = reqwest::Client::new();
        let url = format!("http://{addr}/test");
        let resp = send_with_429_retry("test", 3, 5, || client.get(&url))
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);

        let resp2 = send_with_429_retry("test", 3, 5, || client.get(&url))
            .await
            .unwrap();
        assert_eq!(resp2.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);

        server.await.unwrap();
    }
}
