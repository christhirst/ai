pub mod exa;
pub mod mcp;
pub mod octen;

pub use exa::{
    ExaContentsArgs, ExaContentsOutput, ExaContentsTool, ExaResultItem, ExaSearchArgs,
    ExaSearchOutput, ExaSearchTool, ExaToolError, normalize_exa_date,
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
use crate::config::AppConfig;

pub(super) fn build_tool_http_client(tool_name: &str) -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .unwrap_or_else(|err| {
            tracing::warn!(error = %err, tool = %tool_name, "Failed to build configured reqwest client, falling back to default");
            reqwest::Client::new()
        })
}

/// Selection of external search tools (Exa.ai and/or Octen.ai) and optional API key overrides.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SearchToolsSelection {
    pub enable_exa: bool,
    pub exa_api_key: Option<String>,
    pub enable_octen: bool,
    pub octen_api_key: Option<String>,
}

/// Concrete search tool instances resolved for an agent execution.
#[derive(Clone, Default)]
pub struct ResolvedSearchTools {
    pub exa: Option<(ExaSearchTool, ExaContentsTool)>,
    pub octen: Option<(OctenSearchTool, OctenExtractTool)>,
}

impl ResolvedSearchTools {
    /// Returns `true` when at least one external search toolset (Exa or Octen) is enabled.
    pub fn has_any(&self) -> bool {
        self.exa.is_some() || self.octen.is_some()
    }
}

/// Resolves enabled external search tool instances from [`AppConfig`] and [`SearchToolsSelection`].
pub fn resolve_search_tool_instances(
    config: &AppConfig,
    selection: &SearchToolsSelection,
) -> Result<ResolvedSearchTools, AgentError> {
    let exa = if selection.enable_exa {
        let exa_key = config
            .resolve_exa_api_key(selection.exa_api_key.as_deref())
            .ok_or_else(|| {
                AgentError::Config(
                    "Exa API key is not configured. Please set EXA_API_KEY, exa_api_key in config.toml, OpenBao/Vault, or pass exa_api_key / tool_search_api_key in the gRPC request.".to_string(),
                )
            })?;
        let exa_base_url = config.resolve_exa_base_url();
        Some((
            ExaSearchTool::new(exa_key.clone(), exa_base_url.clone()),
            ExaContentsTool::new(exa_key, exa_base_url),
        ))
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
        Some((
            OctenSearchTool::new(octen_key.clone(), octen_base_url.clone()),
            OctenExtractTool::new(octen_key, octen_base_url),
        ))
    } else {
        None
    };

    Ok(ResolvedSearchTools { exa, octen })
}

/// Builds system prompt instructions describing the enabled Exa.ai and/or Octen.ai tools.
pub fn build_search_tool_instructions(
    enable_exa: bool,
    enable_octen: bool,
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
                3. Include verified supporting or contradicting URLs in `sources`.",
            );
        } else {
            sections.push_str(
                "\n\nEXA.AI RESEARCH TOOLS:\n\
                You have access to `exa_search` and `exa_get_contents` tools for real-time web research:\n\
                1. Call `exa_search` with targeted queries (and optional `start_published_date` / `end_published_date` in YYYY-MM-DD format) to discover relevant primary sources.\n\
                2. Optionally call `exa_get_contents` on promising URLs when you need full article text.\n\
                3. Record the exact search query used in `discovery_query` (if present in the schema) and verified URLs in `url`.",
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
                3. Include verified supporting or contradicting URLs in `sources`.",
            );
        } else {
            sections.push_str(
                "\n\nOCTEN.AI RESEARCH TOOLS:\n\
                You have access to `octen_search` and `octen_extract` tools for real-time web research:\n\
                1. Call `octen_search` with targeted queries (and optional `start_time` / `end_time` or `time_range`) to discover relevant primary sources.\n\
                2. Optionally call `octen_extract` on promising URLs when you need full extracted page content.\n\
                3. Record the exact search query used in `discovery_query` (if present in the schema) and verified URLs in `url`.",
            );
        }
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

/// Attaches any combination of resolved external search tools (Exa/Octen) and dynamic MCP tools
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

    let dynamic_mcp_tools = mcp_tools.to_dynamic_tools();
    match (search_tools.exa, search_tools.octen) {
        (Some((es, ec)), Some((os, oe))) => {
            let b = builder.tool(es).tool(ec).tool(os).tool(oe);
            if dynamic_mcp_tools.is_empty() {
                b.build()
            } else {
                b.dynamic_tools(dynamic_mcp_tools).build()
            }
        }
        (Some((es, ec)), None) => {
            let b = builder.tool(es).tool(ec);
            if dynamic_mcp_tools.is_empty() {
                b.build()
            } else {
                b.dynamic_tools(dynamic_mcp_tools).build()
            }
        }
        (None, Some((os, oe))) => {
            let b = builder.tool(os).tool(oe);
            if dynamic_mcp_tools.is_empty() {
                b.build()
            } else {
                b.dynamic_tools(dynamic_mcp_tools).build()
            }
        }
        (None, None) => {
            if dynamic_mcp_tools.is_empty() {
                builder.build()
            } else {
                builder.dynamic_tools(dynamic_mcp_tools).build()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            },
        )
        .expect("Should resolve both search toolsets");

        assert!(resolved.has_any());
        assert!(resolved.exa.is_some());
        assert!(resolved.octen.is_some());
    }
}
