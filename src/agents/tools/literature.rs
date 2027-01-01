use super::{build_tool_http_client, send_with_429_retry};
use crate::agents::evidence::EvidenceLedger;
use crate::config::ResearchConfig;
use quick_xml::Reader;
use quick_xml::events::Event;
use rig::tool::{PortableTool, ToolErrorKind, ToolExecutionError};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use tokio::task::JoinSet;

const DEFAULT_ALPHAXIV_API_URL: &str = "https://api.alphaxiv.org";
const DEFAULT_ALPHAXIV_WEB_URL: &str = "https://www.alphaxiv.org";
const DEFAULT_OPENALEX_API_URL: &str = "https://api.openalex.org";
const DEFAULT_BIORXIV_API_URL: &str = "https://api.biorxiv.org";
const DEFAULT_PUBMED_API_URL: &str = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils";
const DEFAULT_NCBI_EMAIL: &str = "ai-agent@example.com";
const BIORXIV_SOURCE_ID: &str = "S4306402567";
const LIT_USER_AGENT: &str = concat!("ai-research-agent/", env!("CARGO_PKG_VERSION"));
const DEFAULT_MAX_READ_CHARS: usize = 16_000;

/// Configuration for keyless scientific literature API endpoints.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LiteratureClientConfig {
    pub alphaxiv_api_url: String,
    pub alphaxiv_web_url: String,
    pub openalex_api_url: String,
    pub openalex_api_key: Option<String>,
    pub openalex_mailto: Option<String>,
    pub biorxiv_api_url: String,
    pub pubmed_api_url: String,
    pub ncbi_email: String,
}

impl Default for LiteratureClientConfig {
    fn default() -> Self {
        Self {
            alphaxiv_api_url: DEFAULT_ALPHAXIV_API_URL.to_string(),
            alphaxiv_web_url: DEFAULT_ALPHAXIV_WEB_URL.to_string(),
            openalex_api_url: DEFAULT_OPENALEX_API_URL.to_string(),
            openalex_api_key: None,
            openalex_mailto: None,
            biorxiv_api_url: DEFAULT_BIORXIV_API_URL.to_string(),
            pubmed_api_url: DEFAULT_PUBMED_API_URL.to_string(),
            ncbi_email: DEFAULT_NCBI_EMAIL.to_string(),
        }
    }
}

impl From<&ResearchConfig> for LiteratureClientConfig {
    fn from(cfg: &ResearchConfig) -> Self {
        Self {
            alphaxiv_api_url: trim_url(&cfg.alphaxiv_api_url, DEFAULT_ALPHAXIV_API_URL),
            alphaxiv_web_url: trim_url(&cfg.alphaxiv_web_url, DEFAULT_ALPHAXIV_WEB_URL),
            openalex_api_url: trim_url(&cfg.openalex_api_url, DEFAULT_OPENALEX_API_URL),
            openalex_api_key: clean_opt(cfg.openalex_api_key.as_deref()),
            openalex_mailto: clean_opt(cfg.openalex_mailto.as_deref()),
            biorxiv_api_url: trim_url(&cfg.biorxiv_api_url, DEFAULT_BIORXIV_API_URL),
            pubmed_api_url: trim_url(&cfg.pubmed_api_url, DEFAULT_PUBMED_API_URL),
            ncbi_email: clean_opt(Some(&cfg.ncbi_email))
                .unwrap_or_else(|| DEFAULT_NCBI_EMAIL.to_string()),
        }
    }
}

fn trim_url(raw: &str, default_val: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        default_val.to_string()
    } else {
        trimmed.to_string()
    }
}

fn clean_opt(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

/// Error type for scientific literature tool invocations.
#[derive(Debug, thiserror::Error)]
pub enum LiteratureToolError {
    #[error("Invalid literature tool arguments: {0}")]
    InvalidArgs(String),

    #[error("Literature HTTP request error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("Literature API ({source_name}) returned HTTP {status}: {body}")]
    Api {
        source_name: String,
        status: u16,
        body: String,
    },

    #[error("Failed to parse PubMed XML response: {0}")]
    XmlParse(String),
}

fn map_literature_error(error: LiteratureToolError) -> ToolExecutionError {
    match &error {
        LiteratureToolError::InvalidArgs(msg) => {
            ToolExecutionError::new(ToolErrorKind::InvalidArgs, msg.clone())
        }
        LiteratureToolError::Http(err) => ToolExecutionError::new(
            ToolErrorKind::Network,
            format!("Literature network error: {err}"),
        ),
        LiteratureToolError::Api {
            source_name,
            status,
            body,
        } => ToolExecutionError::new(
            ToolErrorKind::Provider,
            format!("Literature API ({source_name}) error (HTTP {status}): {body}"),
        ),
        LiteratureToolError::XmlParse(msg) => ToolExecutionError::new(
            ToolErrorKind::Provider,
            format!("Literature XML parse error: {msg}"),
        ),
    }
}

/// Full-text match snippet returned by alphaXiv discovery.
#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LiteratureSnippet {
    #[serde(default)]
    pub page_number: i64,
    #[serde(default)]
    pub snippet: String,
}

/// Normalized scholarly paper hit returned across alphaXiv, OpenAlex, bioRxiv, and PubMed.
#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq, Eq)]
pub struct LiteratureHit {
    pub source: String,
    pub id: String,
    pub url: String,
    pub title: String,
    #[serde(default)]
    pub abstract_text: String,
    #[serde(default)]
    pub publication_date: Option<String>,
    #[serde(default)]
    pub doi: Option<String>,
    #[serde(default)]
    pub votes: Option<i64>,
    #[serde(default)]
    pub citations: Option<i64>,
    #[serde(default)]
    pub snippets: Vec<LiteratureSnippet>,
}

/// Arguments for the `paper_discover` tool.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PaperDiscoverArgs {
    /// Scientific research query.
    pub query: String,
    /// Sources to search: ["auto"] or subset of ["alphaxiv_keyword", "alphaxiv_embedding", "openalex", "biorxiv", "pubmed"].
    #[serde(default)]
    pub sources: Option<Vec<String>>,
    /// Inclusive start date filter (YYYY-MM-DD).
    #[serde(default)]
    pub published_after: Option<String>,
    /// Inclusive end date filter (YYYY-MM-DD).
    #[serde(default)]
    pub published_before: Option<String>,
    /// Ranking priority: "default", "recency", "historical", or "popular".
    #[serde(default)]
    pub prioritize: Option<String>,
    /// Maximum hits to return after deduplication (default: 10, max: 25).
    #[serde(default)]
    pub limit: Option<u32>,
}

/// Output returned by `paper_discover`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PaperDiscoverOutput {
    pub query: String,
    pub sources_queried: Vec<String>,
    pub results: Vec<LiteratureHit>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

/// Arguments for the `paper_read` tool.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PaperReadArgs {
    /// Paper identifier or URL (arXiv/alphaXiv ID, DOI, bioRxiv DOI, OpenAlex W-ID, or PubMed PMID).
    pub paper_id: String,
    /// Optional explicit source override: "alphaxiv", "openalex", "biorxiv", or "pubmed".
    #[serde(default)]
    pub source: Option<String>,
    /// When true, fetches full text instead of compact overview report (for alphaXiv/arXiv papers).
    #[serde(default)]
    pub full: Option<bool>,
    /// Maximum characters to return (default: 16000, max: 40000).
    #[serde(default)]
    pub max_characters: Option<usize>,
}

/// Output returned by `paper_read`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PaperReadOutput {
    pub source: String,
    pub paper_id: String,
    pub url: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub authors: Vec<String>,
    #[serde(default)]
    pub publication_date: Option<String>,
    #[serde(default)]
    pub github_url: Option<String>,
    pub is_full_text: bool,
    pub truncated: bool,
    pub content: String,
}

/// Strips a trailing version suffix like `v2` from an arXiv/alphaXiv identifier.
pub fn versionless_paper_id(paper_id: &str) -> &str {
    paper_id
        .rfind('v')
        .filter(|&i| i > 0 && paper_id.as_bytes()[i - 1] != b'-' && !paper_id[i + 1..].is_empty())
        .filter(|&i| paper_id[i + 1..].bytes().all(|b| b.is_ascii_digit()))
        .map_or(paper_id, |i| &paper_id[..i])
}

/// Extracts uppercase acronym tokens (2..=10 chars, starting with letter, >=2 uppercase letters)
/// when a keyword query mixes prose terms with acronyms.
pub fn extract_acronym_query(query: &str) -> Option<String> {
    let mut acronyms = Vec::new();
    let mut has_non_acronym = false;

    for raw_token in query.split_whitespace() {
        let token = raw_token.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '-');
        if token.is_empty() {
            continue;
        }
        let len = token.len();
        let starts_alpha = token
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphabetic);
        let valid_chars = token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-');
        let uppercase_count = token.bytes().filter(u8::is_ascii_uppercase).count();

        if (2..=10).contains(&len) && starts_alpha && valid_chars && uppercase_count >= 2 {
            acronyms.push(token.to_string());
        } else {
            has_non_acronym = true;
        }
    }

    if has_non_acronym && !acronyms.is_empty() {
        Some(acronyms.join(" "))
    } else {
        None
    }
}

fn strip_doi_prefix(doi: &str) -> &str {
    let t = doi.trim();
    t.strip_prefix("https://doi.org/")
        .or_else(|| t.strip_prefix("http://doi.org/"))
        .or_else(|| t.strip_prefix("https://dx.doi.org/"))
        .or_else(|| t.strip_prefix("http://dx.doi.org/"))
        .or_else(|| t.strip_prefix("doi:"))
        .or_else(|| t.strip_prefix("DOI:"))
        .unwrap_or(t)
        .trim()
}

fn strip_openalex_prefix(id: &str) -> &str {
    let id = id.split(['?', '#']).next().unwrap_or(id);
    id.trim_end_matches('/').rsplit('/').next().unwrap_or(id)
}

fn is_arxiv_id(id: &str) -> bool {
    let v = versionless_paper_id(id.trim());
    if let Some((month, num)) = v.split_once('.') {
        return month.len() == 4
            && month.bytes().all(|b| b.is_ascii_digit())
            && (4..=5).contains(&num.len())
            && num.bytes().all(|b| b.is_ascii_digit());
    }
    v.contains('/') && !v.starts_with("10.")
}

fn normalize_title_key(title: &str) -> String {
    title
        .chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

fn truncate_utf8_chars(text: &str, max_chars: usize) -> (String, bool) {
    let mut chars = text.char_indices();
    if let Some((byte_idx, _)) = chars.nth(max_chars) {
        (text[..byte_idx].to_string(), true)
    } else {
        (text.to_string(), false)
    }
}

fn compare_dates(a: &Option<String>, b: &Option<String>, newest_first: bool) -> std::cmp::Ordering {
    match (a, b) {
        (Some(a), Some(b)) if newest_first => b.cmp(a),
        (Some(a), Some(b)) => a.cmp(b),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

/// Reconstructs abstract text from OpenAlex's `abstract_inverted_index`.
pub fn reconstruct_openalex_abstract(index: &HashMap<String, Vec<i64>>) -> String {
    let mut positioned: Vec<(i64, &str)> = Vec::new();
    for (token, positions) in index {
        for &p in positions {
            positioned.push((p, token.as_str()));
        }
    }
    positioned.sort_by_key(|(p, _)| *p);
    positioned
        .into_iter()
        .map(|(_, t)| t)
        .collect::<Vec<_>>()
        .join(" ")
}

/// Deduplicates hits across scholarly sources, preferring `alphaxiv` copies for arXiv duplicates.
pub fn deduplicate_literature_hits(hits: Vec<LiteratureHit>) -> Vec<LiteratureHit> {
    let mut out: Vec<LiteratureHit> = Vec::new();
    let mut seen_source_id: HashMap<(String, String), usize> = HashMap::new();
    let mut seen_doi: HashMap<String, usize> = HashMap::new();
    let mut seen_arxiv: HashMap<String, usize> = HashMap::new();
    let mut seen_title: HashMap<String, usize> = HashMap::new();

    for hit in hits {
        let source_id_key = (hit.source.to_ascii_lowercase(), hit.id.to_ascii_lowercase());
        let doi_key = hit
            .doi
            .as_deref()
            .map(strip_doi_prefix)
            .filter(|d| d.starts_with("10."))
            .map(str::to_ascii_lowercase);
        let arxiv_key = if hit.source == "alphaxiv" || is_arxiv_id(&hit.id) {
            Some(versionless_paper_id(&hit.id).to_ascii_lowercase())
        } else {
            None
        };
        let title_key = {
            let k = normalize_title_key(&hit.title);
            if k.len() >= 12 { Some(k) } else { None }
        };

        let existing_idx = seen_source_id
            .get(&source_id_key)
            .copied()
            .or_else(|| doi_key.as_ref().and_then(|k| seen_doi.get(k).copied()))
            .or_else(|| arxiv_key.as_ref().and_then(|k| seen_arxiv.get(k).copied()))
            .or_else(|| title_key.as_ref().and_then(|k| seen_title.get(k).copied()));

        if let Some(idx) = existing_idx {
            // Prefer alphaxiv copy because it supports overview & full-text reading.
            if hit.source == "alphaxiv" && out[idx].source != "alphaxiv" {
                let citations = out[idx].citations.or(hit.citations);
                out[idx] = hit;
                if out[idx].citations.is_none() {
                    out[idx].citations = citations;
                }
            } else if out[idx].abstract_text.is_empty() && !hit.abstract_text.is_empty() {
                out[idx].abstract_text = hit.abstract_text;
            }
            if let Some(k) = doi_key {
                seen_doi.entry(k).or_insert(idx);
            }
            if let Some(k) = arxiv_key {
                seen_arxiv.entry(k).or_insert(idx);
            }
            if let Some(k) = title_key {
                seen_title.entry(k).or_insert(idx);
            }
            seen_source_id.entry(source_id_key).or_insert(idx);
            continue;
        }

        let idx = out.len();
        seen_source_id.insert(source_id_key, idx);
        if let Some(k) = doi_key {
            seen_doi.insert(k, idx);
        }
        if let Some(k) = arxiv_key {
            seen_arxiv.insert(k, idx);
        }
        if let Some(k) = title_key {
            seen_title.insert(k, idx);
        }
        out.push(hit);
    }

    out
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawAlphaXivHit {
    paper_id: String,
    #[serde(default)]
    title: String,
    #[serde(rename = "abstract", default)]
    abstract_: String,
    #[serde(default)]
    publication_date: Option<String>,
    #[serde(default)]
    votes: i64,
    #[serde(default)]
    snippets: Vec<LiteratureSnippet>,
}

async fn get_with_retry(
    client: &reqwest::Client,
    source_name: &str,
    url: &str,
    bearer_token: Option<&str>,
) -> Result<reqwest::Response, LiteratureToolError> {
    let resp = send_with_429_retry(source_name, 3, 5, || {
        let mut req = client.get(url).header("user-agent", LIT_USER_AGENT);
        if let Some(token) = bearer_token {
            req = req.bearer_auth(token);
        }
        req
    })
    .await?;
    Ok(resp)
}

async fn discover_alphaxiv_single(
    client: &reqwest::Client,
    cfg: &LiteratureClientConfig,
    strategy: &str,
    query: &str,
    published_after: Option<&str>,
    published_before: Option<&str>,
    prioritize: &str,
) -> Result<Vec<LiteratureHit>, LiteratureToolError> {
    let mut url = reqwest::Url::parse(&format!(
        "{}/search/v2/paper/discover/{strategy}",
        cfg.alphaxiv_api_url
    ))
    .map_err(|e| LiteratureToolError::InvalidArgs(format!("Invalid alphaXiv URL: {e}")))?;
    {
        let mut params = url.query_pairs_mut();
        params.append_pair("q", query);
        params.append_pair("prioritize", prioritize);
        if let Some(d) = published_after {
            params.append_pair("publishedAfter", d);
        }
        if let Some(d) = published_before {
            params.append_pair("publishedBefore", d);
        }
    }

    let resp = get_with_retry(client, "alphaXiv", url.as_str(), None).await?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(LiteratureToolError::Api {
            source_name: format!("alphaxiv_{strategy}"),
            status: status.as_u16(),
            body,
        });
    }

    let raw_hits: Vec<RawAlphaXivHit> = resp.json().await?;
    Ok(raw_hits
        .into_iter()
        .map(|h| {
            let clean_id = versionless_paper_id(&h.paper_id).to_string();
            LiteratureHit {
                source: "alphaxiv".to_string(),
                url: format!("{}/abs/{}", cfg.alphaxiv_web_url, clean_id),
                id: h.paper_id,
                title: h.title,
                abstract_text: h.abstract_,
                publication_date: h.publication_date,
                doi: None,
                votes: Some(h.votes),
                citations: None,
                snippets: h.snippets,
            }
        })
        .collect())
}

async fn discover_alphaxiv(
    client: &reqwest::Client,
    cfg: &LiteratureClientConfig,
    strategy: &str,
    query: &str,
    published_after: Option<&str>,
    published_before: Option<&str>,
    prioritize: &str,
) -> Result<Vec<LiteratureHit>, LiteratureToolError> {
    if strategy == "keyword"
        && let Some(acronym_query) = extract_acronym_query(query)
    {
        let (main_res, acronym_res) = tokio::join!(
            discover_alphaxiv_single(
                client,
                cfg,
                strategy,
                query,
                published_after,
                published_before,
                prioritize,
            ),
            discover_alphaxiv_single(
                client,
                cfg,
                strategy,
                &acronym_query,
                published_after,
                published_before,
                prioritize,
            )
        );
        let mut combined = Vec::new();
        let mut last_err = None;
        match main_res {
            Ok(h) => combined.extend(h),
            Err(e) => last_err = Some(e),
        }
        match acronym_res {
            Ok(h) => combined.extend(h),
            Err(e) => {
                if last_err.is_none() {
                    last_err = Some(e);
                }
            }
        }
        if combined.is_empty()
            && let Some(err) = last_err
        {
            return Err(err);
        }
        return Ok(deduplicate_literature_hits(combined));
    }

    discover_alphaxiv_single(
        client,
        cfg,
        strategy,
        query,
        published_after,
        published_before,
        prioritize,
    )
    .await
}

#[derive(Debug, Deserialize)]
struct OpenAlexAuthor {
    #[serde(default)]
    display_name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct OpenAlexAuthorship {
    #[serde(default)]
    author: Option<OpenAlexAuthor>,
}

#[derive(Debug, Deserialize)]
struct OpenAlexWork {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    doi: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    publication_date: Option<String>,
    #[serde(default)]
    cited_by_count: Option<i64>,
    #[serde(default)]
    abstract_inverted_index: Option<HashMap<String, Vec<i64>>>,
    #[serde(default)]
    authorships: Vec<OpenAlexAuthorship>,
}

impl OpenAlexWork {
    fn abstract_text(&self) -> String {
        self.abstract_inverted_index
            .as_ref()
            .map(reconstruct_openalex_abstract)
            .unwrap_or_default()
    }

    fn doi_bare(&self) -> Option<String> {
        self.doi
            .as_deref()
            .map(strip_doi_prefix)
            .filter(|d| !d.is_empty())
            .map(ToString::to_string)
    }

    fn work_id(&self) -> Option<String> {
        self.id
            .as_deref()
            .map(strip_openalex_prefix)
            .filter(|i| !i.is_empty())
            .map(ToString::to_string)
    }

    fn authors(&self) -> Vec<String> {
        self.authorships
            .iter()
            .filter_map(|a| a.author.as_ref()?.display_name.clone())
            .collect()
    }

    fn into_hit(self, biorxiv: bool) -> LiteratureHit {
        let doi = self.doi_bare();
        let work_id = self.work_id();
        let id = doi.clone().or_else(|| work_id.clone()).unwrap_or_default();
        let url = if let Some(ref d) = doi {
            format!("https://doi.org/{d}")
        } else if let Some(ref w) = work_id {
            format!("https://openalex.org/{w}")
        } else {
            String::new()
        };
        let abstract_text = self.abstract_text();
        LiteratureHit {
            source: if biorxiv { "biorxiv" } else { "openalex" }.to_string(),
            id,
            url,
            title: self.title.unwrap_or_default(),
            abstract_text,
            publication_date: self.publication_date,
            doi,
            votes: None,
            citations: self.cited_by_count,
            snippets: Vec::new(),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn discover_openalex(
    client: &reqwest::Client,
    cfg: &LiteratureClientConfig,
    query: &str,
    biorxiv: bool,
    published_after: Option<&str>,
    published_before: Option<&str>,
    prioritize: &str,
    limit: u32,
) -> Result<Vec<LiteratureHit>, LiteratureToolError> {
    let fetch_limit = if prioritize == "default" {
        limit
    } else {
        limit.saturating_mul(4).max(50)
    };
    let mut url = reqwest::Url::parse(&format!("{}/works", cfg.openalex_api_url))
        .map_err(|e| LiteratureToolError::InvalidArgs(format!("Invalid OpenAlex URL: {e}")))?;
    {
        let mut params = url.query_pairs_mut();
        params.append_pair("search", query);
        params.append_pair("per_page", &fetch_limit.clamp(1, 200).to_string());
        params.append_pair(
            "select",
            "id,doi,title,publication_date,cited_by_count,abstract_inverted_index",
        );
        if let Some(ref mailto) = cfg.openalex_mailto {
            params.append_pair("mailto", mailto);
        }

        let mut filters = Vec::new();
        if biorxiv {
            filters.push(format!("primary_location.source.id:{BIORXIV_SOURCE_ID}"));
        }
        if let Some(d) = published_after {
            filters.push(format!("from_publication_date:{d}"));
        }
        if let Some(d) = published_before {
            filters.push(format!("to_publication_date:{d}"));
        }
        if !filters.is_empty() {
            params.append_pair("filter", &filters.join(","));
        }
    }

    let source_name = if biorxiv { "bioRxiv" } else { "OpenAlex" };
    let resp = get_with_retry(
        client,
        source_name,
        url.as_str(),
        cfg.openalex_api_key.as_deref(),
    )
    .await?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(LiteratureToolError::Api {
            source_name: source_name.to_string(),
            status: status.as_u16(),
            body,
        });
    }

    #[derive(Deserialize)]
    struct WorksResponse {
        #[serde(default)]
        results: Vec<OpenAlexWork>,
    }
    let mut works = resp.json::<WorksResponse>().await?.results;
    match prioritize {
        "recency" => {
            works.sort_by(|a, b| compare_dates(&a.publication_date, &b.publication_date, true))
        }
        "historical" => {
            works.sort_by(|a, b| compare_dates(&a.publication_date, &b.publication_date, false))
        }
        "popular" => works.sort_by(|a, b| {
            b.cited_by_count
                .unwrap_or_default()
                .cmp(&a.cited_by_count.unwrap_or_default())
        }),
        _ => {}
    }

    Ok(works
        .into_iter()
        .take(limit as usize)
        .map(|w| w.into_hit(biorxiv))
        .collect())
}

#[derive(Debug, Clone, Default)]
pub struct PubmedArticle {
    pub pmid: String,
    pub title: String,
    pub abstract_text: String,
    pub authors: Vec<String>,
    pub journal: String,
    pub publication_date: Option<String>,
    pub doi: Option<String>,
}

/// Parses PubMed `efetch` XML using `quick-xml`.
pub fn parse_pubmed_xml(xml: &str) -> Result<Vec<PubmedArticle>, LiteratureToolError> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(false);

    let mut articles = Vec::new();
    let mut current: Option<PubmedArticle> = None;
    let mut stack: Vec<String> = Vec::new();
    let mut in_abstract_section = false;
    let mut abstract_label: Option<String> = None;
    let mut abstract_buf = String::new();
    let mut abstract_sections: Vec<String> = Vec::new();
    let mut in_author = false;
    let mut author_fore = String::new();
    let mut author_last = String::new();
    let mut author_collective = String::new();
    let mut current_article_id_type: Option<String> = None;
    let mut current_elocation_id_type: Option<String> = None;
    let mut pub_year = String::new();
    let mut pub_month = String::new();
    let mut pub_day = String::new();

    let mut buf = Vec::new();
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let tag = String::from_utf8_lossy(e.name().as_ref()).into_owned();
                if tag == "PubmedArticle" {
                    current = Some(PubmedArticle::default());
                    abstract_sections.clear();
                    pub_year.clear();
                    pub_month.clear();
                    pub_day.clear();
                } else if tag == "AbstractText" {
                    in_abstract_section = true;
                    abstract_buf.clear();
                    abstract_label = e
                        .attributes()
                        .flatten()
                        .find(|a| a.key.as_ref() == b"Label")
                        .and_then(|a| a.normalized_value(quick_xml::XmlVersion::Implicit1_0).ok())
                        .map(|v| v.into_owned());
                } else if tag == "Author" {
                    in_author = true;
                    author_fore.clear();
                    author_last.clear();
                    author_collective.clear();
                } else if tag == "ArticleId" {
                    current_article_id_type = e
                        .attributes()
                        .flatten()
                        .find(|a| a.key.as_ref() == b"IdType")
                        .and_then(|a| a.normalized_value(quick_xml::XmlVersion::Implicit1_0).ok())
                        .map(|v| v.into_owned());
                } else if tag == "ELocationID" {
                    current_elocation_id_type = e
                        .attributes()
                        .flatten()
                        .find(|a| a.key.as_ref() == b"EIdType")
                        .and_then(|a| a.normalized_value(quick_xml::XmlVersion::Implicit1_0).ok())
                        .map(|v| v.into_owned());
                }
                stack.push(tag);
            }
            Ok(Event::Text(e)) => {
                let text = String::from_utf8_lossy(e.as_ref()).into_owned();
                if let Some(article) = current.as_mut() {
                    let in_medline_pmid = stack.iter().any(|t| t == "MedlineCitation")
                        && stack.last().map(String::as_str) == Some("PMID")
                        && !stack.iter().any(|t| t == "Reference");
                    if in_medline_pmid {
                        article.pmid.push_str(text.trim());
                    } else if stack.last().map(String::as_str) == Some("ArticleTitle") {
                        article.title.push_str(&text);
                    } else if in_abstract_section {
                        abstract_buf.push_str(&text);
                    } else if in_author {
                        match stack.last().map(String::as_str) {
                            Some("ForeName") => author_fore.push_str(&text),
                            Some("LastName") => author_last.push_str(&text),
                            Some("CollectiveName") => author_collective.push_str(&text),
                            _ => {}
                        }
                    } else if stack.iter().any(|t| t == "Journal")
                        && stack.last().map(String::as_str) == Some("Title")
                    {
                        article.journal.push_str(&text);
                    } else if stack.iter().any(|t| t == "PubDate") {
                        match stack.last().map(String::as_str) {
                            Some("Year") => pub_year.push_str(text.trim()),
                            Some("Month") => pub_month.push_str(text.trim()),
                            Some("Day") => pub_day.push_str(text.trim()),
                            Some("MedlineDate") if pub_year.is_empty() => {
                                if let Some(y) = text.trim().get(..4)
                                    && y.bytes().all(|b| b.is_ascii_digit())
                                {
                                    pub_year.push_str(y);
                                }
                            }
                            _ => {}
                        }
                    } else if article.doi.is_none()
                        && ((current_article_id_type.as_deref() == Some("doi")
                            && stack.last().map(String::as_str) == Some("ArticleId"))
                            || (current_elocation_id_type.as_deref() == Some("doi")
                                && stack.last().map(String::as_str) == Some("ELocationID")))
                    {
                        let trimmed = text.trim();
                        if !trimmed.is_empty() {
                            article.doi = Some(trimmed.to_string());
                        }
                    }
                }
            }
            Ok(Event::GeneralRef(e)) => {
                let decoded = match e.resolve_char_ref() {
                    Ok(Some(ch)) => Some(ch.to_string()),
                    _ => match e.decode().ok().as_deref() {
                        Some("amp") => Some("&".to_string()),
                        Some("lt") => Some("<".to_string()),
                        Some("gt") => Some(">".to_string()),
                        Some("quot") => Some("\"".to_string()),
                        Some("apos") => Some("'".to_string()),
                        _ => None,
                    },
                };
                if let (Some(ch), Some(article)) = (decoded, current.as_mut()) {
                    if stack.last().map(String::as_str) == Some("ArticleTitle") {
                        article.title.push_str(&ch);
                    } else if in_abstract_section {
                        abstract_buf.push_str(&ch);
                    } else if in_author {
                        match stack.last().map(String::as_str) {
                            Some("ForeName") => author_fore.push_str(&ch),
                            Some("LastName") => author_last.push_str(&ch),
                            Some("CollectiveName") => author_collective.push_str(&ch),
                            _ => {}
                        }
                    } else if stack.iter().any(|t| t == "Journal")
                        && stack.last().map(String::as_str) == Some("Title")
                    {
                        article.journal.push_str(&ch);
                    }
                }
            }
            Ok(Event::End(e)) => {
                let tag = String::from_utf8_lossy(e.name().as_ref()).into_owned();
                if tag == "AbstractText" {
                    let trimmed = abstract_buf.trim();
                    if !trimmed.is_empty() {
                        match abstract_label.take() {
                            Some(label) if !label.eq_ignore_ascii_case("unlabelled") => {
                                abstract_sections.push(format!("{label}: {trimmed}"));
                            }
                            _ => abstract_sections.push(trimmed.to_string()),
                        }
                    }
                    in_abstract_section = false;
                } else if tag == "Author" {
                    if let Some(article) = current.as_mut() {
                        if !author_collective.trim().is_empty() {
                            article.authors.push(author_collective.trim().to_string());
                        } else if !author_last.trim().is_empty() {
                            let name = if !author_fore.trim().is_empty() {
                                format!("{} {}", author_fore.trim(), author_last.trim())
                            } else {
                                author_last.trim().to_string()
                            };
                            article.authors.push(name);
                        }
                    }
                    in_author = false;
                } else if tag == "ArticleId" {
                    current_article_id_type = None;
                } else if tag == "ELocationID" {
                    current_elocation_id_type = None;
                } else if tag == "PubmedArticle"
                    && let Some(mut article) = current.take()
                {
                    article.title = article.title.trim().to_string();
                    article.journal = article.journal.trim().to_string();
                    article.abstract_text = abstract_sections.join("\n\n");
                    article.publication_date = format_pubmed_date(&pub_year, &pub_month, &pub_day);
                    if !article.pmid.is_empty() {
                        articles.push(article);
                    }
                }
                stack.pop();
            }
            Ok(Event::Eof) => break,
            Err(err) => {
                return Err(LiteratureToolError::XmlParse(format!(
                    "XML error at position {}: {err}",
                    reader.error_position()
                )));
            }
            _ => {}
        }
        buf.clear();
    }

    Ok(articles)
}

fn format_pubmed_date(year: &str, month: &str, day: &str) -> Option<String> {
    if year.is_empty() {
        return None;
    }
    const MONTHS: [&str; 12] = [
        "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
    ];
    let parsed_month = if month.is_empty() {
        None
    } else {
        let lower = month.to_ascii_lowercase();
        match lower.parse::<u32>() {
            Ok(n) if (1..=12).contains(&n) => Some(n),
            _ => MONTHS
                .iter()
                .position(|name| lower.starts_with(name))
                .map(|i| i as u32 + 1),
        }
    };
    let parsed_day = day.parse::<u32>().ok().filter(|d| (1..=31).contains(d));
    Some(match (parsed_month, parsed_day) {
        (Some(m), Some(d)) => format!("{year}-{m:02}-{d:02}"),
        (Some(m), None) => format!("{year}-{m:02}"),
        _ => year.to_string(),
    })
}

async fn fetch_pubmed_articles(
    client: &reqwest::Client,
    cfg: &LiteratureClientConfig,
    pmids: &[String],
) -> Result<Vec<PubmedArticle>, LiteratureToolError> {
    if pmids.is_empty() {
        return Ok(Vec::new());
    }
    let mut url = reqwest::Url::parse(&format!("{}/efetch.fcgi", cfg.pubmed_api_url))
        .map_err(|e| LiteratureToolError::InvalidArgs(format!("Invalid PubMed URL: {e}")))?;
    url.query_pairs_mut()
        .append_pair("db", "pubmed")
        .append_pair("id", &pmids.join(","))
        .append_pair("retmode", "xml")
        .append_pair("tool", "ai_agent")
        .append_pair("email", &cfg.ncbi_email);

    let resp = get_with_retry(client, "PubMed", url.as_str(), None).await?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(LiteratureToolError::Api {
            source_name: "pubmed".to_string(),
            status: status.as_u16(),
            body,
        });
    }
    let xml = resp.text().await?;
    parse_pubmed_xml(&xml)
}

async fn discover_pubmed(
    client: &reqwest::Client,
    cfg: &LiteratureClientConfig,
    query: &str,
    published_after: Option<&str>,
    published_before: Option<&str>,
    prioritize: &str,
    limit: u32,
) -> Result<(Vec<LiteratureHit>, Vec<String>), LiteratureToolError> {
    let fetch_limit = if matches!(prioritize, "recency" | "historical") {
        limit.saturating_mul(4).max(50)
    } else {
        limit
    };
    let mut url = reqwest::Url::parse(&format!("{}/esearch.fcgi", cfg.pubmed_api_url))
        .map_err(|e| LiteratureToolError::InvalidArgs(format!("Invalid PubMed URL: {e}")))?;
    {
        let mut params = url.query_pairs_mut();
        params.append_pair("db", "pubmed");
        params.append_pair("term", query);
        params.append_pair("retmode", "json");
        params.append_pair("retmax", &fetch_limit.clamp(1, 200).to_string());
        params.append_pair("sort", "relevance");
        params.append_pair("tool", "ai_agent");
        params.append_pair("email", &cfg.ncbi_email);
        if published_after.is_some() || published_before.is_some() {
            let bound = |date: Option<&str>, fallback: &str| {
                date.map_or_else(|| fallback.to_string(), |d| d.replace('-', "/"))
            };
            params.append_pair("datetype", "pdat");
            params.append_pair("mindate", &bound(published_after, "1000/01/01"));
            params.append_pair("maxdate", &bound(published_before, "3000/12/31"));
        }
    }

    #[derive(Deserialize, Default)]
    struct ErrorList {
        #[serde(default)]
        phrasesnotfound: Vec<String>,
        #[serde(default)]
        fieldsnotfound: Vec<String>,
    }
    #[derive(Deserialize, Default)]
    struct WarningList {
        #[serde(default)]
        quotedphrasesnotfound: Vec<String>,
        #[serde(default)]
        phrasesignored: Vec<String>,
    }
    #[derive(Deserialize)]
    struct SearchResult {
        #[serde(default)]
        idlist: Vec<String>,
        #[serde(rename = "ERROR")]
        error: Option<String>,
        #[serde(default)]
        errorlist: ErrorList,
        #[serde(default)]
        warninglist: WarningList,
    }
    #[derive(Deserialize)]
    struct SearchResponse {
        esearchresult: SearchResult,
    }

    let resp = get_with_retry(client, "PubMed", url.as_str(), None).await?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(LiteratureToolError::Api {
            source_name: "pubmed".to_string(),
            status: status.as_u16(),
            body,
        });
    }

    let result = resp.json::<SearchResponse>().await?.esearchresult;
    if let Some(error) = result.error {
        return Err(LiteratureToolError::Api {
            source_name: "pubmed".to_string(),
            status: 400,
            body: error,
        });
    }

    let warnings: Vec<String> = [
        ("phrases not found", &result.errorlist.phrasesnotfound),
        ("fields not found", &result.errorlist.fieldsnotfound),
        (
            "quoted phrases not found",
            &result.warninglist.quotedphrasesnotfound,
        ),
        ("phrases ignored", &result.warninglist.phrasesignored),
    ]
    .into_iter()
    .filter(|(_, terms)| !terms.is_empty())
    .map(|(kind, terms)| format!("PubMed {kind}: {}", terms.join(", ")))
    .collect();

    if result.idlist.is_empty() {
        return Ok((Vec::new(), warnings));
    }

    let mut articles = fetch_pubmed_articles(client, cfg, &result.idlist).await?;
    match prioritize {
        "recency" => {
            articles.sort_by(|a, b| compare_dates(&a.publication_date, &b.publication_date, true))
        }
        "historical" => {
            articles.sort_by(|a, b| compare_dates(&a.publication_date, &b.publication_date, false))
        }
        _ => {}
    }

    let hits = articles
        .into_iter()
        .take(limit as usize)
        .map(|a| LiteratureHit {
            source: "pubmed".to_string(),
            url: format!("https://pubmed.ncbi.nlm.nih.gov/{}/", a.pmid),
            id: a.pmid,
            title: a.title,
            abstract_text: a.abstract_text,
            publication_date: a.publication_date,
            doi: a.doi,
            votes: None,
            citations: None,
            snippets: Vec::new(),
        })
        .collect();

    Ok((hits, warnings))
}

fn resolve_discovery_sources(raw: Option<&[String]>) -> Result<Vec<String>, LiteratureToolError> {
    let items: Vec<String> = raw
        .unwrap_or(&[])
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();

    if items.is_empty() || items.iter().any(|s| s == "auto") {
        return Ok(vec![
            "alphaxiv_keyword".to_string(),
            "alphaxiv_embedding".to_string(),
            "openalex".to_string(),
        ]);
    }

    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for item in items {
        let canonical = match item.as_str() {
            "alphaxiv" | "alphaxiv_keyword" | "keyword" => "alphaxiv_keyword",
            "alphaxiv_embedding" | "embedding" => "alphaxiv_embedding",
            "openalex" => "openalex",
            "biorxiv" => "biorxiv",
            "pubmed" => "pubmed",
            other => {
                return Err(LiteratureToolError::InvalidArgs(format!(
                    "Unsupported literature source '{other}'. Allowed: auto, alphaxiv_keyword, alphaxiv_embedding, openalex, biorxiv, pubmed."
                )));
            }
        };
        if seen.insert(canonical.to_string()) {
            out.push(canonical.to_string());
        }
    }
    Ok(out)
}

/// Rig tool for discovering scientific papers across keyless scholarly APIs.
#[derive(Clone)]
pub struct PaperDiscoverTool {
    client: reqwest::Client,
    config: LiteratureClientConfig,
    evidence_ledger: Option<EvidenceLedger>,
}

impl PaperDiscoverTool {
    pub fn new(config: LiteratureClientConfig) -> Self {
        Self::new_with_client(config, build_tool_http_client("Literature"))
    }

    pub fn new_with_client(config: LiteratureClientConfig, client: reqwest::Client) -> Self {
        Self {
            client,
            config,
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

impl PortableTool for PaperDiscoverTool {
    const NAME: &'static str = "paper_discover";
    type Args = PaperDiscoverArgs;
    type Output = PaperDiscoverOutput;
    type Error = LiteratureToolError;

    fn description(&self) -> String {
        "Discover scientific papers across keyless scholarly sources (alphaXiv keyword/full-text & semantic search, OpenAlex, bioRxiv, PubMed). \
         Returns normalized metadata, canonical URLs, abstracts, snippets, and citation/vote counts. \
         Always call paper_read on load-bearing candidate IDs before making claim-level citations."
            .to_string()
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Scientific search query in the user's terms."
                },
                "sources": {
                    "type": "array",
                    "items": { "type": "string" },
                    "description": "Sources to query: ['auto'] (default: alphaxiv_keyword + alphaxiv_embedding + openalex), or subset of ['alphaxiv_keyword', 'alphaxiv_embedding', 'openalex', 'biorxiv', 'pubmed']."
                },
                "published_after": {
                    "type": "string",
                    "description": "Optional inclusive start date filter (YYYY-MM-DD)."
                },
                "published_before": {
                    "type": "string",
                    "description": "Optional inclusive end date filter (YYYY-MM-DD)."
                },
                "prioritize": {
                    "type": "string",
                    "enum": ["default", "recency", "historical", "popular"],
                    "description": "Ranking priority (default: 'default')."
                },
                "limit": {
                    "type": "integer",
                    "description": "Maximum deduplicated results to return (default: 10, max: 25)."
                }
            },
            "required": ["query"]
        })
    }

    fn map_error(&self, error: Self::Error) -> ToolExecutionError {
        map_literature_error(error)
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let query = args.query.trim().to_string();
        if query.is_empty() {
            return Err(LiteratureToolError::InvalidArgs(
                "query must not be empty".to_string(),
            ));
        }

        let sources = resolve_discovery_sources(args.sources.as_deref())?;
        let prioritize = args
            .prioritize
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("default")
            .to_ascii_lowercase();
        if !matches!(
            prioritize.as_str(),
            "default" | "recency" | "historical" | "popular"
        ) {
            return Err(LiteratureToolError::InvalidArgs(format!(
                "Invalid prioritize '{prioritize}'. Allowed: default, recency, historical, popular."
            )));
        }
        let limit = args.limit.unwrap_or(10).clamp(1, 25);
        let after = clean_opt(args.published_after.as_deref());
        let before = clean_opt(args.published_before.as_deref());

        let mut join_set = JoinSet::new();
        for source in &sources {
            let client = self.client.clone();
            let cfg = self.config.clone();
            let q = query.clone();
            let after_c = after.clone();
            let before_c = before.clone();
            let prio = prioritize.clone();
            let src = source.clone();
            join_set.spawn(async move {
                let res: Result<(Vec<LiteratureHit>, Vec<String>), LiteratureToolError> =
                    match src.as_str() {
                        "alphaxiv_keyword" => discover_alphaxiv(
                            &client,
                            &cfg,
                            "keyword",
                            &q,
                            after_c.as_deref(),
                            before_c.as_deref(),
                            &prio,
                        )
                        .await
                        .map(|h| (h, Vec::new())),
                        "alphaxiv_embedding" => discover_alphaxiv(
                            &client,
                            &cfg,
                            "embedding",
                            &q,
                            after_c.as_deref(),
                            before_c.as_deref(),
                            &prio,
                        )
                        .await
                        .map(|h| (h, Vec::new())),
                        "openalex" => discover_openalex(
                            &client,
                            &cfg,
                            &q,
                            false,
                            after_c.as_deref(),
                            before_c.as_deref(),
                            &prio,
                            limit,
                        )
                        .await
                        .map(|h| (h, Vec::new())),
                        "biorxiv" => discover_openalex(
                            &client,
                            &cfg,
                            &q,
                            true,
                            after_c.as_deref(),
                            before_c.as_deref(),
                            &prio,
                            limit,
                        )
                        .await
                        .map(|h| (h, Vec::new())),
                        "pubmed" => {
                            discover_pubmed(
                                &client,
                                &cfg,
                                &q,
                                after_c.as_deref(),
                                before_c.as_deref(),
                                &prio,
                                limit,
                            )
                            .await
                        }
                        _ => unreachable!(),
                    };
                (src, res)
            });
        }

        let mut all_hits = Vec::new();
        let mut warnings = Vec::new();
        let mut any_ok = false;
        let mut last_err = None;

        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok((_src, Ok((hits, src_warnings)))) => {
                    any_ok = true;
                    all_hits.extend(hits);
                    warnings.extend(src_warnings);
                }
                Ok((src, Err(err))) => {
                    warnings.push(format!("Source '{src}' failed: {err}"));
                    last_err = Some(err);
                }
                Err(join_err) => {
                    warnings.push(format!("Literature task panicked: {join_err}"));
                }
            }
        }

        if !any_ok && let Some(err) = last_err {
            return Err(err);
        }

        let mut results = deduplicate_literature_hits(all_hits);
        results.truncate(limit as usize);

        if let Some(ref ledger) = self.evidence_ledger {
            ledger.record_query(Self::NAME, &query, results.len());
            for hit in &results {
                if !hit.url.is_empty() {
                    ledger.record_discovered_url(&hit.url);
                }
                if !hit.id.is_empty() {
                    ledger.record_discovered_id(&hit.id);
                }
                if let Some(ref doi) = hit.doi {
                    ledger.record_discovered_id(doi);
                }
            }
        }

        Ok(PaperDiscoverOutput {
            query,
            sources_queried: sources,
            results,
            warnings,
        })
    }
}

fn detect_paper_source(input: &str, explicit_source: Option<&str>) -> (&'static str, String) {
    let trimmed = input.trim();
    if let Some(src) = explicit_source.map(|s| s.trim().to_ascii_lowercase()) {
        match src.as_str() {
            "alphaxiv" | "arxiv" => {
                return ("alphaxiv", extract_paper_id_from_url(trimmed).to_string());
            }
            "biorxiv" => return ("biorxiv", strip_doi_prefix(trimmed).to_string()),
            "openalex" => return ("openalex", strip_doi_prefix(trimmed).to_string()),
            "pubmed" => return ("pubmed", extract_pmid(trimmed)),
            _ => {}
        }
    }

    let lower = trimmed.to_ascii_lowercase();
    if lower.contains("pubmed.ncbi.nlm.nih.gov/") {
        return ("pubmed", extract_pmid(trimmed));
    }
    if lower.contains("arxiv.org/") || lower.contains("alphaxiv.org/") {
        return ("alphaxiv", extract_paper_id_from_url(trimmed).to_string());
    }
    let bare_doi = strip_doi_prefix(trimmed);
    if bare_doi.starts_with("10.1101/") {
        return ("biorxiv", bare_doi.to_string());
    }
    if bare_doi.starts_with("10.") {
        return ("openalex", bare_doi.to_string());
    }
    let oa = strip_openalex_prefix(trimmed);
    if oa.starts_with('W') && oa.len() > 2 && oa[1..].bytes().all(|b| b.is_ascii_digit()) {
        return ("openalex", oa.to_string());
    }
    if trimmed.bytes().all(|b| b.is_ascii_digit()) && !trimmed.is_empty() {
        return ("pubmed", trimmed.to_string());
    }
    ("alphaxiv", versionless_paper_id(trimmed).to_string())
}

fn extract_paper_id_from_url(input: &str) -> &str {
    let no_query = input.split(['?', '#']).next().unwrap_or(input);
    let stripped = no_query
        .trim_end_matches('/')
        .trim_end_matches(".pdf")
        .trim_end_matches(".md");
    for marker in ["/abs/", "/pdf/", "/overview/"] {
        if let Some(pos) = stripped.find(marker) {
            return versionless_paper_id(&stripped[pos + marker.len()..]);
        }
    }
    versionless_paper_id(stripped)
}

fn extract_pmid(input: &str) -> String {
    let no_query = input.split(['?', '#']).next().unwrap_or(input);
    no_query
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(input)
        .to_string()
}

/// Rig tool for reading a specific paper's structured overview, abstract, or full text.
#[derive(Clone)]
pub struct PaperReadTool {
    client: reqwest::Client,
    config: LiteratureClientConfig,
    evidence_ledger: Option<EvidenceLedger>,
}

impl PaperReadTool {
    pub fn new(config: LiteratureClientConfig) -> Self {
        Self::new_with_client(config, build_tool_http_client("Literature"))
    }

    pub fn new_with_client(config: LiteratureClientConfig, client: reqwest::Client) -> Self {
        Self {
            client,
            config,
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

    async fn fetch_alphaxiv_md(
        &self,
        kind: &str,
        paper_id: &str,
    ) -> Result<Option<String>, LiteratureToolError> {
        let url = format!("{}/{kind}/{paper_id}.md", self.config.alphaxiv_web_url);
        let resp = get_with_retry(&self.client, "alphaXiv", &url, None).await?;
        if resp.status().as_u16() == 404 {
            return Ok(None);
        }
        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return Err(LiteratureToolError::Api {
                source_name: "alphaxiv".to_string(),
                status,
                body,
            });
        }
        Ok(Some(resp.text().await?))
    }

    async fn fetch_alphaxiv_github(&self, paper_id: &str) -> Option<String> {
        let v3_url = format!(
            "{}/papers/v3/{}",
            self.config.alphaxiv_api_url,
            urlencoding::encode(paper_id)
        );
        let resp = get_with_retry(&self.client, "alphaXiv", &v3_url, None)
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct PaperMeta {
            group_id: Option<String>,
        }
        let meta = resp.json::<PaperMeta>().await.ok()?;
        let group_id = meta.group_id.filter(|g| !g.is_empty())?;
        let impls_url = format!(
            "{}/papers/v3/{}/implementations",
            self.config.alphaxiv_api_url,
            urlencoding::encode(&group_id)
        );
        let resp = get_with_retry(&self.client, "alphaXiv", &impls_url, None)
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        #[derive(Deserialize)]
        struct Resource {
            #[serde(rename = "type")]
            kind: Option<String>,
            url: Option<String>,
            #[serde(default)]
            stars: Option<i64>,
            #[serde(default)]
            source: Option<String>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Implementations {
            #[serde(default)]
            paper_resources: Vec<Resource>,
            #[serde(default)]
            alpha_xiv_implementations: Vec<Resource>,
        }
        let impls = resp.json::<Implementations>().await.ok()?;
        let is_gh = |r: &&Resource| {
            r.kind.as_deref() == Some("github") && r.url.as_deref().is_some_and(|u| !u.is_empty())
        };
        impls
            .paper_resources
            .iter()
            .filter(is_gh)
            .max_by_key(|r| (r.source.as_deref() == Some("author"), r.stars.unwrap_or(0)))
            .or_else(|| impls.alpha_xiv_implementations.iter().find(is_gh))
            .and_then(|r| r.url.clone())
    }

    async fn read_openalex(&self, id_or_doi: &str) -> Result<PaperReadOutput, LiteratureToolError> {
        let selector = if id_or_doi.starts_with("10.") {
            format!("doi:{id_or_doi}")
        } else {
            id_or_doi.to_string()
        };
        let mut url = format!("{}/works/{selector}", self.config.openalex_api_url);
        if let Some(ref mailto) = self.config.openalex_mailto {
            url.push_str(&format!("?mailto={}", urlencoding::encode(mailto)));
        }
        let resp = get_with_retry(
            &self.client,
            "OpenAlex",
            &url,
            self.config.openalex_api_key.as_deref(),
        )
        .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(LiteratureToolError::Api {
                source_name: "openalex".to_string(),
                status: status.as_u16(),
                body,
            });
        }
        let work: OpenAlexWork = resp.json().await?;
        let canonical_url = if let Some(doi) = work.doi_bare() {
            format!("https://doi.org/{doi}")
        } else if let Some(wid) = work.work_id() {
            format!("https://openalex.org/{wid}")
        } else {
            url
        };
        let content = work.abstract_text();
        Ok(PaperReadOutput {
            source: "openalex".to_string(),
            paper_id: work
                .doi_bare()
                .or_else(|| work.work_id())
                .unwrap_or_else(|| id_or_doi.to_string()),
            url: canonical_url,
            title: work.title.clone(),
            authors: work.authors(),
            publication_date: work.publication_date,
            github_url: None,
            is_full_text: false,
            truncated: false,
            content,
        })
    }
}

impl PortableTool for PaperReadTool {
    const NAME: &'static str = "paper_read";
    type Args = PaperReadArgs;
    type Output = PaperReadOutput;
    type Error = LiteratureToolError;

    fn description(&self) -> String {
        "Read a selected scientific paper by ID or URL (arXiv/alphaXiv ID, DOI, bioRxiv DOI, OpenAlex W-ID, or PubMed PMID). \
         For alphaXiv/arXiv papers, returns a compact structured report (or full text with full=true); automatically falls back to full text if no report exists."
            .to_string()
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "paper_id": {
                    "type": "string",
                    "description": "Paper identifier or URL (e.g. '2401.12345', '10.1101/2024.01.01.123456', 'W12345', or '38000000')."
                },
                "source": {
                    "type": "string",
                    "enum": ["alphaxiv", "openalex", "biorxiv", "pubmed"],
                    "description": "Optional explicit source override."
                },
                "full": {
                    "type": "boolean",
                    "description": "If true, request full extracted text instead of the overview report (default: false)."
                },
                "max_characters": {
                    "type": "integer",
                    "description": "Maximum characters of content to return (default: 16000, max: 40000)."
                }
            },
            "required": ["paper_id"]
        })
    }

    fn map_error(&self, error: Self::Error) -> ToolExecutionError {
        map_literature_error(error)
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let raw_id = args.paper_id.trim();
        if raw_id.is_empty() {
            return Err(LiteratureToolError::InvalidArgs(
                "paper_id must not be empty".to_string(),
            ));
        }
        if raw_id.split('/').any(|seg| seg == "." || seg == "..") {
            return Err(LiteratureToolError::InvalidArgs(format!(
                "Invalid paper_id '{raw_id}'"
            )));
        }

        let max_chars = args
            .max_characters
            .unwrap_or(DEFAULT_MAX_READ_CHARS)
            .clamp(500, 40_000);
        let want_full = args.full.unwrap_or(false);
        let (source, id) = detect_paper_source(raw_id, args.source.as_deref());

        let mut output = match source {
            "alphaxiv" => {
                let (text, is_full_text) = if want_full {
                    let md = self.fetch_alphaxiv_md("abs", &id).await?.ok_or_else(|| {
                        LiteratureToolError::Api {
                            source_name: "alphaxiv".to_string(),
                            status: 404,
                            body: format!("Paper '{id}' full text not found"),
                        }
                    })?;
                    (md, true)
                } else if let Some(overview) = self.fetch_alphaxiv_md("overview", &id).await? {
                    (overview, false)
                } else if let Some(full_md) = self.fetch_alphaxiv_md("abs", &id).await? {
                    (full_md, true)
                } else {
                    return Err(LiteratureToolError::Api {
                        source_name: "alphaxiv".to_string(),
                        status: 404,
                        body: format!("Paper '{id}' not found on alphaXiv"),
                    });
                };
                let github_url = self.fetch_alphaxiv_github(&id).await;
                PaperReadOutput {
                    source: "alphaxiv".to_string(),
                    url: format!("{}/abs/{}", self.config.alphaxiv_web_url, id),
                    paper_id: id,
                    title: None,
                    authors: Vec::new(),
                    publication_date: None,
                    github_url,
                    is_full_text,
                    truncated: false,
                    content: text,
                }
            }
            "biorxiv" => {
                let url = format!(
                    "{}/details/biorxiv/{}/na/json",
                    self.config.biorxiv_api_url, id
                );
                let resp = get_with_retry(&self.client, "bioRxiv", &url, None).await?;
                if resp.status().as_u16() == 404 {
                    self.read_openalex(&id).await?
                } else if !resp.status().is_success() {
                    let status = resp.status().as_u16();
                    let body = resp.text().await.unwrap_or_default();
                    return Err(LiteratureToolError::Api {
                        source_name: "biorxiv".to_string(),
                        status,
                        body,
                    });
                } else {
                    #[derive(Deserialize)]
                    struct Detail {
                        #[serde(default)]
                        doi: String,
                        #[serde(default)]
                        title: String,
                        #[serde(default)]
                        authors: String,
                        #[serde(rename = "abstract", default)]
                        abstract_: String,
                        #[serde(default)]
                        date: String,
                    }
                    #[derive(Deserialize)]
                    struct Resp {
                        #[serde(default)]
                        collection: Vec<Detail>,
                    }
                    match resp.json::<Resp>().await?.collection.into_iter().last() {
                        Some(d) => PaperReadOutput {
                            source: "biorxiv".to_string(),
                            url: format!("https://doi.org/{}", d.doi),
                            paper_id: d.doi,
                            title: Some(d.title),
                            authors: d
                                .authors
                                .split(';')
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(ToString::to_string)
                                .collect(),
                            publication_date: (!d.date.is_empty()).then_some(d.date),
                            github_url: None,
                            is_full_text: false,
                            truncated: false,
                            content: d.abstract_,
                        },
                        None => self.read_openalex(&id).await?,
                    }
                }
            }
            "pubmed" => {
                let articles =
                    fetch_pubmed_articles(&self.client, &self.config, std::slice::from_ref(&id))
                        .await?;
                let article =
                    articles
                        .into_iter()
                        .next()
                        .ok_or_else(|| LiteratureToolError::Api {
                            source_name: "pubmed".to_string(),
                            status: 404,
                            body: format!("PubMed article '{id}' not found"),
                        })?;
                PaperReadOutput {
                    source: "pubmed".to_string(),
                    url: format!("https://pubmed.ncbi.nlm.nih.gov/{}/", article.pmid),
                    paper_id: article.pmid,
                    title: Some(article.title),
                    authors: article.authors,
                    publication_date: article.publication_date,
                    github_url: None,
                    is_full_text: false,
                    truncated: false,
                    content: article.abstract_text,
                }
            }
            _ => self.read_openalex(&id).await?,
        };

        let (content, truncated) = truncate_utf8_chars(&output.content, max_chars);
        output.content = content;
        output.truncated = truncated;

        if let Some(ref ledger) = self.evidence_ledger {
            ledger.record_read_url(&output.url);
            ledger.record_read_id(&output.paper_id);
        }

        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn spawn_lit_mock(
        expected: usize,
        handler: impl Fn(usize, &str) -> (u16, String, &'static str) + Send + 'static,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut reqs = Vec::with_capacity(expected);
            for idx in 0..expected {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let (status, body, content_type) = handler(idx, &req);
                reqs.push(req);
                let reason = match status {
                    200 => "OK",
                    404 => "Not Found",
                    _ => "Error",
                };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(resp.as_bytes()).await.unwrap();
            }
            reqs
        });
        (addr, handle)
    }

    #[test]
    fn test_acronym_split_heuristic() {
        assert_eq!(
            extract_acronym_query("efficient LoRA fine-tuning for LLM agents"),
            Some("LoRA LLM".to_string())
        );
        assert_eq!(extract_acronym_query("RAG"), None);
        assert_eq!(extract_acronym_query("sparse attention transformers"), None);
        assert_eq!(
            extract_acronym_query("compare DPO and GRPO alignment"),
            Some("DPO GRPO".to_string())
        );
    }

    #[test]
    fn test_reconstruct_openalex_abstract_and_dedup() {
        let mut idx = HashMap::new();
        idx.insert("Hello".to_string(), vec![0]);
        idx.insert("world".to_string(), vec![1]);
        idx.insert("agents".to_string(), vec![2]);
        assert_eq!(reconstruct_openalex_abstract(&idx), "Hello world agents");

        let hits = vec![
            LiteratureHit {
                source: "openalex".to_string(),
                id: "W123".to_string(),
                url: "https://openalex.org/W123".to_string(),
                title: "Scaling Test-Time Compute Efficiently".to_string(),
                citations: Some(42),
                ..Default::default()
            },
            LiteratureHit {
                source: "alphaxiv".to_string(),
                id: "2408.03314v1".to_string(),
                url: "https://www.alphaxiv.org/abs/2408.03314".to_string(),
                title: "Scaling Test-Time Compute Efficiently".to_string(),
                votes: Some(99),
                ..Default::default()
            },
        ];
        let deduped = deduplicate_literature_hits(hits);
        assert_eq!(deduped.len(), 1);
        assert_eq!(deduped[0].source, "alphaxiv");
        assert_eq!(deduped[0].citations, Some(42));
        assert_eq!(deduped[0].votes, Some(99));
    }

    #[test]
    fn test_parse_pubmed_xml() {
        let xml = r#"
        <PubmedArticleSet>
          <PubmedArticle>
            <MedlineCitation>
              <PMID>39001234</PMID>
              <Article>
                <Journal><Title>Nature Medicine</Title></Journal>
                <ArticleTitle>Example Clinical Study</ArticleTitle>
                <Abstract>
                  <AbstractText Label="BACKGROUND">Some context.</AbstractText>
                  <AbstractText Label="RESULTS">Strong outcome.</AbstractText>
                </Abstract>
                <AuthorList>
                  <Author><LastName>Doe</LastName><ForeName>Jane</ForeName></Author>
                  <Author><CollectiveName>Alpha Consortium</CollectiveName></Author>
                </AuthorList>
                <ELocationID EIdType="doi">10.1038/s41591-025-00001-1</ELocationID>
              </Article>
              <PubDate><Year>2025</Year><Month>Mar</Month><Day>7</Day></PubDate>
            </MedlineCitation>
          </PubmedArticle>
        </PubmedArticleSet>"#;
        let articles = parse_pubmed_xml(xml).unwrap();
        assert_eq!(articles.len(), 1);
        let a = &articles[0];
        assert_eq!(a.pmid, "39001234");
        assert_eq!(a.title, "Example Clinical Study");
        assert_eq!(a.journal, "Nature Medicine");
        assert_eq!(a.doi.as_deref(), Some("10.1038/s41591-025-00001-1"));
        assert_eq!(a.authors, vec!["Jane Doe", "Alpha Consortium"]);
        assert_eq!(a.publication_date.as_deref(), Some("2025-03-07"));
        assert!(a.abstract_text.contains("BACKGROUND: Some context."));
        assert!(a.abstract_text.contains("RESULTS: Strong outcome."));
    }

    #[tokio::test]
    async fn test_paper_discover_acronym_split_and_ledger() {
        let (addr, server) = spawn_lit_mock(2, |_idx, req| {
            let body = if req.contains("q=DPO") && !req.contains("alignment") {
                r#"[{"paperId":"2305.18290v2","title":"Direct Preference Optimization","abstract":"DPO paper","votes":150,"snippets":[{"pageNumber":1,"snippet":"DPO"}]}]"#
            } else {
                r#"[{"paperId":"2401.00001v1","title":"Alignment Study","abstract":"Study","votes":10,"snippets":[]}]"#
            };
            (200, body.to_string(), "application/json")
        })
        .await;

        let cfg = LiteratureClientConfig {
            alphaxiv_api_url: format!("http://{addr}"),
            alphaxiv_web_url: format!("http://{addr}"),
            ..Default::default()
        };
        let ledger = EvidenceLedger::new();
        let tool = PaperDiscoverTool::new(cfg).with_evidence_ledger(ledger.clone());
        let out = tool
            .call(PaperDiscoverArgs {
                query: "DPO alignment methods".to_string(),
                sources: Some(vec!["alphaxiv_keyword".to_string()]),
                published_after: None,
                published_before: None,
                prioritize: None,
                limit: Some(10),
            })
            .await
            .unwrap();

        assert_eq!(out.results.len(), 2);
        assert!(ledger.is_url_observed("https://arxiv.org/abs/2305.18290"));
        assert!(ledger.is_url_observed("2401.00001"));
        let reqs = server.await.unwrap();
        assert_eq!(reqs.len(), 2);
    }

    #[tokio::test]
    async fn test_paper_read_overview_fallback_to_full_and_github() {
        let (addr, server) = spawn_lit_mock(4, |_idx, req| {
            let line = req.lines().next().unwrap_or_default();
            if line.contains("/overview/2401.12345.md") {
                (404, "not found".to_string(), "text/plain")
            } else if line.contains("/abs/2401.12345.md") {
                (200, "# Full Paper Text\nHello!".to_string(), "text/markdown")
            } else if line.contains("/papers/v3/grp-1/implementations") {
                (
                    200,
                    r#"{"paperResources":[{"type":"github","url":"https://github.com/org/repo","stars":500,"source":"author"}],"alphaXivImplementations":[]}"#.to_string(),
                    "application/json",
                )
            } else {
                (
                    200,
                    r#"{"groupId":"grp-1"}"#.to_string(),
                    "application/json",
                )
            }
        })
        .await;

        let cfg = LiteratureClientConfig {
            alphaxiv_api_url: format!("http://{addr}"),
            alphaxiv_web_url: format!("http://{addr}"),
            ..Default::default()
        };
        let ledger = EvidenceLedger::new();
        let tool = PaperReadTool::new(cfg).with_evidence_ledger(ledger.clone());
        let out = tool
            .call(PaperReadArgs {
                paper_id: "https://arxiv.org/abs/2401.12345v2".to_string(),
                source: None,
                full: Some(false),
                max_characters: None,
            })
            .await
            .unwrap();

        assert!(out.is_full_text);
        assert!(out.content.contains("Full Paper Text"));
        assert_eq!(
            out.github_url.as_deref(),
            Some("https://github.com/org/repo")
        );
        assert!(ledger.is_url_read("https://arxiv.org/pdf/2401.12345.pdf"));
        let _ = server.await.unwrap();
    }
}
