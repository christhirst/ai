use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

/// Metadata about a single search/discovery query executed during an agent run.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExecutedQuery {
    pub tool: String,
    pub query: String,
    pub result_count: usize,
}

/// Result of verifying a list of cited source strings against an [`EvidenceLedger`].
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct VerifiedSources {
    pub verified: Vec<String>,
    pub dropped: Vec<String>,
}

/// Aggregated audit result from verifying extracted structured records.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CitationAuditSummary {
    pub verified_urls: Vec<String>,
    pub dropped_urls: Vec<String>,
}

#[derive(Debug, Default)]
struct EvidenceState {
    discovered_canonical: HashSet<String>,
    read_canonical: HashSet<String>,
    raw_urls_ordered: Vec<String>,
    raw_urls_seen: HashSet<String>,
    queries: Vec<ExecutedQuery>,
    tool_calls_recorded: bool,
}

/// Thread-safe per-run ledger tracking URLs, paper IDs, and queries observed from tool calls.
///
/// Used to deterministically filter hallucinated citations when external search/literature
/// tools executed during a run, while leaving native-grounding-only runs untouched.
#[derive(Clone, Default, Debug)]
pub struct EvidenceLedger(Arc<Mutex<EvidenceState>>);

impl EvidenceLedger {
    /// Creates a new empty [`EvidenceLedger`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a search or discovery query invocation.
    pub fn record_query(&self, tool: &str, query: &str, result_count: usize) {
        if let Ok(mut guard) = self.0.lock() {
            guard.tool_calls_recorded = true;
            guard.queries.push(ExecutedQuery {
                tool: tool.to_string(),
                query: query.trim().to_string(),
                result_count,
            });
        }
    }

    /// Records a URL discovered in search/discovery tool output.
    pub fn record_discovered_url(&self, url: &str) {
        let trimmed = url.trim();
        if trimmed.is_empty() {
            return;
        }
        if let Ok(mut guard) = self.0.lock() {
            guard.tool_calls_recorded = true;
            for key in canonical_keys_for_ref(trimmed) {
                guard.discovered_canonical.insert(key);
            }
            if guard.raw_urls_seen.insert(trimmed.to_string()) {
                guard.raw_urls_ordered.push(trimmed.to_string());
            }
        }
    }

    /// Records a non-URL paper identifier (e.g. arXiv ID, DOI, OpenAlex ID, PMID).
    pub fn record_discovered_id(&self, id: &str) {
        let trimmed = id.trim();
        if trimmed.is_empty() {
            return;
        }
        if let Ok(mut guard) = self.0.lock() {
            guard.tool_calls_recorded = true;
            for key in canonical_keys_for_ref(trimmed) {
                guard.discovered_canonical.insert(key);
            }
        }
    }

    /// Records a URL whose full content was read via a content/extract/paper_read tool.
    pub fn record_read_url(&self, url: &str) {
        let trimmed = url.trim();
        if trimmed.is_empty() {
            return;
        }
        if let Ok(mut guard) = self.0.lock() {
            guard.tool_calls_recorded = true;
            for key in canonical_keys_for_ref(trimmed) {
                guard.read_canonical.insert(key.clone());
                guard.discovered_canonical.insert(key);
            }
            if guard.raw_urls_seen.insert(trimmed.to_string()) {
                guard.raw_urls_ordered.push(trimmed.to_string());
            }
        }
    }

    /// Records a non-URL paper identifier (e.g. arXiv ID, DOI, OpenAlex ID, PMID) whose content was read.
    pub fn record_read_id(&self, id: &str) {
        let trimmed = id.trim();
        if trimmed.is_empty() {
            return;
        }
        if let Ok(mut guard) = self.0.lock() {
            guard.tool_calls_recorded = true;
            for key in canonical_keys_for_ref(trimmed) {
                guard.read_canonical.insert(key.clone());
                guard.discovered_canonical.insert(key);
            }
        }
    }

    /// Returns `true` if at least one external tool call recorded evidence in this ledger.
    pub fn has_recorded_tool_calls(&self) -> bool {
        self.0
            .lock()
            .map(|g| g.tool_calls_recorded)
            .unwrap_or(false)
    }

    /// Returns `true` if the given URL or paper identifier was observed in any tool result.
    pub fn is_url_observed(&self, url_or_id: &str) -> bool {
        let keys = canonical_keys_for_ref(url_or_id);
        if keys.is_empty() {
            return false;
        }
        self.0
            .lock()
            .map(|g| {
                keys.iter()
                    .any(|k| g.discovered_canonical.contains(k) || g.read_canonical.contains(k))
            })
            .unwrap_or(false)
    }

    /// Returns `true` if the given URL or paper identifier had its full content read.
    pub fn is_url_read(&self, url_or_id: &str) -> bool {
        let keys = canonical_keys_for_ref(url_or_id);
        if keys.is_empty() {
            return false;
        }
        self.0
            .lock()
            .map(|g| keys.iter().any(|k| g.read_canonical.contains(k)))
            .unwrap_or(false)
    }

    /// Returns a snapshot of all raw URLs observed in insertion order.
    pub fn observed_urls_snapshot(&self) -> Vec<String> {
        self.0
            .lock()
            .map(|g| g.raw_urls_ordered.clone())
            .unwrap_or_default()
    }

    /// Returns a snapshot of all queries executed against external tools.
    pub fn queries_snapshot(&self) -> Vec<ExecutedQuery> {
        self.0.lock().map(|g| g.queries.clone()).unwrap_or_default()
    }

    /// Verifies a list of source citations against observed tool outputs.
    ///
    /// When no external tool calls were recorded (native-grounding-only runs), all sources are
    /// returned untouched in `verified` and `dropped` is empty.
    pub fn verify_sources(&self, sources: Vec<String>) -> VerifiedSources {
        if !self.has_recorded_tool_calls() {
            return VerifiedSources {
                verified: sources,
                dropped: Vec::new(),
            };
        }

        let mut verified = Vec::new();
        let mut dropped = Vec::new();
        let mut seen_verified = HashSet::new();
        let mut seen_dropped = HashSet::new();

        for raw in sources {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            if is_http_url(trimmed) || looks_like_paper_ref(trimmed) {
                if self.is_url_observed(trimmed) {
                    if seen_verified.insert(trimmed.to_string()) {
                        verified.push(trimmed.to_string());
                    }
                } else {
                    tracing::warn!(
                        url = %trimmed,
                        "EvidenceLedger: dropping unobserved citation URL not seen in tool output"
                    );
                    if seen_dropped.insert(trimmed.to_string()) {
                        dropped.push(trimmed.to_string());
                    }
                }
            } else if seen_verified.insert(trimmed.to_string()) {
                verified.push(trimmed.to_string());
            }
        }

        VerifiedSources { verified, dropped }
    }

    /// Audits `sources` and `source_urls` arrays and `url` / `source_url` fields on extracted JSON records.
    ///
    /// When no external tool calls were recorded (native-grounding-only runs), records are
    /// returned unmodified with an empty summary.
    pub fn verify_extracted_records(
        &self,
        records: &mut [serde_json::Value],
    ) -> CitationAuditSummary {
        if !self.has_recorded_tool_calls() {
            return CitationAuditSummary::default();
        }

        let mut verified_urls = Vec::new();
        let mut dropped_urls = Vec::new();
        let mut seen_verified = HashSet::new();
        let mut seen_dropped = HashSet::new();

        for record in records.iter_mut() {
            let Some(obj) = record.as_object_mut() else {
                continue;
            };

            for array_field in ["sources", "source_urls"] {
                if let Some(serde_json::Value::Array(arr)) = obj.get_mut(array_field) {
                    let raw_sources: Vec<String> = arr
                        .iter()
                        .filter_map(|v| v.as_str().map(ToString::to_string))
                        .collect();
                    let res = self.verify_sources(raw_sources);
                    for u in &res.verified {
                        if seen_verified.insert(u.clone()) {
                            verified_urls.push(u.clone());
                        }
                    }
                    for u in &res.dropped {
                        if seen_dropped.insert(u.clone()) {
                            dropped_urls.push(u.clone());
                        }
                    }
                    *arr = res
                        .verified
                        .into_iter()
                        .map(serde_json::Value::String)
                        .collect();
                }
            }

            for field in ["url", "source_url"] {
                let maybe_url = obj
                    .get(field)
                    .and_then(|v| v.as_str())
                    .map(|s| s.trim().to_string());
                if let Some(url) = maybe_url
                    && is_http_url(&url)
                {
                    if self.is_url_observed(&url) {
                        if seen_verified.insert(url.clone()) {
                            verified_urls.push(url);
                        }
                    } else {
                        tracing::warn!(
                            field = %field,
                            url = %url,
                            "EvidenceLedger: dropping unobserved URL from extracted record"
                        );
                        if seen_dropped.insert(url.clone()) {
                            dropped_urls.push(url);
                        }
                        obj.remove(field);
                    }
                }
            }
        }

        CitationAuditSummary {
            verified_urls,
            dropped_urls,
        }
    }
}

fn is_http_url(s: &str) -> bool {
    let lower = s.trim().to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

fn looks_like_paper_ref(s: &str) -> bool {
    let trimmed = s.trim();
    trimmed.starts_with("10.")
        || (trimmed.starts_with('W')
            && trimmed.len() > 2
            && trimmed[1..].bytes().all(|b| b.is_ascii_digit()))
}

fn strip_version_suffix(id: &str) -> &str {
    id.rfind('v')
        .filter(|&i| i > 0 && id.as_bytes()[i - 1] != b'-' && !id[i + 1..].is_empty())
        .filter(|&i| id[i + 1..].bytes().all(|c| c.is_ascii_digit()))
        .map_or(id, |i| &id[..i])
}

fn is_tracking_param(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    lower.starts_with("utm_") || matches!(lower.as_str(), "fbclid" | "gclid" | "ref")
}

/// Computes canonical lookup keys for a URL or scholarly identifier so equivalent forms match
/// (e.g. `https://arxiv.org/abs/2401.12345v2` matches `https://www.alphaxiv.org/pdf/2401.12345`).
pub fn canonical_keys_for_ref(raw: &str) -> Vec<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }

    let mut keys = Vec::new();

    if let Ok(parsed) = reqwest::Url::parse(trimmed)
        && matches!(parsed.scheme(), "http" | "https")
    {
        let host = parsed
            .host_str()
            .unwrap_or_default()
            .to_ascii_lowercase()
            .trim_start_matches("www.")
            .to_string();
        let path = parsed.path().trim_end_matches('/');

        // Filter tracking query params and sort remaining params deterministically.
        let mut kept_params: Vec<(String, String)> = parsed
            .query_pairs()
            .filter(|(k, _)| !is_tracking_param(k))
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        kept_params.sort();

        let query_suffix = if kept_params.is_empty() {
            String::new()
        } else {
            let encoded = kept_params
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join("&");
            format!("?{encoded}")
        };

        keys.push(format!("{host}{path}{query_suffix}"));

        // Normalize cross-provider paper URLs.
        if matches!(
            host.as_str(),
            "arxiv.org" | "export.arxiv.org" | "alphaxiv.org"
        ) {
            let paper_part = path
                .strip_prefix("/abs/")
                .or_else(|| path.strip_prefix("/pdf/"))
                .or_else(|| path.strip_prefix("/overview/"))
                .unwrap_or_default();
            let paper_part = paper_part
                .trim_end_matches(".pdf")
                .trim_end_matches(".md")
                .trim_matches('/');
            if !paper_part.is_empty() {
                keys.push(format!(
                    "arxiv:{}",
                    strip_version_suffix(paper_part).to_ascii_lowercase()
                ));
            }
        } else if host == "doi.org" || host == "dx.doi.org" {
            let doi = path.trim_start_matches('/').to_ascii_lowercase();
            if !doi.is_empty() {
                keys.push(format!("doi:{doi}"));
            }
        } else if host == "pubmed.ncbi.nlm.nih.gov" {
            let pmid = path.trim_matches('/');
            if !pmid.is_empty() && pmid.bytes().all(|b| b.is_ascii_digit()) {
                keys.push(format!("pmid:{pmid}"));
            }
        } else if host == "openalex.org" {
            let work = path.trim_matches('/').to_ascii_uppercase();
            if work.starts_with('W')
                && work.len() > 1
                && work[1..].bytes().all(|b| b.is_ascii_digit())
            {
                keys.push(format!("openalex:{work}"));
            }
        }
    } else {
        let lower = trimmed.to_ascii_lowercase();
        let bare_doi = lower.strip_prefix("doi:").unwrap_or(&lower).trim();
        if bare_doi.starts_with("10.") {
            keys.push(format!("doi:{bare_doi}"));
        } else if trimmed.bytes().all(|b| b.is_ascii_digit()) {
            keys.push(format!("pmid:{trimmed}"));
        } else if trimmed.starts_with('W')
            && trimmed.len() > 1
            && trimmed[1..].bytes().all(|b| b.is_ascii_digit())
        {
            keys.push(format!("openalex:{trimmed}"));
        } else {
            keys.push(format!(
                "arxiv:{}",
                strip_version_suffix(&lower).trim_end_matches(".pdf")
            ));
        }
        keys.push(lower);
    }

    keys
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_canonical_url_matching_and_tracking_strip() {
        let ledger = EvidenceLedger::new();
        ledger.record_discovered_url("https://www.Example.com/news/story/?utm_source=x&id=42");
        ledger.record_discovered_url("https://www.alphaxiv.org/abs/2401.12345v2");
        ledger.record_discovered_url("https://doi.org/10.1000/XYZ123");
        ledger.record_read_url("https://pubmed.ncbi.nlm.nih.gov/98765432/");

        assert!(ledger.is_url_observed("https://example.com/news/story?id=42&fbclid=abc"));
        assert!(ledger.is_url_observed("https://arxiv.org/pdf/2401.12345.pdf"));
        assert!(ledger.is_url_observed("https://arxiv.org/abs/2401.12345v1"));
        assert!(ledger.is_url_observed("10.1000/xyz123"));
        assert!(ledger.is_url_observed("https://pubmed.ncbi.nlm.nih.gov/98765432"));
        assert!(ledger.is_url_read("98765432"));
        assert!(!ledger.is_url_read("https://example.com/news/story?id=42"));
        assert!(!ledger.is_url_observed("https://example.com/hallucinated"));
    }

    #[test]
    fn test_verify_sources_passthrough_when_no_tool_calls() {
        let ledger = EvidenceLedger::new();
        let res = ledger.verify_sources(vec!["https://native-grounding.example/a".to_string()]);
        assert_eq!(res.verified, vec!["https://native-grounding.example/a"]);
        assert!(res.dropped.is_empty());
    }

    #[test]
    fn test_verify_sources_and_records_filter_unobserved_urls() {
        let ledger = EvidenceLedger::new();
        ledger.record_query("exa_search", "berlin report", 1);
        ledger.record_discovered_url("https://official.example/report");

        let checked = ledger.verify_sources(vec![
            "https://official.example/report".to_string(),
            "https://fake.example/invented".to_string(),
        ]);
        assert_eq!(checked.verified, vec!["https://official.example/report"]);
        assert_eq!(checked.dropped, vec!["https://fake.example/invented"]);

        let mut records = vec![
            serde_json::json!({
                "title": "Valid",
                "url": "https://official.example/report",
                "sources": ["https://official.example/report", "https://fake.example/s1"]
            }),
            serde_json::json!({
                "title": "Hallucinated URL",
                "url": "https://fake.example/record"
            }),
        ];

        let summary = ledger.verify_extracted_records(&mut records);
        assert_eq!(
            summary.verified_urls,
            vec!["https://official.example/report"]
        );
        assert_eq!(
            summary.dropped_urls,
            vec!["https://fake.example/s1", "https://fake.example/record"]
        );
        assert_eq!(
            records[0]["sources"],
            serde_json::json!(["https://official.example/report"])
        );
        assert!(records[1].get("url").is_none());
    }

    #[test]
    fn test_verify_extracted_records_filters_source_urls() {
        let ledger = EvidenceLedger::new();
        ledger.record_query("exa_search", "funding report", 1);
        ledger.record_discovered_url("https://official.example/primary");
        ledger.record_discovered_url("https://official.example/secondary");

        let mut records = vec![serde_json::json!({
            "title": "Funding Event",
            "sources": ["https://official.example/primary"],
            "source_urls": [
                "https://official.example/primary",
                "https://official.example/secondary",
                "https://fake.example/unobserved"
            ]
        })];

        let summary = ledger.verify_extracted_records(&mut records);
        assert_eq!(
            summary.verified_urls,
            vec![
                "https://official.example/primary",
                "https://official.example/secondary"
            ]
        );
        assert_eq!(
            summary.dropped_urls,
            vec!["https://fake.example/unobserved"]
        );
        assert_eq!(
            records[0]["source_urls"],
            serde_json::json!([
                "https://official.example/primary",
                "https://official.example/secondary"
            ])
        );
    }
}
