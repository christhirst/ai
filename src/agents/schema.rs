/// Builds a schema specification and example JSON template section for LLM extraction prompts.
pub fn build_schema_prompt_section(table_name: &str, fields: &[String]) -> String {
    if fields.is_empty() {
        return "Infer appropriate structured fields from the prompt and user request.".to_string();
    }

    let mut field_descriptions = Vec::new();
    let mut example_map = serde_json::Map::new();
    let mut defined_field_names = std::collections::HashSet::new();

    for f in fields {
        let (name, type_str, default_val) = parse_field_info(f);
        defined_field_names.insert(name.clone());
        let hint = semantic_hint_for_field(&name, &type_str);

        let mut desc = format!("- `{name}` (type: {type_str})");
        if let Some(def) = default_val {
            desc.push_str(&format!(" [default: {def}]"));
        }
        desc.push_str(&format!(": {hint}"));
        field_descriptions.push(desc);

        if let Some(val) = example_value_for_field(&name, &type_str) {
            example_map.insert(name, val);
        }
    }

    let example_json = serde_json::to_string_pretty(&serde_json::json!([example_map]))
        .unwrap_or_else(|_| "[]".to_string());

    let has_raw_text = defined_field_names.contains("raw_text");
    let has_title = defined_field_names.contains("title");
    let has_discovery_query = defined_field_names.contains("discovery_query");

    let mut rules = Vec::with_capacity(4);
    if has_raw_text && !has_title {
        rules.push(
            "ONLY use the exact keys defined above. Do NOT output keys like 'title' or 'incident_title'; place all headlines and incident summaries together into 'raw_text'.",
        );
    } else {
        rules.push("ONLY use the exact keys defined above.");
    }
    rules.push("Format all dates as 'YYYY-MM-DD' strings (e.g. \"2000-02-15\").");
    if has_discovery_query {
        rules.push("Store the exact boolean search string used in 'discovery_query'.");
    }
    rules.push("Do NOT wrap fields in nested objects or alter column names.");

    let rules_section = rules
        .iter()
        .enumerate()
        .map(|(idx, rule)| format!("{}. {rule}", idx + 1))
        .collect::<Vec<_>>()
        .join("\n");

    format!(
        "STRICT SCHEMA CONFORMANCE REQUIRED FOR TABLE '{table_name}':\n\
        The target database table is SCHEMAFULL. Every object in the returned JSON array MUST strictly use only the allowed keys listed below:\n\n\
        ALLOWED FIELD DEFINITIONS:\n\
        {}\n\n\
        EXAMPLE JSON STRUCTURE:\n\
        {}\n\n\
        CRITICAL RULES FOR FIELD MAPPING:\n\
        {rules_section}",
        field_descriptions.join("\n"),
        example_json
    )
}

/// Parses a formatted field descriptor string (e.g. `url (TYPE string DEFAULT '' PERMISSIONS FULL)`)
/// into `(field_name, field_type, optional_default)`.
pub fn parse_field_info(raw: &str) -> (String, String, Option<String>) {
    let name = if let Some(idx) = raw.find('(') {
        raw[..idx].trim().to_string()
    } else {
        raw.split_whitespace()
            .next()
            .unwrap_or(raw)
            .trim()
            .to_string()
    };

    let mut type_str = "string".to_string();
    let mut default_val = None;

    if let Some(start_paren) = raw.find('(') {
        let ddl = &raw[start_paren + 1..raw.rfind(')').unwrap_or(raw.len())];
        if let Some(type_idx) = ddl.find("TYPE ") {
            let rest = &ddl[type_idx + 5..];
            let after_type = if let Some(def_idx) = rest.find(" DEFAULT ") {
                let (t, rem) = rest.split_at(def_idx);
                let def_str = rem.trim_start_matches(" DEFAULT ");
                default_val = Some(
                    def_str
                        .split(" PERMISSIONS")
                        .next()
                        .unwrap_or(def_str)
                        .trim()
                        .to_string(),
                );
                t.trim()
            } else if let Some(perm_idx) = rest.find(" PERMISSIONS") {
                rest[..perm_idx].trim()
            } else {
                rest.trim()
            };
            type_str = after_type.to_string();
        }
    }

    (name, type_str, default_val)
}

/// Returns a concise semantic hint describing the expected content for a field.
pub fn semantic_hint_for_field(name: &str, type_str: &str) -> &'static str {
    match name {
        "url" | "link" => "Canonical URL link to the primary reporting news source or document",
        "discovery_query" | "query" => {
            "The exact boolean search query string used to discover this source document"
        }
        "raw_text" | "content" => {
            "Article headline/title and factual excerpt or quote describing the specific crime incident"
        }
        "incident_date" | "crime_date" | "date" => {
            "Date when the incident/crime occurred in ISO-8601 YYYY-MM-DD format"
        }
        "status" => "Initial processing lifecycle status; defaults to 'Pending'",
        "crime_id" => "Optional record pointer to parent crime record (omit or null if unlinked)",
        "fetched_at" => "Timestamp when retrieved (defaults to current time if omitted)",
        "verification_status" => {
            "Verification lifecycle status (e.g. 'unverified', 'verified', 'disputed', 'retracted', 'needs_review')"
        }
        "last_verified_at" => "ISO-8601 timestamp/date of the most recent verification check",
        "verification_dates" => {
            "Array of ISO-8601 timestamps/dates recording every verification check performed"
        }
        "verification_count" => "Total number of verification passes completed on this record",
        "verifications" => "Append-only array of structured verification audit entries",
        "credibility_score" => "Numeric credibility or confidence score between 0.0 and 1.0",
        "dedup_key" => "Deterministic lowercase normalized key used to deduplicate records",
        "topic" => "Short topic or category slug classifying this record",
        "sources" => "Array of verified source URLs or citation references supporting this record",
        "source_urls" => "Array of verified HTTP(S) source URLs supporting this record",
        "outcome" => "Reported outcome, resolution, or final result of the event or case",
        "conviction" => "Legal conviction or verdict details, if applicable",
        "punishment" => "Penalty, fine, prison sentence, or sanction imposed, if applicable",
        "amount_eur" => "Monetary amount in euros (EUR) as a numeric value",
        "recipient" => "Person, organization, or entity receiving the funds, benefit, or action",
        "donor" => "Person, organization, or entity providing the funds or donation",
        "party" => "Political party, organization, or affiliated group involved",
        "cause" => "Stated cause, motive, or underlying reason for the event or action",
        "location" => "City, region, country, or venue where the event occurred",
        "summary" => "Concise factual summary of the event, finding, or record",
        _ => {
            if type_str.contains("datetime") {
                "ISO-8601 date string (YYYY-MM-DD)"
            } else if type_str.contains("int") || type_str.contains("number") {
                "Numeric value"
            } else {
                "Factual data string"
            }
        }
    }
}

/// Returns an example JSON value matching the given field name and SurrealDB type.
pub fn example_value_for_field(name: &str, type_str: &str) -> Option<serde_json::Value> {
    match name {
        "url" => Some(serde_json::json!(
            "https://www.example-news.de/incident-report.html"
        )),
        "discovery_query" => Some(serde_json::json!("\"Berlin\" homicide site:spiegel.de")),
        "raw_text" => Some(serde_json::json!(
            "Headline: Factual summary and quotation describing the criminal incident..."
        )),
        "incident_date" => Some(serde_json::json!("2000-02-15")),
        "status" => Some(serde_json::json!("Pending")),
        "crime_id" => None,
        "fetched_at" => None,
        "verification_status" => Some(serde_json::json!("verified")),
        "last_verified_at" => Some(serde_json::json!("2026-01-15T12:00:00Z")),
        "verification_dates" => Some(serde_json::json!(["2026-01-15T12:00:00Z"])),
        "verification_count" => Some(serde_json::json!(1)),
        "verifications" => Some(serde_json::json!([{
            "verified_at": "2026-01-15T12:00:00Z",
            "verdict": "verified",
            "credibility_score": 0.9,
            "verifier_role": "fact_checker",
            "verifier_model": "example-model",
            "verifier_provider": "example-provider",
            "sources": ["https://www.example.org/source-report"],
            "unverified_sources": [],
            "notes": "Confirmed by primary source."
        }])),
        "credibility_score" => Some(serde_json::json!(0.85)),
        "dedup_key" => Some(serde_json::json!("topic-example-title-2026-01-15-berlin")),
        "topic" => Some(serde_json::json!("general")),
        "sources" => Some(serde_json::json!(["https://www.example.org/source-report"])),
        "source_urls" => Some(serde_json::json!(["https://www.example.org/source-report"])),
        "outcome" => Some(serde_json::json!("Resolved")),
        "conviction" => Some(serde_json::json!("Guilty")),
        "punishment" => Some(serde_json::json!("2 years probation")),
        "amount_eur" => Some(serde_json::json!(25000.0)),
        "recipient" => Some(serde_json::json!("Example Foundation")),
        "donor" => Some(serde_json::json!("Example Donor")),
        "party" => Some(serde_json::json!("Example Party")),
        "cause" => Some(serde_json::json!("Contract dispute")),
        "location" => Some(serde_json::json!("Berlin, Germany")),
        "summary" => Some(serde_json::json!(
            "Concise factual summary of the verified event."
        )),
        _ => {
            if type_str.contains("datetime") {
                Some(serde_json::json!("2000-02-15"))
            } else if type_str.contains("int") {
                Some(serde_json::json!(100))
            } else if type_str.contains("float") || type_str.contains("number") {
                Some(serde_json::json!(12.5))
            } else if type_str.contains("bool") {
                Some(serde_json::json!(true))
            } else {
                Some(serde_json::json!("example value"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_field_info_variations() {
        assert_eq!(
            parse_field_info("url (TYPE string PERMISSIONS FULL)"),
            ("url".to_string(), "string".to_string(), None)
        );
        assert_eq!(
            parse_field_info("status (TYPE string DEFAULT 'Pending' PERMISSIONS FULL)"),
            (
                "status".to_string(),
                "string".to_string(),
                Some("'Pending'".to_string())
            )
        );
        assert_eq!(
            parse_field_info("count"),
            ("count".to_string(), "string".to_string(), None)
        );
    }

    #[test]
    fn test_build_schema_prompt_section() {
        let empty = build_schema_prompt_section("articles", &[]);
        assert!(empty.contains("Infer appropriate structured fields"));

        let section = build_schema_prompt_section(
            "incident_source",
            &[
                "url (TYPE string)".to_string(),
                "incident_date (TYPE datetime)".to_string(),
                "status (TYPE string DEFAULT 'Pending')".to_string(),
            ],
        );
        assert!(section.contains("STRICT SCHEMA CONFORMANCE REQUIRED FOR TABLE 'incident_source'"));
        assert!(section.contains("- `url` (type: string)"));
        assert!(section.contains("[default: 'Pending']"));
        // Without `raw_text` or `discovery_query`, crime-specific rules must NOT be emitted
        assert!(!section.contains("Do NOT output keys like 'title'"));
        assert!(!section.contains("discovery_query"));
    }

    #[test]
    fn test_build_schema_prompt_section_non_crime_vs_crime_rules() {
        let non_crime = build_schema_prompt_section(
            "spd_corruption",
            &[
                "title (TYPE string)".to_string(),
                "year (TYPE int)".to_string(),
                "amount_eur (TYPE float)".to_string(),
                "summary (TYPE string)".to_string(),
                "source_url (TYPE string)".to_string(),
            ],
        );
        assert!(non_crime.contains("- `title` (type: string)"));
        assert!(!non_crime.contains("Do NOT output keys like 'title'"));
        assert!(!non_crime.contains("raw_text"));
        assert!(!non_crime.contains("discovery_query"));
        assert!(non_crime.contains("1. ONLY use the exact keys defined above."));
        assert!(non_crime.contains("2. Format all dates"));
        assert!(non_crime.contains("3. Do NOT wrap fields"));

        let crime = build_schema_prompt_section(
            "incident_source",
            &[
                "url (TYPE string)".to_string(),
                "raw_text (TYPE string)".to_string(),
                "discovery_query (TYPE string)".to_string(),
            ],
        );
        assert!(crime.contains("Do NOT output keys like 'title'"));
        assert!(crime.contains("Store the exact boolean search string used in 'discovery_query'."));

        // If a schema explicitly defines BOTH `raw_text` and `title`, do NOT forbid `title`.
        let both = build_schema_prompt_section(
            "articles",
            &[
                "title (TYPE string)".to_string(),
                "raw_text (TYPE string)".to_string(),
            ],
        );
        assert!(!both.contains("Do NOT output keys like 'title'"));
    }

    #[test]
    fn test_verification_and_topic_agnostic_hints_and_examples() {
        let fields = [
            "verification_status",
            "last_verified_at",
            "verification_dates",
            "verification_count",
            "verifications",
            "credibility_score",
            "dedup_key",
            "topic",
            "sources",
            "source_urls",
            "outcome",
            "conviction",
            "punishment",
            "amount_eur",
            "recipient",
            "donor",
            "party",
            "cause",
            "location",
            "summary",
        ];
        for field in fields {
            let hint = semantic_hint_for_field(field, "string");
            assert_ne!(
                hint, "Factual data string",
                "Expected specific semantic hint for {field}"
            );
            let example = example_value_for_field(field, "string")
                .unwrap_or_else(|| panic!("Expected example value for {field}"));
            assert_ne!(
                example,
                serde_json::json!("example value"),
                "Expected specific example value for {field}"
            );
        }
    }
}
