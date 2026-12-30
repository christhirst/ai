use crate::agents::manager::{AgentRole, RoleRegistry, RoleSpec};
use crate::db::{ResearchTopicRecord, normalize_and_validate_topic_name};
use serde::{Deserialize, Serialize};

/// Domain profile providing discovery guidance, evaluation criteria, enrichment objectives,
/// and recommended result fields for a research topic.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TopicProfile {
    pub canonical_name: String,
    pub description: String,
    pub discovery_guidance: String,
    pub evaluation_criteria: Vec<String>,
    pub enrichment_objectives: Vec<String>,
    pub recommended_result_fields: Vec<String>,
}

fn non_empty_trimmed(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn clean_string_list(items: &[String]) -> Vec<String> {
    items
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn fallback_slug(raw: &str) -> String {
    let lowered = raw.trim().to_lowercase();
    let mut out = String::new();
    let mut prev_underscore = false;
    for ch in lowered.chars() {
        if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-' {
            out.push(ch);
            prev_underscore = false;
        } else if (ch == '_' || ch == ' ' || ch == '/') && !prev_underscore && !out.is_empty() {
            out.push('_');
            prev_underscore = true;
        }
    }
    if out.is_empty() {
        "general".to_string()
    } else {
        out.truncate(96);
        out
    }
}

/// Resolves a [`TopicProfile`] using explicit request inputs first, then any stored
/// [`ResearchTopicRecord`] from the database, and finally brief domain-neutral defaults.
pub fn resolve_topic_profile_from_inputs(
    topic_name: Option<&str>,
    stored: Option<&ResearchTopicRecord>,
    description: Option<&str>,
    discovery_guidance: Option<&str>,
    evaluation_criteria: &[String],
    enrichment_objectives: &[String],
    recommended_result_fields: &[String],
) -> TopicProfile {
    let canonical_name = if let Some(raw) = non_empty_trimmed(topic_name) {
        normalize_and_validate_topic_name(&raw).unwrap_or_else(|_| fallback_slug(&raw))
    } else if let Some(rec) = stored.filter(|r| !r.topic.trim().is_empty()) {
        normalize_and_validate_topic_name(&rec.topic).unwrap_or_else(|_| fallback_slug(&rec.topic))
    } else {
        "general".to_string()
    };

    let description = non_empty_trimmed(description)
        .or_else(|| stored.and_then(|r| non_empty_trimmed(Some(r.description.as_str()))))
        .unwrap_or_else(|| format!("Autonomous research topic: {canonical_name}."));

    let discovery_guidance = non_empty_trimmed(discovery_guidance)
        .or_else(|| stored.and_then(|r| non_empty_trimmed(r.discovery_guidance.as_deref())))
        .unwrap_or_else(|| {
            "Search authoritative primary sources, official registries, institutional releases, and reputable reporting directly relevant to the research goal. Partition queries cleanly by date window, scope, or sub-topic to maximize recall while avoiding duplicates.".to_string()
        });

    let explicit_eval = clean_string_list(evaluation_criteria);
    let evaluation_criteria = if !explicit_eval.is_empty() {
        explicit_eval
    } else if let Some(stored_eval) = stored
        .map(|r| clean_string_list(&r.evaluation_criteria))
        .filter(|v| !v.is_empty())
    {
        stored_eval
    } else {
        vec![
            "Confirm the candidate record directly satisfies the stated research goal and scope (timeframe, geography, entity type).".to_string(),
            "Verify core factual claims against at least one authoritative or independently corroborated credible source.".to_string(),
            "Deduplicate entries describing the same underlying event, record, or entity.".to_string(),
        ]
    };

    let explicit_enrich = clean_string_list(enrichment_objectives);
    let enrichment_objectives = if !explicit_enrich.is_empty() {
        explicit_enrich
    } else if let Some(stored_enrich) = stored
        .map(|r| clean_string_list(&r.enrichment_objectives))
        .filter(|v| !v.is_empty())
    {
        stored_enrich
    } else {
        vec![
            "Fill missing core dates, entities, identifiers, quantities, or locations from primary sources.".to_string(),
            "Gather confirmed status updates, outcomes, official decisions, or downstream impacts.".to_string(),
            "Attach exact observed source URLs supporting each enriched claim.".to_string(),
        ]
    };

    let explicit_fields = clean_string_list(recommended_result_fields);
    let recommended_result_fields = if !explicit_fields.is_empty() {
        explicit_fields
    } else if let Some(stored_fields) = stored
        .map(|r| clean_string_list(&r.recommended_result_fields))
        .filter(|v| !v.is_empty())
    {
        stored_fields
    } else {
        vec![
            "title".to_string(),
            "event_date".to_string(),
            "location".to_string(),
            "entities".to_string(),
            "status".to_string(),
            "outcome".to_string(),
            "summary".to_string(),
            "sources".to_string(),
        ]
    };

    TopicProfile {
        canonical_name,
        description,
        discovery_guidance,
        evaluation_criteria,
        enrichment_objectives,
        recommended_result_fields,
    }
}

/// Builds a [`RoleRegistry`] for autonomous goal-driven research by starting from
/// [`RoleRegistry::with_defaults`] (leaving the default 7-role registry untouched),
/// adding specialized autonomous roles, applying any `custom_roles` overrides, and
/// routing auditor roles to `audit_provider`/`audit_model` when configured and unset.
pub fn build_autonomous_role_registry(
    custom_roles: &[RoleSpec],
    audit_provider: Option<&str>,
    audit_model: Option<&str>,
) -> RoleRegistry {
    let mut registry = RoleRegistry::with_defaults()
        .with_role(
            RoleSpec::new(
                AgentRole::Custom("goal_planner".to_string()),
                "Decomposes an autonomous research goal into orthogonal, non-overlapping WorkSlice JSON entries.",
                "You are a strategic research planner. Decompose the research goal, timeframe, region, and prior coverage gaps into orthogonal, non-overlapping work slices. Return ONLY a valid JSON array of WorkSlice objects covering distinct date windows, regions, source families, or sub-topics.",
            )
            .with_allow_search_tools(false)
            .with_enable_grounding(false),
        )
        .with_role(
            RoleSpec::new(
                AgentRole::Custom("occurrence_discoverer".to_string()),
                "Searches authoritative primary sources for distinct occurrences matching an assigned work slice.",
                "You are a high-recall investigative discovery specialist. Search authoritative primary sources, official releases, registries, and reputable news for every distinct occurrence in your assigned work slice. Return structured candidate records with exact observed URLs and avoid inventing details.",
            )
            .with_allow_search_tools(true)
            .with_enable_grounding(true),
        )
        .with_role(
            RoleSpec::new(
                AgentRole::Custom("credibility_evaluator".to_string()),
                "Evaluates candidate relevance, source corroboration, deduplication cues, and credibility score.",
                "You are a rigorous credibility and relevance evaluator. Independently check each candidate record against the research goal, evaluation criteria, and credible external sources. Score credibility on [0.0, 1.0], flag duplicates or weak rumors, and cite only exact URLs observed.",
            )
            .with_allow_search_tools(true)
            .with_enable_grounding(true),
        )
        .with_role(
            RoleSpec::new(
                AgentRole::Custom("case_enricher".to_string()),
                "Researches deep follow-up facts, outcomes, and missing structured details requested by the research goal and enrichment objectives.",
                "You are an investigative enrichment specialist. For each accepted candidate, search authoritative follow-up sources to capture missing structured details, verified status updates, official findings, and documented outcomes requested by the research goal and enrichment objectives. Cite exact observed URLs and never fabricate missing fields.",
            )
            .with_allow_search_tools(true)
            .with_enable_grounding(true),
        )
        .with_role(
            RoleSpec::new(
                AgentRole::Custom("record_verifier".to_string()),
                "Independently verifies a final candidate/result record against authoritative sources before or after promotion.",
                "You are an independent record verifier. Re-check every material claim, date, entity, quantity, and outcome in the record against authoritative sources. Return an unbiased verdict (`verified`, `partially_verified`, `disputed`, or `unverifiable`), a credibility score in [0.0, 1.0], and exact observed source URLs.",
            )
            .with_allow_search_tools(true)
            .with_enable_grounding(true),
        )
        .with_role(
            RoleSpec::new(
                AgentRole::Custom("goal_judge".to_string()),
                "Fresh-eyes convergence judge deciding whether the research goal is converged, should continue, or needs expanded slices.",
                "You are an unbiased fresh-eyes research convergence judge. Inspect coverage metrics, zero-yield trends, quality gaps, and remaining budget. Return ONLY a JSON verdict of `converged`, `continue`, or `expand_slices` with a concise rationale and optional `new_slices` array targeting genuine blind spots.",
            )
            .with_allow_search_tools(false)
            .with_enable_grounding(false),
        );

    for role in custom_roles {
        registry.register(role.clone());
    }

    let provider = audit_provider.map(str::trim).filter(|s| !s.is_empty());
    let model = audit_model.map(str::trim).filter(|s| !s.is_empty());

    if provider.is_some() || model.is_some() {
        for target_name in ["credibility_evaluator", "record_verifier", "goal_judge"] {
            if let Some(mut spec) = registry.get_by_name(target_name).cloned() {
                if spec.provider.is_none()
                    && let Some(p) = provider
                {
                    spec.provider = Some(p.to_string());
                }
                if spec.model.is_none()
                    && let Some(m) = model
                {
                    spec.model = Some(m.to_string());
                }
                registry.register(spec);
            }
        }
    }

    registry
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_stored_topic() -> ResearchTopicRecord {
        ResearchTopicRecord {
            topic: "orbital_launches".to_string(),
            goal: "Track orbital rocket launches".to_string(),
            description: "Stored description for orbital launches".to_string(),
            result_table: "orbital_launches".to_string(),
            candidates_table: "orbital_launches_candidates".to_string(),
            state_table: "orbital_launches_goal_state".to_string(),
            result_table_ddl: None,
            candidates_table_ddl: None,
            state_table_ddl: None,
            omit_fields: vec![],
            discovery_guidance: Some("Stored discovery guidance".to_string()),
            evaluation_criteria: vec!["Stored criterion A".to_string()],
            enrichment_objectives: vec!["Stored objective A".to_string()],
            recommended_result_fields: vec!["mission_name".to_string(), "vehicle".to_string()],
            region: None,
            default_interval: Some("monthly".to_string()),
            min_credibility_score: Some(0.7),
            require_verification: Some(true),
            enable_enrichment: Some(true),
            auto_define_verification_fields: Some(true),
            enabled: true,
            initial_start_date: None,
            last_covered_date: None,
            last_run_at: None,
            last_goal_id: None,
            last_run_status: None,
            total_runs: 0,
            total_promoted_records: 0,
            created_at: "2026-01-01T00:00:00Z".to_string(),
            updated_at: "2026-01-01T00:00:00Z".to_string(),
        }
    }

    #[test]
    fn test_resolve_topic_profile_precedence_and_normalization() {
        // 1. Neutral defaults when nothing is supplied.
        let neutral = resolve_topic_profile_from_inputs(None, None, None, None, &[], &[], &[]);
        assert_eq!(neutral.canonical_name, "general");
        assert!(!neutral.description.is_empty());
        assert!(!neutral.discovery_guidance.is_empty());
        assert!(!neutral.evaluation_criteria.is_empty());
        assert!(!neutral.enrichment_objectives.is_empty());
        assert!(!neutral.recommended_result_fields.is_empty());

        // 2. Stored DB topic overrides neutral defaults.
        let stored = sample_stored_topic();
        let from_db =
            resolve_topic_profile_from_inputs(None, Some(&stored), None, None, &[], &[], &[]);
        assert_eq!(from_db.canonical_name, "orbital_launches");
        assert_eq!(
            from_db.description,
            "Stored description for orbital launches"
        );
        assert_eq!(from_db.discovery_guidance, "Stored discovery guidance");
        assert_eq!(from_db.evaluation_criteria, vec!["Stored criterion A"]);
        assert_eq!(from_db.enrichment_objectives, vec!["Stored objective A"]);
        assert_eq!(
            from_db.recommended_result_fields,
            vec!["mission_name", "vehicle"]
        );

        // 3. Explicit request inputs override stored DB record and normalize topic slug.
        let req_eval = vec!["Request criterion 1".to_string(), "  ".to_string()];
        let req_enrich = vec!["Request objective 1".to_string()];
        let req_fields = vec!["orbit".to_string()];
        let from_req = resolve_topic_profile_from_inputs(
            Some("  Orbital / Launches  2026 "),
            Some(&stored),
            Some("Request description"),
            Some("Request guidance"),
            &req_eval,
            &req_enrich,
            &req_fields,
        );
        assert_eq!(from_req.canonical_name, "orbital_launches_2026");
        assert_eq!(from_req.description, "Request description");
        assert_eq!(from_req.discovery_guidance, "Request guidance");
        assert_eq!(from_req.evaluation_criteria, vec!["Request criterion 1"]);
        assert_eq!(from_req.enrichment_objectives, vec!["Request objective 1"]);
        assert_eq!(from_req.recommended_result_fields, vec!["orbit"]);
    }

    #[test]
    fn test_resolve_topic_profile_has_zero_hardcoded_domain_specialization() {
        for raw in [
            "homicides",
            "fires",
            "party_corruption",
            "ngo_public_spending",
            "foreign_public_spending",
        ] {
            let p = resolve_topic_profile_from_inputs(Some(raw), None, None, None, &[], &[], &[]);
            assert_eq!(p.canonical_name, raw);
            let neutral = resolve_topic_profile_from_inputs(
                Some("custom_x"),
                None,
                None,
                None,
                &[],
                &[],
                &[],
            );
            assert_eq!(p.discovery_guidance, neutral.discovery_guidance);
            assert_eq!(p.evaluation_criteria, neutral.evaluation_criteria);
            assert_eq!(p.enrichment_objectives, neutral.enrichment_objectives);
            assert_eq!(
                p.recommended_result_fields,
                neutral.recommended_result_fields
            );
        }
    }

    #[test]
    fn test_build_autonomous_role_registry_preserves_defaults_and_routes_audit() {
        assert_eq!(RoleRegistry::with_defaults().list().len(), 7);

        let custom_override = RoleSpec::new(
            AgentRole::Custom("record_verifier".to_string()),
            "Custom verifier",
            "Verify strictly.",
        )
        .with_provider("local1")
        .with_allow_search_tools(true);

        let registry =
            build_autonomous_role_registry(&[custom_override], Some("qwen"), Some("qwen-max"));

        // Default registry must remain unchanged.
        assert_eq!(RoleRegistry::with_defaults().list().len(), 7);

        // 7 default roles + 6 specialized autonomous roles.
        assert_eq!(registry.list().len(), 13);

        for name in [
            "goal_planner",
            "occurrence_discoverer",
            "credibility_evaluator",
            "case_enricher",
            "record_verifier",
            "goal_judge",
        ] {
            assert!(
                registry.get_by_name(name).is_some(),
                "expected autonomous role '{name}' to be registered"
            );
        }

        // Roles without search tools.
        assert!(
            !registry
                .get_by_name("goal_planner")
                .unwrap()
                .allow_search_tools
        );
        assert!(
            !registry
                .get_by_name("goal_judge")
                .unwrap()
                .allow_search_tools
        );

        // Search-enabled roles.
        for name in [
            "occurrence_discoverer",
            "credibility_evaluator",
            "case_enricher",
            "record_verifier",
        ] {
            assert!(registry.get_by_name(name).unwrap().allow_search_tools);
        }

        // case_enricher description & preamble are domain-neutral.
        let enricher = registry.get_by_name("case_enricher").unwrap();
        let combined =
            format!("{} {}", enricher.description, enricher.system_preamble).to_lowercase();
        for forbidden in [
            "conviction",
            "fire cause",
            "corruption sanction",
            "disbursed",
        ] {
            assert!(
                !combined.contains(forbidden),
                "unexpected domain term '{forbidden}' in case_enricher"
            );
        }

        // Audit routing applied when role has no explicit override.
        let eval = registry.get_by_name("credibility_evaluator").unwrap();
        assert_eq!(eval.provider.as_deref(), Some("qwen"));
        assert_eq!(eval.model.as_deref(), Some("qwen-max"));

        let judge = registry.get_by_name("goal_judge").unwrap();
        assert_eq!(judge.provider.as_deref(), Some("qwen"));
        assert_eq!(judge.model.as_deref(), Some("qwen-max"));

        // Explicit custom provider preserved, unset model still receives audit_model.
        let verifier = registry.get_by_name("record_verifier").unwrap();
        assert_eq!(verifier.provider.as_deref(), Some("local1"));
        assert_eq!(verifier.model.as_deref(), Some("qwen-max"));

        // Non-audit role not routed to audit provider.
        let discoverer = registry.get_by_name("occurrence_discoverer").unwrap();
        assert_eq!(discoverer.provider, None);
        assert_eq!(discoverer.model, None);
    }
}
