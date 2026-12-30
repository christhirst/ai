use crate::agents::manager::{AgentRole, RoleRegistry, RoleSpec};
use serde::{Deserialize, Serialize};
use std::fmt;

/// Canonical topic classification used to select domain-specific guidance for autonomous research.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TopicKind {
    Homicides,
    Fires,
    PartyCorruption,
    NgoPublicSpending,
    ForeignPublicSpending,
    Custom(String),
}

impl TopicKind {
    /// Returns the canonical snake_case identifier for this topic.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Homicides => "homicides",
            Self::Fires => "fires",
            Self::PartyCorruption => "party_corruption",
            Self::NgoPublicSpending => "ngo_public_spending",
            Self::ForeignPublicSpending => "foreign_public_spending",
            Self::Custom(name) => name.as_str(),
        }
    }
}

impl fmt::Display for TopicKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Domain profile providing discovery guidance, evaluation criteria, enrichment objectives,
/// and recommended result fields for a research topic.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicProfile {
    pub kind: TopicKind,
    pub canonical_name: String,
    pub description: String,
    pub discovery_guidance: String,
    pub evaluation_criteria: Vec<String>,
    pub enrichment_objectives: Vec<String>,
    pub recommended_result_fields: Vec<String>,
}

fn normalize_topic_token(raw: &str) -> String {
    raw.trim()
        .to_lowercase()
        .replace(['-', ' ', '/'], "_")
        .replace("__", "_")
}

fn match_explicit_topic(raw: &str) -> TopicKind {
    let norm = normalize_topic_token(raw);
    match norm.as_str() {
        "homicide" | "homicides" | "homecide" | "homecides" | "murder" | "murders"
        | "manslaughter" | "mord" | "totschlag" | "toetungsdelikt" | "tötungsdelikt" => {
            TopicKind::Homicides
        }
        "fire" | "fires" | "brand" | "brände" | "braende" | "arson" | "brandstiftung"
        | "wildfire" | "wildfires" | "forest_fire" | "grossbrand" | "großbrand" => {
            TopicKind::Fires
        }
        "corruption"
        | "party_corruption"
        | "political_corruption"
        | "parteispenden"
        | "parteispendenaffäre"
        | "parteispendenaffaere"
        | "korruption"
        | "bribery"
        | "bestechung"
        | "kickback"
        | "scandal"
        | "parteienfinanzierung" => TopicKind::PartyCorruption,
        "ngo"
        | "ngos"
        | "ngo_public_spending"
        | "public_spending_ngo"
        | "ngo_spending"
        | "ngo_funding"
        | "foerdermittel"
        | "fördermittel"
        | "subsidy"
        | "subsidies"
        | "zuschuss"
        | "zuschüsse"
        | "zuschuesse" => TopicKind::NgoPublicSpending,
        "foreign_spending"
        | "foreign_public_spending"
        | "foreign_aid"
        | "development_aid"
        | "entwicklungshilfe"
        | "public_spending_other_countries"
        | "international_aid"
        | "auslandsausgaben"
        | "auslandsprojekte"
        | "oda" => TopicKind::ForeignPublicSpending,
        _ => TopicKind::Custom(norm),
    }
}

fn infer_topic_from_goal(goal_text: &str) -> TopicKind {
    let lower = goal_text.to_lowercase();

    let has_any = |keywords: &[&str]| keywords.iter().any(|k| lower.contains(k));

    if has_any(&[
        "homicide",
        "homecide",
        "murder",
        "manslaughter",
        "killing",
        "mord",
        "totschlag",
        "tötungsdelikt",
        "toetungsdelikt",
        "mordprozess",
        "mordkommission",
    ]) {
        return TopicKind::Homicides;
    }

    if has_any(&[
        "party corruption",
        "political corruption",
        "parteispenden",
        "korruption",
        "bestechung",
        "bribery",
        "kickback",
        "embezzlement",
        "vetternwirtschaft",
        "maskenaffäre",
        "maskenaffaere",
        "schmiergeld",
        "lobbyism",
        "corruption",
        "parteienfinanzierung",
    ]) {
        return TopicKind::PartyCorruption;
    }

    if has_any(&[
        "foreign aid",
        "development aid",
        "entwicklungshilfe",
        "foreign public spending",
        "foreign spending",
        "other countries",
        "developing countries",
        "abroad",
        "bmz",
        "giz",
        "kfw",
        "oecd oda",
        "auslandsausgaben",
        "auslandsprojekte",
        "international aid",
    ]) {
        return TopicKind::ForeignPublicSpending;
    }

    if has_any(&[
        "ngo",
        "non-governmental",
        "nonprofit",
        "fördermittel",
        "foerdermittel",
        "zuwendung",
        "zuwendungen",
        "zuschuss",
        "zuschüsse",
        "zuschuesse",
        "subsidy",
        "subsidies",
        "public spending",
        "haushaltsmittel",
        "bundesförderung",
        "bundesfoerderung",
        "gemeinnützig",
        "gemeinnuetzig",
    ]) {
        return TopicKind::NgoPublicSpending;
    }

    if has_any(&[
        "wildfire",
        "arson",
        "brandstiftung",
        "großbrand",
        "grossbrand",
        "wohnhausbrand",
        "waldbrand",
        "dachstuhlbrand",
        "feuerwehr",
        "fires",
        "fire ",
        " fire",
        "brand ",
        " brand",
    ]) || lower == "fire"
        || lower == "brand"
    {
        return TopicKind::Fires;
    }

    TopicKind::Custom("general".to_string())
}

fn profile_for_kind(kind: TopicKind) -> TopicProfile {
    match kind {
        TopicKind::Homicides => TopicProfile {
            kind: TopicKind::Homicides,
            canonical_name: "homicides".to_string(),
            description: "Homicide incidents (murder, manslaughter, fatal assault) with investigative and judicial follow-up.".to_string(),
            discovery_guidance: "Search police press releases (Polizeipresse, presseportal.de), public prosecutor statements (Staatsanwaltschaft), court calendars and press releases (Landgericht, Oberlandesgericht, Bundesgerichtshof), and reputable regional/national news outlets. Deduplicate repeat coverage of the same victim/date/location across arrest, trial, and verdict articles.".to_string(),
            evaluation_criteria: vec![
                "Confirm the event is an actual homicide, suspected homicide, manslaughter, or murder case (exclude suicides, accidental deaths, and unrelated assaults).".to_string(),
                "Verify incident date or reporting period, municipality/region, and at least one authoritative police, prosecutor, court, or reputable news source.".to_string(),
                "Flag duplicate reports referencing the same incident (e.g., initial discovery vs. arrest vs. trial vs. verdict).".to_string(),
            ],
            enrichment_objectives: vec![
                "Trace arrest, suspect custody status, and formal indictment (Anklage) details.".to_string(),
                "Find court verdict (Landgericht / BGH), exact conviction charge (e.g. Mord, Totschlag, Jugendstrafe), and sentence or punishment imposed.".to_string(),
                "Capture appeal status (Revision / Rechtskraft), motive if officially stated, and victim/suspect counts.".to_string(),
            ],
            recommended_result_fields: vec![
                "title".to_string(),
                "incident_date".to_string(),
                "location".to_string(),
                "region".to_string(),
                "offense_type".to_string(),
                "victim_count".to_string(),
                "suspect_status".to_string(),
                "prosecution_status".to_string(),
                "court_name".to_string(),
                "verdict_date".to_string(),
                "conviction_charge".to_string(),
                "sentence_punishment".to_string(),
                "appeal_status".to_string(),
                "summary".to_string(),
                "sources".to_string(),
            ],
        },
        TopicKind::Fires => TopicProfile {
            kind: TopicKind::Fires,
            canonical_name: "fires".to_string(),
            description: "Significant fires, wildfires, industrial/residential blazes, and arson cases with cause and damage findings.".to_string(),
            discovery_guidance: "Search fire department incident reports (Feuerwehr / presseportal.de), police and public prosecutor releases, municipal alerts, and reputable regional/national media. Focus on distinct fire events and avoid treating minor follow-up traffic advisories as separate incidents.".to_string(),
            evaluation_criteria: vec![
                "Confirm a distinct real-world fire event within the target date range and region (exclude drills, false alarms, and unrelated smoke reports).".to_string(),
                "Verify date, location, facility/building or land type, and authoritative fire department, police, or credible news reporting.".to_string(),
                "Distinguish confirmed cause from preliminary speculation.".to_string(),
            ],
            enrichment_objectives: vec![
                "Determine official investigation finding on cause (arson/Brandstiftung, technical defect, negligence, wildfire trigger, or undetermined).".to_string(),
                "Collect verified casualties (fatalities, injured persons, evacuations) and affected area or structure details.".to_string(),
                "Capture estimated or final property damages (EUR), suspect/arrest/verdict status if arson is confirmed, and fire response agencies.".to_string(),
            ],
            recommended_result_fields: vec![
                "title".to_string(),
                "incident_date".to_string(),
                "location".to_string(),
                "region".to_string(),
                "fire_type".to_string(),
                "official_cause".to_string(),
                "arson_suspected_or_confirmed".to_string(),
                "fatalities".to_string(),
                "injuries".to_string(),
                "estimated_damage_eur".to_string(),
                "investigation_status".to_string(),
                "summary".to_string(),
                "sources".to_string(),
            ],
        },
        TopicKind::PartyCorruption => TopicProfile {
            kind: TopicKind::PartyCorruption,
            canonical_name: "party_corruption".to_string(),
            description: "Political party corruption, illegal donations, bribery, kickbacks, embezzlement, and influence-peddling cases.".to_string(),
            discovery_guidance: "Search Bundestag/Landtag parliamentary inquiries, Bundestag administration sanction reports (Rechenschaftsberichte / Strafzahlungen), prosecutor and court press releases, audit court findings (Bundesrechnungshof / Landesrechnungshöfe), investigative journalism, and reputable national outlets.".to_string(),
            evaluation_criteria: vec![
                "Distinguish documented allegations, formal investigations, sanctions, and convictions; exclude unsubstantiated social media rumors or pure partisan commentary.".to_string(),
                "Verify the named political party, public official or officeholder, allegation category, timeframe, and credible primary or investigative sources.".to_string(),
                "Check whether official denials, acquittals, or case dismissals exist to keep the record balanced and accurate.".to_string(),
            ],
            enrichment_objectives: vec![
                "Identify involved party, officials, intermediaries, and allegation type (illegal donation, bribery, kickback, embezzlement, conflict of interest).".to_string(),
                "Verify monetary amount (EUR), timeframe, and funding/transaction mechanism.".to_string(),
                "Trace parliamentary inquiry, prosecutor investigation, fine/penalty, court conviction/acquittal, or political resignation outcomes.".to_string(),
            ],
            recommended_result_fields: vec![
                "title".to_string(),
                "event_date".to_string(),
                "party".to_string(),
                "officials_involved".to_string(),
                "allegation_type".to_string(),
                "amount_eur".to_string(),
                "inquiry_or_case_status".to_string(),
                "outcome".to_string(),
                "penalty_or_sentence".to_string(),
                "resignation_or_sanction".to_string(),
                "summary".to_string(),
                "sources".to_string(),
            ],
        },
        TopicKind::NgoPublicSpending => TopicProfile {
            kind: TopicKind::NgoPublicSpending,
            canonical_name: "ngo_public_spending".to_string(),
            description: "Public funding, grants, subsidies, and budget allocations awarded to NGOs and non-profit organizations.".to_string(),
            discovery_guidance: "Search official government grant portals (e.g. Förderkatalog, Bundesanzeiger, Zuwendungsdatenbanken), Bundestag/Landtag written questions (Kleine/Große Anfragen, Drucksachen), ministry budget reports (Bundeshaushalt), audit court reports (Bundesrechnungshof), and official NGO annual/transparency reports.".to_string(),
            evaluation_criteria: vec![
                "Verify the granting public ministry/agency, recipient NGO/legal entity, funding program or project purpose, and fiscal year.".to_string(),
                "Distinguish clearly between approved/budgeted commitments, multi-year caps, and actually disbursed amounts.".to_string(),
                "Prefer primary official documents (budget lines, Drucksachen, Förderkatalog, audit reports) over secondary opinion pieces.".to_string(),
            ],
            enrichment_objectives: vec![
                "Obtain exact approved versus actually disbursed amounts (EUR) and currency/fiscal year breakdown.".to_string(),
                "Extract official grant identifier, program/project title, funding period, and legal basis/budget line (Einzelplan/Titel).".to_string(),
                "Locate audit findings, evaluations, transparency notes, or repayment/irregularity notices if any.".to_string(),
            ],
            recommended_result_fields: vec![
                "title".to_string(),
                "fiscal_year".to_string(),
                "granting_agency".to_string(),
                "recipient_ngo".to_string(),
                "program_or_project".to_string(),
                "purpose".to_string(),
                "approved_amount_eur".to_string(),
                "disbursed_amount_eur".to_string(),
                "funding_period".to_string(),
                "grant_reference".to_string(),
                "audit_or_source_note".to_string(),
                "sources".to_string(),
            ],
        },
        TopicKind::ForeignPublicSpending => TopicProfile {
            kind: TopicKind::ForeignPublicSpending,
            canonical_name: "foreign_public_spending".to_string(),
            description: "Public spending, development aid, grants, and loans directed to foreign countries or international entities.".to_string(),
            discovery_guidance: "Search official donor and budget sources including BMZ, Auswärtiges Amt, GIZ, KfW, Bundestag Drucksachen/Anfragen, Bundeshaushalt, OECD DAC/CRS data, EU Financial Transparency System / Global Gateway, and national audit court reports.".to_string(),
            evaluation_criteria: vec![
                "Verify donor ministry/agency, recipient country or international/implementing entity, sector/purpose, and reporting year.".to_string(),
                "Distinguish grants (Zuschüsse) from concessional/market loans (Darlehen), guarantees, and multi-year pledges vs. actual disbursements.".to_string(),
                "Cross-check reported figures against primary Bundestag, BMZ, KfW/GIZ, OECD, or EU official publications.".to_string(),
            ],
            enrichment_objectives: vec![
                "Confirm financial instrument (grant vs. loan vs. guarantee), exact currency and EUR/USD amount, and disbursement vs. commitment status.".to_string(),
                "Identify implementing agency, project duration, sector/co-financing details, and parliamentary/audit reference ID.".to_string(),
                "Check for evaluations, project completion status, audit criticisms, or suspension/reallocation announcements.".to_string(),
            ],
            recommended_result_fields: vec![
                "title".to_string(),
                "fiscal_year".to_string(),
                "donor_agency".to_string(),
                "recipient_country".to_string(),
                "implementing_entity".to_string(),
                "sector_or_purpose".to_string(),
                "instrument_type".to_string(),
                "amount".to_string(),
                "currency".to_string(),
                "disbursement_status".to_string(),
                "official_reference".to_string(),
                "summary".to_string(),
                "sources".to_string(),
            ],
        },
        TopicKind::Custom(name) => TopicProfile {
            kind: TopicKind::Custom(name.clone()),
            canonical_name: name.clone(),
            description: format!("Custom autonomous research topic: {name}."),
            discovery_guidance: "Search authoritative primary sources, official registries, institutional releases, and reputable journalism directly relevant to the research goal. Partition queries cleanly by date window, region, sub-topic, or entity to maximize recall while avoiding duplicates.".to_string(),
            evaluation_criteria: vec![
                "Confirm the candidate record directly satisfies the stated research goal and scope (timeframe, geography, entity type).".to_string(),
                "Verify core factual claims against at least one authoritative or independently corroborated credible source.".to_string(),
                "Deduplicate entries describing the same underlying event, record, or entity.".to_string(),
            ],
            enrichment_objectives: vec![
                "Fill missing core dates, entities, identifiers, quantities, or locations from primary sources.".to_string(),
                "Gather confirmed status updates, outcomes, official decisions, or downstream impacts.".to_string(),
                "Attach exact observed source URLs supporting each enriched claim.".to_string(),
            ],
            recommended_result_fields: vec![
                "title".to_string(),
                "event_date".to_string(),
                "location".to_string(),
                "entities".to_string(),
                "status".to_string(),
                "outcome".to_string(),
                "summary".to_string(),
                "sources".to_string(),
            ],
        },
    }
}

/// Resolves the [`TopicProfile`] from an optional explicit topic string or by inferring
/// keywords from `goal_text`, falling back cleanly to [`TopicKind::Custom`].
pub fn resolve_topic_profile(explicit_topic: Option<&str>, goal_text: &str) -> TopicProfile {
    let kind = match explicit_topic.map(str::trim).filter(|s| !s.is_empty()) {
        Some(topic) => match_explicit_topic(topic),
        None => infer_topic_from_goal(goal_text),
    };
    profile_for_kind(kind)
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
                "Researches deep follow-up facts such as court convictions/sentences, official causes, case outcomes, and disbursed amounts.",
                "You are an investigative enrichment specialist. For each accepted candidate, search authoritative follow-up sources to capture missing outcomes, official findings, judicial convictions/punishments, fire causes, corruption sanctions, or actual disbursed amounts. Cite exact observed URLs and never fabricate missing fields.",
            )
            .with_allow_search_tools(true)
            .with_enable_grounding(true),
        )
        .with_role(
            RoleSpec::new(
                AgentRole::Custom("record_verifier".to_string()),
                "Independently verifies a final candidate/result record against authoritative sources before or after promotion.",
                "You are an independent record verifier. Re-check every material claim, date, entity, amount, and outcome in the record against authoritative sources. Return an unbiased verdict (`verified`, `partially_verified`, `disputed`, or `unverifiable`), a credibility score in [0.0, 1.0], and exact observed source URLs.",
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

    #[test]
    fn test_resolve_topic_profile_explicit_aliases() {
        assert_eq!(
            resolve_topic_profile(Some("homicide"), "").kind,
            TopicKind::Homicides
        );
        assert_eq!(
            resolve_topic_profile(Some("homecides"), "").kind,
            TopicKind::Homicides
        );
        assert_eq!(
            resolve_topic_profile(Some("Mord"), "").kind,
            TopicKind::Homicides
        );
        assert_eq!(
            resolve_topic_profile(Some("Totschlag"), "").kind,
            TopicKind::Homicides
        );

        assert_eq!(
            resolve_topic_profile(Some("fires"), "").kind,
            TopicKind::Fires
        );
        assert_eq!(
            resolve_topic_profile(Some("brand"), "").kind,
            TopicKind::Fires
        );
        assert_eq!(
            resolve_topic_profile(Some("arson"), "").kind,
            TopicKind::Fires
        );
        assert_eq!(
            resolve_topic_profile(Some("wildfire"), "").kind,
            TopicKind::Fires
        );

        assert_eq!(
            resolve_topic_profile(Some("party_corruption"), "").kind,
            TopicKind::PartyCorruption
        );
        assert_eq!(
            resolve_topic_profile(Some("Parteispenden"), "").kind,
            TopicKind::PartyCorruption
        );
        assert_eq!(
            resolve_topic_profile(Some("Korruption"), "").kind,
            TopicKind::PartyCorruption
        );
        assert_eq!(
            resolve_topic_profile(Some("bribery"), "").kind,
            TopicKind::PartyCorruption
        );

        assert_eq!(
            resolve_topic_profile(Some("ngo_public_spending"), "").kind,
            TopicKind::NgoPublicSpending
        );
        assert_eq!(
            resolve_topic_profile(Some("public_spending_ngo"), "").kind,
            TopicKind::NgoPublicSpending
        );
        assert_eq!(
            resolve_topic_profile(Some("foerdermittel"), "").kind,
            TopicKind::NgoPublicSpending
        );
        assert_eq!(
            resolve_topic_profile(Some("subsidy"), "").kind,
            TopicKind::NgoPublicSpending
        );

        assert_eq!(
            resolve_topic_profile(Some("foreign_public_spending"), "").kind,
            TopicKind::ForeignPublicSpending
        );
        assert_eq!(
            resolve_topic_profile(Some("public_spending_other_countries"), "").kind,
            TopicKind::ForeignPublicSpending
        );
        assert_eq!(
            resolve_topic_profile(Some("entwicklungshilfe"), "").kind,
            TopicKind::ForeignPublicSpending
        );
        assert_eq!(
            resolve_topic_profile(Some("foreign_aid"), "").kind,
            TopicKind::ForeignPublicSpending
        );

        // Explicit unknown topic stays Custom even if goal mentions a built-in keyword.
        let custom = resolve_topic_profile(
            Some("aviation_accidents"),
            "Find aircraft accidents with engine fire incidents",
        );
        assert_eq!(custom.kind, TopicKind::Custom("aviation_accidents".into()));
    }

    #[test]
    fn test_resolve_topic_profile_goal_inference_and_german_keywords() {
        assert_eq!(
            resolve_topic_profile(None, "Collect all homicides and verdicts in Bavaria 2025").kind,
            TopicKind::Homicides
        );
        assert_eq!(
            resolve_topic_profile(None, "Alle Fälle von Totschlag und Mord in Berlin 2024").kind,
            TopicKind::Homicides
        );
        assert_eq!(
            resolve_topic_profile(None, "Track major wildfires and suspected arson in 2025").kind,
            TopicKind::Fires
        );
        assert_eq!(
            resolve_topic_profile(None, "Großbrand und Brandstiftung in NRW erfassen").kind,
            TopicKind::Fires
        );
        assert_eq!(
            resolve_topic_profile(None, "Research Parteispenden and Korruption scandals").kind,
            TopicKind::PartyCorruption
        );
        assert_eq!(
            resolve_topic_profile(None, "Dokumentiere Fördermittel und Zuschüsse an NGOs").kind,
            TopicKind::NgoPublicSpending
        );
        assert_eq!(
            resolve_topic_profile(
                None,
                "Audit public spending directed to foreign aid in other countries"
            )
            .kind,
            TopicKind::ForeignPublicSpending
        );
        assert_eq!(
            resolve_topic_profile(None, "Liste deutsche Entwicklungshilfe über BMZ und KfW").kind,
            TopicKind::ForeignPublicSpending
        );

        let fallback =
            resolve_topic_profile(None, "Catalog historic lighthouses on the Baltic Sea");
        assert_eq!(fallback.kind, TopicKind::Custom("general".into()));
        assert!(!fallback.evaluation_criteria.is_empty());
        assert!(!fallback.enrichment_objectives.is_empty());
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
        assert!(
            registry
                .get_by_name("occurrence_discoverer")
                .unwrap()
                .allow_search_tools
        );
        assert!(
            registry
                .get_by_name("credibility_evaluator")
                .unwrap()
                .allow_search_tools
        );
        assert!(
            registry
                .get_by_name("case_enricher")
                .unwrap()
                .allow_search_tools
        );
        assert!(
            registry
                .get_by_name("record_verifier")
                .unwrap()
                .allow_search_tools
        );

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
