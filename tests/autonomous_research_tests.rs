use ai::agents::manager::{RoleExecutionOutput, RoleExecutor, RoleSpec, RoleTaskRequest};
use ai::agents::{
    AgentError, AgentRunOptions, AutonomousGoalConfig, AutonomousProgressEvent,
    AutonomousResearchEngine, TopicUpdateConfig, VerifyEntriesConfig,
};
use ai::config::AppConfig;
use ai::db::{
    AppDb, CandidateStageStatus, DEFAULT_TOPICS_TABLE, GoalStatus, ResearchTopicRecord,
    WorkSliceStatus, ensure_topics_table, execute_surrealql, get_research_topic, init_memory_db,
    list_candidates_for_goal, load_goal_state, query_dead_ends, query_recent_runs,
    upsert_research_topic,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::mpsc;

type HandlerFn = Arc<
    dyn Fn(&RoleSpec, &RoleTaskRequest, &AgentRunOptions) -> Result<RoleExecutionOutput, AgentError>
        + Send
        + Sync,
>;

#[derive(Clone)]
struct MockRoleExecutor {
    handler: HandlerFn,
}

impl MockRoleExecutor {
    fn new<F>(f: F) -> Self
    where
        F: Fn(
                &RoleSpec,
                &RoleTaskRequest,
                &AgentRunOptions,
            ) -> Result<RoleExecutionOutput, AgentError>
            + Send
            + Sync
            + 'static,
    {
        Self {
            handler: Arc::new(f),
        }
    }
}

#[async_trait::async_trait]
impl RoleExecutor for MockRoleExecutor {
    async fn execute_role(
        &self,
        spec: &RoleSpec,
        request: &RoleTaskRequest,
        base_options: &AgentRunOptions,
    ) -> Result<RoleExecutionOutput, AgentError> {
        (self.handler)(spec, request, base_options)
    }
}

fn mock_out(val: Value, provider: &str, model: &str) -> Result<RoleExecutionOutput, AgentError> {
    Ok(RoleExecutionOutput {
        output: val.to_string(),
        model_used: model.to_string(),
        provider: provider.to_string(),
        duration_ms: 12,
    })
}

async fn setup_mem_db() -> Arc<AppDb> {
    let local = init_memory_db("test_ns", "test_db")
        .await
        .expect("in-memory SurrealDB should initialize");
    Arc::new(AppDb::Local(local))
}

async fn select_all_rows(db: &AppDb, table: &str) -> Vec<Value> {
    match db {
        AppDb::Local(local) => {
            let mut resp = local
                .query(format!("SELECT * FROM {table}"))
                .await
                .expect("select query should succeed");
            resp.take::<Vec<Value>>(0)
                .expect("rows should deserialize to JSON values")
        }
        AppDb::Remote(_) => panic!("Expected local memory DB in tests"),
    }
}

#[tokio::test]
async fn test_homicide_multi_round_pipeline_dedup_filter_enrich_verify_promote() {
    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());

    let result_ddl = r#"
        DEFINE TABLE homicides_out SCHEMAFULL;
        DEFINE FIELD title ON TABLE homicides_out TYPE option<string>;
        DEFINE FIELD incident_date ON TABLE homicides_out TYPE option<string>;
        DEFINE FIELD location ON TABLE homicides_out TYPE option<string>;
        DEFINE FIELD conviction_charge ON TABLE homicides_out TYPE option<string>;
        DEFINE FIELD sentence_punishment ON TABLE homicides_out TYPE option<string>;
        DEFINE FIELD summary ON TABLE homicides_out TYPE option<string>;
        DEFINE FIELD sources ON TABLE homicides_out TYPE option<array<string>>;
    "#;

    let discover_calls = Arc::new(AtomicUsize::new(0));
    let discover_calls_cl = Arc::clone(&discover_calls);

    let executor = Arc::new(MockRoleExecutor::new(move |spec, req, _opts| {
        match req.role.as_str() {
            "occurrence_discoverer" => {
                let n = discover_calls_cl.fetch_add(1, Ordering::SeqCst);
                if req.task.contains("2000-01-01") || n == 0 {
                    mock_out(
                        json!({
                            "occurrences": [
                                {
                                    "title": "Case Alpha Berlin",
                                    "summary": "Confirmed 2005 homicide in Berlin Mitte.",
                                    "occurrence_date": "2005-03-14",
                                    "location": "Berlin",
                                    "source_urls": ["https://presseportal.de/berlin/2005-alpha"]
                                },
                                {
                                    "title": "Unconfirmed Forum Rumor",
                                    "summary": "Anonymous forum claim with no police confirmation.",
                                    "occurrence_date": "2005-06-01",
                                    "location": "Hamburg",
                                    "source_urls": ["https://rumor-forum.example/post/99"]
                                }
                            ],
                            "dead_ends": [
                                {"query": "site:oldarchive.example berlin 2000", "reason": "domain retired"}
                            ]
                        }),
                        "gemini",
                        "gemini-2.5-flash",
                    )
                } else {
                    // Duplicate of Case Alpha from a second slice/article + a second distinct case.
                    mock_out(
                        json!([
                            {
                                "title": "Case Alpha Berlin",
                                "summary": "Follow-up article on 2005 Berlin homicide.",
                                "occurrence_date": "2005-03-14",
                                "location": "Berlin",
                                "source_urls": ["https://landgericht-berlin.de/alpha-verdict"]
                            },
                            {
                                "title": "Case Beta Munich",
                                "summary": "2024 homicide in Munich Schwabing.",
                                "occurrence_date": "2024-11-02",
                                "location": "Munich",
                                "source_urls": ["https://polizei.bayern.de/munich-beta"]
                            }
                        ]),
                        "gemini",
                        "gemini-2.5-flash",
                    )
                }
            }
            "credibility_evaluator" => {
                if req.task.contains("Unconfirmed Forum Rumor") {
                    mock_out(
                        json!({
                            "relevance": "low",
                            "is_relevant": false,
                            "credibility_score": 0.25,
                            "verdict": "unverifiable",
                            "notes": "Anonymous rumor lacking authoritative source.",
                            "follow_up_needed": false,
                            "follow_up_questions": []
                        }),
                        "qwen",
                        "qwen-max",
                    )
                } else {
                    mock_out(
                        json!({
                            "relevance": "high",
                            "is_relevant": true,
                            "credibility_score": 0.88,
                            "verdict": "verified",
                            "notes": "Supported by official police/court press release.",
                            "follow_up_needed": true,
                            "follow_up_questions": ["What conviction charge and sentence were imposed?"]
                        }),
                        "qwen",
                        "qwen-max",
                    )
                }
            }
            "case_enricher" => {
                if req.task.contains("Case Alpha Berlin") {
                    mock_out(
                        json!({
                            "conviction_charge": "Mord",
                            "sentence_punishment": "Life imprisonment",
                            "sources": ["https://landgericht-berlin.de/alpha-sentence"]
                        }),
                        "gemini",
                        "gemini-2.5-flash",
                    )
                } else {
                    mock_out(
                        json!({
                            "conviction_charge": "Totschlag",
                            "sentence_punishment": "11 years imprisonment",
                            "sources": ["https://justiz.bayern.de/beta-verdict"]
                        }),
                        "gemini",
                        "gemini-2.5-flash",
                    )
                }
            }
            "record_verifier" => {
                // Confirm audit routing applied to verifier spec.
                assert_eq!(spec.provider.as_deref(), Some("qwen"));
                assert_eq!(spec.model.as_deref(), Some("qwen-max"));
                mock_out(
                    json!({
                        "verdict": "verified",
                        "credibility_score": 0.94,
                        "explanation": "Independently corroborated against court release.",
                        "sources": ["https://court.example.de/confirmed"]
                    }),
                    "qwen",
                    "qwen-max",
                )
            }
            "extractor" => mock_out(json!({}), "gemini", "gemini-2.5-flash"),
            "goal_judge" => mock_out(
                json!({
                    "verdict": "converged",
                    "summary": "All slices covered and verified.",
                    "coverage_notes": ["2000-2026 homicide windows complete"],
                    "new_slices": []
                }),
                "qwen",
                "qwen-max",
            ),
            other => panic!("unexpected role invoked: {other}"),
        }
    }));

    let engine =
        AutonomousResearchEngine::new(config, Arc::clone(&db)).with_executor(executor.clone());

    let mut cfg = AutonomousGoalConfig::new(
        "Collect verified homicides in Germany from 2000 to 2026 with court convictions",
        "homicides_out",
    )
    .with_topic("homicides")
    .with_discovery_guidance(
        "Search police press releases, prosecutor statements, and court verdicts.",
    )
    .with_date_range("2000-01-01", "2026-12-31")
    .with_region("Germany")
    .with_max_rounds(3)
    .with_max_spawns_per_round(20)
    .with_max_total_spawns(60)
    .with_slices_per_round(2)
    .with_min_credibility_score(0.6)
    .with_audit_routing(Some("qwen".into()), Some("qwen-max".into()));
    cfg.evaluation_criteria =
        vec!["Confirm incident matches goal and cite authoritative source.".to_string()];
    cfg.enrichment_objectives = vec!["Find court conviction charge and sentence.".to_string()];
    cfg.save_topic = true;
    cfg.result_table_ddl = Some(result_ddl.to_string());
    cfg.interval = Some("yearly".to_string());
    cfg.ledger_enabled = true;

    // Limit to 2 slices via 2-year range to keep the test focused and deterministic while verifying slicing.
    cfg.start_date = Some("2000".to_string());
    cfg.end_date = Some("2001".to_string());

    let report = engine
        .run(&cfg, &AgentRunOptions::new(), None)
        .await
        .expect("autonomous homicide run should succeed");

    assert_eq!(report.status, "converged");
    assert_eq!(report.topic, "homicides");
    assert_eq!(report.total_discovered, 3); // Alpha (deduped), Rumor, Beta
    assert_eq!(report.total_rejected, 1); // Rumor rejected
    assert_eq!(report.total_promoted, 2); // Alpha & Beta promoted
    assert!(report.ledger_run_id.is_some());

    // Check staging table deduplication & merged sources for Case Alpha.
    let candidates = list_candidates_for_goal(&db, &report.candidates_table, &report.goal_id, None)
        .await
        .unwrap();
    assert_eq!(candidates.len(), 3);
    let alpha = candidates
        .iter()
        .find(|c| c.title == "Case Alpha Berlin")
        .unwrap();
    assert_eq!(alpha.stage_status, CandidateStageStatus::Promoted);
    assert!(
        alpha
            .source_urls
            .iter()
            .any(|u| u.contains("presseportal.de"))
    );
    assert!(
        alpha
            .source_urls
            .iter()
            .any(|u| u.contains("landgericht-berlin.de/alpha-verdict"))
    );
    assert!(
        alpha
            .source_urls
            .iter()
            .any(|u| u.contains("landgericht-berlin.de/alpha-sentence"))
    );

    let rumor = candidates
        .iter()
        .find(|c| c.title == "Unconfirmed Forum Rumor")
        .unwrap();
    assert_eq!(rumor.stage_status, CandidateStageStatus::Rejected);

    // Check SCHEMAFULL result_table contents & auto-defined verification fields.
    let promoted = select_all_rows(&db, "homicides_out").await;
    assert_eq!(promoted.len(), 2);
    for row in &promoted {
        assert_eq!(row["verification_status"], "verified");
        assert_eq!(row["verification_count"], 1);
        assert!(
            row["last_verified_at"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
        );
        assert_eq!(row["verification_dates"].as_array().unwrap().len(), 1);
        assert!(row["verifications"].as_array().unwrap().len() == 1);
        let charge = row["conviction_charge"].as_str().unwrap();
        assert!(charge == "Mord" || charge == "Totschlag");
        assert!(row["sentence_punishment"].as_str().is_some());
    }

    // Check dead ends and run ledger were recorded.
    let dead_ends = query_dead_ends(&db, Some("homicides"), 10).await.unwrap();
    assert_eq!(dead_ends.len(), 1);
    assert!(dead_ends[0].query.contains("oldarchive.example"));

    let ledger_runs = query_recent_runs(&db, Some("homicides"), 10).await.unwrap();
    assert_eq!(ledger_runs.len(), 1);
    assert_eq!(ledger_runs[0].records_count, 2);

    // Check get_status loads persisted goal state.
    let status = engine
        .get_status(&report.state_table, &report.goal_id)
        .await
        .unwrap()
        .expect("goal state should exist");
    assert_eq!(status.status, GoalStatus::Converged);
    assert_eq!(status.promoted_count, 2);
}

#[tokio::test]
async fn test_multi_topic_profiles_and_custom_schemas() {
    let cases = vec![
        (
            "fires",
            "Track major industrial fires and arson investigations",
            "fires_tbl",
            "DEFINE TABLE fires_tbl SCHEMAFULL; DEFINE FIELD title ON TABLE fires_tbl TYPE option<string>; DEFINE FIELD official_cause ON TABLE fires_tbl TYPE option<string>; DEFINE FIELD estimated_damage_eur ON TABLE fires_tbl TYPE option<int>;",
            json!({"title": "Warehouse Fire Duisburg", "occurrence_date": "2025-02-10", "location": "Duisburg", "source_urls": ["https://feuerwehr.de/duisburg"]}),
            json!({"official_cause": "arson", "estimated_damage_eur": 1500000, "sources": ["https://polizei.nrw/duisburg-arson"]}),
            "official_cause",
            json!("arson"),
        ),
        (
            "party_corruption",
            "Document political party corruption and illegal donation scandals",
            "corruption_tbl",
            "DEFINE TABLE corruption_tbl SCHEMAFULL; DEFINE FIELD title ON TABLE corruption_tbl TYPE option<string>; DEFINE FIELD party ON TABLE corruption_tbl TYPE option<string>; DEFINE FIELD outcome ON TABLE corruption_tbl TYPE option<string>;",
            json!({"title": "Illegal Donation Case X", "occurrence_date": "2023-05-01", "location": "Berlin", "party": "PartyX", "source_urls": ["https://bundestag.de/sanctions/x"]}),
            json!({"outcome": "EUR 250k administrative fine", "sources": ["https://bundestag.de/sanctions/x-final"]}),
            "outcome",
            json!("EUR 250k administrative fine"),
        ),
        (
            "ngo_public_spending",
            "Catalog public spending and subsidies awarded to NGOs",
            "ngo_tbl",
            "DEFINE TABLE ngo_tbl SCHEMAFULL; DEFINE FIELD title ON TABLE ngo_tbl TYPE option<string>; DEFINE FIELD recipient_ngo ON TABLE ngo_tbl TYPE option<string>; DEFINE FIELD disbursed_amount_eur ON TABLE ngo_tbl TYPE option<int>;",
            json!({"title": "Climate Grant 2025", "occurrence_date": "2025-01-15", "recipient_ngo": "EcoOrg e.V.", "source_urls": ["https://foerderkatalog.de/grant-1"]}),
            json!({"disbursed_amount_eur": 420000, "sources": ["https://bundeshaushalt.de/2025/line-12"]}),
            "disbursed_amount_eur",
            json!(420000),
        ),
        (
            "foreign_public_spending",
            "Audit public spending and development aid directed to foreign countries",
            "foreign_aid_tbl",
            "DEFINE TABLE foreign_aid_tbl SCHEMAFULL; DEFINE FIELD title ON TABLE foreign_aid_tbl TYPE option<string>; DEFINE FIELD recipient_country ON TABLE foreign_aid_tbl TYPE option<string>; DEFINE FIELD instrument_type ON TABLE foreign_aid_tbl TYPE option<string>;",
            json!({"title": "Grid Modernization Aid", "occurrence_date": "2024-09-01", "recipient_country": "Kenya", "source_urls": ["https://bmz.de/kenya-grid"]}),
            json!({"instrument_type": "concessional_loan", "sources": ["https://kfw.de/kenya-loan"]}),
            "instrument_type",
            json!("concessional_loan"),
        ),
        (
            "space_debris_events",
            "Catalog orbital space debris reentry events",
            "debris_tbl",
            "DEFINE TABLE debris_tbl SCHEMAFULL; DEFINE FIELD title ON TABLE debris_tbl TYPE option<string>; DEFINE FIELD outcome ON TABLE debris_tbl TYPE option<string>;",
            json!({"title": "Stage Reentry 2025-A", "occurrence_date": "2025-07-19", "location": "Atlantic", "source_urls": ["https://esa.int/debris/2025a"]}),
            json!({"outcome": "Burned up over ocean", "sources": ["https://esa.int/debris/2025a-final"]}),
            "outcome",
            json!("Burned up over ocean"),
        ),
    ];

    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());

    for (
        topic_key,
        goal_text,
        table_name,
        ddl,
        disc_item,
        enrich_item,
        check_field,
        expected_val,
    ) in cases
    {
        let disc_clone = disc_item.clone();
        let enrich_clone = enrich_item.clone();
        let executor = Arc::new(MockRoleExecutor::new(move |_spec, req, _opts| {
            match req.role.as_str() {
                "goal_planner" => mock_out(
                    json!([{"slice_id": "s1", "label": "slice_1", "query_focus": "primary search"}]),
                    "mock",
                    "mock-1",
                ),
                "occurrence_discoverer" => mock_out(json!([disc_clone]), "mock", "mock-1"),
                "credibility_evaluator" => mock_out(
                    json!({
                        "is_relevant": true,
                        "credibility_score": 0.9,
                        "verdict": "verified",
                        "notes": "Credible official record",
                        "follow_up_needed": true
                    }),
                    "mock",
                    "mock-1",
                ),
                "case_enricher" => mock_out(enrich_clone.clone(), "mock", "mock-1"),
                "record_verifier" => mock_out(
                    json!({
                        "verdict": "verified",
                        "credibility_score": 0.92,
                        "explanation": "Verified against primary source.",
                        "sources": []
                    }),
                    "mock",
                    "mock-1",
                ),
                "extractor" => mock_out(json!({}), "mock", "mock-1"),
                "goal_judge" => mock_out(
                    json!({"verdict": "converged", "summary": "Complete", "new_slices": []}),
                    "mock",
                    "mock-1",
                ),
                other => panic!("unexpected role: {other}"),
            }
        }));

        let engine = AutonomousResearchEngine::new(Arc::clone(&config), Arc::clone(&db))
            .with_executor(executor);

        let mut cfg = AutonomousGoalConfig::new(goal_text, table_name)
            .with_topic(topic_key)
            .with_max_rounds(2);
        cfg.result_table_ddl = Some(ddl.to_string());

        let report = engine
            .run(&cfg, &AgentRunOptions::new(), None)
            .await
            .unwrap_or_else(|e| panic!("topic '{topic_key}' failed: {e}"));

        assert_eq!(report.topic, topic_key);
        assert_eq!(report.status, "converged");
        assert_eq!(report.total_promoted, 1);

        let rows = select_all_rows(&db, table_name).await;
        assert_eq!(rows.len(), 1, "expected 1 promoted row for {topic_key}");
        assert_eq!(rows[0][check_field], expected_val);
        assert_eq!(rows[0]["verification_status"], "verified");
        assert_eq!(rows[0]["verification_count"], 1);
    }
}

#[tokio::test]
async fn test_judge_driven_gap_expansion_across_rounds() {
    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());
    let judge_calls = Arc::new(AtomicUsize::new(0));
    let judge_calls_cl = Arc::clone(&judge_calls);

    let executor = Arc::new(MockRoleExecutor::new(move |_spec, req, _opts| {
        match req.role.as_str() {
            "goal_planner" => mock_out(
                json!([{"slice_id": "s1", "label": "bavaria_2024", "query_focus": "Bavaria 2024 cases"}]),
                "mock",
                "m1",
            ),
            "occurrence_discoverer" => {
                if req.task.contains("bavaria_2024") {
                    mock_out(
                        json!([{
                            "title": "Bavaria Case 1",
                            "summary": "Case in Bavaria",
                            "occurrence_date": "2024-02-01",
                            "location": "Munich",
                            "source_urls": ["https://example.de/bavaria-1"]
                        }]),
                        "mock",
                        "m1",
                    )
                } else if req.task.contains("saxony_2024") {
                    mock_out(
                        json!([{
                            "title": "Saxony Case 1",
                            "summary": "Case in Saxony discovered via expanded slice",
                            "occurrence_date": "2024-08-12",
                            "location": "Dresden",
                            "source_urls": ["https://example.de/saxony-1"]
                        }]),
                        "mock",
                        "m1",
                    )
                } else {
                    mock_out(json!([]), "mock", "m1")
                }
            }
            "credibility_evaluator" => mock_out(
                json!({
                    "is_relevant": true,
                    "credibility_score": 0.85,
                    "verdict": "verified",
                    "notes": "Verified",
                    "follow_up_needed": false
                }),
                "mock",
                "m1",
            ),
            "record_verifier" => mock_out(
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.9,
                    "explanation": "Corroborated",
                    "sources": []
                }),
                "mock",
                "m1",
            ),
            "goal_judge" => {
                let n = judge_calls_cl.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    mock_out(
                        json!({
                            "verdict": "expand_slices",
                            "summary": "Saxony region was not yet covered.",
                            "coverage_notes": ["Missing Saxony coverage"],
                            "new_slices": [{
                                "slice_id": "s2",
                                "label": "saxony_2024",
                                "query_focus": "Saxony 2024 cases",
                                "region_or_scope": "Saxony"
                            }]
                        }),
                        "mock",
                        "judge-1",
                    )
                } else {
                    mock_out(
                        json!({
                            "verdict": "converged",
                            "summary": "Both Bavaria and Saxony are now covered.",
                            "coverage_notes": ["Coverage complete"],
                            "new_slices": []
                        }),
                        "mock",
                        "judge-1",
                    )
                }
            }
            other => panic!("unexpected role: {other}"),
        }
    }));

    let engine = AutonomousResearchEngine::new(config, Arc::clone(&db)).with_executor(executor);
    let mut cfg =
        AutonomousGoalConfig::new("Find 2024 homicides across German states", "expand_tbl")
            .with_max_rounds(4);
    cfg.enable_enrichment = false;

    let report = engine
        .run(&cfg, &AgentRunOptions::new(), None)
        .await
        .expect("expansion run should succeed");

    assert_eq!(report.status, "converged");
    assert_eq!(report.rounds_completed, 2);
    assert_eq!(report.total_promoted, 2);
    assert_eq!(report.rounds[0].judge_verdict, "expand_slices");
    assert_eq!(report.rounds[1].judge_verdict, "converged");

    let rows = select_all_rows(&db, "expand_tbl").await;
    assert_eq!(rows.len(), 2);
    let titles: Vec<&str> = rows.iter().filter_map(|r| r["title"].as_str()).collect();
    assert!(titles.contains(&"Bavaria Case 1"));
    assert!(titles.contains(&"Saxony Case 1"));
}

#[tokio::test]
async fn test_resume_skips_completed_slice_and_avoids_duplicate_promotion() {
    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());
    let seen_slices = Arc::new(std::sync::Mutex::new(HashMap::<String, usize>::new()));
    let seen_cl = Arc::clone(&seen_slices);

    let executor = Arc::new(MockRoleExecutor::new(move |_spec, req, _opts| {
        match req.role.as_str() {
            "occurrence_discoverer" => {
                let mut map = seen_cl.lock().unwrap();
                if req.task.contains("2020-01-01") {
                    *map.entry("2020".to_string()).or_default() += 1;
                    mock_out(
                        json!([{
                            "title": "Incident 2020",
                            "summary": "Occurred in 2020",
                            "occurrence_date": "2020-05-05",
                            "location": "Cologne",
                            "source_urls": ["https://example.de/2020"]
                        }]),
                        "mock",
                        "m1",
                    )
                } else {
                    *map.entry("2021".to_string()).or_default() += 1;
                    mock_out(
                        json!([
                            {
                                "title": "Incident 2020",
                                "summary": "Duplicate mention of 2020 case",
                                "occurrence_date": "2020-05-05",
                                "location": "Cologne",
                                "source_urls": ["https://example.de/2020-ref2"]
                            },
                            {
                                "title": "Incident 2021",
                                "summary": "Occurred in 2021",
                                "occurrence_date": "2021-09-10",
                                "location": "Frankfurt",
                                "source_urls": ["https://example.de/2021"]
                            }
                        ]),
                        "mock",
                        "m1",
                    )
                }
            }
            "credibility_evaluator" => mock_out(
                json!({
                    "is_relevant": true,
                    "credibility_score": 0.9,
                    "verdict": "verified",
                    "notes": "Verified",
                    "follow_up_needed": false
                }),
                "mock",
                "m1",
            ),
            "record_verifier" => mock_out(
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.92,
                    "explanation": "Verified",
                    "sources": []
                }),
                "mock",
                "m1",
            ),
            "goal_judge" => mock_out(
                json!({
                    "verdict": "converged",
                    "summary": "Done once all slices finish",
                    "new_slices": []
                }),
                "mock",
                "m1",
            ),
            other => panic!("unexpected role: {other}"),
        }
    }));

    let engine = AutonomousResearchEngine::new(config, Arc::clone(&db)).with_executor(executor);

    // Run 1: stops at max_rounds = 1 with slice 2021 still pending.
    let mut cfg = AutonomousGoalConfig::new("Find incidents 2020-2021", "resume_tbl")
        .with_date_range("2020", "2021")
        .with_slices_per_round(1)
        .with_max_rounds(1);
    cfg.interval = Some("yearly".to_string());
    cfg.enable_enrichment = false;

    let r1 = engine
        .run(&cfg, &AgentRunOptions::new(), None)
        .await
        .expect("first run should succeed");
    assert_eq!(r1.status, "stopped_max_rounds");
    assert_eq!(r1.rounds_completed, 1);
    assert_eq!(r1.total_promoted, 1);

    let mid_state = load_goal_state(&db, &r1.state_table, &r1.goal_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(mid_state.slices[0].status, WorkSliceStatus::Completed);
    assert_eq!(mid_state.slices[1].status, WorkSliceStatus::Pending);

    // Run 2: resume from r1.goal_id with max_rounds = 3.
    cfg.resume_goal_id = Some(r1.goal_id.clone());
    cfg.max_rounds = 3;

    let r2 = engine
        .run(&cfg, &AgentRunOptions::new(), None)
        .await
        .expect("resumed run should succeed");
    assert_eq!(r2.goal_id, r1.goal_id);
    assert_eq!(r2.status, "converged");
    assert_eq!(r2.total_promoted, 2);

    // Slice 2020 must only have been dispatched ONCE across both runs.
    {
        let counts = seen_slices.lock().unwrap();
        assert_eq!(counts.get("2020").copied(), Some(1));
        assert_eq!(counts.get("2021").copied(), Some(1));
    }

    // Result table must contain exactly 2 unique records (no duplicates of Incident 2020).
    let rows = select_all_rows(&db, "resume_tbl").await;
    assert_eq!(rows.len(), 2);
}

#[tokio::test]
async fn test_verify_entries_multi_pass_and_enrichment() {
    let db = setup_mem_db().await;
    execute_surrealql(
        &*db,
        r#"
        DEFINE TABLE verify_tbl SCHEMAFULL;
        DEFINE FIELD title ON TABLE verify_tbl TYPE option<string>;
        DEFINE FIELD conviction_charge ON TABLE verify_tbl TYPE option<string>;
        DEFINE FIELD sentence_punishment ON TABLE verify_tbl TYPE option<string>;
        CREATE verify_tbl:case1 CONTENT { title: 'Cold Case 2019' };
        "#,
    )
    .await
    .unwrap();

    let pass = Arc::new(AtomicUsize::new(0));
    let pass_cl = Arc::clone(&pass);
    let executor = Arc::new(MockRoleExecutor::new(move |_spec, req, _opts| {
        assert_eq!(req.role, "record_verifier");
        let n = pass_cl.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            mock_out(
                json!({
                    "verdict": "partially_verified",
                    "credibility_score": 0.7,
                    "explanation": "Initial check confirmed event; trial still ongoing.",
                    "sources": ["https://police.example/2019-case1"]
                }),
                "qwen",
                "qwen-plus",
            )
        } else {
            mock_out(
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.96,
                    "explanation": "Court issued final conviction.",
                    "sources": ["https://court.example/2026-case1-verdict"],
                    "field_updates": {
                        "conviction_charge": "Mord",
                        "sentence_punishment": "Life imprisonment"
                    }
                }),
                "qwen",
                "qwen-max",
            )
        }
    }));

    let config = Arc::new(AppConfig::default());
    let engine = AutonomousResearchEngine::new(config, Arc::clone(&db)).with_executor(executor);

    // Pass 1.
    let mut v1_cfg = VerifyEntriesConfig::new("verify_tbl");
    v1_cfg.unverified_only = true;
    v1_cfg.allow_record_enrichment = false;
    let r1 = engine
        .verify_entries(&v1_cfg, &AgentRunOptions::new())
        .await
        .expect("pass 1 should succeed");
    assert_eq!(r1.total_processed, 1);
    assert_eq!(r1.partially_verified_count, 1);
    assert_eq!(r1.entries[0].verification_count, 1);
    assert_eq!(r1.entries[0].verification_dates.len(), 1);
    let ts1 = r1.entries[0].verified_at.clone();

    // Small sleep to guarantee distinct RFC-3339 timestamps across passes.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    // Pass 2 (re-verify existing record with enrichment enabled).
    let mut v2_cfg = VerifyEntriesConfig::new("verify_tbl");
    v2_cfg.record_ids = vec!["verify_tbl:case1".to_string()];
    v2_cfg.allow_record_enrichment = true;
    let r2 = engine
        .verify_entries(&v2_cfg, &AgentRunOptions::new())
        .await
        .expect("pass 2 should succeed");
    assert_eq!(r2.total_processed, 1);
    assert_eq!(r2.verified_count, 1);
    assert_eq!(r2.entries[0].verification_count, 2);
    assert_eq!(r2.entries[0].verification_dates.len(), 2);
    assert_ne!(r2.entries[0].verified_at, ts1);

    // Read directly from DB and verify append-only audit history + enriched court conviction.
    let rows = select_all_rows(&db, "verify_tbl").await;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row["verification_status"], "verified");
    assert_eq!(row["verification_count"], 2);
    assert_eq!(row["verification_dates"].as_array().unwrap().len(), 2);
    assert_eq!(row["verifications"].as_array().unwrap().len(), 2);
    assert_eq!(row["last_verified_at"], r2.entries[0].verified_at);
    assert_eq!(row["conviction_charge"], "Mord");
    assert_eq!(row["sentence_punishment"], "Life imprisonment");
}

#[tokio::test]
async fn test_streaming_progress_events_ordering() {
    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());

    let executor = Arc::new(MockRoleExecutor::new(move |_spec, req, _opts| {
        match req.role.as_str() {
            "goal_planner" => mock_out(
                json!([{"slice_id": "s1", "label": "slice_a", "query_focus": "focus a"}]),
                "mock",
                "m1",
            ),
            "occurrence_discoverer" => mock_out(
                json!([{
                    "title": "Streamed Event 1",
                    "summary": "Event for streaming test",
                    "occurrence_date": "2025-03-01",
                    "location": "Berlin",
                    "source_urls": ["https://example.de/stream-1"]
                }]),
                "mock",
                "m1",
            ),
            "credibility_evaluator" => mock_out(
                json!({
                    "is_relevant": true,
                    "credibility_score": 0.9,
                    "verdict": "verified",
                    "notes": "Verified",
                    "follow_up_needed": false
                }),
                "mock",
                "m1",
            ),
            "record_verifier" => mock_out(
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.95,
                    "explanation": "Double-checked",
                    "sources": []
                }),
                "mock",
                "m1",
            ),
            "goal_judge" => mock_out(
                json!({"verdict": "converged", "summary": "All done", "new_slices": []}),
                "mock",
                "m1",
            ),
            other => panic!("unexpected role: {other}"),
        }
    }));

    let engine = AutonomousResearchEngine::new(config, Arc::clone(&db)).with_executor(executor);
    let mut cfg = AutonomousGoalConfig::new("Stream test goal", "stream_tbl").with_max_rounds(2);
    cfg.enable_enrichment = false;

    let (tx, mut rx) = mpsc::channel::<AutonomousProgressEvent>(64);
    let report = engine
        .run(&cfg, &AgentRunOptions::new(), Some(tx))
        .await
        .expect("streaming run should succeed");
    assert_eq!(report.status, "converged");

    let mut events = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        events.push(ev);
    }
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();

    let expected_order = [
        "goal_started",
        "plan_created",
        "round_started",
        "candidates_discovered",
        "record_verified",
        "record_promoted",
        "round_completed",
        "goal_completed",
    ];
    let mut cursor = 0usize;
    for expected in expected_order {
        let pos = types[cursor..]
            .iter()
            .position(|&t| t == expected)
            .unwrap_or_else(|| {
                panic!("expected event '{expected}' after index {cursor} in {types:?}")
            });
        cursor += pos + 1;
    }

    assert!(events.iter().all(|e| e.goal_id == report.goal_id));
}

#[tokio::test]
async fn test_disputed_record_is_rejected_and_not_promoted() {
    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());

    let executor = Arc::new(MockRoleExecutor::new(move |_spec, req, _opts| {
        match req.role.as_str() {
            "goal_planner" => mock_out(
                json!([{"slice_id": "s1", "label": "s1", "query_focus": "check"}]),
                "mock",
                "m1",
            ),
            "occurrence_discoverer" => mock_out(
                json!([{
                    "title": "Refuted Story",
                    "summary": "Later debunked by police.",
                    "occurrence_date": "2025-01-01",
                    "source_urls": ["https://example.de/debunked"]
                }]),
                "mock",
                "m1",
            ),
            "credibility_evaluator" => mock_out(
                json!({
                    "is_relevant": true,
                    "credibility_score": 0.75,
                    "verdict": "partially_verified",
                    "notes": "Looks plausible at first glance",
                    "follow_up_needed": false
                }),
                "mock",
                "m1",
            ),
            "record_verifier" => mock_out(
                json!({
                    "verdict": "disputed",
                    "credibility_score": 0.1,
                    "explanation": "Official police statement confirms this was a hoax.",
                    "sources": ["https://polizei.de/hoax-notice"]
                }),
                "mock",
                "m1",
            ),
            "goal_judge" => mock_out(
                json!({"verdict": "converged", "summary": "Checked", "new_slices": []}),
                "mock",
                "m1",
            ),
            other => panic!("unexpected role: {other}"),
        }
    }));

    let engine = AutonomousResearchEngine::new(config, Arc::clone(&db)).with_executor(executor);
    let mut cfg = AutonomousGoalConfig::new("Hoax filter test", "disputed_tbl").with_max_rounds(2);
    cfg.enable_enrichment = false;

    let report = engine
        .run(&cfg, &AgentRunOptions::new(), None)
        .await
        .unwrap();
    assert_eq!(report.total_promoted, 0);
    assert_eq!(report.total_rejected, 1);
    assert_eq!(report.total_verified, 1);

    let rows = select_all_rows(&db, "disputed_tbl").await;
    assert!(rows.is_empty());

    let cands = list_candidates_for_goal(&db, &report.candidates_table, &report.goal_id, None)
        .await
        .unwrap();
    assert_eq!(cands.len(), 1);
    assert_eq!(cands[0].stage_status, CandidateStageStatus::Rejected);
    assert_eq!(cands[0].credibility_verdict.as_deref(), Some("disputed"));
}

#[tokio::test]
async fn test_promotion_gate_rejects_unverifiable_and_low_score_and_enforces_omit_fields() {
    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());

    let executor = Arc::new(MockRoleExecutor::new(move |_spec, req, _opts| {
        match req.role.as_str() {
            "goal_planner" => mock_out(
                json!([{"slice_id": "s1", "label": "s1", "query_focus": "check"}]),
                "mock",
                "m1",
            ),
            "occurrence_discoverer" => mock_out(
                json!([
                    {
                        "title": "Unverifiable Case",
                        "summary": "Verifier cannot substantiate.",
                        "occurrence_date": "2025-02-01",
                        "source_urls": ["https://example.de/unver"]
                    },
                    {
                        "title": "Low Score Partial Case",
                        "summary": "Verifier scores below threshold.",
                        "occurrence_date": "2025-02-02",
                        "source_urls": ["https://example.de/low"]
                    },
                    {
                        "title": "Passing Partial Case",
                        "summary": "Verifier gives partial with acceptable score.",
                        "occurrence_date": "2025-02-03",
                        "internal_note": "must_be_omitted",
                        "source_urls": ["https://example.de/ok"]
                    }
                ]),
                "mock",
                "m1",
            ),
            "credibility_evaluator" => mock_out(
                json!({
                    "is_relevant": true,
                    "credibility_score": 0.85,
                    "verdict": "verified",
                    "notes": "Initially looks good",
                    "follow_up_needed": false
                }),
                "mock",
                "m1",
            ),
            "record_verifier" => {
                if req.task.contains("Unverifiable Case") {
                    mock_out(
                        json!({
                            "verdict": "unknown",
                            "credibility_score": 0.8,
                            "explanation": "Insufficient corroboration.",
                            "sources": []
                        }),
                        "mock",
                        "m1",
                    )
                } else if req.task.contains("Low Score Partial Case") {
                    mock_out(
                        json!({
                            "verdict": "partial",
                            "credibility_score": 0.45,
                            "explanation": "Score too low after verification.",
                            "sources": []
                        }),
                        "mock",
                        "m1",
                    )
                } else {
                    mock_out(
                        json!({
                            "verdict": "mostly_verified",
                            "credibility_score": 0.72,
                            "explanation": "Core event verified above threshold.",
                            "sources": ["https://court.example.de/partial-ok"]
                        }),
                        "mock",
                        "m1",
                    )
                }
            }
            "goal_judge" => mock_out(
                json!({"verdict": "converged", "summary": "Checked", "new_slices": []}),
                "mock",
                "m1",
            ),
            other => panic!("unexpected role: {other}"),
        }
    }));

    let engine = AutonomousResearchEngine::new(config, Arc::clone(&db)).with_executor(executor);
    let mut cfg = AutonomousGoalConfig::new("Gate & omit test", "gate_tbl").with_max_rounds(2);
    cfg.enable_enrichment = false;
    cfg.require_verification = true;
    cfg.min_credibility_score = 0.6;
    cfg.omit_fields = vec!["internal_note".to_string(), "summary".to_string()];

    let report = engine
        .run(&cfg, &AgentRunOptions::new(), None)
        .await
        .unwrap();
    assert_eq!(report.total_verified, 3);
    assert_eq!(report.total_promoted, 1);
    assert_eq!(report.total_rejected, 2);

    let rows = select_all_rows(&db, "gate_tbl").await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["title"].as_str(), Some("Passing Partial Case"));
    assert_eq!(
        rows[0]["verification_status"].as_str(),
        Some("partially_verified")
    );
    // SCHEMALESS result table must still strip omit_fields when target_fields is empty.
    assert!(rows[0].get("internal_note").is_none());
    assert!(rows[0].get("summary").is_none());

    let cands = list_candidates_for_goal(&db, &report.candidates_table, &report.goal_id, None)
        .await
        .unwrap();
    let unver = cands
        .iter()
        .find(|c| c.title == "Unverifiable Case")
        .unwrap();
    assert_eq!(unver.stage_status, CandidateStageStatus::Rejected);
    assert_eq!(unver.credibility_verdict.as_deref(), Some("unverifiable"));

    let low = cands
        .iter()
        .find(|c| c.title == "Low Score Partial Case")
        .unwrap();
    assert_eq!(low.stage_status, CandidateStageStatus::Rejected);
    assert_eq!(
        low.credibility_verdict.as_deref(),
        Some("partially_verified")
    );

    let pass = cands
        .iter()
        .find(|c| c.title == "Passing Partial Case")
        .unwrap();
    assert_eq!(pass.stage_status, CandidateStageStatus::Promoted);
}

#[tokio::test]
async fn test_cleanup_temp_tables_and_verify_entries_isolated_ledgers() {
    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());

    let executor = Arc::new(MockRoleExecutor::new(move |_spec, req, _opts| {
        match req.role.as_str() {
            "goal_planner" => mock_out(
                json!([{"slice_id": "s1", "label": "s1", "query_focus": "q"}]),
                "mock",
                "m1",
            ),
            "occurrence_discoverer" => mock_out(
                json!([{
                    "title": "Clean Item",
                    "summary": "Will trigger temp cleanup",
                    "occurrence_date": "2025-04-04",
                    "source_urls": ["https://example.de/clean"]
                }]),
                "mock",
                "m1",
            ),
            "credibility_evaluator" => mock_out(
                json!({
                    "is_relevant": true,
                    "credibility_score": 0.9,
                    "verdict": "verified",
                    "notes": "Good",
                    "follow_up_needed": false
                }),
                "mock",
                "m1",
            ),
            "record_verifier" => mock_out(
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.95,
                    "explanation": "Good",
                    "sources": []
                }),
                "mock",
                "m1",
            ),
            "goal_judge" => mock_out(
                json!({"verdict": "converged", "summary": "Done", "new_slices": []}),
                "mock",
                "m1",
            ),
            other => panic!("unexpected role: {other}"),
        }
    }));

    let engine =
        AutonomousResearchEngine::new(Arc::clone(&config), Arc::clone(&db)).with_executor(executor);
    let mut cfg = AutonomousGoalConfig::new("Cleanup test", "clean_tbl").with_max_rounds(2);
    cfg.enable_enrichment = false;
    cfg.cleanup_temp_tables = true;

    let report = engine
        .run(&cfg, &AgentRunOptions::new(), None)
        .await
        .unwrap();
    assert_eq!(report.status, "converged");
    assert_eq!(report.total_promoted, 1);

    // Staging state & candidates removed after convergence when cleanup_temp_tables is true.
    assert!(
        load_goal_state(&db, &report.state_table, &report.goal_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        list_candidates_for_goal(&db, &report.candidates_table, &report.goal_id, None)
            .await
            .unwrap()
            .is_empty()
    );

    // Verify per-record EvidenceLedger isolation in verify_entries.
    execute_surrealql(
        &*db,
        r#"
        DEFINE TABLE iso_tbl SCHEMALESS;
        CREATE iso_tbl:r1 CONTENT { title: 'Record 1' };
        CREATE iso_tbl:r2 CONTENT { title: 'Record 2' };
        "#,
    )
    .await
    .unwrap();

    let iso_exec = Arc::new(MockRoleExecutor::new(move |_spec, req, opts| {
        let ledger = opts.evidence_ledger.as_ref().expect("ledger should be set");
        if req.task.contains("Record 1") {
            ledger.record_discovered_url("https://real-r1.example/doc");
            mock_out(
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.9,
                    "explanation": "r1 verified",
                    "sources": ["https://real-r1.example/doc"]
                }),
                "mock",
                "m1",
            )
        } else {
            ledger.record_discovered_url("https://real-r2.example/doc");
            // Cite r1's URL — must be dropped because each record gets its own EvidenceLedger!
            mock_out(
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.9,
                    "explanation": "r2 cross-citation attempt",
                    "sources": ["https://real-r2.example/doc", "https://real-r1.example/doc"]
                }),
                "mock",
                "m1",
            )
        }
    }));

    let iso_engine = AutonomousResearchEngine::new(config, Arc::clone(&db)).with_executor(iso_exec);
    let iso_report = iso_engine
        .verify_entries(
            &VerifyEntriesConfig::new("iso_tbl"),
            &AgentRunOptions::new(),
        )
        .await
        .unwrap();
    assert_eq!(iso_report.total_processed, 2);
    let r2 = iso_report
        .entries
        .iter()
        .find(|e| e.record_id == "iso_tbl:r2")
        .unwrap();
    assert_eq!(r2.sources, vec!["https://real-r2.example/doc"]);
    assert_eq!(r2.unverified_sources, vec!["https://real-r1.example/doc"]);
}

struct SlowExecutor;

#[async_trait::async_trait]
impl RoleExecutor for SlowExecutor {
    async fn execute_role(
        &self,
        _spec: &RoleSpec,
        _request: &RoleTaskRequest,
        _base_options: &AgentRunOptions,
    ) -> Result<RoleExecutionOutput, AgentError> {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        mock_out(json!([]), "mock", "slow")
    }
}

#[tokio::test]
async fn test_timeout_checkpoints_stopped_timeout_state() {
    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());
    let engine = AutonomousResearchEngine::new(config, Arc::clone(&db))
        .with_executor(Arc::new(SlowExecutor));

    let mut cfg = AutonomousGoalConfig::new("Timeout checkpoint test", "timeout_tbl");
    cfg.timeout_secs = Some(1);
    let err = engine
        .run(&cfg, &AgentRunOptions::new(), None)
        .await
        .expect_err("slow run should time out");
    assert!(matches!(err, AgentError::Timeout(_)));

    let states = select_all_rows(&db, "timeout_tbl_goal_state").await;
    assert_eq!(states.len(), 1);
    assert_eq!(states[0]["status"], "stopped_timeout");
}

#[tokio::test]
async fn test_save_topic_watermark_and_incremental_run_topic_update() {
    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());

    let call_count = Arc::new(AtomicUsize::new(0));
    let call_count_cl = Arc::clone(&call_count);
    let seen_windows = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let seen_windows_cl = Arc::clone(&seen_windows);

    let executor = Arc::new(MockRoleExecutor::new(move |_spec, req, _opts| {
        call_count_cl.fetch_add(1, Ordering::SeqCst);
        match req.role.as_str() {
            "goal_planner" => {
                // Verify DB-stored discovery guidance reached the planner context.
                mock_out(
                    json!([{"slice_id": "s1", "label": "win", "query_focus": "search window"}]),
                    "mock",
                    "m1",
                )
            }
            "occurrence_discoverer" => {
                assert!(req.task.contains("Check official grid bulletins"));
                if req.task.contains("2026-01-11") && req.task.contains("2026-01-20") {
                    seen_windows_cl
                        .lock()
                        .unwrap()
                        .push("2026-01-11..2026-01-20".to_string());
                    mock_out(
                        json!([
                            {
                                "title": "Outage Jan 5",
                                "summary": "Duplicate from previous run",
                                "occurrence_date": "2026-01-05",
                                "location": "Hamburg",
                                "source_urls": ["https://grid.example/outage-1"]
                            },
                            {
                                "title": "Outage Jan 15",
                                "summary": "New outage in incremental window",
                                "occurrence_date": "2026-01-15",
                                "location": "Munich",
                                "source_urls": ["https://grid.example/outage-2"]
                            }
                        ]),
                        "mock",
                        "m1",
                    )
                } else {
                    seen_windows_cl.lock().unwrap().push("initial".to_string());
                    mock_out(
                        json!([{
                            "title": "Outage Jan 5",
                            "summary": "Initial outage",
                            "occurrence_date": "2026-01-05",
                            "location": "Hamburg",
                            "source_urls": ["https://grid.example/outage-1"]
                        }]),
                        "mock",
                        "m1",
                    )
                }
            }
            "credibility_evaluator" => {
                assert!(req.task.contains("Confirm MW loss reported"));
                mock_out(
                    json!({
                        "is_relevant": true,
                        "credibility_score": 0.9,
                        "verdict": "verified",
                        "notes": "Confirmed",
                        "follow_up_needed": true
                    }),
                    "mock",
                    "m1",
                )
            }
            "case_enricher" => {
                assert!(req.task.contains("Find restoration time"));
                mock_out(
                    json!({"restoration_hours": 4, "sources": ["https://grid.example/restored"]}),
                    "mock",
                    "m1",
                )
            }
            "record_verifier" => mock_out(
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.95,
                    "explanation": "Corroborated",
                    "sources": []
                }),
                "mock",
                "m1",
            ),
            "goal_judge" => mock_out(
                json!({"verdict": "converged", "summary": "Done", "new_slices": []}),
                "mock",
                "m1",
            ),
            other => panic!("unexpected role: {other}"),
        }
    }));

    let engine = AutonomousResearchEngine::new(config, Arc::clone(&db)).with_executor(executor);

    // 1. Initial run saves topic definition and advances last_covered_date to 2026-01-10.
    let mut cfg = AutonomousGoalConfig::new("Track regional grid outages", "grid_outages_tbl")
        .with_topic("Grid / Outages")
        .with_save_topic(true)
        .with_description("Regional electrical grid outages")
        .with_discovery_guidance("Check official grid bulletins")
        .with_date_range("2026-01-01", "2026-01-10")
        .with_max_rounds(2);
    cfg.evaluation_criteria = vec!["Confirm MW loss reported".to_string()];
    cfg.enrichment_objectives = vec!["Find restoration time".to_string()];

    let r1 = engine
        .run(&cfg, &AgentRunOptions::new(), None)
        .await
        .expect("initial topic run should succeed");
    assert_eq!(r1.status, "converged");
    assert_eq!(r1.topic, "grid_outages");
    assert_eq!(r1.total_promoted, 1);

    let stored = get_research_topic(&db, DEFAULT_TOPICS_TABLE, "grid_outages")
        .await
        .unwrap()
        .expect("topic should be persisted in registry");
    assert_eq!(stored.last_covered_date.as_deref(), Some("2026-01-10"));
    assert_eq!(stored.total_runs, 1);
    assert_eq!(stored.total_promoted_records, 1);

    // 2. Subsequent run_topic_update runs ONLY [2026-01-11, 2026-01-20], avoids dupes, advances watermark.
    let update_cfg = TopicUpdateConfig {
        topics: vec!["grid_outages".to_string()],
        target_end_date: Some("2026-01-20".to_string()),
        max_rounds: 2,
        ..Default::default()
    };
    let u1 = engine
        .run_topic_update(&update_cfg, &AgentRunOptions::new())
        .await
        .expect("incremental update should succeed");
    assert_eq!(u1.topics_processed, 1);
    assert_eq!(u1.topics_updated, 1);
    assert_eq!(u1.topics_skipped, 0);
    assert_eq!(u1.topics_failed, 0);
    assert_eq!(
        u1.results[0].window_start_date.as_deref(),
        Some("2026-01-11")
    );
    assert_eq!(u1.results[0].window_end_date.as_deref(), Some("2026-01-20"));
    assert_eq!(
        u1.results[0].previous_covered_date.as_deref(),
        Some("2026-01-10")
    );
    assert_eq!(
        u1.results[0].new_covered_date.as_deref(),
        Some("2026-01-20")
    );
    assert!(u1.results[0].success);
    assert!(!u1.results[0].skipped);

    let rows = select_all_rows(&db, "grid_outages_tbl").await;
    assert_eq!(
        rows.len(),
        2,
        "duplicate Outage Jan 5 must not create a 3rd row"
    );

    // 3. Re-running with the same target_end_date skips with 0 LLM calls.
    let calls_before_skip = call_count.load(Ordering::SeqCst);
    let u2 = engine
        .run_topic_update(&update_cfg, &AgentRunOptions::new())
        .await
        .expect("up-to-date check should succeed");
    assert_eq!(u2.topics_skipped, 1);
    assert_eq!(u2.topics_updated, 0);
    assert!(u2.results[0].skipped);
    assert!(u2.results[0].success);
    assert_eq!(u2.results[0].status, "up_to_date");
    assert_eq!(call_count.load(Ordering::SeqCst), calls_before_skip);

    let windows = seen_windows.lock().unwrap().clone();
    assert_eq!(windows, vec!["initial", "2026-01-11..2026-01-20"]);
}

#[tokio::test]
async fn test_run_inherits_metadata_from_db_and_batch_update_skips_disabled() {
    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());

    let enabled_topic = ResearchTopicRecord {
        topic: "port_disruptions".to_string(),
        goal: "Catalog port logistics disruptions".to_string(),
        description: "Maritime port delays".to_string(),
        result_table: "ports_tbl".to_string(),
        candidates_table: "ports_tbl_candidates".to_string(),
        state_table: "ports_tbl_goal_state".to_string(),
        result_table_ddl: None,
        candidates_table_ddl: None,
        state_table_ddl: None,
        omit_fields: vec![],
        discovery_guidance: Some("DB_PORT_GUIDANCE".to_string()),
        evaluation_criteria: vec!["DB_PORT_CRITERION".to_string()],
        enrichment_objectives: vec!["DB_PORT_ENRICHMENT".to_string()],
        recommended_result_fields: vec!["title".to_string(), "port_name".to_string()],
        region: Some("North Sea".to_string()),
        default_interval: None,
        min_credibility_score: Some(0.7),
        require_verification: Some(true),
        enable_enrichment: Some(true),
        auto_define_verification_fields: Some(true),
        enabled: true,
        initial_start_date: Some("2026-03-01".to_string()),
        last_covered_date: None,
        last_run_at: None,
        last_goal_id: None,
        last_run_status: None,
        total_runs: 0,
        total_promoted_records: 0,
        created_at: String::new(),
        updated_at: String::new(),
    };
    let mut disabled_topic = enabled_topic.clone();
    disabled_topic.topic = "disabled_topic".to_string();
    disabled_topic.result_table = "disabled_tbl".to_string();
    disabled_topic.candidates_table = "disabled_tbl_candidates".to_string();
    disabled_topic.state_table = "disabled_tbl_goal_state".to_string();
    disabled_topic.enabled = false;

    upsert_research_topic(&db, DEFAULT_TOPICS_TABLE, &enabled_topic)
        .await
        .unwrap();
    upsert_research_topic(&db, DEFAULT_TOPICS_TABLE, &disabled_topic)
        .await
        .unwrap();

    let executor = Arc::new(MockRoleExecutor::new(move |_spec, req, _opts| {
        match req.role.as_str() {
            "goal_planner" => {
                let ctx = req.context.as_deref().unwrap_or("");
                assert!(ctx.contains("Catalog port logistics disruptions"));
                assert!(ctx.contains("North Sea"));
                mock_out(
                    json!([{"slice_id": "s1", "label": "p1", "query_focus": "ports"}]),
                    "mock",
                    "m1",
                )
            }
            "occurrence_discoverer" => {
                assert!(req.task.contains("DB_PORT_GUIDANCE"));
                mock_out(
                    json!([{
                        "title": "Rotterdam Berth Delay",
                        "summary": "Storm delay at berth 4",
                        "occurrence_date": "2026-03-05",
                        "location": "Rotterdam",
                        "source_urls": ["https://port.example/delay-1"]
                    }]),
                    "mock",
                    "m1",
                )
            }
            "credibility_evaluator" => {
                assert!(req.task.contains("DB_PORT_CRITERION"));
                mock_out(
                    json!({
                        "is_relevant": true,
                        "credibility_score": 0.85,
                        "verdict": "verified",
                        "notes": "Verified",
                        "follow_up_needed": true
                    }),
                    "mock",
                    "m1",
                )
            }
            "case_enricher" => {
                assert!(req.task.contains("DB_PORT_ENRICHMENT"));
                mock_out(
                    json!({"delay_hours": 18, "sources": ["https://port.example/delay-1-final"]}),
                    "mock",
                    "m1",
                )
            }
            "record_verifier" => mock_out(
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.9,
                    "explanation": "Confirmed",
                    "sources": []
                }),
                "mock",
                "m1",
            ),
            "goal_judge" => mock_out(
                json!({"verdict": "converged", "summary": "Done", "new_slices": []}),
                "mock",
                "m1",
            ),
            other => panic!("unexpected role: {other}"),
        }
    }));

    let engine = AutonomousResearchEngine::new(config, Arc::clone(&db)).with_executor(executor);

    // 1. Calling run() with ONLY topic + date range inherits goal, table, guidance, criteria, enrichment from DB!
    let minimal_cfg = AutonomousGoalConfig {
        topic: Some("port_disruptions".to_string()),
        start_date: Some("2026-03-01".to_string()),
        end_date: Some("2026-03-10".to_string()),
        max_rounds: 2,
        ..Default::default()
    };
    let r1 = engine
        .run(&minimal_cfg, &AgentRunOptions::new(), None)
        .await
        .expect("minimal topic-only run should inherit DB definition");
    assert_eq!(r1.status, "converged");
    assert_eq!(r1.result_table, "ports_tbl");
    assert_eq!(r1.total_promoted, 1);

    // 2. Batch run_topic_update with run_all_enabled = true updates only enabled topics and skips disabled_topic.
    let batch_cfg = TopicUpdateConfig {
        run_all_enabled: true,
        target_end_date: Some("2026-03-15".to_string()),
        max_rounds: 2,
        ..Default::default()
    };
    let batch_report = engine
        .run_topic_update(&batch_cfg, &AgentRunOptions::new())
        .await
        .expect("batch update should succeed");
    assert_eq!(batch_report.topics_processed, 1);
    assert_eq!(batch_report.topics_updated, 1);
    assert_eq!(batch_report.topics_skipped, 0);
    assert_eq!(batch_report.topics_failed, 0);
    assert_eq!(batch_report.results[0].topic, "port_disruptions");
    assert_eq!(
        batch_report.results[0].window_start_date.as_deref(),
        Some("2026-03-11")
    );
    assert_eq!(
        batch_report.results[0].new_covered_date.as_deref(),
        Some("2026-03-15")
    );
}

#[tokio::test]
async fn test_topic_update_skips_explicit_disabled_isolates_missing_and_fails_non_converged() {
    let db = setup_mem_db().await;
    let config = Arc::new(AppConfig::default());

    let enabled_topic = ResearchTopicRecord {
        topic: "active_topic".to_string(),
        goal: "Track active incidents".to_string(),
        description: "Active topic".to_string(),
        result_table: "active_tbl".to_string(),
        candidates_table: "active_tbl_candidates".to_string(),
        state_table: "active_tbl_goal_state".to_string(),
        result_table_ddl: None,
        candidates_table_ddl: None,
        state_table_ddl: None,
        omit_fields: vec![],
        discovery_guidance: None,
        evaluation_criteria: vec![],
        enrichment_objectives: vec![],
        recommended_result_fields: vec!["title".to_string()],
        region: None,
        default_interval: None,
        min_credibility_score: Some(0.7),
        require_verification: Some(false),
        enable_enrichment: Some(false),
        auto_define_verification_fields: Some(false),
        enabled: true,
        initial_start_date: Some("2026-01-01".to_string()),
        last_covered_date: None,
        last_run_at: None,
        last_goal_id: None,
        last_run_status: None,
        total_runs: 0,
        total_promoted_records: 0,
        created_at: String::new(),
        updated_at: String::new(),
    };
    let mut disabled_topic = enabled_topic.clone();
    disabled_topic.topic = "disabled_explicit".to_string();
    disabled_topic.result_table = "disabled_explicit_tbl".to_string();
    disabled_topic.candidates_table = "disabled_explicit_candidates".to_string();
    disabled_topic.state_table = "disabled_explicit_state".to_string();
    disabled_topic.enabled = false;

    upsert_research_topic(&db, DEFAULT_TOPICS_TABLE, &enabled_topic)
        .await
        .unwrap();
    upsert_research_topic(&db, DEFAULT_TOPICS_TABLE, &disabled_topic)
        .await
        .unwrap();

    let judge_converge = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let judge_converge_cl = Arc::clone(&judge_converge);

    let executor = Arc::new(MockRoleExecutor::new(move |_spec, req, _opts| {
        match req.role.as_str() {
            "goal_planner" => mock_out(
                json!([{"slice_id": "s1", "label": "w1", "query_focus": "incidents"}]),
                "mock",
                "m1",
            ),
            "occurrence_discoverer" => mock_out(
                json!([{
                    "title": "Incident A",
                    "summary": "Details",
                    "occurrence_date": "2026-01-05",
                    "location": "Berlin",
                    "source_urls": ["https://example.org/a"]
                }]),
                "mock",
                "m1",
            ),
            "credibility_evaluator" => mock_out(
                json!({
                    "is_relevant": true,
                    "credibility_score": 0.9,
                    "verdict": "verified",
                    "notes": "OK",
                    "follow_up_needed": false
                }),
                "mock",
                "m1",
            ),
            "goal_judge" => {
                if judge_converge_cl.load(Ordering::SeqCst) {
                    mock_out(
                        json!({"verdict": "converged", "summary": "Done", "new_slices": []}),
                        "mock",
                        "m1",
                    )
                } else {
                    mock_out(
                        json!({"verdict": "continue", "summary": "Need more", "new_slices": []}),
                        "mock",
                        "m1",
                    )
                }
            }
            other => panic!("unexpected role: {other}"),
        }
    }));

    let engine = AutonomousResearchEngine::new(config, Arc::clone(&db)).with_executor(executor);

    // 1. Explicit batch with disabled + missing + non-converged active topic.
    let cfg = TopicUpdateConfig {
        topics: vec![
            "disabled_explicit".to_string(),
            "missing_topic".to_string(),
            "active_topic".to_string(),
        ],
        target_end_date: Some("2026-01-31".to_string()),
        max_rounds: 1,
        ..Default::default()
    };
    let report = engine
        .run_topic_update(&cfg, &AgentRunOptions::new())
        .await
        .expect("mixed explicit batch should isolate errors instead of aborting");

    assert_eq!(report.topics_processed, 3);
    assert_eq!(report.topics_updated, 0);
    assert_eq!(report.topics_skipped, 1);
    assert_eq!(report.topics_failed, 2);

    let by_topic: std::collections::HashMap<_, _> = report
        .results
        .iter()
        .map(|r| (r.topic.as_str(), r))
        .collect();

    let d = by_topic["disabled_explicit"];
    assert!(d.skipped);
    assert!(d.success);
    assert_eq!(d.status, "disabled");

    let m = by_topic["missing_topic"];
    assert!(!m.skipped);
    assert!(!m.success);
    assert_eq!(m.status, "not_found");

    let a = by_topic["active_topic"];
    assert!(!a.skipped);
    assert!(!a.success);
    assert_eq!(a.status, "stopped_max_rounds");
    assert_eq!(a.new_covered_date, None);

    // Non-converged run recorded last_run_at but left last_covered_date = None.
    let after_fail = get_research_topic(&db, DEFAULT_TOPICS_TABLE, "active_topic")
        .await
        .unwrap()
        .unwrap();
    assert!(after_fail.last_run_at.is_some());
    assert_eq!(after_fail.last_covered_date, None);

    // 2. Subsequent converged run STILL starts from initial_start_date (2026-01-01), NOT last_run_at!
    judge_converge.store(true, Ordering::SeqCst);
    let retry_cfg = TopicUpdateConfig {
        topics: vec!["active_topic".to_string()],
        target_end_date: Some("2026-01-31".to_string()),
        max_rounds: 2,
        ..Default::default()
    };
    let r2 = engine
        .run_topic_update(&retry_cfg, &AgentRunOptions::new())
        .await
        .expect("retry should succeed");
    assert_eq!(r2.topics_updated, 1);
    assert_eq!(r2.topics_failed, 0);
    assert!(r2.results[0].success);
    assert_eq!(
        r2.results[0].window_start_date.as_deref(),
        Some("2026-01-01")
    );
    assert_eq!(r2.results[0].window_end_date.as_deref(), Some("2026-01-31"));
    assert_eq!(
        r2.results[0].new_covered_date.as_deref(),
        Some("2026-01-31")
    );
}

struct DelayingTopicExecutor {
    in_flight: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl RoleExecutor for DelayingTopicExecutor {
    async fn execute_role(
        &self,
        spec: &RoleSpec,
        _request: &RoleTaskRequest,
        _base_options: &AgentRunOptions,
    ) -> Result<RoleExecutionOutput, AgentError> {
        let output = match spec.role.as_str() {
            "occurrence_discoverer" => {
                let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(120)).await;
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                "[]".to_string()
            }
            "goal_judge" => json!({
                "verdict": "converged",
                "summary": "Done",
                "coverage_notes": [],
                "new_slices": []
            })
            .to_string(),
            _ => "[]".to_string(),
        };
        Ok(RoleExecutionOutput {
            output,
            model_used: "mock".to_string(),
            provider: "mock".to_string(),
            duration_ms: 120,
        })
    }
}

#[tokio::test]
async fn test_run_topic_update_parallel_independent_and_serializes_shared_table() {
    let db = Arc::new(AppDb::Local(
        init_memory_db("par_topic_ns", "par_topic_db")
            .await
            .unwrap(),
    ));
    ensure_topics_table(&db, DEFAULT_TOPICS_TABLE)
        .await
        .unwrap();

    let mk_topic = |topic: &str, result_table: &str| ResearchTopicRecord {
        topic: topic.to_string(),
        goal: format!("Track {topic}"),
        description: String::new(),
        result_table: result_table.to_string(),
        candidates_table: format!("{result_table}_candidates"),
        state_table: format!("{result_table}_goal_state"),
        result_table_ddl: None,
        candidates_table_ddl: None,
        state_table_ddl: None,
        omit_fields: vec![],
        discovery_guidance: None,
        evaluation_criteria: vec![],
        enrichment_objectives: vec![],
        recommended_result_fields: vec![],
        region: None,
        default_interval: Some("monthly".to_string()),
        min_credibility_score: Some(0.6),
        require_verification: Some(true),
        enable_enrichment: Some(false),
        auto_define_verification_fields: Some(false),
        enabled: true,
        initial_start_date: Some("2026-01-01".to_string()),
        last_covered_date: None,
        last_run_at: None,
        last_goal_id: None,
        last_run_status: None,
        total_runs: 0,
        total_promoted_records: 0,
        created_at: "2026-01-01T00:00:00Z".to_string(),
        updated_at: "2026-01-01T00:00:00Z".to_string(),
    };

    upsert_research_topic(&db, DEFAULT_TOPICS_TABLE, &mk_topic("ind_a", "table_a"))
        .await
        .unwrap();
    upsert_research_topic(&db, DEFAULT_TOPICS_TABLE, &mk_topic("ind_b", "table_b"))
        .await
        .unwrap();
    upsert_research_topic(
        &db,
        DEFAULT_TOPICS_TABLE,
        &mk_topic("shared_1", "table_shared"),
    )
    .await
    .unwrap();
    upsert_research_topic(
        &db,
        DEFAULT_TOPICS_TABLE,
        &mk_topic("shared_2", "table_shared"),
    )
    .await
    .unwrap();

    // 1. Independent topics with distinct result_table execute concurrently and preserve order
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let engine = AutonomousResearchEngine::new(Arc::new(AppConfig::default()), Arc::clone(&db))
        .with_executor(Arc::new(DelayingTopicExecutor {
            in_flight: Arc::clone(&in_flight),
            peak: Arc::clone(&peak),
        }));

    let rep = engine
        .run_topic_update(
            &TopicUpdateConfig {
                topics: vec!["ind_b".to_string(), "ind_a".to_string()],
                target_end_date: Some("2026-01-31".to_string()),
                max_rounds: 2,
                max_parallel_topics: 2,
                ..Default::default()
            },
            &AgentRunOptions::new(),
        )
        .await
        .unwrap();
    assert_eq!(rep.topics_updated, 2);
    assert_eq!(rep.topics_failed, 0);
    let ordered_names: Vec<&str> = rep.results.iter().map(|r| r.topic.as_str()).collect();
    assert_eq!(ordered_names, vec!["ind_b", "ind_a"]);
    assert!(
        peak.load(Ordering::SeqCst) >= 2,
        "Expected independent topics to overlap (peak >= 2), got {}",
        peak.load(Ordering::SeqCst)
    );

    // 2. Topics sharing the same result_table are serialized automatically
    let shared_in_flight = Arc::new(AtomicUsize::new(0));
    let shared_peak = Arc::new(AtomicUsize::new(0));
    let shared_engine =
        AutonomousResearchEngine::new(Arc::new(AppConfig::default()), Arc::clone(&db))
            .with_executor(Arc::new(DelayingTopicExecutor {
                in_flight: Arc::clone(&shared_in_flight),
                peak: Arc::clone(&shared_peak),
            }));

    let shared_rep = shared_engine
        .run_topic_update(
            &TopicUpdateConfig {
                topics: vec!["shared_1".to_string(), "shared_2".to_string()],
                target_end_date: Some("2026-01-31".to_string()),
                max_rounds: 2,
                max_parallel_topics: 2,
                ..Default::default()
            },
            &AgentRunOptions::new(),
        )
        .await
        .unwrap();
    assert_eq!(shared_rep.topics_updated, 2);
    assert_eq!(shared_rep.topics_failed, 0);
    assert_eq!(
        shared_peak.load(Ordering::SeqCst),
        1,
        "Topics sharing a result_table must NOT overlap"
    );
}
