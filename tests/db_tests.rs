#![allow(clippy::await_holding_lock)]

use ai::config::{AppConfig, DatabaseConfig};
use ai::db::{
    AppDb, LocalDb, create_gdp_record, create_gdp_records, create_homecide_record,
    create_homecide_records, delete_all_gdp_records, delete_all_homecides,
    delete_gdp_records_by_year, delete_homecides_by_citizenship, delete_homecides_by_city,
    get_all_gdp_records, get_all_homecides, get_db_info, get_defined_tables,
    get_gdp_records_by_year, get_homecides_by_citizenship, get_homecides_by_city,
    get_homecides_by_weapon, get_table_info, init_db_from_config, init_memory_db,
};
use ai::{GdpRecord, Homecides};

#[tokio::test]
async fn test_db_initialization() {
    let db: LocalDb = init_memory_db("test_ns", "test_db")
        .await
        .expect("Failed to init in-memory database");

    let config = DatabaseConfig {
        endpoint: "mem://".to_string(),
        namespace: "test_custom_ns".to_string(),
        database: "test_custom_db".to_string(),
        username: None,
        password: None,
    };

    let config_db: AppDb = init_db_from_config(&config)
        .await
        .expect("Failed to init db from config");

    let gdp_initial: Vec<GdpRecord> = get_all_gdp_records(&db).await.unwrap();
    assert!(gdp_initial.is_empty());

    let gdp_custom_initial: Vec<GdpRecord> = get_all_gdp_records(&config_db).await.unwrap();
    assert!(gdp_custom_initial.is_empty());
}

#[test]
fn test_homecides_json_serde_roundtrip() {
    let json_data = r#"{
        "citiy": "Berlin",
        "Citizenship": "German",
        "Date": "2026-01-15T00:00:00Z",
        "weapon": "Knife",
        "Prison_time": "15y",
        "Other_sentence": "None"
    }"#;
    let res: Result<Homecides, _> = serde_json::from_str(json_data);
    assert!(res.is_ok(), "Failed to deserialize JSON: {:?}", res.err());
}

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[tokio::test]
async fn test_gdp_record_crud_lifecycle() {
    let db = init_memory_db("test_gdp_ns", "test_gdp_db")
        .await
        .expect("Failed to init db");

    // 1. Create single record
    let record_1990 = GdpRecord {
        year: "1990".to_string(),
        gdp: 1.77,
    };
    let created = create_gdp_record(&db, &record_1990)
        .await
        .expect("Failed to insert single record");
    assert!(created.is_some());
    assert_eq!(created.unwrap().year, "1990");

    // 2. Create bulk records
    let bulk_records = vec![
        GdpRecord {
            year: "1995".to_string(),
            gdp: 2.59,
        },
        GdpRecord {
            year: "2000".to_string(),
            gdp: 1.95,
        },
        GdpRecord {
            year: "2000".to_string(),
            gdp: 1.96, // duplicate year for query test
        },
    ];
    let created_bulk = create_gdp_records(&db, &bulk_records)
        .await
        .expect("Failed to insert bulk records");
    assert_eq!(created_bulk.len(), 3);

    // 3. Read all records
    let all_records = get_all_gdp_records(&db)
        .await
        .expect("Failed to fetch all records");
    assert_eq!(all_records.len(), 4);

    // 4. Query by year
    let records_2000 = get_gdp_records_by_year(&db, "2000")
        .await
        .expect("Failed to query by year");
    assert_eq!(records_2000.len(), 2);
    assert!(records_2000.iter().all(|r| r.year == "2000"));

    let records_1990 = get_gdp_records_by_year(&db, "1990")
        .await
        .expect("Failed to query by year");
    assert_eq!(records_1990.len(), 1);
    assert_eq!(records_1990[0].gdp, 1.77);

    // 5. Delete by year
    let deleted_2000 = delete_gdp_records_by_year(&db, "2000")
        .await
        .expect("Failed to delete records by year");
    assert_eq!(deleted_2000.len(), 2);

    let remaining_2000 = get_gdp_records_by_year(&db, "2000")
        .await
        .expect("Failed to query 2000 after delete");
    assert!(remaining_2000.is_empty());

    let remaining_all = get_all_gdp_records(&db)
        .await
        .expect("Failed to fetch remaining records");
    assert_eq!(remaining_all.len(), 2);

    // 6. Delete all
    let deleted_all = delete_all_gdp_records(&db)
        .await
        .expect("Failed to delete all GDP records");
    assert_eq!(deleted_all.len(), 2);

    let final_check = get_all_gdp_records(&db)
        .await
        .expect("Failed to fetch records after purge");
    assert!(final_check.is_empty());
}

#[tokio::test]
async fn test_homecides_crud_lifecycle() {
    let db = init_memory_db("test_homecides_ns", "test_homecides_db")
        .await
        .expect("Failed to init db");

    // 1. Create single record
    let record1 = Homecides {
        citiy: "Berlin".to_string(),
        Citizenship: "German".to_string(),
        Date: "2026-01-15T10:00:00Z".parse().unwrap(),
        weapon: "Knife".to_string(),
        Prison_time: "15y".parse().unwrap(),
        Other_sentence: "None".to_string(),
    };
    let created = create_homecide_record(&db, &record1)
        .await
        .expect("Failed to insert single record");
    assert!(created.is_some());
    let created_unwrapped = created.unwrap();
    assert_eq!(created_unwrapped.citiy, "Berlin");
    assert_eq!(created_unwrapped.Citizenship, "German");
    assert_eq!(created_unwrapped.weapon, "Knife");

    // 2. Create bulk records
    let bulk_records = vec![
        Homecides {
            citiy: "Berlin".to_string(),
            Citizenship: "Polish".to_string(),
            Date: "2026-01-18T14:30:00Z".parse().unwrap(),
            weapon: "Firearm".to_string(),
            Prison_time: "20y".parse().unwrap(),
            Other_sentence: "Fine 5000 EUR".to_string(),
        },
        Homecides {
            citiy: "Hamburg".to_string(),
            Citizenship: "German".to_string(),
            Date: "2026-01-20T21:00:00Z".parse().unwrap(),
            weapon: "Knife".to_string(),
            Prison_time: "12y".parse().unwrap(),
            Other_sentence: "Probation".to_string(),
        },
        Homecides {
            citiy: "Berlin".to_string(),
            Citizenship: "German".to_string(),
            Date: "2026-01-25T08:00:00Z".parse().unwrap(),
            weapon: "Blunt Object".to_string(),
            Prison_time: "10y".parse().unwrap(),
            Other_sentence: "None".to_string(),
        },
    ];
    let created_bulk = create_homecide_records(&db, &bulk_records)
        .await
        .expect("Failed to insert bulk records");
    assert_eq!(created_bulk.len(), 3);

    // 3. Read all records
    let all_records = get_all_homecides(&db)
        .await
        .expect("Failed to get all homecides");
    assert_eq!(all_records.len(), 4);

    // 4. Query by city
    let berlin_records = get_homecides_by_city(&db, "Berlin")
        .await
        .expect("Failed to get homecides by city");
    assert_eq!(berlin_records.len(), 3);
    assert!(berlin_records.iter().all(|h| h.citiy == "Berlin"));

    // 5. Query by citizenship
    let german_records = get_homecides_by_citizenship(&db, "German")
        .await
        .expect("Failed to filter by citizenship");
    assert_eq!(german_records.len(), 3);
    assert!(german_records.iter().all(|h| h.Citizenship == "German"));

    // 6. Query by weapon
    let knife_records = get_homecides_by_weapon(&db, "Knife")
        .await
        .expect("Failed to filter by weapon");
    assert_eq!(knife_records.len(), 2);
    assert!(knife_records.iter().all(|h| h.weapon == "Knife"));

    // 7. Delete by city
    let deleted_hamburg = delete_homecides_by_city(&db, "Hamburg")
        .await
        .expect("Failed to delete by city");
    assert_eq!(deleted_hamburg.len(), 1);

    let remaining_hamburg = get_homecides_by_city(&db, "Hamburg")
        .await
        .expect("Failed to query hamburg after delete");
    assert!(remaining_hamburg.is_empty());

    // 8. Delete by citizenship
    let deleted_polish = delete_homecides_by_citizenship(&db, "Polish")
        .await
        .expect("Failed to delete by citizenship");
    assert_eq!(deleted_polish.len(), 1);

    let remaining_all = get_all_homecides(&db)
        .await
        .expect("Failed to get all records after deletion");
    assert_eq!(remaining_all.len(), 2);

    // 9. Delete all
    let deleted_all = delete_all_homecides(&db)
        .await
        .expect("Failed to delete all records");
    assert_eq!(deleted_all.len(), 2);

    let final_check = get_all_homecides(&db)
        .await
        .expect("Failed to fetch records after purge");
    assert!(final_check.is_empty());
}

#[tokio::test]
async fn test_db_schema_introspection() {
    let db = init_memory_db("data", "ai")
        .await
        .expect("Failed to init db");

    let record = Homecides {
        citiy: "Berlin".to_string(),
        Citizenship: "German".to_string(),
        Date: "2026-01-01T00:00:00Z".parse().unwrap(),
        weapon: "Knife".to_string(),
        Prison_time: "10y".parse().unwrap(),
        Other_sentence: "None".to_string(),
    };
    create_homecide_record(&db, &record).await.unwrap();

    let db_info = get_db_info(&db).await.expect("Failed to query INFO FOR DB");
    assert!(!db_info.is_null());

    let tables = get_defined_tables(&db)
        .await
        .expect("Failed to query defined tables");
    assert!(tables.contains(&"homecides".to_string()));

    let table_info = get_table_info(&db, "homecides")
        .await
        .expect("Failed to query table info");
    assert!(!table_info.is_null());
}

#[tokio::test]
async fn test_env_var_credential_overrides() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    unsafe {
        std::env::set_var("SURREAL_PASS", "test_env_password_123");
        std::env::set_var("SURREAL_USER", "test_env_user");
        std::env::set_var("SURREAL_URL", "ws://127.0.0.1:8000");
        std::env::set_var("SURREAL_NS", "data");
        std::env::set_var("SURREAL_DB", "ai");
        std::env::set_var("GEMINI_API_KEY", "test_env_gemini_key");
        std::env::set_var("VAULT_ENABLED", "false");
    }

    let config = AppConfig::load()
        .await
        .expect("Failed to load config with env vars");
    assert_eq!(config.gemini_api_key, "test_env_gemini_key");
    assert_eq!(config.db.password.as_deref(), Some("test_env_password_123"));
    assert_eq!(config.db.username.as_deref(), Some("test_env_user"));
    assert_eq!(config.db.endpoint, "ws://127.0.0.1:8000");
    assert_eq!(config.db.namespace, "data");
    assert_eq!(config.db.database, "ai");

    unsafe {
        std::env::remove_var("SURREAL_PASS");
        std::env::remove_var("SURREAL_USER");
        std::env::remove_var("SURREAL_URL");
        std::env::remove_var("SURREAL_NS");
        std::env::remove_var("SURREAL_DB");
        std::env::remove_var("GEMINI_API_KEY");
        std::env::remove_var("VAULT_ENABLED");
    }
}

#[tokio::test]
async fn test_app_surrealdb_env_vars() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    unsafe {
        std::env::remove_var("SURREAL_PASS");
        std::env::remove_var("SURREAL_USER");
        std::env::set_var("APP_SURREALDB_PASS", "app_pass_test");
        std::env::set_var("APP_SURREALDB_USER", "app_user_test");
        std::env::set_var("GEMINI_API_KEY", "test_key");
        std::env::set_var("VAULT_ENABLED", "false");
    }

    let config = AppConfig::load()
        .await
        .expect("Failed to load config with APP_SURREALDB env vars");
    assert_eq!(config.db.password.as_deref(), Some("app_pass_test"));
    assert_eq!(config.db.username.as_deref(), Some("app_user_test"));

    unsafe {
        std::env::remove_var("APP_SURREALDB_PASS");
        std::env::remove_var("APP_SURREALDB_USER");
        std::env::remove_var("VAULT_ENABLED");
    }
}

#[tokio::test]
async fn test_db_check_auth_local() {
    let mem_config = DatabaseConfig {
        endpoint: "mem://".to_string(),
        namespace: "data".to_string(),
        database: "ai".to_string(),
        username: None,
        password: None,
    };
    let db = init_db_from_config(&mem_config)
        .await
        .expect("Local DB check_auth should succeed");
    assert!(db.check_auth().await.is_ok());
}

#[test]
fn test_strip_null_fields() {
    use ai::db::write::strip_null_fields;
    let input = serde_json::json!({
        "url": "https://example.com/crime-report",
        "crime_id": null,
        "nested": {
            "status": "Pending",
            "notes": null
        },
        "tags": [1, null, "test"]
    });
    let output = strip_null_fields(&input);
    assert_eq!(
        output,
        serde_json::json!({
            "url": "https://example.com/crime-report",
            "nested": {
                "status": "Pending"
            },
            "tags": [1, null, "test"]
        })
    );
}

#[test]
fn test_coerce_surrealql_literals() {
    use ai::db::write::coerce_surrealql_literals;
    let json_str = r#"[{"fetched_at":"2026-09-06T14:08:00Z","incident_date":"2000-02-20","url":"https://example.com"}]"#;
    let coerced = coerce_surrealql_literals(json_str);
    assert_eq!(
        coerced,
        r#"[{"fetched_at":<datetime>'2026-09-06T14:08:00Z',"incident_date":<datetime>'2000-02-20',"url":"https://example.com"}]"#
    );
}

#[tokio::test]
async fn test_vault_env_overrides() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    unsafe {
        std::env::set_var("GEMINI_API_KEY", "test_key");
        std::env::set_var("VAULT_ENABLED", "false");
        std::env::set_var("VAULT_ADDR", "http://openbao.local:8200");
        std::env::set_var("VAULT_TOKEN", "token_env_123");
        std::env::set_var("VAULT_MOUNT", "secret_mount");
        std::env::set_var("VAULT_PATH", "ai_app");
        std::env::set_var("VAULT_NAMESPACE", "custom_ns");
        std::env::set_var("VAULT_KV_VERSION", "2");
    }

    let config = AppConfig::load_from_config().expect("load_from_config should succeed");
    assert!(!config.vault.enabled);
    assert_eq!(config.vault.address, "http://openbao.local:8200");
    assert_eq!(config.vault.token.as_deref(), Some("token_env_123"));
    assert_eq!(config.vault.mount, "secret_mount");
    assert_eq!(config.vault.path, "ai_app");
    assert_eq!(config.vault.namespace.as_deref(), Some("custom_ns"));
    assert_eq!(config.vault.kv_version, 2);

    unsafe {
        std::env::remove_var("VAULT_ADDR");
        std::env::remove_var("VAULT_TOKEN");
        std::env::remove_var("VAULT_MOUNT");
        std::env::remove_var("VAULT_PATH");
        std::env::remove_var("VAULT_NAMESPACE");
        std::env::remove_var("VAULT_KV_VERSION");
    }
}

#[tokio::test]
async fn test_vault_approle_env_overrides() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    unsafe {
        std::env::set_var("GEMINI_API_KEY", "test_key");
        std::env::set_var("VAULT_ENABLED", "false");
        std::env::set_var("OPENBAO_ROLE_ID", "openbao_role_123");
        std::env::set_var("OPENBAO_SECRET_ID", "openbao_secret_456");
        std::env::set_var("OPENBAO_AUTH_MOUNT", "openbao_approle");
    }

    let config = AppConfig::load_from_config().expect("load_from_config should succeed");
    assert_eq!(config.vault.role_id.as_deref(), Some("openbao_role_123"));
    assert_eq!(
        config.vault.secret_id.as_deref(),
        Some("openbao_secret_456")
    );
    assert_eq!(config.vault.auth_mount, "openbao_approle");

    // VAULT_* variables take precedence over OPENBAO_* aliases
    unsafe {
        std::env::set_var("VAULT_ROLE_ID", "vault_role_789");
        std::env::set_var("VAULT_SECRET_ID", "vault_secret_012");
        std::env::set_var("VAULT_AUTH_MOUNT", "vault_approle");
    }

    let config2 = AppConfig::load_from_config().expect("load_from_config should succeed");
    assert_eq!(config2.vault.role_id.as_deref(), Some("vault_role_789"));
    assert_eq!(config2.vault.secret_id.as_deref(), Some("vault_secret_012"));
    assert_eq!(config2.vault.auth_mount, "vault_approle");

    // VAULT_APPROLE_MOUNT alias applies when *_AUTH_MOUNT variables are unset
    unsafe {
        std::env::remove_var("VAULT_AUTH_MOUNT");
        std::env::remove_var("OPENBAO_AUTH_MOUNT");
        std::env::set_var("VAULT_APPROLE_MOUNT", "vault_approle_alias");
    }

    let config3 = AppConfig::load_from_config().expect("load_from_config should succeed");
    assert_eq!(config3.vault.auth_mount, "vault_approle_alias");

    unsafe {
        std::env::remove_var("OPENBAO_ROLE_ID");
        std::env::remove_var("OPENBAO_SECRET_ID");
        std::env::remove_var("VAULT_ROLE_ID");
        std::env::remove_var("VAULT_SECRET_ID");
        std::env::remove_var("VAULT_APPROLE_MOUNT");
    }
}

#[tokio::test]
async fn test_vault_auto_renew_env_overrides() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    unsafe {
        std::env::set_var("GEMINI_API_KEY", "test_key");
        std::env::set_var("VAULT_ENABLED", "false");
        std::env::set_var("VAULT_AUTO_RENEW", "false");
        std::env::set_var("VAULT_RENEW_INCREMENT", "2h");
    }

    let config = AppConfig::load_from_config().expect("load_from_config should succeed");
    assert!(!config.vault.auto_renew);
    assert_eq!(config.vault.renew_increment.as_deref(), Some("2h"));

    unsafe {
        std::env::remove_var("VAULT_AUTO_RENEW");
        std::env::remove_var("VAULT_RENEW_INCREMENT");
    }
}

#[tokio::test]
async fn test_vault_enabled_strict_abort_when_unreachable() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    unsafe {
        std::env::set_var("GEMINI_API_KEY", "test_key");
        std::env::set_var("VAULT_ENABLED", "true");
        std::env::set_var("VAULT_ADDR", "http://127.0.0.1:59998");
        std::env::set_var("VAULT_TOKEN", "dummy_test_token");
        std::env::set_var("VAULT_PATH", "nonexistent_secret");
    }

    let result = AppConfig::load().await;
    assert!(
        result.is_err(),
        "AppConfig::load() must return Err when Vault is enabled and unreachable"
    );

    unsafe {
        std::env::remove_var("VAULT_ENABLED");
        std::env::remove_var("VAULT_ADDR");
        std::env::remove_var("VAULT_TOKEN");
        std::env::remove_var("VAULT_PATH");
    }
}

#[tokio::test]
async fn test_vault_token_renewer_disabled_returns_none() {
    let config = ai::vault::VaultConfig {
        enabled: false,
        ..Default::default()
    };
    let renewer = config.start_token_renewer().await.unwrap();
    assert!(renewer.is_none());
}

#[tokio::test]
async fn test_vault_token_renewer_spawns_and_cancels() {
    let config = ai::vault::VaultConfig {
        enabled: true,
        auto_renew: true,
        address: "http://127.0.0.1:59997".to_string(), // Unreachable mock
        token: Some("dummy_test_token".to_string()),
        ..Default::default()
    };

    let mut renewer = config
        .start_token_renewer()
        .await
        .unwrap()
        .expect("Should return Some(RenewerHandle)");
    assert!(!renewer.is_finished());
    renewer.stop();
    let res = renewer.wait_for_completion().await;
    assert!(res.is_ok());
}

#[test]
fn test_escape_surreal_str() {
    assert_eq!(
        ai::db::escape_surreal_str("O'Brien\\test"),
        "O\\'Brien\\\\test"
    );
    assert_eq!(ai::db::escape_surreal_str("plain"), "plain");
}

#[tokio::test]
async fn test_agent_skills_crud_and_frontmatter_parsing() {
    use ai::db::{
        AgentSkill, AppDb, delete_skill, get_skill, init_memory_db, list_skills,
        normalize_and_validate_skill_name, parse_skill_markdown, upsert_skill,
    };

    // Frontmatter parsing (BOM + CRLF + quoted values)
    let raw = "\u{feff}---\r\nname: \"orx-lit-review\"\r\ndescription: 'Answer from research literature'\r\n---\r\n# Literature Review\r\nUse paper_discover first.";
    let parsed = parse_skill_markdown(raw);
    assert_eq!(parsed.name.as_deref(), Some("orx-lit-review"));
    assert_eq!(
        parsed.description.as_deref(),
        Some("Answer from research literature")
    );
    assert_eq!(
        parsed.body,
        "# Literature Review\nUse paper_discover first."
    );

    // No frontmatter falls back to full trimmed body
    let plain = parse_skill_markdown("  Plain instructions  ");
    assert!(plain.name.is_none());
    assert!(plain.description.is_none());
    assert_eq!(plain.body, "Plain instructions");

    // Name validation
    assert_eq!(
        normalize_and_validate_skill_name("  ORX_Lit-Review  ").unwrap(),
        "orx_lit-review"
    );
    assert!(normalize_and_validate_skill_name("").is_err());
    assert!(normalize_and_validate_skill_name("-bad-start").is_err());
    assert!(normalize_and_validate_skill_name("bad name!").is_err());

    let db = AppDb::Local(
        init_memory_db("test_skills_ns", "test_skills_db")
            .await
            .unwrap(),
    );

    // Empty table returns empty gracefully
    assert!(list_skills(&db, false, None).await.unwrap().is_empty());
    assert!(get_skill(&db, "orx-lit-review").await.unwrap().is_none());
    assert!(!delete_skill(&db, "orx-lit-review").await.unwrap());

    // Insert & read
    let saved = upsert_skill(
        &db,
        &AgentSkill {
            name: "ORX-Lit-Review".to_string(),
            description: "Literature playbook".to_string(),
            content: parsed.body.clone(),
            tags: vec!["Research".to_string(), "Literature".to_string()],
            source_url: Some("https://github.com/alphaXiv/OpenResearch".to_string()),
            enabled: true,
            updated_at: String::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(saved.name, "orx-lit-review");
    assert_eq!(saved.tags, vec!["research", "literature"]);

    // Second skill (disabled)
    upsert_skill(
        &db,
        &AgentSkill {
            name: "draft-skill".to_string(),
            description: "Disabled".to_string(),
            content: "WIP".to_string(),
            tags: vec!["draft".to_string()],
            source_url: None,
            enabled: false,
            updated_at: String::new(),
        },
    )
    .await
    .unwrap();

    assert_eq!(list_skills(&db, false, None).await.unwrap().len(), 2);
    assert_eq!(list_skills(&db, true, None).await.unwrap().len(), 1);
    assert_eq!(
        list_skills(&db, true, Some("literature"))
            .await
            .unwrap()
            .len(),
        1
    );

    // Idempotent overwrite
    upsert_skill(
        &db,
        &AgentSkill {
            name: "orx-lit-review".to_string(),
            description: "Updated desc".to_string(),
            content: "Updated content".to_string(),
            tags: vec!["research".to_string()],
            source_url: None,
            enabled: true,
            updated_at: String::new(),
        },
    )
    .await
    .unwrap();
    let fetched = get_skill(&db, "orx-lit-review").await.unwrap().unwrap();
    assert_eq!(fetched.description, "Updated desc");
    assert_eq!(fetched.content, "Updated content");
    assert_eq!(list_skills(&db, true, None).await.unwrap().len(), 1);

    // Delete
    assert!(delete_skill(&db, "orx-lit-review").await.unwrap());
    assert!(get_skill(&db, "orx-lit-review").await.unwrap().is_none());
}

#[tokio::test]
async fn test_research_ledger_local_crud_and_filtering() {
    use ai::db::{
        AppDb, ResearchDeadEnd, ResearchRunEntry, init_memory_db, query_dead_ends,
        query_recent_runs, record_dead_end, record_research_run,
    };

    let db = AppDb::Local(
        init_memory_db("test_ledger_ns", "test_ledger_db")
            .await
            .unwrap(),
    );
    assert!(query_recent_runs(&db, None, 10).await.unwrap().is_empty());
    assert!(query_dead_ends(&db, None, 10).await.unwrap().is_empty());

    record_research_run(
        &db,
        &ResearchRunEntry {
            run_id: "run_1".to_string(),
            objective: "Survey climate models".to_string(),
            target_table: Some("climate_papers".to_string()),
            manager_model: "gemini-3.8-flash".to_string(),
            provider: "gemini".to_string(),
            spawned_count: 2,
            records_count: 5,
            verified_urls: vec!["https://doi.org/10.1000/a".to_string()],
            dropped_urls: vec![],
            fresh_eyes_verdict: Some("accept".to_string()),
            summary: "Older run".to_string(),
            success: true,
            duration_ms: 1000,
            created_at: "2026-01-01T00:00:00Z".to_string(),
        },
    )
    .await
    .unwrap();

    record_research_run(
        &db,
        &ResearchRunEntry {
            run_id: "run_2".to_string(),
            objective: "Survey quantum error correction".to_string(),
            target_table: Some("qec_papers".to_string()),
            manager_model: "qwen-plus".to_string(),
            provider: "qwen".to_string(),
            spawned_count: 3,
            records_count: 8,
            verified_urls: vec![],
            dropped_urls: vec!["https://fake.example/1".to_string()],
            fresh_eyes_verdict: Some("refine".to_string()),
            summary: "Newer run".to_string(),
            success: true,
            duration_ms: 2500,
            created_at: "2026-02-01T00:00:00Z".to_string(),
        },
    )
    .await
    .unwrap();

    let all_runs = query_recent_runs(&db, None, 10).await.unwrap();
    assert_eq!(all_runs.len(), 2);
    assert_eq!(all_runs[0].run_id, "run_2");
    assert_eq!(all_runs[1].run_id, "run_1");

    let filtered = query_recent_runs(&db, Some("CLIMATE"), 10).await.unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].run_id, "run_1");

    record_dead_end(
        &db,
        &ResearchDeadEnd {
            run_id: Some("run_2".to_string()),
            topic: "quantum".to_string(),
            query: "obsolete qec acronym xyz".to_string(),
            reason: "Zero hits across alphaXiv and OpenAlex".to_string(),
            source: "paper_discover".to_string(),
            created_at: "2026-02-01T00:01:00Z".to_string(),
        },
    )
    .await
    .unwrap();

    let dead = query_dead_ends(&db, Some("qec"), 10).await.unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].query, "obsolete qec acronym xyz");
}

#[tokio::test]
async fn test_research_config_env_overrides() {
    let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    unsafe {
        std::env::set_var("GEMINI_API_KEY", "test_key");
        std::env::set_var("RESEARCH_ENABLE_LITERATURE", "true");
        std::env::set_var("RESEARCH_LEDGER_ENABLED", "true");
        std::env::set_var("RESEARCH_VERIFY_CITATIONS", "false");
        std::env::set_var("RESEARCH_FRESH_EYES_REVIEW", "true");
        std::env::set_var("RESEARCH_AUDIT_PROVIDER", "qwen");
        std::env::set_var("RESEARCH_AUDIT_MODEL", "qwen-max");
        std::env::set_var("RESEARCH_MAX_SPAWN_OUTPUT_BYTES", "4096");
        std::env::set_var("RESEARCH_TIMEOUT_SECS", "120");
        std::env::set_var("OPENALEX_API_KEY", "oa_key_1");
        std::env::set_var("OPENALEX_MAILTO", "team@example.com");
        std::env::set_var("NCBI_EMAIL", "ncbi@example.com");
    }

    let cfg = AppConfig::load_from_config().expect("load_from_config should succeed");
    assert!(cfg.research.enable_literature);
    assert!(cfg.research.ledger_enabled);
    assert!(!cfg.research.verify_citations);
    assert!(cfg.research.fresh_eyes_review);
    assert_eq!(cfg.research.audit_provider.as_deref(), Some("qwen"));
    assert_eq!(cfg.research.audit_model.as_deref(), Some("qwen-max"));
    assert_eq!(cfg.research.max_spawn_output_bytes, 4096);
    assert_eq!(cfg.research.default_timeout_secs, Some(120));
    assert_eq!(cfg.research.openalex_api_key.as_deref(), Some("oa_key_1"));
    assert_eq!(
        cfg.research.openalex_mailto.as_deref(),
        Some("team@example.com")
    );
    assert_eq!(cfg.research.ncbi_email, "ncbi@example.com");

    unsafe {
        for k in [
            "RESEARCH_ENABLE_LITERATURE",
            "RESEARCH_LEDGER_ENABLED",
            "RESEARCH_VERIFY_CITATIONS",
            "RESEARCH_FRESH_EYES_REVIEW",
            "RESEARCH_AUDIT_PROVIDER",
            "RESEARCH_AUDIT_MODEL",
            "RESEARCH_MAX_SPAWN_OUTPUT_BYTES",
            "RESEARCH_TIMEOUT_SECS",
            "OPENALEX_API_KEY",
            "OPENALEX_MAILTO",
            "NCBI_EMAIL",
        ] {
            std::env::remove_var(k);
        }
    }
}
