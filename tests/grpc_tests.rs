use ai::config::{AppConfig, DatabaseConfig, GrpcConfig, ModelProvider};
use ai::db::{
    AppDb, execute_surrealql, get_defined_tables, get_table_schema_summary, init_memory_db,
    insert_dynamic_records, set_table_comment,
};
use ai::grpc::{
    ExecuteSurrealQlRequest, FactCheckEntriesRequest, GetTableInfoRequest, ListTablesRequest,
    PopulateTableIntervalRequest, PopulateTableRequest, TablePopulatorService,
    TablePopulatorServiceImpl, TablePopulatorServiceServer, connect_client, parse_json_response,
    sanitize_and_map_records,
};
use serde_json::json;
use std::sync::Arc;
use tonic::Request;
use tonic::transport::Server;

#[test]
fn test_parse_json_response_variations() {
    // 1. Standard JSON Array
    let raw_array = r#"[{"title": "Book 1", "year": 2020}, {"title": "Book 2", "year": 2021}]"#;
    let res = parse_json_response(raw_array).expect("Failed to parse standard array");
    assert_eq!(res.len(), 2);
    assert_eq!(res[0]["title"], "Book 1");

    // 2. Markdown Wrapped ```json ... ```
    let markdown_wrapped = r#"```json
    [
        {"city": "Berlin", "cases": 12},
        {"city": "Hamburg", "cases": 8}
    ]
    ```"#;
    let res = parse_json_response(markdown_wrapped).expect("Failed to parse markdown wrapped");
    assert_eq!(res.len(), 2);
    assert_eq!(res[0]["city"], "Berlin");

    // 3. Nested "records" object
    let nested_records = r#"{
        "status": "success",
        "records": [
            {"name": "Alice", "score": 95},
            {"name": "Bob", "score": 88}
        ]
    }"#;
    let res = parse_json_response(nested_records).expect("Failed to parse nested records");
    assert_eq!(res.len(), 2);
    assert_eq!(res[0]["name"], "Alice");

    // 4. Single JSON Object
    let single_obj = r#"{"incident": "Robbery", "date": "2026-01-01"}"#;
    let res = parse_json_response(single_obj).expect("Failed to parse single object");
    assert_eq!(res.len(), 1);
    assert_eq!(res[0]["incident"], "Robbery");

    // 5. Embedded in text
    let embedded_text = r#"Here is the extracted data you requested:
    [
        {"metric": "GDP", "value": 4.5}
    ]
    I hope this helps!"#;
    let res = parse_json_response(embedded_text).expect("Failed to parse embedded JSON");
    assert_eq!(res.len(), 1);
    assert_eq!(res[0]["metric"], "GDP");
}

#[tokio::test]
async fn test_table_ddl_and_prompt_comment_storage() {
    let db = init_memory_db("test_ns", "test_db")
        .await
        .expect("Failed to init in-memory database");
    let app_db = AppDb::Local(db);

    // 1. Define table schema with fields
    let ddl = "DEFINE TABLE crime_stats SCHEMAFULL; \
               DEFINE FIELD city ON TABLE crime_stats TYPE string; \
               DEFINE FIELD incident_count ON TABLE crime_stats TYPE int;";
    execute_surrealql(&app_db, ddl)
        .await
        .expect("Failed to execute DDL");

    // 2. Set the prompt as the table COMMENT
    let prompt = "Extract total reported crime incidents for Berlin and Munich in 2025";
    set_table_comment(&app_db, "crime_stats", prompt)
        .await
        .expect("Failed to set table comment");

    // 3. Verify schema summary and comment provenance
    let summary = get_table_schema_summary(&app_db, "crime_stats")
        .await
        .expect("Failed to get table schema summary");
    assert_eq!(summary.table_name, "crime_stats");
    assert_eq!(summary.comment, prompt);
    assert!(summary.fields.iter().any(|f| f.contains("city")));
    assert!(summary.fields.iter().any(|f| f.contains("incident_count")));

    // 4. Insert dynamic JSON records
    let records = vec![
        json!({
            "city": "Berlin",
            "incident_count": 1420
        }),
        json!({
            "city": "Munich",
            "incident_count": 680
        }),
    ];
    let inserted = insert_dynamic_records(&app_db, "crime_stats", &records)
        .await
        .expect("Failed to insert dynamic records");
    assert_eq!(inserted.len(), 2);

    // 5. Verify defined tables
    let tables = get_defined_tables(&app_db).await.unwrap();
    assert!(tables.contains(&"crime_stats".to_string()));
}

#[tokio::test]
async fn test_grpc_service_methods() {
    let db = init_memory_db("test_ns", "test_db")
        .await
        .expect("Failed to init db");
    let app_db = Arc::new(AppDb::Local(db));

    let config = Arc::new(AppConfig {
        gemini_api_key: "test_key".to_string(),
        model: "gemini-3.7-flash".to_string(),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "test_ns".to_string(),
            database: "test_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: "127.0.0.1".to_string(),
            port: 50051,
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db.clone());

    // 1. Execute SurrealQL via RPC
    let ddl_resp = service
        .execute_surreal_ql(Request::new(ExecuteSurrealQlRequest {
            sql: "DEFINE TABLE inventory SCHEMAFULL; DEFINE FIELD item ON TABLE inventory TYPE string; DEFINE FIELD qty ON TABLE inventory TYPE int;".to_string(),
            namespace: None,
            database: None,
        }))
        .await
        .expect("RPC execute_surreal_ql failed")
        .into_inner();
    assert!(ddl_resp.success);

    // 2. Set comment on the table
    set_table_comment(
        &*app_db,
        "inventory",
        "Track inventory levels for warehouse A",
    )
    .await
    .unwrap();

    // 3. Get table info via RPC
    let info_resp = service
        .get_table_info(Request::new(GetTableInfoRequest {
            table_name: "inventory".to_string(),
            namespace: None,
            database: None,
        }))
        .await
        .expect("RPC get_table_info failed")
        .into_inner();
    assert_eq!(info_resp.table_name, "inventory");
    assert_eq!(info_resp.comment, "Track inventory levels for warehouse A");
    assert!(info_resp.fields.iter().any(|f| f.contains("item")));
    assert!(info_resp.fields.iter().any(|f| f.contains("qty")));

    // 4. List tables via RPC
    let list_resp = service
        .list_tables(Request::new(ListTablesRequest {
            namespace: None,
            database: None,
        }))
        .await
        .expect("RPC list_tables failed")
        .into_inner();
    assert!(list_resp.tables.contains(&"inventory".to_string()));
}

#[tokio::test]
async fn test_grpc_network_roundtrip() {
    let db = init_memory_db("net_ns", "net_db")
        .await
        .expect("Failed to init in-memory db");
    let app_db = Arc::new(AppDb::Local(db));

    // Bind to port 0 to get an available port
    let addr = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };

    let config = Arc::new(AppConfig {
        gemini_api_key: "test_key".to_string(),
        model: "gemini-3.7-flash".to_string(),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "net_ns".to_string(),
            database: "net_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: addr.ip().to_string(),
            port: addr.port(),
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config.clone(), app_db.clone());
    let server = TablePopulatorServiceServer::new(service);

    // Spawn server in background task
    tokio::spawn(async move {
        Server::builder()
            .add_service(server)
            .serve(addr)
            .await
            .unwrap();
    });

    // Brief yield for server startup
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    // Connect with gRPC client
    let mut client = connect_client(&format!("http://{addr}"))
        .await
        .expect("Failed to connect gRPC client");

    // Execute DDL over gRPC
    let ddl_resp = client
        .execute_surreal_ql(ExecuteSurrealQlRequest {
            sql: "DEFINE TABLE servers SCHEMAFULL; DEFINE FIELD hostname ON TABLE servers TYPE string; DEFINE FIELD ip ON TABLE servers TYPE string;".to_string(),
            namespace: None,
            database: None,
        })
        .await
        .expect("execute_surreal_ql over gRPC failed")
        .into_inner();
    assert!(ddl_resp.success);

    // Set table comment
    set_table_comment(
        &*app_db,
        "servers",
        "List of critical production infrastructure servers",
    )
    .await
    .unwrap();

    // Query table info over gRPC
    let info_resp = client
        .get_table_info(GetTableInfoRequest {
            table_name: "servers".to_string(),
            namespace: None,
            database: None,
        })
        .await
        .expect("get_table_info over gRPC failed")
        .into_inner();
    assert_eq!(info_resp.table_name, "servers");
    assert_eq!(
        info_resp.comment,
        "List of critical production infrastructure servers"
    );
    assert!(info_resp.fields.iter().any(|f| f.contains("hostname")));

    // List tables over gRPC
    let list_resp = client
        .list_tables(ListTablesRequest {
            namespace: None,
            database: None,
        })
        .await
        .expect("list_tables over gRPC failed")
        .into_inner();
    assert!(list_resp.tables.contains(&"servers".to_string()));
}

#[tokio::test]
async fn test_populate_table_request_receipt_and_validation() {
    let db = init_memory_db("pop_ns", "pop_db")
        .await
        .expect("Failed to init db");
    let app_db = Arc::new(AppDb::Local(db));

    let config = Arc::new(AppConfig {
        gemini_api_key: "test_key".to_string(),
        model: "gemini-3.7-flash".to_string(),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "pop_ns".to_string(),
            database: "pop_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: "127.0.0.1".to_string(),
            port: 50052,
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db);

    // Empty prompt validation failure after receiving request (with no file)
    let err = service
        .populate_table(Request::new(PopulateTableRequest {
            prompt: "".to_string(),
            table_name: "test_table".to_string(),
            namespace: None,
            database: None,
            define_table_sql: None,
            model: None,
            temperature: None,
            preamble: None,
            enable_grounding: None,
            omit_fields: Vec::new(),
            thinking_level: None,
            provider: None,
            base_url: None,
            s3_connection: None,
            file_names: Vec::new(),
            s3_bucket: None,
            exa_api_key: None,
            enable_exa: None,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "Either prompt or S3 file_names must be provided"
    );

    // Empty table name validation failure after receiving request
    let err = service
        .populate_table(Request::new(PopulateTableRequest {
            prompt: "some prompt".to_string(),
            table_name: "  ".to_string(),
            namespace: None,
            database: None,
            define_table_sql: None,
            model: None,
            temperature: None,
            preamble: None,
            enable_grounding: None,
            omit_fields: Vec::new(),
            thinking_level: None,
            provider: None,
            base_url: None,
            s3_connection: None,
            file_names: Vec::new(),
            s3_bucket: None,
            exa_api_key: None,
            enable_exa: None,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert_eq!(err.message(), "Table name must not be empty");
}

#[tokio::test]
async fn test_schema_field_names_and_unlisted_field_sanitization() {
    let db = init_memory_db("test_sanitize_ns", "test_sanitize_db")
        .await
        .expect("Failed to init in-memory db");
    let app_db = Arc::new(AppDb::Local(db));

    // 1. Define a strict SCHEMAFULL table with only 'title' and 'url'
    let ddl = "DEFINE TABLE articles SCHEMAFULL; DEFINE FIELD title ON TABLE articles TYPE string; DEFINE FIELD url ON TABLE articles TYPE string;";
    execute_surrealql(&*app_db, ddl)
        .await
        .expect("Failed to execute DDL");

    // 2. Introspect schema summary and verify field_names
    let summary = get_table_schema_summary(&*app_db, "articles")
        .await
        .expect("Failed to get table schema summary");
    assert!(summary.field_names.contains(&"title".to_string()));
    assert!(summary.field_names.contains(&"url".to_string()));
    assert!(!summary.field_names.contains(&"incident_date".to_string()));

    // 3. Prepare records that contain an extraneous unlisted field 'incident_date'
    let raw_records = vec![json!({
        "title": "Article 1",
        "url": "https://example.com/1",
        "incident_date": "2024-01-01" // Extraneous field!
    })];

    // Raw insertion of this record directly into SCHEMAFULL table would fail:
    let direct_err = insert_dynamic_records(&*app_db, "articles", &raw_records).await;
    assert!(
        direct_err.is_err(),
        "SCHEMAFULL should reject unlisted field"
    );

    // 4. Sanitize records using field_names (same logic as in PopulateTable service)
    let allowed: std::collections::HashSet<&str> = summary
        .field_names
        .iter()
        .map(|s| s.as_str())
        .chain(std::iter::once("id"))
        .collect();

    let sanitized_records: Vec<serde_json::Value> = raw_records
        .into_iter()
        .map(|record| {
            if let serde_json::Value::Object(map) = record {
                let filtered: serde_json::Map<String, serde_json::Value> = map
                    .into_iter()
                    .filter(|(k, _)| allowed.contains(k.as_str()))
                    .collect();
                serde_json::Value::Object(filtered)
            } else {
                record
            }
        })
        .collect();

    // 5. Insert sanitized records — should succeed!
    let inserted = insert_dynamic_records(&*app_db, "articles", &sanitized_records)
        .await
        .expect("Sanitized records should insert successfully into SCHEMAFULL table");
    assert_eq!(inserted.len(), 1);
    assert_eq!(inserted[0]["title"], "Article 1");
    assert_eq!(inserted[0]["url"], "https://example.com/1");
    assert!(inserted[0].get("incident_date").is_none());
}

#[test]
fn test_sanitize_and_map_records_aliases() {
    let field_names = vec![
        "raw_text".to_string(),
        "incident_date".to_string(),
        "url".to_string(),
        "discovery_query".to_string(),
        "status".to_string(),
    ];

    let raw = vec![
        json!({
            "incident_title": "Bank robbery in Hamburg",
            "date": "2000-02-15",
            "link": "https://example.com/robbery",
            "query": "hamburg bank robbery 2000",
            "status": "Pending",
            "irrelevant_debug_field": 12345
        }),
        json!({
            "title": "Shooting report",
            "raw_text": "Detailed investigative police summary.",
            "crime_date": "2000-02-18",
            "source_url": "https://example.com/shooting",
            "status": "Extracted"
        }),
    ];

    let sanitized = sanitize_and_map_records(raw, &field_names);
    assert_eq!(sanitized.len(), 2);

    // First record:
    assert_eq!(sanitized[0]["raw_text"], "Bank robbery in Hamburg");
    assert_eq!(sanitized[0]["incident_date"], "2000-02-15");
    assert_eq!(sanitized[0]["url"], "https://example.com/robbery");
    assert_eq!(sanitized[0]["discovery_query"], "hamburg bank robbery 2000");
    assert_eq!(sanitized[0]["status"], "Pending");
    assert!(sanitized[0].get("incident_title").is_none());
    assert!(sanitized[0].get("date").is_none());
    assert!(sanitized[0].get("link").is_none());
    assert!(sanitized[0].get("query").is_none());
    assert!(sanitized[0].get("irrelevant_debug_field").is_none());

    // Second record:
    assert_eq!(
        sanitized[1]["raw_text"],
        "Shooting report: Detailed investigative police summary."
    );
    assert_eq!(sanitized[1]["incident_date"], "2000-02-18");
    assert_eq!(sanitized[1]["url"], "https://example.com/shooting");
    assert_eq!(sanitized[1]["status"], "Extracted");
    assert!(sanitized[1].get("title").is_none());
    assert!(sanitized[1].get("crime_date").is_none());
    assert!(sanitized[1].get("source_url").is_none());
}

#[tokio::test]
async fn test_omit_fields_filters_schema_and_preserves_defaults() {
    let db = init_memory_db("test_ns", "test_db")
        .await
        .expect("Failed to init in-memory database");
    let app_db = AppDb::Local(db);

    // 1. Define table with default values for lifecycle and timestamp fields
    let ddl = "DEFINE TABLE incident_source SCHEMAFULL; \
               DEFINE FIELD url ON TABLE incident_source TYPE string; \
               DEFINE FIELD raw_text ON TABLE incident_source TYPE string; \
               DEFINE FIELD status ON TABLE incident_source TYPE string DEFAULT 'Pending'; \
               DEFINE FIELD fetched_at ON TABLE incident_source TYPE datetime DEFAULT time::now();";
    execute_surrealql(&app_db, ddl)
        .await
        .expect("Failed to execute DDL");

    // 2. Introspect schema
    let summary = get_table_schema_summary(&app_db, "incident_source")
        .await
        .expect("Failed to introspect table");
    assert!(summary.field_names.contains(&"status".to_string()));
    assert!(summary.field_names.contains(&"fetched_at".to_string()));

    // 3. Define omit_fields list
    let omit_fields = vec!["status", "fetched_at"];
    let omit_set: std::collections::HashSet<&str> = omit_fields.into_iter().collect();

    let model_fields: Vec<String> = summary
        .fields
        .iter()
        .filter(|f| {
            let (name, _, _) = ai::grpc::extractor::parse_field_info(f);
            !omit_set.contains(name.as_str())
        })
        .cloned()
        .collect();

    let target_field_names: Vec<String> = summary
        .field_names
        .iter()
        .filter(|name| !omit_set.contains(name.as_str()))
        .cloned()
        .collect();

    assert_eq!(model_fields.len(), 2);
    assert!(!target_field_names.contains(&"status".to_string()));
    assert!(!target_field_names.contains(&"fetched_at".to_string()));
    assert!(target_field_names.contains(&"url".to_string()));
    assert!(target_field_names.contains(&"raw_text".to_string()));

    // 4. Model output that mistakenly includes "status": "Extracted"
    let raw_records = vec![json!({
        "url": "https://example.com/lead1",
        "raw_text": "Investigative lead about robbery",
        "status": "Extracted"
    })];

    // 5. Sanitization prunes the omitted "status" field
    let sanitized = sanitize_and_map_records(raw_records, &target_field_names);
    assert_eq!(sanitized.len(), 1);
    assert_eq!(sanitized[0]["url"], "https://example.com/lead1");
    assert_eq!(sanitized[0]["raw_text"], "Investigative lead about robbery");
    assert!(sanitized[0].get("status").is_none());

    // 6. Insertion into SurrealDB allows DEFAULT 'Pending' and DEFAULT time::now() to apply
    let inserted = insert_dynamic_records(&app_db, "incident_source", &sanitized)
        .await
        .expect("Should insert sanitized records into SCHEMAFULL table");
    assert_eq!(inserted.len(), 1);
    assert_eq!(inserted[0]["status"], "Pending");
    assert!(inserted[0].get("fetched_at").is_some());
}

#[tokio::test]
async fn test_populate_table_interval_validation_and_stepping() {
    let db = init_memory_db("test_ns", "test_db")
        .await
        .expect("Failed to init in-memory database");
    let app_db = Arc::new(AppDb::Local(db));

    let config = Arc::new(AppConfig {
        gemini_api_key: "".to_string(),
        model: "mock-model".to_string(),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "test_ns".to_string(),
            database: "test_db".to_string(),
            username: Some("root".to_string()),
            password: Some("root".to_string()),
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: "127.0.0.1".to_string(),
            port: 50051,
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db);

    // 1. Invalid interval returns error
    let err = service
        .populate_table_interval(Request::new(PopulateTableIntervalRequest {
            prompt: "Sample prompt".to_string(),
            table_name: "test_table".to_string(),
            interval: "invalid_interval".to_string(),
            start_date: "2000-01".to_string(),
            end_date: "2000-03".to_string(),
            namespace: None,
            database: None,
            define_table_sql: None,
            model: None,
            temperature: None,
            preamble: None,
            enable_grounding: None,
            omit_fields: Vec::new(),
            thinking_level: None,
            provider: None,
            base_url: None,
            s3_connection: None,
            file_names: Vec::new(),
            s3_bucket: None,
            exa_api_key: None,
            enable_exa: None,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("Unsupported interval"));

    // 2. Start date after end date returns error
    let err2 = service
        .populate_table_interval(Request::new(PopulateTableIntervalRequest {
            prompt: "Sample prompt".to_string(),
            table_name: "test_table".to_string(),
            interval: "monthly".to_string(),
            start_date: "2000-05".to_string(),
            end_date: "2000-01".to_string(),
            namespace: None,
            database: None,
            define_table_sql: None,
            model: None,
            temperature: None,
            preamble: None,
            enable_grounding: None,
            omit_fields: Vec::new(),
            thinking_level: None,
            provider: None,
            base_url: None,
            s3_connection: None,
            file_names: Vec::new(),
            s3_bucket: None,
            exa_api_key: None,
            enable_exa: None,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err2.code(), tonic::Code::InvalidArgument);
    assert!(err2.message().contains("cannot be after end_date"));
}

#[tokio::test]
async fn test_gemini_3_model_enforcement_and_thinking_level() {
    let db = init_memory_db("test_ns", "test_db")
        .await
        .expect("Failed to init in-memory database");
    let _app_db = AppDb::Local(db);

    let config = Arc::new(AppConfig {
        gemini_api_key: "dummy_key".to_string(),
        model: "gemini-3.7-flash".to_string(),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "test_ns".to_string(),
            database: "test_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: "127.0.0.1".to_string(),
            port: 50051,
            ..Default::default()
        },
        ..Default::default()
    });

    // 1. Calling extract_table_data with legacy model (gemini-2.5-flash) must be rejected
    let res = ai::grpc::extract_table_data(
        &config,
        "test prompt",
        "dummy_table",
        &[],
        Some("gemini"),
        Some("gemini-2.5-flash"),
        None,
        None,
        true,
        Some("low"),
        None,
        &[],
    )
    .await;
    assert!(res.is_err());
    let err_msg = res.unwrap_err().to_string();
    assert!(
        err_msg.contains("only Gemini 3+ models"),
        "Unexpected error message: {err_msg}"
    );

    // 2. Calling extract_table_data with invalid thinking_level must be rejected
    let res = ai::grpc::extract_table_data(
        &config,
        "test prompt",
        "dummy_table",
        &[],
        Some("gemini"),
        Some("gemini-3.7-flash"),
        None,
        None,
        true,
        Some("ultra_high"),
        None,
        &[],
    )
    .await;
    assert!(res.is_err());
    let err_msg = res.unwrap_err().to_string();
    assert!(
        err_msg.contains("Invalid thinking_level"),
        "Unexpected error message: {err_msg}"
    );

    // 3. Calling extract_table_data with unsupported provider must be rejected
    let res = ai::grpc::extract_table_data(
        &config,
        "test prompt",
        "dummy_table",
        &[],
        Some("unsupported_provider"),
        None,
        None,
        None,
        false,
        None,
        None,
        &[],
    )
    .await;
    assert!(res.is_err());
    let err_msg = res.unwrap_err().to_string();
    assert!(err_msg.contains("Unsupported provider"));

    // 4. Calling extract_table_data with Qwen but without Qwen API key must be rejected
    let res = ai::grpc::extract_table_data(
        &config,
        "test prompt",
        "dummy_table",
        &[],
        Some("qwen"),
        Some("qwen-plus"),
        None,
        None,
        false,
        None,
        Some("https://coding.dashscope.aliyuncs.com/v1"),
        &[],
    )
    .await;
    assert!(res.is_err());
    let err_msg = res.unwrap_err().to_string();
    assert!(err_msg.contains("Qwen API key is not configured"));

    // 5. Calling extract_table_data with Local1 without base_url must be rejected
    let res = ai::grpc::extract_table_data(
        &config,
        "test prompt",
        "dummy_table",
        &[],
        Some("local1"),
        Some("custom-model"),
        None,
        None,
        false,
        None,
        None,
        &[],
    )
    .await;
    assert!(res.is_err());
    let err_msg = res.unwrap_err().to_string();
    assert!(
        err_msg.contains("Base URL is not configured for provider 'local1'"),
        "Unexpected error message: {err_msg}"
    );

    // 6. Calling extract_table_data with Local2 without base_url must be rejected
    let res = ai::grpc::extract_table_data(
        &config,
        "test prompt",
        "dummy_table",
        &[],
        Some("local2"),
        Some("custom-model-2"),
        None,
        None,
        false,
        None,
        None,
        &[],
    )
    .await;
    assert!(res.is_err());
    let err_msg = res.unwrap_err().to_string();
    assert!(
        err_msg.contains("Base URL is not configured for provider 'local2'"),
        "Unexpected error message: {err_msg}"
    );
}

#[tokio::test]
async fn test_grpc_middleware_authentication_full_suite() {
    use ai::config::{GrpcAuthConfig, GrpcOauthConfig};
    use ai::grpc::{ClientAuth, connect_client_with_auth, create_auth_layer};
    use jsonwebtoken::{EncodingKey, Header, encode};

    let db = init_memory_db("auth_ns", "auth_db")
        .await
        .expect("Failed to init memory db");
    let app_db = Arc::new(AppDb::Local(db));

    // Bind on port 0 to get an ephemeral OS port
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let jwt_secret = "test_super_secret_jwt_key_123456789";
    let admin_pass = "admin_super_secret_password_777";

    let auth_config = GrpcAuthConfig {
        enabled: Some(true),
        admin_user: "admin".to_string(),
        admin_password: Some(admin_pass.to_string()),
        oauth: GrpcOauthConfig {
            jwt_secret: Some(jwt_secret.to_string()),
            issuer: Some("test-auth-issuer".to_string()),
            audience: Some("test-grpc-api".to_string()),
            static_tokens: vec!["static_secret_token_123".to_string()],
            ..Default::default()
        },
        ..Default::default()
    };

    let config = Arc::new(AppConfig {
        gemini_api_key: "test_key".to_string(),
        model: "gemini-3.7-flash".to_string(),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "auth_ns".to_string(),
            database: "auth_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: addr.ip().to_string(),
            port: addr.port(),
            auth: auth_config.clone(),
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config.clone(), app_db.clone());
    let server = TablePopulatorServiceServer::new(service);
    let auth_layer = create_auth_layer(&auth_config).expect("Failed to create auth layer");

    // Spawn server with tonic-middleware layer attached
    tokio::spawn(async move {
        Server::builder()
            .layer(auth_layer)
            .add_service(server)
            .serve(addr)
            .await
            .unwrap();
    });

    tokio::time::sleep(tokio::time::Duration::from_millis(60)).await;
    let endpoint = format!("http://{addr}");

    // 1. Unauthenticated request MUST be rejected
    let mut unauth_client = connect_client(&endpoint).await.unwrap();
    let err = unauth_client
        .list_tables(ListTablesRequest {
            namespace: None,
            database: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    assert!(err.message().contains("Missing authorization metadata"));

    // 2. Invalid Basic Auth password MUST be rejected
    let mut bad_basic_client = connect_client_with_auth(
        &endpoint,
        Some(ClientAuth::Basic {
            user: "admin".to_string(),
            pass: "wrong_password".to_string(),
        }),
    )
    .await
    .unwrap();
    let err = bad_basic_client
        .list_tables(ListTablesRequest {
            namespace: None,
            database: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    assert!(err.message().contains("Invalid basic auth credentials"));

    // 3. Valid Basic Auth MUST succeed
    let mut good_basic_client = connect_client_with_auth(
        &endpoint,
        Some(ClientAuth::Basic {
            user: "admin".to_string(),
            pass: admin_pass.to_string(),
        }),
    )
    .await
    .unwrap();
    let resp = good_basic_client
        .list_tables(ListTablesRequest {
            namespace: None,
            database: None,
        })
        .await
        .expect("Valid Basic Auth request failed");
    assert!(resp.into_inner().tables.is_empty());

    // 4. Invalid OAuth token MUST be rejected
    let mut bad_oauth_client = connect_client_with_auth(
        &endpoint,
        Some(ClientAuth::Bearer("invalid.jwt.token".to_string())),
    )
    .await
    .unwrap();
    let err = bad_oauth_client
        .list_tables(ListTablesRequest {
            namespace: None,
            database: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    // 5. Valid signed OAuth JWT MUST succeed
    let exp = (chrono::Utc::now() + chrono::Duration::hours(2)).timestamp() as usize;
    let claims = serde_json::json!({
        "sub": "oauth_user_99",
        "iss": "test-auth-issuer",
        "aud": "test-grpc-api",
        "exp": exp,
    });
    let valid_jwt = encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(jwt_secret.as_bytes()),
    )
    .unwrap();

    let mut good_oauth_client =
        connect_client_with_auth(&endpoint, Some(ClientAuth::Bearer(valid_jwt)))
            .await
            .unwrap();
    let resp = good_oauth_client
        .list_tables(ListTablesRequest {
            namespace: None,
            database: None,
        })
        .await
        .expect("Valid OAuth JWT request failed");
    let _ = resp.into_inner();

    // 6. Valid static Bearer token MUST succeed
    let mut static_oauth_client = connect_client_with_auth(
        &endpoint,
        Some(ClientAuth::Bearer("static_secret_token_123".to_string())),
    )
    .await
    .unwrap();
    let resp = static_oauth_client
        .list_tables(ListTablesRequest {
            namespace: None,
            database: None,
        })
        .await
        .expect("Valid static token request failed");
    let _ = resp.into_inner();
}

#[test]
fn test_admin_password_from_env_var() {
    unsafe {
        std::env::set_var("ADMIN_PASSWORD", "super_env_admin_pass_99");
        std::env::set_var("ADMIN_USER", "custom_admin");
    }

    let config = AppConfig::load_from_config().expect("Failed to load config");
    assert_eq!(
        config.grpc.auth.admin_password.as_deref(),
        Some("super_env_admin_pass_99")
    );
    assert_eq!(config.grpc.auth.admin_user, "custom_admin");
    assert!(config.grpc.auth.is_active());

    unsafe {
        std::env::remove_var("ADMIN_PASSWORD");
        std::env::remove_var("ADMIN_USER");
    }
}

#[tokio::test]
async fn test_oauth_startup_check_integration() {
    use ai::config::{GrpcAuthConfig, GrpcOauthConfig};
    use ai::grpc::check_oauth_at_startup;

    // 1. Static tokens startup check
    let mut static_auth = GrpcAuthConfig {
        enabled: Some(true),
        oauth: GrpcOauthConfig {
            static_tokens: vec!["dev_token_abc".to_string()],
            ..Default::default()
        },
        ..Default::default()
    };

    let report = check_oauth_at_startup(&mut static_auth)
        .await
        .expect("Static token check should succeed")
        .expect("Report should be present");
    assert_eq!(report.issuer, None);

    // 2. Disabled check
    let mut disabled_auth = GrpcAuthConfig {
        enabled: Some(false),
        oauth: GrpcOauthConfig {
            static_tokens: vec!["dev_token_abc".to_string()],
            ..Default::default()
        },
        ..Default::default()
    };
    let report_none = check_oauth_at_startup(&mut disabled_auth)
        .await
        .expect("Disabled auth check should return Ok(None)");
    assert!(report_none.is_none());

    // 3. check_on_startup = false override
    let mut bypassed_auth = GrpcAuthConfig {
        enabled: Some(true),
        oauth: GrpcOauthConfig {
            check_on_startup: Some(false),
            static_tokens: vec!["dev_token_abc".to_string()],
            ..Default::default()
        },
        ..Default::default()
    };
    let report_bypassed = check_oauth_at_startup(&mut bypassed_auth)
        .await
        .expect("Bypassed auth check should return Ok(None)");
    assert!(report_bypassed.is_none());
}

#[tokio::test]
async fn test_ai_admin_vault_secret_and_basic_auth() {
    use ai::grpc::AuthValidator;
    use base64::Engine;

    // 1. Verify apply_secret_data picks up "ai_admin"
    let mut config = AppConfig::default();
    let secret_json = serde_json::json!({
        "ai_admin": "super_secret_pw_123",
        "gemini_api_key": "test_gemini"
    });
    let count = config.apply_secret_data(secret_json.as_object().unwrap());
    assert!(count >= 2);
    assert_eq!(
        config.grpc.auth.admin_password.as_deref(),
        Some("super_secret_pw_123")
    );
    assert!(config.grpc.auth.is_active());

    // 2. Verify AuthValidator accepts both "admin" and "ai_admin" with the password
    let validator = AuthValidator::new(&config.grpc.auth);

    // a) User "admin"
    let basic_admin = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("admin:super_secret_pw_123")
    );
    let auth_identity = validator
        .validate_auth_header(Some(&basic_admin))
        .await
        .expect("Valid basic auth for admin should succeed");
    assert!(matches!(auth_identity, ai::grpc::AuthIdentity::Admin(u) if u == "admin"));

    // b) User "ai_admin"
    let basic_ai_admin = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("ai_admin:super_secret_pw_123")
    );
    let auth_identity_2 = validator
        .validate_auth_header(Some(&basic_ai_admin))
        .await
        .expect("Valid basic auth for ai_admin should succeed");
    assert!(matches!(auth_identity_2, ai::grpc::AuthIdentity::Admin(u) if u == "ai_admin"));

    // c) Invalid password
    let bad_pass = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("admin:wrong_password")
    );
    let err = validator
        .validate_auth_header(Some(&bad_pass))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    // d) Invalid username
    let bad_user = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("unknown_user:super_secret_pw_123")
    );
    let err = validator
        .validate_auth_header(Some(&bad_user))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
}

#[tokio::test]
async fn test_grpc_reflection_v1_and_v1alpha() {
    use std::net::TcpListener;
    use tokio_stream::wrappers::ReceiverStream;
    use tonic_reflection::pb::v1::server_reflection_client::ServerReflectionClient as ReflectionClientV1;
    use tonic_reflection::pb::v1::{
        ServerReflectionRequest as ReflectionReqV1,
        server_reflection_request::MessageRequest as MessageReqV1,
        server_reflection_response::MessageResponse as MessageRespV1,
    };
    use tonic_reflection::pb::v1alpha::server_reflection_client::ServerReflectionClient as ReflectionClientV1Alpha;
    use tonic_reflection::pb::v1alpha::{
        ServerReflectionRequest as ReflectionReqV1Alpha,
        server_reflection_request::MessageRequest as MessageReqV1Alpha,
        server_reflection_response::MessageResponse as MessageRespV1Alpha,
    };

    let listener = TcpListener::bind("127.0.0.1:0").expect("Failed to bind random port");
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let db = init_memory_db("refl_ns", "refl_db")
        .await
        .expect("Failed to init memory db");
    let app_db = Arc::new(AppDb::Local(db));
    let config = Arc::new(AppConfig {
        gemini_api_key: "test_key".to_string(),
        model: "gemini-3.7-flash".to_string(),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "refl_ns".to_string(),
            database: "refl_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: addr.ip().to_string(),
            port: addr.port(),
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config.clone(), app_db.clone());
    let server = TablePopulatorServiceServer::new(service);

    let reflection_v1 = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(ai::grpc::FILE_DESCRIPTOR_SET)
        .build_v1()
        .expect("Failed to build v1 reflection service");
    let reflection_v1alpha = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(ai::grpc::FILE_DESCRIPTOR_SET)
        .build_v1alpha()
        .expect("Failed to build v1alpha reflection service");

    tokio::spawn(async move {
        Server::builder()
            .add_service(reflection_v1)
            .add_service(reflection_v1alpha)
            .add_service(server)
            .serve(addr)
            .await
            .unwrap();
    });

    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .expect("Failed to connect channel");

    // 1. Test v1 Reflection
    {
        let mut client = ReflectionClientV1::new(channel.clone());
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.send(ReflectionReqV1 {
            host: String::new(),
            message_request: Some(MessageReqV1::ListServices(String::new())),
        })
        .await
        .unwrap();
        drop(tx);

        let mut resp_stream = client
            .server_reflection_info(ReceiverStream::new(rx))
            .await
            .expect("v1 server_reflection_info call failed")
            .into_inner();

        let resp = resp_stream
            .message()
            .await
            .expect("Stream read failed")
            .expect("Expected v1 reflection response");

        match resp.message_response {
            Some(MessageRespV1::ListServicesResponse(services_resp)) => {
                let service_names: Vec<String> =
                    services_resp.service.into_iter().map(|s| s.name).collect();
                assert!(
                    service_names
                        .iter()
                        .any(|s| s == "table_populator.TablePopulatorService"),
                    "table_populator.TablePopulatorService should be in listed v1 services: {:?}",
                    service_names
                );
                assert!(
                    service_names
                        .iter()
                        .any(|s| s == "grpc.reflection.v1.ServerReflection"),
                    "grpc.reflection.v1.ServerReflection should be in listed v1 services: {:?}",
                    service_names
                );
            }
            other => panic!("Unexpected response for v1 ListServices: {:?}", other),
        }

        for symbol in [
            "table_populator.PopulateTableRequest",
            "table_populator.PopulateTableIntervalRequest",
            "table_populator.FactCheckEntriesRequest",
        ] {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            tx.send(ReflectionReqV1 {
                host: String::new(),
                message_request: Some(MessageReqV1::FileContainingSymbol(symbol.to_string())),
            })
            .await
            .unwrap();
            drop(tx);

            let mut resp_stream = client
                .server_reflection_info(ReceiverStream::new(rx))
                .await
                .expect("v1 FileContainingSymbol call failed")
                .into_inner();
            let resp = resp_stream
                .message()
                .await
                .expect("Stream read failed")
                .expect("Expected v1 FileDescriptorResponse");
            match resp.message_response {
                Some(MessageRespV1::FileDescriptorResponse(fd_resp)) => {
                    let has_fallback_models = fd_resp.file_descriptor_proto.iter().any(|bytes| {
                        bytes
                            .windows(b"fallback_models".len())
                            .any(|w| w == b"fallback_models")
                    });
                    assert!(
                        has_fallback_models,
                        "Expected reflection descriptor for {symbol} to contain fallback_models"
                    );
                }
                other => panic!(
                    "Unexpected reflection response for FileContainingSymbol({symbol}): {:?}",
                    other
                ),
            }
        }
    }

    // 2. Test v1alpha Reflection
    {
        let mut client = ReflectionClientV1Alpha::new(channel);
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tx.send(ReflectionReqV1Alpha {
            host: String::new(),
            message_request: Some(MessageReqV1Alpha::ListServices(String::new())),
        })
        .await
        .unwrap();
        drop(tx);

        let mut resp_stream = client
            .server_reflection_info(ReceiverStream::new(rx))
            .await
            .expect("v1alpha server_reflection_info call failed")
            .into_inner();

        let resp = resp_stream
            .message()
            .await
            .expect("Stream read failed")
            .expect("Expected v1alpha reflection response");

        match resp.message_response {
            Some(MessageRespV1Alpha::ListServicesResponse(services_resp)) => {
                let service_names: Vec<String> =
                    services_resp.service.into_iter().map(|s| s.name).collect();
                assert!(
                    service_names
                        .iter()
                        .any(|s| s == "table_populator.TablePopulatorService"),
                    "table_populator.TablePopulatorService should be in listed v1alpha services: {:?}",
                    service_names
                );
                assert!(
                    service_names
                        .iter()
                        .any(|s| s == "grpc.reflection.v1alpha.ServerReflection"),
                    "grpc.reflection.v1alpha.ServerReflection should be in listed v1alpha services: {:?}",
                    service_names
                );
            }
            other => panic!("Unexpected response for v1alpha ListServices: {:?}", other),
        }
    }
}

#[tokio::test]
async fn test_fact_check_entries_validation() {
    let db = init_memory_db("fc_ns", "fc_db").await.unwrap();
    let app_db = Arc::new(AppDb::Local(db));
    let config = Arc::new(AppConfig::default());
    let service = TablePopulatorServiceImpl::new(config, app_db);

    // 1. Empty table name
    let err = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("Table name must not be empty"));

    // 2. Empty filters
    let err = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "crimes".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
        err.message()
            .contains("At least one filter must be provided")
    );
}

#[tokio::test]
async fn test_fact_check_entries_query_filtering_and_status() {
    let db = init_memory_db("fc_filter_ns", "fc_filter_db")
        .await
        .unwrap();
    let app_db = Arc::new(AppDb::Local(db));

    // 1. Define table schema
    let ddl = "DEFINE TABLE incidents SCHEMAFULL; \
               DEFINE FIELD incident_date ON TABLE incidents TYPE datetime; \
               DEFINE FIELD fetched_at ON TABLE incidents TYPE datetime; \
               DEFINE FIELD status ON TABLE incidents TYPE string DEFAULT 'Pending'; \
               DEFINE FIELD raw_text ON TABLE incidents TYPE string;";
    execute_surrealql(&*app_db, ddl).await.unwrap();

    // 2. Insert records with incident_date, fetched_at, and status
    let insert_sql = "INSERT INTO incidents [
        { incident_date: <datetime>'2024-01-15T00:00:00Z', fetched_at: <datetime>'2024-02-01T10:00:00Z', status: 'Pending', raw_text: 'Robbery in Berlin' },
        { incident_date: <datetime>'2024-06-20T00:00:00Z', fetched_at: <datetime>'2024-07-01T12:00:00Z', status: 'Pending', raw_text: 'Burglary in Munich' },
        { incident_date: <datetime>'2024-11-05T00:00:00Z', fetched_at: <datetime>'2024-11-10T08:00:00Z', status: 'Checked', raw_text: 'Theft in Hamburg' }
    ];";
    let inserted_val = execute_surrealql(&*app_db, insert_sql).await.unwrap();

    let config = Arc::new(AppConfig {
        gemini_api_key: "".to_string(),
        ..Default::default()
    });
    let service = TablePopulatorServiceImpl::new(config, app_db.clone());

    // 3. Filter by incident_date date range (Jan to Mar 2024) -> only record 1 (Berlin)
    let resp = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "incidents".to_string(),
            start_date: Some("2024-01-01".to_string()),
            end_date: Some("2024-03-31".to_string()),
            date_field: Some("incident_date".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.total_checked, 1);
    assert!(resp.results[0].record_json.contains("Berlin"));

    // 4. Filter by fetched_at date range (July 2024) -> only record 2 (Munich)
    let resp = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "incidents".to_string(),
            start_date: Some("2024-07-01".to_string()),
            end_date: Some("2024-07-31".to_string()),
            date_field: Some("fetched_at".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.total_checked, 1);
    assert!(resp.results[0].record_json.contains("Munich"));

    // 5. Filter by status 'Checked' -> only record 3 (Hamburg)
    let resp = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "incidents".to_string(),
            status_filter: Some("Checked".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.total_checked, 1);
    assert!(resp.results[0].record_json.contains("Hamburg"));

    // 6. Filter by explicit record_ids
    let id0 = match &inserted_val {
        serde_json::Value::Array(arr) => arr[0]["id"].as_str().unwrap().to_string(),
        _ => panic!("Expected array from execute_surrealql"),
    };
    let resp = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "incidents".to_string(),
            record_ids: vec![id0],
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.total_checked, 1);
    assert!(resp.results[0].record_json.contains("Berlin"));
}

#[tokio::test]
async fn test_fact_check_entries_stream() {
    let db = init_memory_db("fc_stream_ns", "fc_stream_db")
        .await
        .unwrap();
    let app_db = Arc::new(AppDb::Local(db));

    let ddl = "DEFINE TABLE alerts SCHEMAFULL; \
               DEFINE FIELD incident_date ON TABLE alerts TYPE datetime; \
               DEFINE FIELD status ON TABLE alerts TYPE string DEFAULT 'Pending'; \
               DEFINE FIELD msg ON TABLE alerts TYPE string;";
    execute_surrealql(&*app_db, ddl).await.unwrap();

    let insert_sql = "INSERT INTO alerts [
        { incident_date: <datetime>'2025-01-01T00:00:00Z', status: 'Pending', msg: 'Alert 1' },
        { incident_date: <datetime>'2025-01-02T00:00:00Z', status: 'Pending', msg: 'Alert 2' }
    ];";
    execute_surrealql(&*app_db, insert_sql).await.unwrap();

    let config = Arc::new(AppConfig::default());
    let service = TablePopulatorServiceImpl::new(config, app_db);

    let mut stream = service
        .fact_check_entries_stream(Request::new(FactCheckEntriesRequest {
            table_name: "alerts".to_string(),
            status_filter: Some("Pending".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();

    use tokio_stream::StreamExt;
    let mut count = 0;
    while let Some(res) = stream.next().await {
        let item = res.unwrap();
        count += 1;
        assert!(!item.record_id.is_empty());
        assert!(!item.record_json.is_empty());
    }
    assert_eq!(count, 2);
}

#[test]
fn test_fact_check_outcome_parsing_and_status_assignment() {
    // 1. Confirmed verdict -> Checked
    let raw_confirmed = r#"{
        "verdict": "confirmed",
        "explanation": "Incident verified through official police records.",
        "sources": ["https://police.de/report/123"]
    }"#;
    let parsed = parse_json_response(raw_confirmed).unwrap();
    let first = &parsed[0];
    let verdict = first["verdict"].as_str().unwrap();
    let status = if verdict == "confirmed" {
        "Checked"
    } else {
        "Discarded_Irrelevant"
    };
    assert_eq!(verdict, "confirmed");
    assert_eq!(status, "Checked");

    // 2. Disputed verdict -> Discarded_Irrelevant
    let raw_disputed = r#"{
        "verdict": "disputed",
        "explanation": "Official court statement refutes this claim as fabricated.",
        "sources": ["https://factcheck.org/claim/456"]
    }"#;
    let parsed = parse_json_response(raw_disputed).unwrap();
    let first = &parsed[0];
    let verdict = first["verdict"].as_str().unwrap();
    let status = if verdict == "confirmed" {
        "Checked"
    } else {
        "Discarded_Irrelevant"
    };
    assert_eq!(verdict, "disputed");
    assert_eq!(status, "Discarded_Irrelevant");

    // 3. Unverifiable verdict -> Discarded_Irrelevant
    let raw_unverifiable = r#"{
        "verdict": "unverifiable",
        "explanation": "No reputable sources found for this report.",
        "sources": []
    }"#;
    let parsed = parse_json_response(raw_unverifiable).unwrap();
    let first = &parsed[0];
    let verdict = first["verdict"].as_str().unwrap();
    let status = if verdict == "confirmed" {
        "Checked"
    } else {
        "Discarded_Irrelevant"
    };
    assert_eq!(verdict, "unverifiable");
    assert_eq!(status, "Discarded_Irrelevant");
}

#[tokio::test]
async fn test_fact_check_db_status_update_behavior() {
    let db = init_memory_db("fc_update_ns", "fc_update_db")
        .await
        .unwrap();
    let app_db = Arc::new(AppDb::Local(db));

    let ddl = "DEFINE TABLE entries SCHEMAFULL; \
               DEFINE FIELD status ON TABLE entries TYPE string DEFAULT 'Pending'; \
               DEFINE FIELD title ON TABLE entries TYPE string;";
    execute_surrealql(&*app_db, ddl).await.unwrap();

    let insert_sql = "INSERT INTO entries [{ title: 'Entry A', status: 'Pending' }, { title: 'Entry B', status: 'Pending' }];";
    let inserted = execute_surrealql(&*app_db, insert_sql).await.unwrap();
    let id_a = inserted[0]["id"].as_str().unwrap();
    let id_b = inserted[1]["id"].as_str().unwrap();

    // Update status to 'Checked' for A
    execute_surrealql(&*app_db, &format!("UPDATE {id_a} SET status = 'Checked';"))
        .await
        .unwrap();

    // Update status to 'Discarded_Irrelevant' for B
    execute_surrealql(
        &*app_db,
        &format!("UPDATE {id_b} SET status = 'Discarded_Irrelevant';"),
    )
    .await
    .unwrap();

    // Verify status was persisted in SurrealDB
    let q_a = execute_surrealql(&*app_db, &format!("SELECT status FROM {id_a};"))
        .await
        .unwrap();
    assert_eq!(q_a[0]["status"], "Checked");

    let q_b = execute_surrealql(&*app_db, &format!("SELECT status FROM {id_b};"))
        .await
        .unwrap();
    assert_eq!(q_b[0]["status"], "Discarded_Irrelevant");
}

#[test]
fn test_model_provider_local_parsing_and_aliases() {
    use std::str::FromStr;

    // Local1 and aliases
    assert_eq!(
        ModelProvider::from_str("local1").unwrap(),
        ModelProvider::Local1
    );
    assert_eq!(
        ModelProvider::from_str("custom1").unwrap(),
        ModelProvider::Local1
    );
    assert_eq!(
        ModelProvider::from_str("hosted1").unwrap(),
        ModelProvider::Local1
    );
    assert_eq!(
        ModelProvider::from_str("LOCAL1").unwrap(),
        ModelProvider::Local1
    );

    // Local2 and aliases
    assert_eq!(
        ModelProvider::from_str("local2").unwrap(),
        ModelProvider::Local2
    );
    assert_eq!(
        ModelProvider::from_str("custom2").unwrap(),
        ModelProvider::Local2
    );
    assert_eq!(
        ModelProvider::from_str("hosted2").unwrap(),
        ModelProvider::Local2
    );
    assert_eq!(
        ModelProvider::from_str("LOCAL2").unwrap(),
        ModelProvider::Local2
    );

    // Display
    assert_eq!(ModelProvider::Local1.to_string(), "local1");
    assert_eq!(ModelProvider::Local2.to_string(), "local2");
}

#[tokio::test]
async fn test_prepare_document_attachment_pdf_and_text() {
    use ai::grpc::file_attachment::{DocumentAttachment, prepare_document_attachment};
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;

    // 1. PDF detection via %PDF- magic bytes
    let pdf_bytes = b"%PDF-1.4\n1 0 obj\n<< /Title (Test) >>\nendobj".to_vec();
    let att = prepare_document_attachment(Some(&pdf_bytes), None, Some("report.pdf"), None)
        .await
        .unwrap()
        .expect("Attachment should be Some");

    match att {
        DocumentAttachment::Pdf {
            filename,
            base64_data,
        } => {
            assert_eq!(filename.as_deref(), Some("report.pdf"));
            assert_eq!(base64_data, STANDARD.encode(&pdf_bytes));
        }
        _ => panic!("Expected DocumentAttachment::Pdf"),
    }

    // 2. Explicit mime_type application/pdf override even if no magic header
    let raw_bytes = b"non-magic-bytes".to_vec();
    let att = prepare_document_attachment(
        Some(&raw_bytes),
        None,
        Some("doc.bin"),
        Some("application/pdf"),
    )
    .await
    .unwrap()
    .expect("Attachment should be Some");
    assert!(matches!(att, DocumentAttachment::Pdf { .. }));

    // 3. UTF-8 text document
    let text_bytes = b"col1,col2\nval1,val2\nval3,val4".to_vec();
    let att = prepare_document_attachment(Some(&text_bytes), None, Some("data.csv"), None)
        .await
        .unwrap()
        .expect("Attachment should be Some");

    match att {
        DocumentAttachment::Text { filename, content } => {
            assert_eq!(filename.as_deref(), Some("data.csv"));
            assert_eq!(content, "col1,col2\nval1,val2\nval3,val4");
        }
        _ => panic!("Expected DocumentAttachment::Text"),
    }

    // 4. Empty data returns None
    let att = prepare_document_attachment(Some(&[]), None, Some("empty.txt"), None)
        .await
        .unwrap();
    assert!(att.is_none());

    // 5. Missing file path returns error
    let res =
        prepare_document_attachment(None, Some("/nonexistent/file/path.pdf"), None, None).await;
    assert!(res.is_err());
    let err = res.unwrap_err().to_string();
    assert!(err.contains("Failed to read file from path"));

    // 6. Loading from filesystem path
    let temp_dir = std::env::temp_dir();
    let test_file = temp_dir.join("test_grpc_file_attachment.txt");
    tokio::fs::write(&test_file, b"content from disk")
        .await
        .unwrap();

    let att = prepare_document_attachment(None, Some(test_file.to_str().unwrap()), None, None)
        .await
        .unwrap()
        .expect("Should load attachment from file path");

    match att {
        DocumentAttachment::Text { content, filename } => {
            assert_eq!(content, "content from disk");
            assert_eq!(filename.as_deref(), Some("test_grpc_file_attachment.txt"));
        }
        _ => panic!("Expected DocumentAttachment::Text"),
    }

    let _ = tokio::fs::remove_file(test_file).await;
}

#[tokio::test]
async fn test_grpc_populate_table_empty_prompt_allowed_with_attachment() {
    let db = init_memory_db("attachment_prompt_ns", "attachment_prompt_db")
        .await
        .unwrap();
    let app_db = Arc::new(AppDb::Local(db));
    let config = Arc::new(AppConfig {
        gemini_api_key: "".to_string(),
        grpc: GrpcConfig {
            host: "127.0.0.1".to_string(),
            port: 50051,
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db);

    // Prompt is empty, but file_names is present!
    // It should NOT fail with "Either prompt or S3 file_names must be provided".
    // When S3 connection is not configured, it will fail with S3 connection error, proving prompt validation passed.
    let err = service
        .populate_table(Request::new(PopulateTableRequest {
            prompt: "".to_string(),
            table_name: "file_table".to_string(),
            namespace: None,
            database: None,
            define_table_sql: None,
            model: None,
            temperature: None,
            preamble: None,
            enable_grounding: None,
            omit_fields: Vec::new(),
            thinking_level: None,
            provider: None,
            base_url: None,
            s3_connection: None,
            file_names: vec!["s3://mock-bucket/reports/2026.csv".to_string()],
            s3_bucket: None,
            exa_api_key: None,
            enable_exa: None,
            ..Default::default()
        }))
        .await
        .unwrap_err();

    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
        !err.message()
            .contains("Either prompt or S3 file_names must be provided"),
        "Validation must not reject empty prompt when S3 files are specified. Error was: {}",
        err.message()
    );
    assert!(
        err.message()
            .contains("S3 connection 'default' not found in configuration"),
        "Expected S3 connection missing error, got: {}",
        err.message()
    );
}

#[test]
fn test_parse_s3_uri_scenarios() {
    use ai::grpc::parse_s3_uri;

    // 1. Full s3:// URI with bucket and nested key
    let (bucket, key) = parse_s3_uri("s3://my-bucket/reports/2026-10-18.csv", None)
        .expect("Valid s3 URI should parse");
    assert_eq!(bucket, "my-bucket");
    assert_eq!(key, "reports/2026-10-18.csv");

    // 2. Full s3:// URI overriding default_bucket
    let (bucket, key) = parse_s3_uri("s3://custom-bucket/file.pdf", Some("default-bucket"))
        .expect("Full URI overrides default bucket");
    assert_eq!(bucket, "custom-bucket");
    assert_eq!(key, "file.pdf");

    // 3. Bare object key with default_bucket provided
    let (bucket, key) = parse_s3_uri("reports/annual.txt", Some("my-default-bucket"))
        .expect("Bare key with default bucket should parse");
    assert_eq!(bucket, "my-default-bucket");
    assert_eq!(key, "reports/annual.txt");

    // 4. Bare key with leading slash
    let (bucket, key) = parse_s3_uri("/nested/path/data.json", Some("my-default-bucket"))
        .expect("Bare key with leading slash should be stripped");
    assert_eq!(bucket, "my-default-bucket");
    assert_eq!(key, "nested/path/data.json");

    // 5. Bare key without default_bucket should fail
    let err = parse_s3_uri("reports/annual.txt", None).unwrap_err();
    assert!(
        err.to_string().contains("Cannot resolve S3 bucket"),
        "Expected missing bucket error, got: {err}"
    );

    // 6. Invalid s3:// URI without key
    let err = parse_s3_uri("s3://only-bucket", None).unwrap_err();
    assert!(
        err.to_string()
            .contains("expected format 's3://<bucket>/<key>'"),
        "Expected invalid URI error, got: {err}"
    );

    // 7. Invalid s3:// URI with empty bucket
    let err = parse_s3_uri("s3:///some-key", None).unwrap_err();
    assert!(
        err.to_string()
            .contains("expected format 's3://<bucket>/<key>'"),
        "Expected invalid URI error, got: {err}"
    );
}

#[test]
fn test_s3_config_resolution_and_toml_deserialization() {
    use ai::config::{AppConfig, S3StorageConfig};
    use std::collections::HashMap;

    let toml_str = r#"
        model = "gemini-3.7-flash"
        provider = "gemini"

        [s3.default]
        endpoint = "http://localhost:9000"
        region = "us-east-1"
        bucket = "main-bucket"
        access_key = "minioadmin"
        secret_key = "minioadmin"
        path_style = true

        [s3.archive]
        endpoint = "https://s3.eu-central-1.amazonaws.com"
        region = "eu-central-1"
        bucket = "archive-bucket"
        access_key = "AKIAEXAMPLE"
        secret_key = "secretEXAMPLE"
        path_style = false
    "#;

    let config: AppConfig = config::Config::builder()
        .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
        .build()
        .expect("Failed to build config")
        .try_deserialize()
        .expect("Failed to deserialize S3 config");
    assert_eq!(config.s3.len(), 2);

    // Explicit lookup by name
    let (name, s3_cfg) = config
        .get_s3_connection(Some("archive"))
        .expect("Archive should exist");
    assert_eq!(name, "archive");
    assert_eq!(s3_cfg.bucket.as_deref(), Some("archive-bucket"));
    assert_eq!(s3_cfg.region.as_deref(), Some("eu-central-1"));
    assert_eq!(s3_cfg.path_style, Some(false));

    // Default lookup when None is specified
    let (name, s3_cfg) = config
        .get_s3_connection(None)
        .expect("Default connection should resolve");
    assert_eq!(name, "default");
    assert_eq!(s3_cfg.bucket.as_deref(), Some("main-bucket"));
    assert_eq!(s3_cfg.path_style, Some(true));

    // Unknown connection lookup
    assert!(config.get_s3_connection(Some("nonexistent")).is_none());

    // Fallback when only single connection exists under another name
    let mut single_map = HashMap::new();
    single_map.insert(
        "custom_storage".to_string(),
        S3StorageConfig {
            endpoint: Some("http://minio:9000".to_string()),
            region: None,
            bucket: Some("mybkt".to_string()),
            access_key: None,
            secret_key: None,
            session_token: None,
            path_style: Some(true),
        },
    );
    let single_config = AppConfig {
        s3: single_map,
        ..Default::default()
    };
    let (name, _) = single_config
        .get_s3_connection(None)
        .expect("Single entry fallback");
    assert_eq!(name, "custom_storage");
}

#[test]
fn test_build_effective_prompt_with_text_attachments_no_duplication() {
    use ai::grpc::extractor::build_effective_prompt_with_text_attachments;
    use ai::grpc::file_attachment::DocumentAttachment;

    let docs = vec![
        DocumentAttachment::Text {
            filename: Some("report.txt".to_string()),
            content: "UNIQUE_MARKER_12345".to_string(),
        },
        DocumentAttachment::Pdf {
            filename: Some("scan.pdf".to_string()),
            base64_data: "JVBERi0xLjQK".to_string(),
        },
    ];

    let prompt = build_effective_prompt_with_text_attachments("Extract rows", &docs);
    assert!(prompt.ends_with("Extract rows"));
    assert_eq!(
        prompt.matches("UNIQUE_MARKER_12345").count(),
        1,
        "Text attachment content should be injected exactly once"
    );
    assert!(
        !prompt.contains("scan.pdf"),
        "PDF attachments are handled separately via multimodal content"
    );
}

#[tokio::test]
async fn test_populate_table_exa_api_key_validation_and_override() {
    let db = init_memory_db("exa_ns", "exa_db")
        .await
        .expect("Failed to init db");
    let app_db = Arc::new(AppDb::Local(db));

    // Config without exa_api_key and without gemini/qwen api keys
    let config = Arc::new(AppConfig {
        gemini_api_key: "".to_string(),
        qwen_api_key: "".to_string(),
        exa_api_key: "".to_string(),
        model: "gemini-3.7-flash".to_string(),
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db.clone());

    // 1. Calling PopulateTableExa when neither config nor request has exa_api_key returns InvalidArgument
    let err = service
        .populate_table_exa(Request::new(PopulateTableRequest {
            prompt: "Research Berlin incidents".to_string(),
            table_name: "incident_source".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
        err.message().contains("Exa API key is not configured"),
        "Expected Exa API key missing error, got: {}",
        err.message()
    );

    // 2. Calling PopulateTableIntervalExa when neither config nor request has exa_api_key returns InvalidArgument
    let err_interval = service
        .populate_table_interval_exa(Request::new(PopulateTableIntervalRequest {
            prompt: "Research Berlin incidents {{timeframe}}".to_string(),
            table_name: "incident_source".to_string(),
            interval: "monthly".to_string(),
            start_date: "2000-01".to_string(),
            end_date: "2000-02".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err_interval.code(), tonic::Code::InvalidArgument);
    assert!(
        err_interval
            .message()
            .contains("Exa API key is not configured"),
        "Expected Exa API key missing error, got: {}",
        err_interval.message()
    );

    // 3. Passing exa_api_key in the RPC request satisfies Exa key validation for both Gemini and Qwen
    // (subsequently fails at LLM key check since gemini_api_key / qwen_api_key is empty in this unit test)
    let err_with_override_gemini = service
        .populate_table_exa(Request::new(PopulateTableRequest {
            prompt: "Research Berlin incidents".to_string(),
            table_name: "incident_source".to_string(),
            provider: Some("gemini".to_string()),
            exa_api_key: Some("req_override_exa_key_123".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err_with_override_gemini.code(), tonic::Code::Internal);
    assert!(
        err_with_override_gemini
            .message()
            .contains("Gemini API key is not configured"),
        "Exa key override should pass validation and reach Gemini provider check, got: {}",
        err_with_override_gemini.message()
    );

    let err_with_override_qwen = service
        .populate_table_exa(Request::new(PopulateTableRequest {
            prompt: "Research Berlin incidents".to_string(),
            table_name: "incident_source".to_string(),
            provider: Some("qwen".to_string()),
            exa_api_key: Some("req_override_exa_key_123".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err_with_override_qwen.code(), tonic::Code::Internal);
    assert!(
        err_with_override_qwen
            .message()
            .contains("Qwen API key is not configured"),
        "Exa key override should pass validation and reach Qwen provider check, got: {}",
        err_with_override_qwen.message()
    );
}

#[tokio::test]
async fn test_populate_table_exa_end_to_end_tool_call_with_qwen() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // 1. Start mock Exa.ai HTTP server
    let exa_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let exa_addr = exa_listener.local_addr().unwrap();

    let exa_server = tokio::spawn(async move {
        let (mut stream, _) = exa_listener.accept().await.unwrap();
        let mut buf = vec![0u8; 8192];
        let n = stream.read(&mut buf).await.unwrap();
        let req_str = String::from_utf8_lossy(&buf[..n]);

        assert!(
            req_str
                .to_lowercase()
                .contains("x-api-key: rpc-override-exa-key-777"),
            "Expected overridden Exa API key header, got: {req_str}"
        );

        let body = r#"{"results":[{"title":"Exa Crime Report Berlin","url":"https://exa-news.de/berlin-2000","publishedDate":"2000-04-15T00:00:00.000Z","text":"Confirmed incident in Berlin on 2000-04-15.","highlights":["Confirmed incident in Berlin"]}]}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        stream.write_all(resp.as_bytes()).await.unwrap();
    });

    // 2. Start mock Qwen (OpenAI-compatible) HTTP server that performs 1 tool call turn + 1 final response turn
    let qwen_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let qwen_addr = qwen_listener.local_addr().unwrap();

    let qwen_server = tokio::spawn(async move {
        for turn in 0..2 {
            let (mut stream, _) = qwen_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 16384];
            let n = stream.read(&mut buf).await.unwrap();
            let req_str = String::from_utf8_lossy(&buf[..n]);

            assert!(
                req_str.contains("\"enable_thinking\":false"),
                "Expected enable_thinking:false on wire in turn {turn} Qwen request: {req_str}"
            );

            let body = if turn == 0 {
                // Verify Exa tools are advertised to the model
                assert!(
                    req_str.contains("exa_search") && req_str.contains("exa_get_contents"),
                    "Expected exa_search and exa_get_contents in tool definitions: {req_str}"
                );
                r#"{
                    "id": "chatcmpl-turn1",
                    "object": "chat.completion",
                    "created": 1700000000,
                    "model": "qwen-plus",
                    "choices": [{
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": null,
                            "tool_calls": [{
                                "id": "call_exa_1",
                                "type": "function",
                                "function": {
                                    "name": "exa_search",
                                    "arguments": "{\"query\":\"Berlin incident April 2000\",\"num_results\":5}"
                                }
                            }]
                        },
                        "finish_reason": "tool_calls"
                    }],
                    "usage": {"prompt_tokens": 50, "completion_tokens": 20, "total_tokens": 70}
                }"#
            } else {
                // Turn 2: verify tool output from Exa was returned in conversation history
                assert!(
                    req_str.contains("https://exa-news.de/berlin-2000"),
                    "Expected Exa tool output in second turn request: {req_str}"
                );
                r#"{
                    "id": "chatcmpl-turn2",
                    "object": "chat.completion",
                    "created": 1700000001,
                    "model": "qwen-plus",
                    "choices": [{
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": "[{\"url\":\"https://exa-news.de/berlin-2000\",\"discovery_query\":\"Berlin incident April 2000\",\"incident_date\":\"2000-04-15\",\"raw_text\":\"Exa Crime Report Berlin: Confirmed incident in Berlin on 2000-04-15.\"}]"
                        },
                        "finish_reason": "stop"
                    }],
                    "usage": {"prompt_tokens": 120, "completion_tokens": 40, "total_tokens": 160}
                }"#
            };

            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    let db = init_memory_db("exa_e2e_ns", "exa_e2e_db")
        .await
        .expect("Failed to init db");
    let app_db = Arc::new(AppDb::Local(db));

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Qwen,
        qwen_api_key: "mock-qwen-api-key".to_string(),
        qwen_base_url: format!("http://{qwen_addr}/v1"),
        exa_api_key: "config-default-exa-key".to_string(),
        exa_base_url: format!("http://{exa_addr}"),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "exa_e2e_ns".to_string(),
            database: "exa_e2e_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db);

    let ddl = "DEFINE TABLE incident_source SCHEMAFULL; \
               DEFINE FIELD url ON TABLE incident_source TYPE string; \
               DEFINE FIELD discovery_query ON TABLE incident_source TYPE string; \
               DEFINE FIELD incident_date ON TABLE incident_source TYPE string; \
               DEFINE FIELD raw_text ON TABLE incident_source TYPE string;";

    let resp = service
        .populate_table_exa(Request::new(PopulateTableRequest {
            prompt: "Find Berlin incidents in April 2000".to_string(),
            table_name: "incident_source".to_string(),
            define_table_sql: Some(ddl.to_string()),
            provider: Some("qwen".to_string()),
            model: Some("qwen-plus".to_string()),
            exa_api_key: Some("rpc-override-exa-key-777".to_string()),
            ..Default::default()
        }))
        .await
        .expect("PopulateTableExa should succeed")
        .into_inner();

    assert!(resp.success);
    assert_eq!(resp.records_count, 1);
    assert!(resp.data_json.contains("https://exa-news.de/berlin-2000"));

    exa_server.await.unwrap();
    qwen_server.await.unwrap();
}

#[test]
fn test_tool_search_provider_parsing_and_resolve_search_tools() {
    use ai::config::ToolSearchProvider;

    assert_eq!(ToolSearchProvider::default(), ToolSearchProvider::None);
    assert_eq!(ToolSearchProvider::None.to_string(), "none");
    assert_eq!(ToolSearchProvider::Exa.to_string(), "exa");
    assert_eq!(ToolSearchProvider::Octen.to_string(), "octen");
    assert_eq!(ToolSearchProvider::Both.to_string(), "both");

    for (raw, expected) in [
        ("", ToolSearchProvider::None),
        ("none", ToolSearchProvider::None),
        ("OFF", ToolSearchProvider::None),
        ("false", ToolSearchProvider::None),
        ("disabled", ToolSearchProvider::None),
        ("exa", ToolSearchProvider::Exa),
        ("exa.ai", ToolSearchProvider::Exa),
        ("exa_ai", ToolSearchProvider::Exa),
        ("EXA-AI", ToolSearchProvider::Exa),
        ("octen", ToolSearchProvider::Octen),
        ("octen.ai", ToolSearchProvider::Octen),
        ("octen_ai", ToolSearchProvider::Octen),
        ("OCTEN-AI", ToolSearchProvider::Octen),
        ("both", ToolSearchProvider::Both),
        ("all", ToolSearchProvider::Both),
        ("exa,octen", ToolSearchProvider::Both),
        ("octen,exa", ToolSearchProvider::Both),
        ("exa+octen", ToolSearchProvider::Both),
        ("octen+exa", ToolSearchProvider::Both),
    ] {
        let parsed: ToolSearchProvider = raw.parse().unwrap();
        assert_eq!(parsed, expected, "Failed parsing '{raw}'");
    }

    assert!(!ToolSearchProvider::None.uses_exa());
    assert!(!ToolSearchProvider::None.uses_octen());
    assert!(ToolSearchProvider::Exa.uses_exa());
    assert!(!ToolSearchProvider::Exa.uses_octen());
    assert!(!ToolSearchProvider::Octen.uses_exa());
    assert!(ToolSearchProvider::Octen.uses_octen());
    assert!(ToolSearchProvider::Both.uses_exa());
    assert!(ToolSearchProvider::Both.uses_octen());

    let invalid_err = "tavily".parse::<ToolSearchProvider>().unwrap_err();
    assert!(invalid_err.contains("Unsupported tool_search"));

    let config = AppConfig {
        exa_api_key: "cfg-exa-key".to_string(),
        octen_api_key: "cfg-octen-key".to_string(),
        tool_search: Some("octen".to_string()),
        ..Default::default()
    };

    // Default from config (octen)
    assert_eq!(
        config
            .resolve_search_tools(None, None, None, None, None, None)
            .unwrap(),
        (false, None, true, Some("cfg-octen-key".to_string()))
    );

    // Override with exa.ai
    assert_eq!(
        config
            .resolve_search_tools(Some("exa.ai"), None, None, None, None, None)
            .unwrap(),
        (true, Some("cfg-exa-key".to_string()), false, None)
    );

    // Override with octen.ai and generic tool_search_api_key
    assert_eq!(
        config
            .resolve_search_tools(
                Some("octen.ai"),
                Some("generic-search-key"),
                None,
                None,
                None,
                None
            )
            .unwrap(),
        (false, None, true, Some("generic-search-key".to_string()))
    );

    // Explicit provider key wins over tool_search_api_key
    assert_eq!(
        config
            .resolve_search_tools(
                Some("both"),
                Some("generic-key"),
                None,
                Some("explicit-exa"),
                None,
                None,
            )
            .unwrap(),
        (
            true,
            Some("explicit-exa".to_string()),
            true,
            Some("generic-key".to_string()),
        )
    );

    // Explicit none disables config default
    assert_eq!(
        config
            .resolve_search_tools(Some("none"), None, None, None, None, None)
            .unwrap(),
        (false, None, false, None)
    );

    // Invalid tool_search returns Err
    assert!(
        config
            .resolve_search_tools(Some("invalid_provider"), None, None, None, None, None)
            .unwrap_err()
            .contains("Unsupported tool_search")
    );

    // Missing keys fail validation
    let empty_cfg = AppConfig::default();
    assert!(
        empty_cfg
            .resolve_search_tools(Some("exa"), None, None, None, None, None)
            .unwrap_err()
            .contains("Exa API key is not configured")
    );
    assert!(
        empty_cfg
            .resolve_search_tools(Some("octen"), None, None, None, None, None)
            .unwrap_err()
            .contains("Octen API key is not configured")
    );
}

#[tokio::test]
async fn test_populate_table_octen_and_tool_search_validation_and_overrides() {
    let db = init_memory_db("octen_val_ns", "octen_val_db")
        .await
        .expect("Failed to init db");
    let app_db = Arc::new(AppDb::Local(db));

    let config = Arc::new(AppConfig {
        gemini_api_key: "".to_string(),
        qwen_api_key: "".to_string(),
        exa_api_key: "".to_string(),
        octen_api_key: "".to_string(),
        model: "gemini-3.7-flash".to_string(),
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db);

    // 1. PopulateTableOcten without key -> InvalidArgument
    let err = service
        .populate_table_octen(Request::new(PopulateTableRequest {
            prompt: "Research Berlin incidents".to_string(),
            table_name: "incident_source".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("Octen API key is not configured"));

    // 2. PopulateTableIntervalOcten without key -> InvalidArgument
    let err = service
        .populate_table_interval_octen(Request::new(PopulateTableIntervalRequest {
            prompt: "Research Berlin incidents {{timeframe}}".to_string(),
            table_name: "incident_source".to_string(),
            interval: "monthly".to_string(),
            start_date: "2000-01".to_string(),
            end_date: "2000-02".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("Octen API key is not configured"));

    // 3. PopulateTableIntervalOctenStream without key -> InvalidArgument
    let err = service
        .populate_table_interval_octen_stream(Request::new(PopulateTableIntervalRequest {
            prompt: "Research Berlin incidents {{timeframe}}".to_string(),
            table_name: "incident_source".to_string(),
            interval: "monthly".to_string(),
            start_date: "2000-01".to_string(),
            end_date: "2000-02".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("Octen API key is not configured"));

    // 4. PopulateTable with invalid tool_search -> InvalidArgument
    let err = service
        .populate_table(Request::new(PopulateTableRequest {
            prompt: "Research Berlin incidents".to_string(),
            table_name: "incident_source".to_string(),
            tool_search: Some("unknown".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("Unsupported tool_search"));

    // 5. PopulateTable with tool_search = "octen" + tool_search_api_key passes search validation and reaches LLM key check
    let err = service
        .populate_table(Request::new(PopulateTableRequest {
            prompt: "Research Berlin incidents".to_string(),
            table_name: "incident_source".to_string(),
            provider: Some("qwen".to_string()),
            tool_search: Some("octen".to_string()),
            tool_search_api_key: Some("generic_octen_key_123".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(err.message().contains("Qwen API key is not configured"));

    // 6. PopulateTable with tool_search = "exa" + tool_search_api_key passes search validation and reaches Gemini key check
    let err = service
        .populate_table(Request::new(PopulateTableRequest {
            prompt: "Research Berlin incidents".to_string(),
            table_name: "incident_source".to_string(),
            provider: Some("gemini".to_string()),
            tool_search: Some("exa".to_string()),
            tool_search_api_key: Some("generic_exa_key_123".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(err.message().contains("Gemini API key is not configured"));

    // 7. PopulateTable with tool_search = "both" and only exa_api_key fails on missing Octen key
    let err = service
        .populate_table(Request::new(PopulateTableRequest {
            prompt: "Research Berlin incidents".to_string(),
            table_name: "incident_source".to_string(),
            tool_search: Some("both".to_string()),
            exa_api_key: Some("only_exa_key".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("Octen API key is not configured"));

    // 8. PopulateTable with tool_search = "both" and both keys reaches Gemini key check
    let err = service
        .populate_table(Request::new(PopulateTableRequest {
            prompt: "Research Berlin incidents".to_string(),
            table_name: "incident_source".to_string(),
            provider: Some("gemini".to_string()),
            tool_search: Some("both".to_string()),
            exa_api_key: Some("exa_key_123".to_string()),
            octen_api_key: Some("octen_key_123".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(err.message().contains("Gemini API key is not configured"));

    // 9. FactCheckEntries with tool_search = "octen" without key -> InvalidArgument
    let err = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "incident_source".to_string(),
            status_filter: Some("Pending".to_string()),
            tool_search: Some("octen".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("Octen API key is not configured"));
}

#[tokio::test]
async fn test_populate_table_octen_end_to_end_multi_turn_with_qwen() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // 1. Mock Octen.ai server handling /search followed by /extract
    let octen_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let octen_addr = octen_listener.local_addr().unwrap();

    let octen_server = tokio::spawn(async move {
        for req_idx in 0..2 {
            let (mut stream, _) = octen_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let n = stream.read(&mut buf).await.unwrap();
            let req_str = String::from_utf8_lossy(&buf[..n]);

            assert!(
                req_str
                    .to_lowercase()
                    .contains("x-api-key: rpc-octen-override-key-999"),
                "Expected overridden Octen API key header, got: {req_str}"
            );

            let body = if req_idx == 0 {
                assert!(
                    req_str.starts_with("POST /search"),
                    "Expected first Octen request to /search, got: {req_str}"
                );
                r#"{"data":{"results":[{"url":"https://octen-news.de/berlin-2000","metadata":{"title":"Octen Berlin Report","crawled_at":"2000-04-15T00:00:00Z"},"snippet":"Police report snippet in Berlin.","highlights":["Police report snippet in Berlin."]}]}}"#
            } else {
                assert!(
                    req_str.starts_with("POST /extract"),
                    "Expected second Octen request to /extract, got: {req_str}"
                );
                assert!(req_str.contains("https://octen-news.de/berlin-2000"));
                r#"{"results":[{"title":"Octen Berlin Report Full","url":"https://octen-news.de/berlin-2000","date":"2000-04-15","full_content":"Confirmed detailed police incident in Berlin on 2000-04-15."}]}"#
            };

            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    // 2. Mock Qwen server executing 3 turns:
    //    turn 0 -> tool_call octen_search
    //    turn 1 -> tool_call octen_extract
    //    turn 2 -> final JSON array
    let qwen_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let qwen_addr = qwen_listener.local_addr().unwrap();

    let qwen_server = tokio::spawn(async move {
        for turn in 0..3 {
            let (mut stream, _) = qwen_listener.accept().await.unwrap();
            let mut buf = vec![0u8; 32768];
            let n = stream.read(&mut buf).await.unwrap();
            let req_str = String::from_utf8_lossy(&buf[..n]);

            let body = match turn {
                0 => {
                    assert!(
                        req_str.contains("octen_search") && req_str.contains("octen_extract"),
                        "Expected octen_search and octen_extract tool definitions: {req_str}"
                    );
                    assert!(
                        !req_str.contains("\"enable_search\":true"),
                        "Native Qwen search must be disabled when Octen tools are enabled: {req_str}"
                    );
                    assert!(
                        req_str.contains("OCTEN.AI RESEARCH TOOLS"),
                        "Expected OCTEN.AI RESEARCH TOOLS instructions in prompt: {req_str}"
                    );
                    r#"{
                        "id": "chatcmpl-octen-1",
                        "object": "chat.completion",
                        "created": 1700000000,
                        "model": "qwen-plus",
                        "choices": [{
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": null,
                                "tool_calls": [{
                                    "id": "call_octen_search_1",
                                    "type": "function",
                                    "function": {
                                        "name": "octen_search",
                                        "arguments": "{\"query\":\"Berlin incident April 2000\",\"count\":5}"
                                    }
                                }]
                            },
                            "finish_reason": "tool_calls"
                        }],
                        "usage": {"prompt_tokens": 50, "completion_tokens": 20, "total_tokens": 70}
                    }"#
                }
                1 => {
                    assert!(
                        req_str.contains("https://octen-news.de/berlin-2000"),
                        "Expected octen_search output in turn 2 request: {req_str}"
                    );
                    r#"{
                        "id": "chatcmpl-octen-2",
                        "object": "chat.completion",
                        "created": 1700000001,
                        "model": "qwen-plus",
                        "choices": [{
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": null,
                                "tool_calls": [{
                                    "id": "call_octen_extract_1",
                                    "type": "function",
                                    "function": {
                                        "name": "octen_extract",
                                        "arguments": "{\"urls\":[\"https://octen-news.de/berlin-2000\"],\"mode\":\"auto\",\"format\":\"markdown\"}"
                                    }
                                }]
                            },
                            "finish_reason": "tool_calls"
                        }],
                        "usage": {"prompt_tokens": 90, "completion_tokens": 25, "total_tokens": 115}
                    }"#
                }
                _ => {
                    assert!(
                        req_str.contains(
                            "Confirmed detailed police incident in Berlin on 2000-04-15."
                        ),
                        "Expected octen_extract output in turn 3 request: {req_str}"
                    );
                    r#"{
                        "id": "chatcmpl-octen-3",
                        "object": "chat.completion",
                        "created": 1700000002,
                        "model": "qwen-plus",
                        "choices": [{
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": "[{\"url\":\"https://octen-news.de/berlin-2000\",\"discovery_query\":\"Berlin incident April 2000\",\"incident_date\":\"2000-04-15\",\"raw_text\":\"Octen Berlin Report Full: Confirmed detailed police incident in Berlin on 2000-04-15.\"}]"
                            },
                            "finish_reason": "stop"
                        }],
                        "usage": {"prompt_tokens": 140, "completion_tokens": 45, "total_tokens": 185}
                    }"#
                }
            };

            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    let db = init_memory_db("octen_e2e_ns", "octen_e2e_db")
        .await
        .expect("Failed to init db");
    let app_db = Arc::new(AppDb::Local(db));

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Qwen,
        qwen_api_key: "mock-qwen-api-key".to_string(),
        qwen_base_url: format!("http://{qwen_addr}/v1"),
        octen_api_key: "config-default-octen-key".to_string(),
        octen_base_url: format!("http://{octen_addr}"),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "octen_e2e_ns".to_string(),
            database: "octen_e2e_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db);

    let ddl = "DEFINE TABLE incident_source SCHEMAFULL; \
               DEFINE FIELD url ON TABLE incident_source TYPE string; \
               DEFINE FIELD discovery_query ON TABLE incident_source TYPE string; \
               DEFINE FIELD incident_date ON TABLE incident_source TYPE string; \
               DEFINE FIELD raw_text ON TABLE incident_source TYPE string;";

    let resp = service
        .populate_table(Request::new(PopulateTableRequest {
            prompt: "Find Berlin incidents in April 2000".to_string(),
            table_name: "incident_source".to_string(),
            define_table_sql: Some(ddl.to_string()),
            provider: Some("qwen".to_string()),
            model: Some("qwen-plus".to_string()),
            tool_search: Some("octen.ai".to_string()),
            tool_search_api_key: Some("rpc-octen-override-key-999".to_string()),
            ..Default::default()
        }))
        .await
        .expect("PopulateTable with tool_search='octen.ai' should succeed")
        .into_inner();

    assert!(resp.success);
    assert_eq!(resp.records_count, 1);
    assert!(resp.data_json.contains("https://octen-news.de/berlin-2000"));

    octen_server.await.unwrap();
    qwen_server.await.unwrap();
}

#[tokio::test]
async fn test_populate_table_both_tools_advertised_with_qwen() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let qwen_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let qwen_addr = qwen_listener.local_addr().unwrap();

    let qwen_server = tokio::spawn(async move {
        let (mut stream, _) = qwen_listener.accept().await.unwrap();
        let mut buf = vec![0u8; 32768];
        let n = stream.read(&mut buf).await.unwrap();
        let req_str = String::from_utf8_lossy(&buf[..n]);

        assert!(req_str.contains("exa_search"));
        assert!(req_str.contains("exa_get_contents"));
        assert!(req_str.contains("octen_search"));
        assert!(req_str.contains("octen_extract"));
        assert!(req_str.contains("EXA.AI RESEARCH TOOLS"));
        assert!(req_str.contains("OCTEN.AI RESEARCH TOOLS"));
        assert!(!req_str.contains("\"enable_search\":true"));

        let body = r#"{
            "id": "chatcmpl-both-1",
            "object": "chat.completion",
            "created": 1700000000,
            "model": "qwen-plus",
            "choices": [{
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": "[]"
                },
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 100, "completion_tokens": 5, "total_tokens": 105}
        }"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        stream.write_all(resp.as_bytes()).await.unwrap();
    });

    let db = init_memory_db("both_e2e_ns", "both_e2e_db")
        .await
        .expect("Failed to init db");
    let app_db = Arc::new(AppDb::Local(db));

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Qwen,
        qwen_api_key: "mock-qwen-key".to_string(),
        qwen_base_url: format!("http://{qwen_addr}/v1"),
        exa_api_key: "exa-key-1".to_string(),
        octen_api_key: "octen-key-1".to_string(),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "both_e2e_ns".to_string(),
            database: "both_e2e_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db);
    let resp = service
        .populate_table(Request::new(PopulateTableRequest {
            prompt: "Research incidents".to_string(),
            table_name: "incidents".to_string(),
            tool_search: Some("both".to_string()),
            ..Default::default()
        }))
        .await
        .expect("PopulateTable with tool_search='both' should succeed")
        .into_inner();

    assert!(resp.success);
    assert_eq!(resp.records_count, 0);
    qwen_server.await.unwrap();
}

#[test]
fn test_file_descriptor_set_contains_tool_search_and_octen_symbols() {
    let descriptor_bytes = ai::grpc::FILE_DESCRIPTOR_SET;
    for symbol in [
        "tool_search",
        "tool_search_api_key",
        "octen_api_key",
        "enable_octen",
        "exa_api_key",
        "enable_exa",
        "fallback_models",
        "PopulateTableOcten",
        "PopulateTableIntervalOcten",
        "PopulateTableIntervalOctenStream",
        "PopulateTableExa",
    ] {
        assert!(
            descriptor_bytes
                .windows(symbol.len())
                .any(|window| window == symbol.as_bytes()),
            "FILE_DESCRIPTOR_SET missing expected symbol '{symbol}'"
        );
    }
}

async fn read_full_http_request(stream: &mut tokio::net::TcpStream) -> String {
    use tokio::io::AsyncReadExt;

    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 2048];
    let header_end = loop {
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0, "Unexpected EOF before HTTP headers completed");
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };

    let headers_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let content_length = headers_str
        .lines()
        .find_map(|line| {
            let (name, val) = line.split_once(':')?;
            if name.trim().eq_ignore_ascii_case("content-length") {
                val.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);

    while buf.len() < header_end + content_length {
        let n = stream.read(&mut tmp).await.unwrap();
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }

    String::from_utf8_lossy(&buf).to_string()
}

#[tokio::test]
async fn test_set_table_comment_preserves_schemafull() {
    use ai::db::{build_preserve_table_comment_sql, get_db_info};

    // 1. Unit checks for build_preserve_table_comment_sql
    let with_full_def = build_preserve_table_comment_sql(
        "incident_source",
        "Extraction prompt",
        Some(
            "DEFINE TABLE incident_source TYPE NORMAL SCHEMAFULL PERMISSIONS FOR select FULL, FOR create, update, delete WHERE user = $auth.id",
        ),
    );
    assert_eq!(
        with_full_def,
        "DEFINE TABLE OVERWRITE incident_source TYPE NORMAL SCHEMAFULL COMMENT 'Extraction prompt' PERMISSIONS FOR select FULL, FOR create, update, delete WHERE user = $auth.id;"
    );

    let with_relation_def = build_preserve_table_comment_sql(
        "edges",
        "Relation edges",
        Some(
            "DEFINE TABLE edges TYPE RELATION IN person OUT event ENFORCED SCHEMALESS PERMISSIONS NONE",
        ),
    );
    assert_eq!(
        with_relation_def,
        "DEFINE TABLE OVERWRITE edges TYPE RELATION IN person OUT event ENFORCED SCHEMALESS COMMENT 'Relation edges' PERMISSIONS NONE;"
    );

    let without_def = build_preserve_table_comment_sql("incident_source", "Fallback comment", None);
    assert_eq!(
        without_def,
        "DEFINE TABLE OVERWRITE incident_source COMMENT 'Fallback comment';"
    );

    // 2. End-to-end SurrealDB check ensuring SCHEMAFULL, fields, TYPE, and PERMISSIONS survive
    let db = init_memory_db("comment_preserve_ns", "comment_preserve_db")
        .await
        .expect("Failed to init db");
    let app_db = AppDb::Local(db);

    execute_surrealql(
        &app_db,
        "DEFINE TABLE incident_source TYPE NORMAL SCHEMAFULL PERMISSIONS FOR select FULL, FOR create FULL, FOR update NONE, FOR delete NONE; \
         DEFINE FIELD url ON TABLE incident_source TYPE string;",
    )
    .await
    .expect("Failed to define initial SCHEMAFULL table");

    set_table_comment(
        &app_db,
        "incident_source",
        "Track verified incident reports",
    )
    .await
    .expect("set_table_comment should succeed");

    let db_info = get_db_info(&app_db).await.expect("get_db_info failed");
    let table_def = db_info
        .get("tables")
        .and_then(|t| t.get("incident_source"))
        .and_then(|v| v.as_str())
        .expect("Expected incident_source definition in INFO FOR DB");

    assert!(
        table_def.contains("SCHEMAFULL"),
        "Expected SCHEMAFULL to be preserved after set_table_comment, got: {table_def}"
    );
    assert!(
        !table_def.contains("SCHEMALESS"),
        "Table should NOT degrade to SCHEMALESS after set_table_comment, got: {table_def}"
    );
    assert!(
        table_def.contains("PERMISSIONS"),
        "Expected PERMISSIONS clause to be preserved after set_table_comment, got: {table_def}"
    );

    let summary = get_table_schema_summary(&app_db, "incident_source")
        .await
        .expect("get_table_schema_summary failed");
    assert_eq!(summary.comment, "Track verified incident reports");
    assert!(
        summary.field_names.iter().any(|name| name == "url"),
        "Expected existing 'url' field to remain defined, got: {:?}",
        summary.field_names
    );

    // Confirm SurrealDB still enforces SCHEMAFULL by rejecting undefined fields on insert
    let unexpected_err = insert_dynamic_records(
        &app_db,
        "incident_source",
        &[json!({
            "url": "https://example.org/schemafull-reject",
            "unexpected_col": "must_be_rejected"
        })],
    )
    .await
    .expect_err("SCHEMAFULL should reject undeclared fields after set_table_comment");
    assert!(
        unexpected_err.to_string().contains("unexpected_col"),
        "Expected SurrealDB SCHEMAFULL rejection error mentioning 'unexpected_col', got: {unexpected_err}"
    );

    // Confirm valid records conforming to the schema still insert cleanly
    let inserted = insert_dynamic_records(
        &app_db,
        "incident_source",
        &[json!({
            "url": "https://example.org/schemafull-ok"
        })],
    )
    .await
    .expect("Insert with valid SCHEMAFULL fields should succeed");
    assert_eq!(inserted.len(), 1);
    assert_eq!(inserted[0]["url"], "https://example.org/schemafull-ok");
}

#[tokio::test]
async fn test_bare_table_name_in_define_table_sql_ignored() {
    use ai::db::get_db_info;
    use ai::grpc::service::should_execute_ddl;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    // 1. Unit assertions for should_execute_ddl
    assert!(!should_execute_ddl("", "incident_source"));
    assert!(!should_execute_ddl("   \n\t ", "incident_source"));
    assert!(!should_execute_ddl("incident_source", "incident_source"));
    assert!(!should_execute_ddl("INCIDENT_SOURCE", "incident_source"));
    assert!(!should_execute_ddl("bare_identifier", "incident_source"));
    assert!(should_execute_ddl(
        "DEFINE TABLE incident_source SCHEMAFULL;",
        "incident_source"
    ));
    assert!(should_execute_ddl(
        "ALTER TABLE incident_source COMMENT 'updated';",
        "incident_source"
    ));

    // 2. End-to-end check: pre-existing SCHEMAFULL table remains intact when define_table_sql is just the table name
    let qwen_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let qwen_addr = qwen_listener.local_addr().unwrap();

    let qwen_server = tokio::spawn(async move {
        let (mut stream, _) = qwen_listener.accept().await.unwrap();
        let _req = read_full_http_request(&mut stream).await;
        let body = r#"{
            "id": "chatcmpl-bare-ddl",
            "object": "chat.completion",
            "created": 1700000010,
            "model": "qwen-plus",
            "choices": [{
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": "[{\"url\":\"https://example.org/bare-ddl-ok\",\"title\":\"Safe Table\"}]"
                },
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 20, "completion_tokens": 15, "total_tokens": 35}
        }"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        stream.write_all(resp.as_bytes()).await.unwrap();
    });

    let db = init_memory_db("bare_ddl_ns", "bare_ddl_db")
        .await
        .expect("Failed to init db");
    let app_db = Arc::new(AppDb::Local(db));

    execute_surrealql(
        &*app_db,
        "DEFINE TABLE incident_source SCHEMAFULL; \
         DEFINE FIELD url ON TABLE incident_source TYPE string; \
         DEFINE FIELD title ON TABLE incident_source TYPE string;",
    )
    .await
    .expect("Failed to create initial table");

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Qwen,
        qwen_api_key: "mock-qwen-key".to_string(),
        qwen_base_url: format!("http://{qwen_addr}/v1"),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "bare_ddl_ns".to_string(),
            database: "bare_ddl_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db.clone());
    let resp = service
        .populate_table(Request::new(PopulateTableRequest {
            prompt: "Extract incidents".to_string(),
            table_name: "incident_source".to_string(),
            define_table_sql: Some("incident_source".to_string()),
            provider: Some("qwen".to_string()),
            model: Some("qwen-plus".to_string()),
            ..Default::default()
        }))
        .await
        .expect("populate_table should skip bare table name DDL and succeed")
        .into_inner();

    assert!(resp.success);
    assert_eq!(resp.records_count, 1);

    let db_info = get_db_info(&*app_db).await.unwrap();
    let table_def = db_info["tables"]["incident_source"]
        .as_str()
        .expect("Expected table definition");
    assert!(
        table_def.contains("SCHEMAFULL"),
        "Expected SCHEMAFULL to stay intact, got: {table_def}"
    );
    let summary = get_table_schema_summary(&*app_db, "incident_source")
        .await
        .unwrap();
    assert_eq!(summary.fields.len(), 2);

    qwen_server.await.unwrap();
}

#[test]
fn test_qwen_additional_params_disables_thinking_by_default() {
    use ai::grpc::extractor::build_qwen_additional_params;

    assert_eq!(
        build_qwen_additional_params("qwen-plus", false, None),
        json!({ "enable_thinking": false })
    );
    assert_eq!(
        build_qwen_additional_params("qwen-plus", false, Some("minimal")),
        json!({ "enable_thinking": false })
    );
    assert_eq!(
        build_qwen_additional_params("qwen-plus", false, Some("low")),
        json!({ "enable_thinking": false })
    );
    assert_eq!(
        build_qwen_additional_params("qwen-plus", false, Some("medium")),
        json!({ "enable_thinking": true })
    );
    assert_eq!(
        build_qwen_additional_params("qwen-plus", false, Some("high")),
        json!({ "enable_thinking": true })
    );
    assert_eq!(
        build_qwen_additional_params("qwen-plus", true, None),
        json!({
            "enable_thinking": false,
            "enable_search": true,
            "search_options": {
                "forced_search": true,
                "search_strategy": "max",
                "enable_source": true
            }
        })
    );
    assert_eq!(
        build_qwen_additional_params("QWEN3-max", true, Some("high")),
        json!({
            "enable_thinking": true,
            "enable_search": true,
            "search_options": {
                "forced_search": true,
                "search_strategy": "max",
                "enable_source": true
            }
        })
    );
    assert_eq!(
        build_qwen_additional_params("deepseek-v3", true, Some("low")),
        json!({ "enable_thinking": false })
    );
}

#[tokio::test]
async fn test_populate_table_interval_persists_when_unary_caller_cancels() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    // 1. Start mock Exa server
    let exa_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let exa_addr = exa_listener.local_addr().unwrap();

    let exa_server = tokio::spawn(async move {
        let (mut stream, _) = exa_listener.accept().await.unwrap();
        let _req_str = read_full_http_request(&mut stream).await;

        let body = r#"{"results":[{"title":"Berlin Cancel Survival Report","url":"https://exa-news.de/berlin-cancel-2000","publishedDate":"2000-04-15T00:00:00.000Z","text":"Confirmed Berlin event 2000-04-15."}]}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        stream.write_all(resp.as_bytes()).await.unwrap();
    });

    // 2. Start mock Qwen server: Turn 1 returns exa_search call immediately; Turn 2 signals entry and delays 600ms
    let qwen_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let qwen_addr = qwen_listener.local_addr().unwrap();
    let turn2_entered = Arc::new(AtomicBool::new(false));
    let (turn2_tx, mut turn2_rx) = oneshot::channel::<()>();
    let mut turn2_tx = Some(turn2_tx);
    let turn2_entered_srv = turn2_entered.clone();

    let qwen_server = tokio::spawn(async move {
        for turn in 0..2 {
            let (mut stream, _) = qwen_listener.accept().await.unwrap();
            let req_str = read_full_http_request(&mut stream).await;

            assert!(
                req_str.contains("\"enable_thinking\":false"),
                "Expected enable_thinking:false on wire in turn {turn}: {req_str}"
            );

            let body = if turn == 0 {
                assert!(
                    req_str.contains("exa_search"),
                    "Expected exa_search tool in turn 0: {req_str}"
                );
                r#"{
                    "id": "chatcmpl-cancel-turn1",
                    "object": "chat.completion",
                    "created": 1700000100,
                    "model": "qwen3.7-flash",
                    "choices": [{
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": null,
                            "tool_calls": [{
                                "id": "call_exa_cancel_1",
                                "type": "function",
                                "function": {
                                    "name": "exa_search",
                                    "arguments": "{\"query\":\"Berlin April 2000\"}"
                                }
                            }]
                        },
                        "finish_reason": "tool_calls"
                    }],
                    "usage": {"prompt_tokens": 40, "completion_tokens": 15, "total_tokens": 55}
                }"#
            } else {
                assert!(
                    req_str.contains("https://exa-news.de/berlin-cancel-2000"),
                    "Expected Exa output in turn 1 request: {req_str}"
                );
                turn2_entered_srv.store(true, Ordering::SeqCst);
                if let Some(tx) = turn2_tx.take() {
                    let _ = tx.send(());
                }
                tokio::time::sleep(tokio::time::Duration::from_millis(600)).await;
                r#"{
                    "id": "chatcmpl-cancel-turn2",
                    "object": "chat.completion",
                    "created": 1700000101,
                    "model": "qwen3.7-flash",
                    "choices": [{
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": "[{\"url\":\"https://exa-news.de/berlin-cancel-2000\",\"discovery_query\":\"Berlin April 2000\",\"incident_date\":\"2000-04-15\",\"raw_text\":\"Persisted even though unary caller disconnected during Turn 2.\"}]"
                        },
                        "finish_reason": "stop"
                    }],
                    "usage": {"prompt_tokens": 100, "completion_tokens": 30, "total_tokens": 130}
                }"#
            };

            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    // 3. Init in-memory SurrealDB and start a real Tonic gRPC server
    let db = init_memory_db("cancel_persist_ns", "cancel_persist_db")
        .await
        .expect("Failed to init db");
    let app_db = Arc::new(AppDb::Local(db));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = listener.local_addr().unwrap();
    drop(listener);

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Qwen,
        qwen_api_key: "mock-qwen-api-key".to_string(),
        qwen_base_url: format!("http://{qwen_addr}/v1"),
        exa_api_key: "mock-exa-api-key".to_string(),
        exa_base_url: format!("http://{exa_addr}"),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "cancel_persist_ns".to_string(),
            database: "cancel_persist_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: grpc_addr.ip().to_string(),
            port: grpc_addr.port(),
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db.clone());
    let server = TablePopulatorServiceServer::new(service);
    tokio::spawn(async move {
        Server::builder()
            .add_service(server)
            .serve(grpc_addr)
            .await
            .unwrap();
    });

    tokio::time::sleep(tokio::time::Duration::from_millis(60)).await;
    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    let ddl = "DEFINE TABLE incident_source SCHEMAFULL; \
               DEFINE FIELD url ON TABLE incident_source TYPE string; \
               DEFINE FIELD discovery_query ON TABLE incident_source TYPE string; \
               DEFINE FIELD incident_date ON TABLE incident_source TYPE string; \
               DEFINE FIELD raw_text ON TABLE incident_source TYPE string;";

    // 4. Invoke unary PopulateTableInterval and cancel the client call right after Turn 2 begins
    let timed_out_during_turn2 = {
        let rpc_fut = client.populate_table_interval(PopulateTableIntervalRequest {
            prompt: "Find Berlin incidents in April 2000".to_string(),
            table_name: "incident_source".to_string(),
            interval: "monthly".to_string(),
            start_date: "2000-04".to_string(),
            end_date: "2000-04".to_string(),
            define_table_sql: Some(ddl.to_string()),
            provider: Some("qwen".to_string()),
            model: Some("qwen3.7-flash".to_string()),
            enable_exa: Some(true),
            ..Default::default()
        });

        tokio::pin!(rpc_fut);
        tokio::select! {
            res = &mut rpc_fut => {
                panic!("Expected unary call to still be in flight during Turn 2 delay, got: {res:?}");
            }
            _ = &mut turn2_rx => {
                tokio::time::timeout(tokio::time::Duration::from_millis(120), &mut rpc_fut)
                    .await
                    .is_err()
            }
        }
    };
    assert!(
        timed_out_during_turn2,
        "Expected unary client timeout while Turn 2 was sleeping"
    );
    assert!(
        turn2_entered.load(Ordering::SeqCst),
        "Mock Qwen server should have entered Turn 2 before caller cancelled"
    );

    // Explicitly drop the gRPC client after the scoped call future was dropped to ensure HTTP/2 stream cancellation is sent
    drop(client);

    // 5. Wait for background spawned task to finish Turn 2 and persist records into SurrealDB
    exa_server.await.unwrap();
    qwen_server.await.unwrap();

    let mut persisted = serde_json::Value::Null;
    for _ in 0..40 {
        let rows = execute_surrealql(&*app_db, "SELECT * FROM incident_source;")
            .await
            .unwrap_or(serde_json::Value::Null);
        if rows.as_array().is_some_and(|arr| !arr.is_empty()) {
            persisted = rows;
            break;
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
    }

    let arr = persisted
        .as_array()
        .expect("Expected persisted rows array in SurrealDB after unary cancellation");
    assert_eq!(
        arr.len(),
        1,
        "Expected 1 record persisted in SurrealDB despite unary timeout, got: {persisted:?}"
    );
    assert_eq!(arr[0]["url"], "https://exa-news.de/berlin-cancel-2000");
    assert_eq!(arr[0]["incident_date"], "2000-04-15");
}

#[tokio::test]
async fn test_populate_table_interval_qwen_quota_fallback_chain() {
    use std::collections::HashMap;
    use std::sync::Mutex;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let qwen_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let qwen_addr = qwen_listener.local_addr().unwrap();

    let call_counts: Arc<Mutex<HashMap<String, usize>>> = Arc::new(Mutex::new(HashMap::new()));
    let counts_srv = call_counts.clone();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let qwen_server = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = qwen_listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = accept_res.unwrap();
            let req_str = read_full_http_request(&mut stream).await;
            let body_str = req_str.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
            let req_json: serde_json::Value =
                serde_json::from_str(body_str).expect("Expected JSON body in Qwen request");
            let model = req_json["model"].as_str().unwrap_or_default().to_string();

            {
                let mut guard = counts_srv.lock().unwrap();
                *guard.entry(model.clone()).or_insert(0) += 1;
            }

            let is_2003_01 = body_str.contains("2003-01");
            let is_2003_02 = body_str.contains("2003-02");
            let is_2003_03 = body_str.contains("2003-03");

            let (status, resp_body) = match model.as_str() {
                "qwen3.7-flash" => (
                    "429 Too Many Requests",
                    serde_json::json!({
                        "error": {
                            "code": "AllocationQuota.FreeTierOnly",
                            "type": "AllocationQuota.FreeTierOnly",
                            "message": "The free tier of the model qwen3.7-flash has been exhausted."
                        },
                        "request_id": "req-qwen37-quota"
                    })
                    .to_string(),
                ),
                "qwen3.5-flash" if is_2003_01 => {
                    let content = serde_json::json!([{
                        "title": "January Event",
                        "incident_date": "2003-01-10",
                        "model_used": "qwen3.5-flash"
                    }])
                    .to_string();
                    (
                        "200 OK",
                        serde_json::json!({
                            "id": "chatcmpl-jan",
                            "object": "chat.completion",
                            "created": 1700000201,
                            "model": "qwen3.5-flash",
                            "choices": [{
                                "index": 0,
                                "message": { "role": "assistant", "content": content },
                                "finish_reason": "stop"
                            }],
                            "usage": {"prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30}
                        })
                        .to_string(),
                    )
                }
                "qwen3.5-flash" => (
                    "429 Too Many Requests",
                    serde_json::json!({
                        "error": {
                            "code": "AllocationQuota.FreeTierOnly",
                            "type": "AllocationQuota.FreeTierOnly",
                            "message": "The free tier of the model qwen3.5-flash has been exhausted."
                        },
                        "request_id": "req-qwen35-quota"
                    })
                    .to_string(),
                ),
                "qwen-plus" if is_2003_02 || is_2003_03 => {
                    let (title, date, id) = if is_2003_02 {
                        ("February Event", "2003-02-14", "chatcmpl-feb")
                    } else {
                        ("March Event", "2003-03-21", "chatcmpl-mar")
                    };
                    let content = serde_json::json!([{
                        "title": title,
                        "incident_date": date,
                        "model_used": "qwen-plus"
                    }])
                    .to_string();
                    (
                        "200 OK",
                        serde_json::json!({
                            "id": id,
                            "object": "chat.completion",
                            "created": 1700000202,
                            "model": "qwen-plus",
                            "choices": [{
                                "index": 0,
                                "message": { "role": "assistant", "content": content },
                                "finish_reason": "stop"
                            }],
                            "usage": {"prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30}
                        })
                        .to_string(),
                    )
                }
                other => panic!(
                    "Unexpected model '{other}' or timeframe in request body: {body_str}"
                ),
            };

            let http_resp = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                resp_body.len()
            );
            stream.write_all(http_resp.as_bytes()).await.unwrap();
        }
    });

    let db = init_memory_db("fallback_chain_ns", "fallback_chain_db")
        .await
        .expect("Failed to init db");
    let app_db = Arc::new(AppDb::Local(db));

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Qwen,
        qwen_api_key: "mock-qwen-api-key".to_string(),
        qwen_base_url: format!("http://{qwen_addr}/v1"),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "fallback_chain_ns".to_string(),
            database: "fallback_chain_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db.clone());
    let ddl = "DEFINE TABLE quota_events SCHEMAFULL; \
               DEFINE FIELD title ON TABLE quota_events TYPE string; \
               DEFINE FIELD incident_date ON TABLE quota_events TYPE string; \
               DEFINE FIELD model_used ON TABLE quota_events TYPE string;";

    let resp = service
        .populate_table_interval(Request::new(PopulateTableIntervalRequest {
            prompt: "Find Berlin incidents for the given month".to_string(),
            table_name: "quota_events".to_string(),
            interval: "monthly".to_string(),
            start_date: "2003-01".to_string(),
            end_date: "2003-03".to_string(),
            define_table_sql: Some(ddl.to_string()),
            provider: Some("qwen".to_string()),
            model: Some("qwen3.7-flash".to_string()),
            enable_grounding: Some(false),
            fallback_models: vec!["qwen3.5-flash".to_string(), "qwen-plus".to_string()],
            max_parallel: Some(1),
            ..Default::default()
        }))
        .await
        .expect("populate_table_interval RPC failed")
        .into_inner();

    let _ = shutdown_tx.send(());
    qwen_server.await.unwrap();

    assert!(
        resp.success,
        "Expected populate_table_interval to succeed across quota fallbacks: {resp:?}"
    );
    assert_eq!(resp.completed_iterations, 3);
    assert_eq!(resp.failed_iterations, 0);
    assert_eq!(resp.total_records_count, 3);

    let persisted = execute_surrealql(
        &*app_db,
        "SELECT title, incident_date, model_used FROM quota_events ORDER BY incident_date ASC;",
    )
    .await
    .expect("Failed to query persisted quota_events rows");
    let arr = persisted
        .as_array()
        .expect("Expected array of persisted rows from SurrealDB");
    assert_eq!(arr.len(), 3, "Expected 3 inserted rows, got: {persisted:?}");
    assert_eq!(arr[0]["incident_date"], "2003-01-10");
    assert_eq!(arr[0]["model_used"], "qwen3.5-flash");
    assert_eq!(arr[1]["incident_date"], "2003-02-14");
    assert_eq!(arr[1]["model_used"], "qwen-plus");
    assert_eq!(arr[2]["incident_date"], "2003-03-21");
    assert_eq!(arr[2]["model_used"], "qwen-plus");

    let counts = call_counts.lock().unwrap();
    assert_eq!(counts.get("qwen3.7-flash").copied().unwrap_or(0), 1);
    assert_eq!(counts.get("qwen3.5-flash").copied().unwrap_or(0), 2);
    assert_eq!(counts.get("qwen-plus").copied().unwrap_or(0), 2);
}

fn mock_chat_completion_text(id: &str, model: &str, content: &str) -> String {
    json!({
        "id": id,
        "object": "chat.completion",
        "created": 1700000300,
        "model": model,
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": content
            },
            "finish_reason": "stop"
        }],
        "usage": {
            "prompt_tokens": 25,
            "completion_tokens": 12,
            "total_tokens": 37
        }
    })
    .to_string()
}

fn mock_chat_completion_tool_call(
    id: &str,
    model: &str,
    tool_call_id: &str,
    tool_name: &str,
    arguments: serde_json::Value,
) -> String {
    json!({
        "id": id,
        "object": "chat.completion",
        "created": 1700000300,
        "model": model,
        "choices": [{
            "index": 0,
            "message": {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": tool_call_id,
                    "type": "function",
                    "function": {
                        "name": tool_name,
                        "arguments": serde_json::to_string(&arguments).unwrap()
                    }
                }]
            },
            "finish_reason": "tool_calls"
        }],
        "usage": {
            "prompt_tokens": 30,
            "completion_tokens": 18,
            "total_tokens": 48
        }
    })
    .to_string()
}

fn req_has_manager_tools(req_json: &serde_json::Value) -> bool {
    req_json["tools"].as_array().is_some_and(|tools| {
        tools.iter().any(|tool| {
            let name = tool["function"]["name"]
                .as_str()
                .or_else(|| tool["name"].as_str())
                .unwrap_or("");
            name == "spawn_role_agent" || name == "spawn_role_agents_parallel"
        })
    })
}

fn req_tool_message_count(req_json: &serde_json::Value) -> usize {
    req_json["messages"]
        .as_array()
        .map(|msgs| msgs.iter().filter(|m| m["role"] == "tool").count())
        .unwrap_or(0)
}

fn req_messages_dump(req_json: &serde_json::Value) -> String {
    req_json["messages"]
        .as_array()
        .map(|msgs| {
            msgs.iter()
                .map(|m| m.to_string())
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default()
}

#[test]
fn test_file_descriptor_set_contains_manager_agent_symbols() {
    let descriptor_bytes = ai::grpc::FILE_DESCRIPTOR_SET;
    for symbol in [
        "RunManagerAgent",
        "RunManagerAgentRequest",
        "RunManagerAgentResponse",
        "SpawnedRoleRun",
        "AgentRoleSpec",
    ] {
        assert!(
            descriptor_bytes
                .windows(symbol.len())
                .any(|window| window == symbol.as_bytes()),
            "FILE_DESCRIPTOR_SET missing expected symbol '{symbol}'"
        );
    }
}

#[tokio::test]
async fn test_run_manager_agent_validation_errors() {
    use ai::grpc::{AgentRoleSpec, RunManagerAgentRequest};

    let db = init_memory_db("mgr_val_ns", "mgr_val_db").await.unwrap();
    let app_db = Arc::new(AppDb::Local(db));
    let config = Arc::new(AppConfig::default());
    let service = TablePopulatorServiceImpl::new(config, app_db);

    // 1. Empty objective without files -> InvalidArgument
    let err = service
        .run_manager_agent(Request::new(RunManagerAgentRequest {
            objective: "   ".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
        err.message()
            .contains("Either objective or S3 file_names must be provided")
    );

    // 2. max_spawns == 0 -> InvalidArgument
    let err = service
        .run_manager_agent(Request::new(RunManagerAgentRequest {
            objective: "Analyze data".to_string(),
            max_spawns: Some(0),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("max_spawns"));

    // 3. max_parallel == 0 -> InvalidArgument
    let err = service
        .run_manager_agent(Request::new(RunManagerAgentRequest {
            objective: "Analyze data".to_string(),
            max_parallel: Some(0),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("max_parallel"));

    // 4. max_manager_turns == 0 -> InvalidArgument
    let err = service
        .run_manager_agent(Request::new(RunManagerAgentRequest {
            objective: "Analyze data".to_string(),
            max_manager_turns: Some(0),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("max_manager_turns"));

    // 5. Unknown role in enabled_roles -> InvalidArgument
    let err = service
        .run_manager_agent(Request::new(RunManagerAgentRequest {
            objective: "Analyze data".to_string(),
            enabled_roles: vec!["nonexistent_specialist".to_string()],
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("nonexistent_specialist"));

    // 6. Empty role name in custom_roles -> InvalidArgument
    let err = service
        .run_manager_agent(Request::new(RunManagerAgentRequest {
            objective: "Analyze data".to_string(),
            custom_roles: vec![AgentRoleSpec {
                role: "   ".to_string(),
                description: "Blank".to_string(),
                system_preamble: "Blank".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("Invalid custom role"));

    // 7. Unsupported provider -> InvalidArgument
    let err = service
        .run_manager_agent(Request::new(RunManagerAgentRequest {
            objective: "Analyze data".to_string(),
            provider: Some("unknown_provider".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn test_run_manager_agent_end_to_end_live_grpc_with_local1_mock() {
    use ai::config::{GrpcAuthConfig, LocalLlmConfig};
    use ai::grpc::{
        AgentRoleSpec, ClientAuth, RunManagerAgentRequest, connect_client_with_auth,
        create_auth_layer,
    };
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    // 1. Mock OpenAI-compatible HTTP server for local1 (manager + parallel + sequential sub-agents)
    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let llm_server = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = llm_listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = accept_res.unwrap();
            tokio::spawn(async move {
                let req_str = read_full_http_request(&mut stream).await;
                let body_str = req_str.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
                let req_json: serde_json::Value =
                    serde_json::from_str(body_str).expect("Expected JSON body");
                let model = req_json["model"]
                    .as_str()
                    .unwrap_or("local1-mgr-model")
                    .to_string();
                let dump = req_messages_dump(&req_json);

                let resp_body = if req_has_manager_tools(&req_json) {
                    // Verify enabled_roles filtering took effect in manager prompt
                    assert!(
                        dump.contains("compliance_reviewer"),
                        "Manager prompt should advertise custom role compliance_reviewer: {dump}"
                    );
                    assert!(
                        !dump.contains("- `summarizer`"),
                        "Manager prompt should NOT advertise filtered-out role summarizer: {dump}"
                    );

                    match req_tool_message_count(&req_json) {
                        0 => mock_chat_completion_tool_call(
                            "chatcmpl-grpc-mgr-1",
                            &model,
                            "call_parallel_grpc_1",
                            "spawn_role_agents_parallel",
                            json!({
                                "requests": [
                                    {
                                        "role": "researcher",
                                        "task": "Gather Berlin 2024 transit facts"
                                    },
                                    {
                                        "role": "analyst",
                                        "task": "Analyze Berlin 2024 ridership trend"
                                    }
                                ]
                            }),
                        ),
                        1 => {
                            assert!(
                                dump.contains("Transit fact: U-Bahn expansion approved"),
                                "Turn 2 should include researcher result: {dump}"
                            );
                            assert!(
                                dump.contains("Trend analysis: ridership up 6.4%"),
                                "Turn 2 should include analyst result: {dump}"
                            );
                            mock_chat_completion_tool_call(
                                "chatcmpl-grpc-mgr-2",
                                &model,
                                "call_single_grpc_2",
                                "spawn_role_agent",
                                json!({
                                    "role": "compliance_reviewer",
                                    "task": "Audit transit findings for compliance",
                                    "context": "U-Bahn expansion approved; ridership up 6.4%"
                                }),
                            )
                        }
                        _ => {
                            assert!(
                                dump.contains("Compliance audit: passed statutory checks"),
                                "Turn 3 should include compliance_reviewer result: {dump}"
                            );
                            mock_chat_completion_text(
                                "chatcmpl-grpc-mgr-3",
                                &model,
                                "Synthesized Manager Report: Berlin transit ridership rose 6.4% with U-Bahn expansion approved and compliance verified.",
                            )
                        }
                    }
                } else if dump.contains("Gather Berlin 2024 transit facts") {
                    mock_chat_completion_text(
                        "chatcmpl-grpc-res",
                        &model,
                        "Transit fact: U-Bahn expansion approved.",
                    )
                } else if dump.contains("Analyze Berlin 2024 ridership trend") {
                    mock_chat_completion_text(
                        "chatcmpl-grpc-ana",
                        &model,
                        "Trend analysis: ridership up 6.4% YoY.",
                    )
                } else if dump.contains("Audit transit findings for compliance") {
                    assert_eq!(model, "compliance-specialist-v1");
                    assert!(
                        dump.contains("Check municipal transit compliance rules"),
                        "Custom role preamble must be sent to sub-agent: {dump}"
                    );
                    mock_chat_completion_text(
                        "chatcmpl-grpc-comp",
                        &model,
                        "Compliance audit: passed statutory checks.",
                    )
                } else {
                    panic!("Unexpected LLM request in mock server: {dump}");
                };

                let http_resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                stream.write_all(http_resp.as_bytes()).await.unwrap();
            });
        }
    });

    // 2. Start live Tonic server with Basic Auth middleware
    let db = init_memory_db("mgr_e2e_ns", "mgr_e2e_db").await.unwrap();
    let app_db = Arc::new(AppDb::Local(db));

    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();
    drop(grpc_listener);

    let auth_config = GrpcAuthConfig {
        enabled: Some(true),
        admin_user: "admin".to_string(),
        admin_password: Some("mgr-secret-pw".to_string()),
        ..Default::default()
    };

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Local1,
        local1: Some(LocalLlmConfig {
            base_url: Some(format!("http://{llm_addr}/v1")),
            api_key: Some("local-test-key".to_string()),
            model: Some("local1-mgr-model".to_string()),
            fallback_models: None,
        }),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "mgr_e2e_ns".to_string(),
            database: "mgr_e2e_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: grpc_addr.ip().to_string(),
            port: grpc_addr.port(),
            auth: auth_config.clone(),
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db);
    let server = TablePopulatorServiceServer::new(service);
    let auth_layer = create_auth_layer(&auth_config).expect("Auth layer");

    tokio::spawn(async move {
        Server::builder()
            .layer(auth_layer)
            .add_service(server)
            .serve(grpc_addr)
            .await
            .unwrap();
    });

    tokio::time::sleep(tokio::time::Duration::from_millis(60)).await;

    let mut client = connect_client_with_auth(
        &format!("http://{grpc_addr}"),
        Some(ClientAuth::Basic {
            user: "admin".to_string(),
            pass: "mgr-secret-pw".to_string(),
        }),
    )
    .await
    .expect("Failed to connect authenticated gRPC client");

    let resp = client
        .run_manager_agent(RunManagerAgentRequest {
            objective: "Research, analyze, and audit Berlin 2024 transit developments.".to_string(),
            provider: Some("local1".to_string()),
            max_spawns: Some(5),
            max_parallel: Some(2),
            max_manager_turns: Some(8),
            enabled_roles: vec![
                "researcher".to_string(),
                "analyst".to_string(),
                "compliance_reviewer".to_string(),
            ],
            custom_roles: vec![AgentRoleSpec {
                role: "compliance_reviewer".to_string(),
                description: "Reviews transit compliance findings".to_string(),
                system_preamble: "Check municipal transit compliance rules.".to_string(),
                model: Some("compliance-specialist-v1".to_string()),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .expect("RunManagerAgent RPC failed")
        .into_inner();

    let _ = shutdown_tx.send(());
    llm_server.await.unwrap();

    assert!(resp.success);
    assert_eq!(resp.manager_model, "local1-mgr-model");
    assert_eq!(resp.table_name, None);
    assert_eq!(resp.records_count, 0);
    assert!(resp.data_json.is_empty());
    assert!(
        resp.final_response.contains("Synthesized Manager Report"),
        "Unexpected final_response: {}",
        resp.final_response
    );

    assert_eq!(resp.spawned_runs.len(), 3);
    assert_eq!(resp.spawned_runs[0].spawn_id, 1);
    assert_eq!(resp.spawned_runs[0].role, "researcher");
    assert_eq!(resp.spawned_runs[0].provider, "local1");
    assert_eq!(resp.spawned_runs[0].model_used, "local1-mgr-model");
    assert!(resp.spawned_runs[0].success);
    assert_eq!(resp.spawned_runs[0].error, None);

    assert_eq!(resp.spawned_runs[1].spawn_id, 2);
    assert_eq!(resp.spawned_runs[1].role, "analyst");
    assert!(resp.spawned_runs[1].success);

    assert_eq!(resp.spawned_runs[2].spawn_id, 3);
    assert_eq!(resp.spawned_runs[2].role, "compliance_reviewer");
    assert_eq!(resp.spawned_runs[2].provider, "local1");
    assert_eq!(resp.spawned_runs[2].model_used, "compliance-specialist-v1");
    assert!(resp.spawned_runs[2].success);
    assert!(
        resp.spawned_runs[2]
            .output
            .contains("passed statutory checks")
    );
}

#[tokio::test]
async fn test_run_manager_agent_table_extraction_end_to_end_live_grpc() {
    use ai::config::LocalLlmConfig;
    use ai::grpc::{RunManagerAgentRequest, connect_client_with_auth};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let llm_server = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = llm_listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = accept_res.unwrap();
            tokio::spawn(async move {
                let req_str = read_full_http_request(&mut stream).await;
                let body_str = req_str.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
                let req_json: serde_json::Value = serde_json::from_str(body_str).unwrap();
                let model = req_json["model"]
                    .as_str()
                    .unwrap_or("local1-ext")
                    .to_string();
                let dump = req_messages_dump(&req_json);

                let resp_body = if req_has_manager_tools(&req_json) {
                    assert!(
                        dump.contains(
                            "STRICT SCHEMA CONFORMANCE REQUIRED FOR TABLE 'mgr_incidents'"
                        ),
                        "Expected table schema prompt in manager objective: {dump}"
                    );
                    match req_tool_message_count(&req_json) {
                        0 => mock_chat_completion_tool_call(
                            "chatcmpl-tbl-1",
                            &model,
                            "call_ext_tbl_1",
                            "spawn_role_agent",
                            json!({
                                "role": "extractor",
                                "task": "Extract structured incident rows"
                            }),
                        ),
                        _ => mock_chat_completion_text(
                            "chatcmpl-tbl-2",
                            &model,
                            r#"[{"url":"https://example.org/mgr-row","date":"2024-05-10","raw_text":"Manager extracted event","status":"ShouldBeOmitted"}]"#,
                        ),
                    }
                } else {
                    mock_chat_completion_text(
                        "chatcmpl-tbl-role",
                        &model,
                        "Row candidate: 2024-05-10 https://example.org/mgr-row",
                    )
                };

                let http_resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                stream.write_all(http_resp.as_bytes()).await.unwrap();
            });
        }
    });

    let db = init_memory_db("mgr_tbl_ns", "mgr_tbl_db").await.unwrap();
    let app_db = Arc::new(AppDb::Local(db));
    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();
    drop(grpc_listener);

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Local1,
        local1: Some(LocalLlmConfig {
            base_url: Some(format!("http://{llm_addr}/v1")),
            api_key: Some("k".to_string()),
            model: Some("local1-ext".to_string()),
            fallback_models: None,
        }),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "mgr_tbl_ns".to_string(),
            database: "mgr_tbl_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: grpc_addr.ip().to_string(),
            port: grpc_addr.port(),
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db.clone());
    tokio::spawn(async move {
        Server::builder()
            .add_service(TablePopulatorServiceServer::new(service))
            .serve(grpc_addr)
            .await
            .unwrap();
    });

    tokio::time::sleep(tokio::time::Duration::from_millis(60)).await;
    let mut client = connect_client_with_auth(&format!("http://{grpc_addr}"), None)
        .await
        .expect("connect_client_with_auth failed");

    let ddl = "DEFINE TABLE mgr_incidents SCHEMAFULL; \
               DEFINE FIELD url ON TABLE mgr_incidents TYPE string; \
               DEFINE FIELD incident_date ON TABLE mgr_incidents TYPE string; \
               DEFINE FIELD raw_text ON TABLE mgr_incidents TYPE string; \
               DEFINE FIELD status ON TABLE mgr_incidents TYPE string DEFAULT 'Pending';";

    let resp = client
        .run_manager_agent(RunManagerAgentRequest {
            objective: "Extract May 2024 incidents".to_string(),
            provider: Some("local1".to_string()),
            table_name: Some("mgr_incidents".to_string()),
            define_table_sql: Some(ddl.to_string()),
            omit_fields: vec!["status".to_string()],
            ..Default::default()
        })
        .await
        .expect("RunManagerAgent table extraction failed")
        .into_inner();

    let _ = shutdown_tx.send(());
    llm_server.await.unwrap();

    assert!(resp.success);
    assert_eq!(resp.table_name.as_deref(), Some("mgr_incidents"));
    assert_eq!(resp.records_count, 1);
    assert_eq!(resp.spawned_runs.len(), 1);
    assert_eq!(resp.spawned_runs[0].role, "extractor");

    let rows = execute_surrealql(&*app_db, "SELECT * FROM mgr_incidents;")
        .await
        .unwrap();
    let arr = rows.as_array().expect("Expected array of rows");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["url"], "https://example.org/mgr-row");
    assert_eq!(arr[0]["incident_date"], "2024-05-10");
    assert_eq!(arr[0]["status"], "Pending");
}

#[tokio::test]
async fn test_fact_check_entries_quotes_uuid_digit_and_numeric_record_ids() {
    use ai::config::LocalLlmConfig;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let llm_server = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = llm_listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = accept_res.unwrap();
            let _req = read_full_http_request(&mut stream).await;
            let body = mock_chat_completion_text(
                "chatcmpl-fc-ids",
                "local-fc",
                r#"{"verdict":"confirmed","explanation":"Verified","sources":["https://example.org"]}"#,
            );
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    let db = init_memory_db("fc_ids_ns", "fc_ids_db").await.unwrap();
    let app_db = Arc::new(AppDb::Local(db));

    execute_surrealql(
        &*app_db,
        "DEFINE TABLE `my-events` SCHEMAFULL; \
         DEFINE FIELD title ON TABLE `my-events` TYPE string; \
         DEFINE FIELD status ON TABLE `my-events` TYPE string DEFAULT 'Pending'; \
         CREATE `my-events`:`550e8400-e29b-41d4-a716-446655440000` SET title = 'UUID Event', status = 'Pending'; \
         CREATE `my-events`:`01jxyz99abc` SET title = 'Digit Prefix Event', status = 'Pending'; \
         CREATE `my-events`:42 SET title = 'Numeric Event', status = 'Pending';",
    )
    .await
    .expect("Failed to seed records with special IDs");

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Local1,
        local1: Some(LocalLlmConfig {
            base_url: Some(format!("http://{llm_addr}/v1")),
            api_key: Some("k".to_string()),
            model: Some("local-fc".to_string()),
            fallback_models: None,
        }),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "fc_ids_ns".to_string(),
            database: "fc_ids_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        ..Default::default()
    });
    let service = TablePopulatorServiceImpl::new(config, app_db.clone());

    let resp = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "my-events".to_string(),
            record_ids: vec![
                "550e8400-e29b-41d4-a716-446655440000".to_string(),
                "my-events:01jxyz99abc".to_string(),
                "42".to_string(),
            ],
            update_db_status: Some(true),
            provider: Some("local1".to_string()),
            ..Default::default()
        }))
        .await
        .expect("fact_check_entries should handle hyphenated/digit/numeric record IDs")
        .into_inner();

    let _ = shutdown_tx.send(());
    llm_server.await.unwrap();

    assert!(resp.success);
    assert_eq!(resp.total_checked, 3);
    assert_eq!(resp.checked_status_count, 3);
    assert!(resp.results.iter().all(|r| r.db_updated));

    let updated = execute_surrealql(&*app_db, "SELECT status FROM `my-events`;")
        .await
        .unwrap();
    let arr = updated.as_array().unwrap();
    assert_eq!(arr.len(), 3);
    assert!(arr.iter().all(|row| row["status"] == "Checked"));

    // Verify invalid table_name / date_field / record_id injections are rejected
    let err = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "events; DROP TABLE x".to_string(),
            status_filter: Some("Pending".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    let err_date = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "my-events".to_string(),
            start_date: Some("2024-01-01".to_string()),
            date_field: Some("incident_date; DROP TABLE x".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err_date.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn test_run_manager_agent_mcp_wires_data_architect_and_gates_researcher() {
    use ai::config::LocalLlmConfig;
    use ai::db::{AppDb, init_memory_db};
    use ai::grpc::RunManagerAgentRequest;
    use base64::Engine;
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn read_json_http(
        stream: &mut tokio::net::TcpStream,
    ) -> (String, String, serde_json::Value) {
        let mut buf = Vec::with_capacity(8192);
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            let n = stream.read(&mut tmp).await.unwrap();
            assert!(n > 0);
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let headers = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let content_length = headers
            .lines()
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        while buf.len() < header_end + content_length {
            let n = stream.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let body_str =
            String::from_utf8_lossy(&buf[header_end..header_end + content_length]).to_string();
        let val = if body_str.trim().is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_str(&body_str).unwrap()
        };
        let line = headers.lines().next().unwrap_or("").to_string();
        (line, headers, val)
    }

    async fn write_json_http(
        stream: &mut tokio::net::TcpStream,
        status: &str,
        extra: &[(&str, &str)],
        body: &str,
    ) {
        let mut resp = format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\n");
        for (k, v) in extra {
            resp.push_str(&format!("{k}: {v}\r\n"));
        }
        resp.push_str(&format!(
            "Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ));
        stream.write_all(resp.as_bytes()).await.unwrap();
    }

    // 1. Mock Streamable HTTP MCP server (solid-api compatible)
    let mcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mcp_addr = mcp_listener.local_addr().unwrap();
    let expected_basic = format!(
        "basic {}",
        base64::engine::general_purpose::STANDARD
            .encode("admin:admin")
            .to_ascii_lowercase()
    );
    let mcp_server = tokio::spawn(async move {
        // initialize
        let (mut s, _) = mcp_listener.accept().await.unwrap();
        let (_, headers, body) = read_json_http(&mut s).await;
        assert!(
            headers
                .to_ascii_lowercase()
                .contains(&format!("authorization: {expected_basic}"))
        );
        write_json_http(
            &mut s,
            "200 OK",
            &[("Mcp-Session-Id", "mcp-e2e-1")],
            &json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": { "protocolVersion": "2025-03-26", "capabilities": { "tools": {} } }
            })
            .to_string(),
        )
        .await;

        // notifications/initialized
        let (mut s, _) = mcp_listener.accept().await.unwrap();
        let (_, headers, _) = read_json_http(&mut s).await;
        assert!(
            headers
                .to_ascii_lowercase()
                .contains("mcp-session-id: mcp-e2e-1")
        );
        write_json_http(&mut s, "202 Accepted", &[], "").await;

        // tools/list
        let (mut s, _) = mcp_listener.accept().await.unwrap();
        let (_, _, body) = read_json_http(&mut s).await;
        write_json_http(
            &mut s,
            "200 OK",
            &[],
            &json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": {
                    "tools": [
                        {
                            "name": "create_database",
                            "description": "Create a SurrealDB database",
                            "inputSchema": {
                                "type": "object",
                                "properties": { "name": { "type": "string" } },
                                "required": ["name"]
                            }
                        }
                    ]
                }
            })
            .to_string(),
        )
        .await;

        // tools/call create_database
        let (mut s, _) = mcp_listener.accept().await.unwrap();
        let (_, headers, body) = read_json_http(&mut s).await;
        assert!(
            headers
                .to_ascii_lowercase()
                .contains("mcp-session-id: mcp-e2e-1")
        );
        assert_eq!(body["method"], "tools/call");
        assert_eq!(body["params"]["name"], "create_database");
        assert_eq!(body["params"]["arguments"]["name"], "research_demo");
        write_json_http(
            &mut s,
            "200 OK",
            &[],
            &json!({
                "jsonrpc": "2.0",
                "id": body["id"],
                "result": {
                    "content": [{ "type": "text", "text": "{\"created\":\"research_demo\"}" }]
                }
            })
            .to_string(),
        )
        .await;

        // DELETE session cleanup
        let (mut s, _) = mcp_listener.accept().await.unwrap();
        let (line, headers, _) = read_json_http(&mut s).await;
        assert!(line.starts_with("DELETE /mcp "));
        assert!(
            headers
                .to_ascii_lowercase()
                .contains("mcp-session-id: mcp-e2e-1")
        );
        write_json_http(&mut s, "204 No Content", &[], "").await;
    });

    // 2. Mock OpenAI-compatible LLM server driving ManagerAgent -> researcher -> data_architect
    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    let llm_server = tokio::spawn(async move {
        let mut saw_researcher_without_mcp = false;
        let mut saw_data_architect_with_mcp = false;

        for step in 0..5 {
            let (mut s, _) = llm_listener.accept().await.unwrap();
            let (_, _, req_json) = read_json_http(&mut s).await;
            let tool_names: Vec<String> = req_json["tools"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|t| {
                            t["function"]["name"]
                                .as_str()
                                .or_else(|| t["name"].as_str())
                                .map(ToString::to_string)
                        })
                        .collect()
                })
                .unwrap_or_default();

            let resp_body = match step {
                0 => {
                    // Manager spawns researcher first (and preamble must mention MCP workflow + target DB)
                    let sys = req_json["messages"].to_string();
                    assert!(sys.contains("data_architect"));
                    assert!(sys.contains("research_demo"));
                    json!({
                        "id": "m0", "object": "chat.completion", "created": 1, "model": "mock",
                        "choices": [{
                            "index": 0,
                            "message": {
                                "role": "assistant", "content": null,
                                "tool_calls": [{
                                    "id": "c0", "type": "function",
                                    "function": {
                                        "name": "spawn_role_agent",
                                        "arguments": json!({"role": "researcher", "task": "Find facts"}).to_string()
                                    }
                                }]
                            },
                            "finish_reason": "tool_calls"
                        }]
                    })
                }
                1 => {
                    // Researcher must NOT receive MCP tools
                    saw_researcher_without_mcp = !tool_names.iter().any(|n| n == "create_database");
                    json!({
                        "id": "r1", "object": "chat.completion", "created": 1, "model": "mock",
                        "choices": [{ "index": 0, "message": { "role": "assistant", "content": "Verified findings." }, "finish_reason": "stop" }]
                    })
                }
                2 => {
                    // Manager spawns data_architect
                    json!({
                        "id": "m2", "object": "chat.completion", "created": 1, "model": "mock",
                        "choices": [{
                            "index": 0,
                            "message": {
                                "role": "assistant", "content": null,
                                "tool_calls": [{
                                    "id": "c2", "type": "function",
                                    "function": {
                                        "name": "spawn_role_agent",
                                        "arguments": json!({"role": "data_architect", "task": "Create DB research_demo", "context": "Verified findings."}).to_string()
                                    }
                                }]
                            },
                            "finish_reason": "tool_calls"
                        }]
                    })
                }
                3 => {
                    // data_architect MUST receive MCP tool create_database
                    saw_data_architect_with_mcp = tool_names.iter().any(|n| n == "create_database");
                    json!({
                        "id": "d3", "object": "chat.completion", "created": 1, "model": "mock",
                        "choices": [{
                            "index": 0,
                            "message": {
                                "role": "assistant", "content": null,
                                "tool_calls": [{
                                    "id": "c3", "type": "function",
                                    "function": {
                                        "name": "create_database",
                                        "arguments": json!({"name": "research_demo"}).to_string()
                                    }
                                }]
                            },
                            "finish_reason": "tool_calls"
                        }]
                    })
                }
                4 => {
                    // data_architect finishes after MCP call
                    json!({
                        "id": "d4", "object": "chat.completion", "created": 1, "model": "mock",
                        "choices": [{ "index": 0, "message": { "role": "assistant", "content": "Created research_demo database." }, "finish_reason": "stop" }]
                    })
                }
                _ => unreachable!(),
            };
            write_json_http(&mut s, "200 OK", &[], &resp_body.to_string()).await;
        }

        // Manager final summary (6th request)
        let (mut s, _) = llm_listener.accept().await.unwrap();
        let _ = read_json_http(&mut s).await;
        write_json_http(
            &mut s,
            "200 OK",
            &[],
            &json!({
                "id": "m5", "object": "chat.completion", "created": 1, "model": "mock",
                "choices": [{ "index": 0, "message": { "role": "assistant", "content": "All done: research_demo ready." }, "finish_reason": "stop" }]
            })
            .to_string(),
        )
        .await;

        assert!(
            saw_researcher_without_mcp,
            "researcher must NOT receive MCP tools"
        );
        assert!(
            saw_data_architect_with_mcp,
            "data_architect MUST receive MCP tools"
        );
    });

    let cfg = Arc::new(AppConfig {
        provider: ai::ModelProvider::Local1,
        local1: Some(LocalLlmConfig {
            base_url: Some(format!("http://{llm_addr}/v1")),
            api_key: Some("k".to_string()),
            model: Some("mock".to_string()),
            fallback_models: None,
        }),
        ..Default::default()
    });
    let app_db = Arc::new(AppDb::Local(init_memory_db("ns", "db").await.unwrap()));
    let service = TablePopulatorServiceImpl::new(cfg, app_db);

    let resp = service
        .run_manager_agent(Request::new(RunManagerAgentRequest {
            objective: "Research facts and save them".to_string(),
            provider: Some("local1".to_string()),
            enable_mcp: Some(true),
            mcp_server_url: Some(format!("http://{mcp_addr}/mcp")),
            mcp_auth_username: Some("admin".to_string()),
            mcp_auth_password: Some("admin".to_string()),
            target_database: Some("research_demo".to_string()),
            max_spawns: Some(4),
            max_parallel: Some(1),
            ..Default::default()
        }))
        .await
        .expect("RunManagerAgent with MCP should succeed")
        .into_inner();

    assert!(resp.success);
    assert_eq!(resp.spawned_runs.len(), 2);
    assert_eq!(resp.spawned_runs[0].role, "researcher");
    assert_eq!(resp.spawned_runs[1].role, "data_architect");
    assert!(resp.final_response.contains("research_demo"));

    llm_server.await.unwrap();
    mcp_server.await.unwrap();
}

#[test]
fn test_file_descriptor_set_contains_skills_and_ledger_symbols() {
    let fds = ai::grpc::FILE_DESCRIPTOR_SET;
    let contains = |needle: &str| fds.windows(needle.len()).any(|w| w == needle.as_bytes());
    for symbol in [
        "UploadSkill",
        "ListSkills",
        "GetSkill",
        "DeleteSkill",
        "ListResearchRuns",
        "enable_literature",
        "unverified_sources",
        "fresh_eyes_verdict",
        "ledger_run_id",
    ] {
        assert!(
            contains(symbol),
            "FILE_DESCRIPTOR_SET missing symbol '{symbol}'"
        );
    }
}

#[tokio::test]
async fn test_grpc_skill_management_and_research_ledger_roundtrip() {
    use ai::db::{ResearchDeadEnd, ResearchRunEntry, record_dead_end, record_research_run};
    use ai::grpc::{
        DeleteSkillRequest, GetSkillRequest, ListResearchRunsRequest, ListSkillsRequest,
        UploadSkillRequest,
    };

    let cfg = Arc::new(AppConfig::default());
    let app_db = Arc::new(AppDb::Local(
        init_memory_db("skills_grpc_ns", "skills_grpc_db")
            .await
            .unwrap(),
    ));
    let service = TablePopulatorServiceImpl::new(cfg, Arc::clone(&app_db));

    // Reject empty content and missing name
    let err_empty = service
        .upload_skill(Request::new(UploadSkillRequest {
            content: "   ".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err_empty.code(), tonic::Code::InvalidArgument);

    let err_no_name = service
        .upload_skill(Request::new(UploadSkillRequest {
            content: "# No frontmatter and no name field".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err_no_name.code(), tonic::Code::InvalidArgument);

    // Upload OpenResearch-style SKILL.md with YAML frontmatter auto-parsing
    let skill_md = "---\nname: orx-lit-review\ndescription: \"Answer from the research literature.\"\n---\n# Literature retrieval\nCall paper_discover then paper_read.";
    let uploaded = service
        .upload_skill(Request::new(UploadSkillRequest {
            content: skill_md.to_string(),
            tags: vec!["research".to_string(), "literature".to_string()],
            source_url: Some("https://github.com/alphaXiv/OpenResearch".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(uploaded.success);
    let stored = uploaded.skill.expect("Expected stored skill");
    assert_eq!(stored.name, "orx-lit-review");
    assert_eq!(stored.description, "Answer from the research literature.");
    assert!(stored.enabled);

    // List & Get
    let listed = service
        .list_skills(Request::new(ListSkillsRequest {
            enabled_only: Some(true),
            tag: Some("literature".to_string()),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed.skills.len(), 1);

    let got = service
        .get_skill(Request::new(GetSkillRequest {
            name: "orx-lit-review".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(got.found);
    assert!(got.skill.unwrap().content.contains("paper_read"));

    // Delete
    let del = service
        .delete_skill(Request::new(DeleteSkillRequest {
            name: "orx-lit-review".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(del.deleted);

    let got_after = service
        .get_skill(Request::new(GetSkillRequest {
            name: "orx-lit-review".to_string(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(!got_after.found);

    // Research ledger RPC roundtrip
    record_research_run(
        &app_db,
        &ResearchRunEntry {
            run_id: "run_grpc_1".to_string(),
            objective: "Benchmark RAG pipelines".to_string(),
            target_table: None,
            manager_model: "qwen-plus".to_string(),
            provider: "qwen".to_string(),
            spawned_count: 2,
            records_count: 0,
            verified_urls: vec!["https://www.alphaxiv.org/abs/2401.12345".to_string()],
            dropped_urls: vec!["https://fake.example/x".to_string()],
            fresh_eyes_verdict: Some("accept".to_string()),
            summary: "Completed".to_string(),
            success: true,
            duration_ms: 420,
            created_at: "2026-12-27T12:00:00Z".to_string(),
        },
    )
    .await
    .unwrap();
    record_dead_end(
        &app_db,
        &ResearchDeadEnd {
            run_id: Some("run_grpc_1".to_string()),
            topic: "RAG".to_string(),
            query: "dead end query".to_string(),
            reason: "no matches".to_string(),
            source: "paper_discover".to_string(),
            created_at: "2026-12-27T12:00:05Z".to_string(),
        },
    )
    .await
    .unwrap();

    let runs_resp = service
        .list_research_runs(Request::new(ListResearchRunsRequest {
            topic_filter: Some("rag".to_string()),
            limit: Some(10),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(runs_resp.runs.len(), 1);
    assert_eq!(runs_resp.runs[0].run_id, "run_grpc_1");
    assert_eq!(runs_resp.dead_ends.len(), 1);
}

#[test]
fn test_resolve_search_tools_with_literature_and_backwards_compat() {
    use ai::config::ToolSearchProvider;

    assert_eq!(
        "all".parse::<ToolSearchProvider>().unwrap(),
        ToolSearchProvider::Both
    );

    let cfg = AppConfig {
        tool_search: Some("exa".to_string()),
        exa_api_key: "exa-secret".to_string(),
        ..Default::default()
    };

    // Explicit tool_search="literature" must NOT leak config.tool_search="exa"
    let (use_exa, _, use_octen, _, use_lit) = cfg
        .resolve_search_tools_with_literature(
            Some("literature"),
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
    assert!(!use_exa);
    assert!(!use_octen);
    assert!(use_lit);

    // Combined token enables both Exa and Literature
    let (use_exa2, exa_k2, use_octen2, _, use_lit2) = cfg
        .resolve_search_tools_with_literature(
            Some("exa,literature"),
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
    assert!(use_exa2);
    assert_eq!(exa_k2.as_deref(), Some("exa-secret"));
    assert!(!use_octen2);
    assert!(use_lit2);

    // Explicit enable_literature=Some(false) overrides token / config
    let (_, _, _, _, use_lit3) = cfg
        .resolve_search_tools_with_literature(
            Some("exa,literature"),
            None,
            None,
            None,
            None,
            None,
            Some(false),
        )
        .unwrap();
    assert!(!use_lit3);
}

async fn spawn_mock_autonomous_llm_server(
    result_sources: Vec<String>,
) -> (
    std::net::SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = match accept_res {
                Ok(pair) => pair,
                Err(_) => break,
            };
            let req = read_full_http_request(&mut stream).await;
            let content = if req.contains("Decompose this autonomous research goal") {
                json!([{
                    "slice_id": "s1",
                    "label": "Berlin 2024",
                    "query_focus": "Berlin homicide verdict 2024",
                    "start_date": "2024-01-01",
                    "end_date": "2024-12-31",
                    "region_or_scope": "Berlin"
                }])
                .to_string()
            } else if req.contains("Discover all distinct real-world occurrences") {
                json!({
                    "occurrences": [{
                        "title": "Berlin Tiergarten Homicide Case 2024",
                        "summary": "Confirmed homicide investigated by Berlin police and prosecuted at Landgericht Berlin.",
                        "occurrence_date": "2024-03-14",
                        "location": "Berlin",
                        "entities": ["Landgericht Berlin"],
                        "source_urls": result_sources
                    }],
                    "dead_ends": []
                })
                .to_string()
            } else if req.contains("Evaluate the relevance and credibility") {
                json!({
                    "relevance": "high",
                    "is_relevant": true,
                    "credibility_score": 0.92,
                    "verdict": "verified",
                    "notes": "Matches official scope and date range.",
                    "follow_up_needed": true,
                    "follow_up_questions": ["What was the court conviction and sentence?"],
                    "sources": result_sources
                })
                .to_string()
            } else if req.contains("Research authoritative follow-up details to enrich") {
                json!({
                    "conviction_charge": "Mord",
                    "sentence_punishment": "Lebenslange Freiheitsstrafe",
                    "sources": result_sources
                })
                .to_string()
            } else if req.contains("Independently verify this record from table") {
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.95,
                    "explanation": "Confirmed by court and prosecutor press release.",
                    "sources": result_sources
                })
                .to_string()
            } else if req.contains("expand_slices") {
                json!({
                    "verdict": "converged",
                    "summary": "All slices covered and verified.",
                    "coverage_notes": ["Berlin 2024 completed"],
                    "new_slices": []
                })
                .to_string()
            } else {
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.9,
                    "explanation": "Fallback mock verification.",
                    "sources": result_sources
                })
                .to_string()
            };

            let body = mock_chat_completion_text("chatcmpl-auton", "mock-auton", &content);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    (addr, shutdown_tx, handle)
}

async fn spawn_grpc_test_server(
    ns: &str,
    db_name: &str,
    llm_addr: std::net::SocketAddr,
) -> (
    std::net::SocketAddr,
    Arc<AppDb>,
    tokio::task::JoinHandle<()>,
) {
    use ai::config::LocalLlmConfig;

    let db = init_memory_db(ns, db_name).await.unwrap();
    let app_db = Arc::new(AppDb::Local(db));

    let addr = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Local1,
        local1: Some(LocalLlmConfig {
            base_url: Some(format!("http://{llm_addr}/v1")),
            api_key: Some("k".to_string()),
            model: Some("mock-auton".to_string()),
            fallback_models: None,
        }),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: ns.to_string(),
            database: db_name.to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: addr.ip().to_string(),
            port: addr.port(),
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, Arc::clone(&app_db));
    let server = TablePopulatorServiceServer::new(service);
    let server_handle = tokio::spawn(async move {
        let _ = Server::builder().add_service(server).serve(addr).await;
    });
    tokio::time::sleep(tokio::time::Duration::from_millis(40)).await;
    (addr, app_db, server_handle)
}

#[tokio::test]
async fn test_autonomous_research_validation_errors() {
    use ai::grpc::AutonomousResearchRequest;

    let (llm_addr, shutdown_tx, llm_handle) = spawn_mock_autonomous_llm_server(vec![]).await;
    let (grpc_addr, _app_db, server_handle) =
        spawn_grpc_test_server("auton_val_ns", "auton_val_db", llm_addr).await;

    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    // 1. Empty result_table
    let err = client
        .run_autonomous_research(AutonomousResearchRequest {
            goal: "Find homicides".to_string(),
            result_table: "   ".to_string(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // 2. Empty goal without resume_goal_id or file_names
    let err = client
        .run_autonomous_research(AutonomousResearchRequest {
            goal: "  ".to_string(),
            result_table: "homicides".to_string(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // 3. Invalid min_credibility_score
    let err = client
        .run_autonomous_research(AutonomousResearchRequest {
            goal: "Find homicides".to_string(),
            result_table: "homicides".to_string(),
            min_credibility_score: Some(1.5),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // 4. max_rounds == 0
    let err = client
        .run_autonomous_research(AutonomousResearchRequest {
            goal: "Find homicides".to_string(),
            result_table: "homicides".to_string(),
            max_rounds: Some(0),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

#[tokio::test]
async fn test_autonomous_research_full_roundtrip_and_status() {
    use ai::grpc::{AutonomousResearchRequest, GetAutonomousResearchStatusRequest};

    let (llm_addr, shutdown_tx, llm_handle) =
        spawn_mock_autonomous_llm_server(vec!["https://berlin.de/gericht/2024".to_string()]).await;
    let (grpc_addr, app_db, server_handle) =
        spawn_grpc_test_server("auton_rt_ns", "auton_rt_db", llm_addr).await;

    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    let ddl = "DEFINE TABLE IF NOT EXISTS german_homicides SCHEMAFULL; \
               DEFINE FIELD IF NOT EXISTS title ON TABLE german_homicides TYPE string; \
               DEFINE FIELD IF NOT EXISTS summary ON TABLE german_homicides TYPE option<string>; \
               DEFINE FIELD IF NOT EXISTS conviction_charge ON TABLE german_homicides TYPE option<string>; \
               DEFINE FIELD IF NOT EXISTS sentence_punishment ON TABLE german_homicides TYPE option<string>;";

    let resp = client
        .run_autonomous_research(AutonomousResearchRequest {
            goal: "Find verified homicide cases in Berlin 2024 with convictions".to_string(),
            result_table: "german_homicides".to_string(),
            candidates_table: Some("gh_candidates".to_string()),
            state_table: Some("gh_state".to_string()),
            topic: Some("homicides".to_string()),
            result_table_ddl: Some(ddl.to_string()),
            auto_define_verification_fields: Some(true),
            max_rounds: Some(2),
            max_spawns_per_round: Some(10),
            max_total_spawns: Some(20),
            max_parallel: Some(2),
            slices_per_round: Some(2),
            min_credibility_score: Some(0.6),
            require_verification: Some(true),
            enable_enrichment: Some(true),
            fresh_eyes_judge: Some(true),
            verify_citations: Some(false),
            provider: Some("local1".to_string()),
            ..Default::default()
        })
        .await
        .expect("RunAutonomousResearch RPC failed")
        .into_inner();

    assert!(
        resp.success,
        "expected converged run, got: {}",
        resp.message
    );
    assert_eq!(resp.status, "converged");
    assert_eq!(resp.result_table, "german_homicides");
    assert_eq!(resp.candidates_table, "gh_candidates");
    assert_eq!(resp.state_table, "gh_state");
    assert_eq!(resp.topic, "homicides");
    assert!(resp.total_promoted >= 1);
    assert!(!resp.goal_id.is_empty());

    // Confirm promoted record carries verification metadata & history
    let rows = execute_surrealql(&*app_db, "SELECT * FROM german_homicides;")
        .await
        .unwrap();
    let arr = rows.as_array().expect("Expected array of result rows");
    assert_eq!(arr.len(), 1);
    let rec = &arr[0];
    assert_eq!(rec["title"], "Berlin Tiergarten Homicide Case 2024");
    assert_eq!(rec["conviction_charge"], "Mord");
    assert_eq!(rec["sentence_punishment"], "Lebenslange Freiheitsstrafe");
    assert_eq!(rec["verification_status"], "verified");
    assert_eq!(rec["verification_count"], 1);
    assert!(rec["last_verified_at"].is_string());
    assert!(rec["credibility_score"].as_f64().unwrap() >= 0.9);
    assert_eq!(rec["verification_dates"].as_array().unwrap().len(), 1);
    assert_eq!(rec["verifications"].as_array().unwrap().len(), 1);

    // GetAutonomousResearchStatus with explicit state_table
    let status_resp = client
        .get_autonomous_research_status(GetAutonomousResearchStatusRequest {
            goal_id: resp.goal_id.clone(),
            state_table: "gh_state".to_string(),
            ..Default::default()
        })
        .await
        .expect("GetAutonomousResearchStatus RPC failed")
        .into_inner();
    assert!(status_resp.found);
    assert_eq!(status_resp.goal_id, resp.goal_id);
    assert_eq!(status_resp.status, "converged");
    assert_eq!(status_resp.promoted_count, 1);
    assert!(!status_resp.slices.is_empty());

    // GetAutonomousResearchStatus not found
    let missing_resp = client
        .get_autonomous_research_status(GetAutonomousResearchStatusRequest {
            goal_id: "goal_does_not_exist".to_string(),
            state_table: "gh_state".to_string(),
            ..Default::default()
        })
        .await
        .expect("Missing status should succeed with found=false")
        .into_inner();
    assert!(!missing_resp.found);

    // GetAutonomousResearchStatus default state_table via result_table
    let default_state_resp = client
        .get_autonomous_research_status(GetAutonomousResearchStatusRequest {
            goal_id: "goal_does_not_exist".to_string(),
            state_table: String::new(),
            result_table: Some("german_homicides".to_string()),
            ..Default::default()
        })
        .await
        .expect("Default state_table lookup should succeed")
        .into_inner();
    assert!(!default_state_resp.found);
    assert_eq!(
        default_state_resp.state_table,
        "german_homicides_goal_state"
    );

    // Both state_table and result_table empty -> INVALID_ARGUMENT
    let invalid_status = client
        .get_autonomous_research_status(GetAutonomousResearchStatusRequest {
            goal_id: "g1".to_string(),
            state_table: String::new(),
            result_table: None,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(invalid_status.code(), tonic::Code::InvalidArgument);

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

#[tokio::test]
async fn test_autonomous_research_stream_events() {
    use ai::grpc::AutonomousResearchRequest;

    let (llm_addr, shutdown_tx, llm_handle) =
        spawn_mock_autonomous_llm_server(vec!["https://berlin.de/gericht/stream".to_string()])
            .await;
    let (grpc_addr, _app_db, server_handle) =
        spawn_grpc_test_server("auton_st_ns", "auton_st_db", llm_addr).await;

    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    let mut stream = client
        .run_autonomous_research_stream(AutonomousResearchRequest {
            goal: "Stream Berlin homicides 2024".to_string(),
            result_table: "stream_homicides".to_string(),
            topic: Some("homicides".to_string()),
            max_rounds: Some(2),
            max_spawns_per_round: Some(10),
            max_total_spawns: Some(20),
            max_parallel: Some(2),
            require_verification: Some(true),
            enable_enrichment: Some(false),
            verify_citations: Some(false),
            provider: Some("local1".to_string()),
            ..Default::default()
        })
        .await
        .expect("RunAutonomousResearchStream RPC failed")
        .into_inner();

    let mut event_types = Vec::new();
    while let Some(evt) = stream.message().await.expect("Stream message error") {
        assert!(!evt.goal_id.is_empty());
        assert!(!evt.timestamp.is_empty());
        event_types.push(evt.event_type);
    }

    assert_eq!(
        event_types.first().map(String::as_str),
        Some("goal_started"),
        "expected goal_started first, got: {event_types:?}"
    );
    assert_eq!(
        event_types.last().map(String::as_str),
        Some("goal_completed"),
        "expected goal_completed last, got: {event_types:?}"
    );
    assert!(
        event_types.iter().any(|t| t == "record_promoted"),
        "expected record_promoted event, got: {event_types:?}"
    );

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

#[tokio::test]
async fn test_verify_research_entries_repeated_reverification_appends_dates() {
    use ai::grpc::VerifyResearchEntriesRequest;

    let (llm_addr, shutdown_tx, llm_handle) =
        spawn_mock_autonomous_llm_server(vec!["https://example.org/court-report".to_string()])
            .await;
    let (grpc_addr, app_db, server_handle) =
        spawn_grpc_test_server("verify_ns", "verify_db", llm_addr).await;

    execute_surrealql(
        &*app_db,
        "DEFINE TABLE verified_cases SCHEMAFULL; \
         DEFINE FIELD title ON TABLE verified_cases TYPE string; \
         CREATE verified_cases:case1 SET title = 'Munich Case 2023';",
    )
    .await
    .unwrap();

    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    let req = VerifyResearchEntriesRequest {
        result_table: "verified_cases".to_string(),
        record_ids: vec!["verified_cases:case1".to_string()],
        auto_define_verification_fields: Some(true),
        topic: Some("homicides".to_string()),
        verify_citations: Some(false),
        provider: Some("local1".to_string()),
        ..Default::default()
    };

    // First verification pass
    let first = client
        .verify_research_entries(req.clone())
        .await
        .expect("First VerifyResearchEntries RPC failed")
        .into_inner();
    assert!(first.success);
    assert_eq!(first.total_processed, 1);
    assert_eq!(first.verified_count, 1);
    assert_eq!(first.entries[0].verification_count, 1);
    assert_eq!(first.entries[0].verification_dates.len(), 1);
    assert!(first.entries[0].db_updated);

    // Second verification pass — must append a second timestamp
    tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
    let second = client
        .verify_research_entries(req)
        .await
        .expect("Second VerifyResearchEntries RPC failed")
        .into_inner();
    assert!(second.success);
    assert_eq!(second.total_processed, 1);
    assert_eq!(second.verified_count, 1);
    assert_eq!(second.entries[0].verification_count, 2);
    assert_eq!(second.entries[0].verification_dates.len(), 2);
    assert!(second.entries[0].db_updated);

    // Check DB row directly
    let rows = execute_surrealql(&*app_db, "SELECT * FROM verified_cases:case1;")
        .await
        .unwrap();
    let row = &rows.as_array().unwrap()[0];
    assert_eq!(row["verification_count"], 2);
    assert_eq!(row["verification_dates"].as_array().unwrap().len(), 2);
    assert_eq!(row["verifications"].as_array().unwrap().len(), 2);

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

#[test]
fn test_file_descriptor_set_contains_autonomous_symbols() {
    let fds = ai::grpc::FILE_DESCRIPTOR_SET;
    let contains = |needle: &str| fds.windows(needle.len()).any(|w| w == needle.as_bytes());
    for symbol in [
        "RunAutonomousResearch",
        "RunAutonomousResearchStream",
        "GetAutonomousResearchStatus",
        "VerifyResearchEntries",
        "AutonomousResearchRequest",
        "AutonomousProgressEvent",
        "VerifyResearchEntriesResponse",
        "UpsertResearchTopic",
        "ListResearchTopics",
        "GetResearchTopic",
        "DeleteResearchTopic",
        "RunResearchTopicUpdate",
        "ResearchTopicMessage",
        "RunResearchTopicUpdateRequest",
        "RunResearchTopicUpdateResponse",
    ] {
        assert!(
            contains(symbol),
            "FILE_DESCRIPTOR_SET missing symbol '{symbol}'"
        );
    }
}

#[tokio::test]
async fn test_research_topic_registry_crud_roundtrip() {
    use ai::grpc::{
        DeleteResearchTopicRequest, GetResearchTopicRequest, ListResearchTopicsRequest,
        UpsertResearchTopicRequest,
    };

    let (llm_addr, shutdown_tx, llm_handle) = spawn_mock_autonomous_llm_server(vec![]).await;
    let (grpc_addr, _app_db, server_handle) =
        spawn_grpc_test_server("topic_crud_ns", "topic_crud_db", llm_addr).await;

    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    // Upsert enabled topic
    let up_enabled = client
        .upsert_research_topic(UpsertResearchTopicRequest {
            topic: "Energy Grants".to_string(),
            goal: "Track federal energy subsidies".to_string(),
            result_table: "energy_grants".to_string(),
            description: Some("Federal renewable & grid subsidy grants".to_string()),
            discovery_guidance: Some("Search official subsidy registries".to_string()),
            evaluation_criteria: vec!["Primary official grant notice".to_string()],
            enrichment_objectives: vec!["Exact EUR amount".to_string()],
            recommended_result_fields: vec!["title".to_string(), "amount_eur".to_string()],
            region: Some("Germany".to_string()),
            default_interval: Some("monthly".to_string()),
            min_credibility_score: Some(0.75),
            require_verification: Some(true),
            enable_enrichment: Some(true),
            auto_define_verification_fields: Some(true),
            enabled: Some(true),
            initial_start_date: Some("2025-01-01".to_string()),
            last_covered_date: Some("2025-01-31".to_string()),
            ..Default::default()
        })
        .await
        .expect("Upsert enabled topic failed")
        .into_inner();
    assert!(up_enabled.success);
    let saved = up_enabled.topic.expect("expected topic payload");
    assert_eq!(saved.topic, "energy_grants");
    assert_eq!(saved.candidates_table, "energy_grants_candidates");
    assert_eq!(saved.state_table, "energy_grants_goal_state");
    assert!(saved.enabled);
    assert_eq!(saved.last_covered_date.as_deref(), Some("2025-01-31"));

    // Upsert disabled topic
    let up_disabled = client
        .upsert_research_topic(UpsertResearchTopicRequest {
            topic: "archived_topic".to_string(),
            goal: "Paused topic".to_string(),
            result_table: "archived_results".to_string(),
            enabled: Some(false),
            ..Default::default()
        })
        .await
        .expect("Upsert disabled topic failed")
        .into_inner();
    assert!(up_disabled.success);
    assert!(!up_disabled.topic.unwrap().enabled);

    // Get existing & missing
    let got = client
        .get_research_topic(GetResearchTopicRequest {
            topic: "energy_grants".to_string(),
            ..Default::default()
        })
        .await
        .expect("GetResearchTopic failed")
        .into_inner();
    assert!(got.found);
    let got_topic = got.topic.expect("expected topic");
    assert_eq!(
        got_topic.discovery_guidance.as_deref(),
        Some("Search official subsidy registries")
    );
    assert_eq!(
        got_topic.recommended_result_fields,
        vec!["title", "amount_eur"]
    );

    let missing = client
        .get_research_topic(GetResearchTopicRequest {
            topic: "does_not_exist".to_string(),
            ..Default::default()
        })
        .await
        .expect("GetResearchTopic missing failed")
        .into_inner();
    assert!(!missing.found);
    assert!(missing.topic.is_none());

    // List all vs enabled_only
    let all = client
        .list_research_topics(ListResearchTopicsRequest {
            enabled_only: Some(false),
            ..Default::default()
        })
        .await
        .expect("ListResearchTopics all failed")
        .into_inner();
    assert_eq!(all.topics_table, "_autonomous_research_topics");
    assert_eq!(all.topics.len(), 2);

    let only_enabled = client
        .list_research_topics(ListResearchTopicsRequest {
            enabled_only: Some(true),
            ..Default::default()
        })
        .await
        .expect("ListResearchTopics enabled_only failed")
        .into_inner();
    assert_eq!(only_enabled.topics.len(), 1);
    assert_eq!(only_enabled.topics[0].topic, "energy_grants");

    // Delete existing and verify deleted=false on second delete
    let del1 = client
        .delete_research_topic(DeleteResearchTopicRequest {
            topic: "energy_grants".to_string(),
            ..Default::default()
        })
        .await
        .expect("DeleteResearchTopic failed")
        .into_inner();
    assert!(del1.success);
    assert!(del1.deleted);

    let del2 = client
        .delete_research_topic(DeleteResearchTopicRequest {
            topic: "energy_grants".to_string(),
            ..Default::default()
        })
        .await
        .expect("Second DeleteResearchTopic failed")
        .into_inner();
    assert!(del2.success);
    assert!(!del2.deleted);

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

#[tokio::test]
async fn test_research_topic_and_update_validation_errors() {
    use ai::grpc::{RunResearchTopicUpdateRequest, UpsertResearchTopicRequest};

    let (llm_addr, shutdown_tx, llm_handle) = spawn_mock_autonomous_llm_server(vec![]).await;
    let (grpc_addr, _app_db, server_handle) =
        spawn_grpc_test_server("topic_val_ns", "topic_val_db", llm_addr).await;

    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    // UpsertResearchTopic validation: empty topic, empty goal, empty result_table
    for bad_req in [
        UpsertResearchTopicRequest {
            topic: "   ".to_string(),
            goal: "g".to_string(),
            result_table: "tbl".to_string(),
            ..Default::default()
        },
        UpsertResearchTopicRequest {
            topic: "valid_topic".to_string(),
            goal: "   ".to_string(),
            result_table: "tbl".to_string(),
            ..Default::default()
        },
        UpsertResearchTopicRequest {
            topic: "valid_topic".to_string(),
            goal: "g".to_string(),
            result_table: "   ".to_string(),
            ..Default::default()
        },
    ] {
        let err = client.upsert_research_topic(bad_req).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    // RunResearchTopicUpdate validation: neither topics nor run_all_enabled
    let err = client
        .run_research_topic_update(RunResearchTopicUpdateRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // Invalid min_credibility_score
    let err = client
        .run_research_topic_update(RunResearchTopicUpdateRequest {
            run_all_enabled: Some(true),
            min_credibility_score: Some(1.2),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // Zero limits
    for bad_update in [
        RunResearchTopicUpdateRequest {
            run_all_enabled: Some(true),
            max_rounds: Some(0),
            ..Default::default()
        },
        RunResearchTopicUpdateRequest {
            run_all_enabled: Some(true),
            max_spawns_per_round: Some(0),
            ..Default::default()
        },
        RunResearchTopicUpdateRequest {
            run_all_enabled: Some(true),
            max_total_spawns: Some(0),
            ..Default::default()
        },
        RunResearchTopicUpdateRequest {
            run_all_enabled: Some(true),
            max_parallel: Some(0),
            ..Default::default()
        },
        RunResearchTopicUpdateRequest {
            run_all_enabled: Some(true),
            slices_per_round: Some(0),
            ..Default::default()
        },
    ] {
        let err = client
            .run_research_topic_update(bad_update)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);
    }

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

async fn spawn_mock_incremental_llm_server(
    result_sources: Vec<String>,
) -> (
    std::net::SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = match accept_res {
                Ok(pair) => pair,
                Err(_) => break,
            };
            let req = read_full_http_request(&mut stream).await;
            let is_feb = req.contains("2025-02-01") || req.contains("2025-02-28");
            let content = if req.contains("Decompose this autonomous research goal") {
                if is_feb {
                    json!([{
                        "slice_id": "s_feb",
                        "label": "Feb 2025",
                        "query_focus": "Rail incidents Feb 2025",
                        "start_date": "2025-02-01",
                        "end_date": "2025-02-28",
                        "region_or_scope": "Germany"
                    }])
                    .to_string()
                } else {
                    json!([{
                        "slice_id": "s_jan",
                        "label": "Jan 2025",
                        "query_focus": "Rail incidents Jan 2025",
                        "start_date": "2025-01-01",
                        "end_date": "2025-01-31",
                        "region_or_scope": "Germany"
                    }])
                    .to_string()
                }
            } else if req.contains("Discover all distinct real-world occurrences") {
                let (title, date) = if is_feb {
                    ("Hamburg Signal Outage Feb 2025", "2025-02-14")
                } else {
                    ("Munich Rail Disruption Jan 2025", "2025-01-12")
                };
                json!({
                    "occurrences": [{
                        "title": title,
                        "summary": format!("Verified incident: {title}"),
                        "occurrence_date": date,
                        "location": "Germany",
                        "entities": ["Deutsche Bahn"],
                        "source_urls": result_sources
                    }],
                    "dead_ends": []
                })
                .to_string()
            } else if req.contains("Evaluate the relevance and credibility") {
                json!({
                    "relevance": "high",
                    "is_relevant": true,
                    "credibility_score": 0.92,
                    "verdict": "verified",
                    "notes": "Matches scope and date window.",
                    "follow_up_needed": false,
                    "follow_up_questions": [],
                    "sources": result_sources
                })
                .to_string()
            } else if req.contains("Independently verify this record from table") {
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.94,
                    "explanation": "Confirmed by official operator notice.",
                    "sources": result_sources
                })
                .to_string()
            } else if req.contains("expand_slices") {
                json!({
                    "verdict": "converged",
                    "summary": "Window covered and verified.",
                    "coverage_notes": ["Window completed"],
                    "new_slices": []
                })
                .to_string()
            } else {
                json!({
                    "verdict": "verified",
                    "credibility_score": 0.9,
                    "explanation": "Fallback verification.",
                    "sources": result_sources
                })
                .to_string()
            };

            let body = mock_chat_completion_text("chatcmpl-inc", "mock-inc", &content);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    (addr, shutdown_tx, handle)
}

#[tokio::test]
async fn test_autonomous_save_topic_and_incremental_topic_update() {
    use ai::grpc::{
        AutonomousResearchRequest, GetResearchTopicRequest, RunResearchTopicUpdateRequest,
    };

    let (llm_addr, shutdown_tx, llm_handle) =
        spawn_mock_incremental_llm_server(vec!["https://example.org/rail-notice".to_string()])
            .await;
    let (grpc_addr, app_db, server_handle) =
        spawn_grpc_test_server("topic_inc_ns", "topic_inc_db", llm_addr).await;

    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    let ddl = "DEFINE TABLE IF NOT EXISTS rail_disruptions SCHEMAFULL; \
               DEFINE FIELD IF NOT EXISTS title ON TABLE rail_disruptions TYPE string; \
               DEFINE FIELD IF NOT EXISTS summary ON TABLE rail_disruptions TYPE option<string>; \
               DEFINE FIELD IF NOT EXISTS incident_date ON TABLE rail_disruptions TYPE option<string>;";

    // Step 1: RunAutonomousResearch with request-provided topic definition & save_topic: true
    let initial = client
        .run_autonomous_research(AutonomousResearchRequest {
            goal: "Discover and verify major rail disruptions in Germany".to_string(),
            result_table: "rail_disruptions".to_string(),
            topic: Some("rail_disruptions".to_string()),
            description: Some("German rail service disruptions".to_string()),
            discovery_guidance: Some("Search official operator and police advisories".to_string()),
            evaluation_criteria: vec!["Confirmed service outage".to_string()],
            enrichment_objectives: vec!["Capture affected corridor".to_string()],
            recommended_result_fields: vec!["title".to_string(), "incident_date".to_string()],
            save_topic: Some(true),
            result_table_ddl: Some(ddl.to_string()),
            start_date: Some("2025-01-01".to_string()),
            end_date: Some("2025-01-31".to_string()),
            max_rounds: Some(2),
            max_spawns_per_round: Some(10),
            max_total_spawns: Some(20),
            max_parallel: Some(2),
            require_verification: Some(true),
            enable_enrichment: Some(false),
            verify_citations: Some(false),
            provider: Some("local1".to_string()),
            ..Default::default()
        })
        .await
        .expect("Initial RunAutonomousResearch failed")
        .into_inner();
    assert!(initial.success, "initial run failed: {}", initial.message);
    assert_eq!(initial.total_promoted, 1);

    // Confirm topic persisted in _autonomous_research_topics with last_covered_date == 2025-01-31
    let saved = client
        .get_research_topic(GetResearchTopicRequest {
            topic: "rail_disruptions".to_string(),
            ..Default::default()
        })
        .await
        .expect("GetResearchTopic failed")
        .into_inner();
    assert!(saved.found);
    let saved_topic = saved.topic.expect("expected persisted topic");
    assert_eq!(saved_topic.last_covered_date.as_deref(), Some("2025-01-31"));
    assert_eq!(
        saved_topic.discovery_guidance.as_deref(),
        Some("Search official operator and police advisories")
    );
    assert_eq!(saved_topic.total_runs, 1);
    assert_eq!(saved_topic.total_promoted_records, 1);

    // Step 2: RunResearchTopicUpdate advancing to 2025-02-28
    let update = client
        .run_research_topic_update(RunResearchTopicUpdateRequest {
            run_all_enabled: Some(true),
            target_end_date: Some("2025-02-28".to_string()),
            overlap_days: Some(0),
            max_rounds: Some(2),
            max_spawns_per_round: Some(10),
            max_total_spawns: Some(20),
            max_parallel: Some(2),
            require_verification: Some(true),
            enable_enrichment: Some(false),
            verify_citations: Some(false),
            provider: Some("local1".to_string()),
            ..Default::default()
        })
        .await
        .expect("RunResearchTopicUpdate failed")
        .into_inner();
    assert!(update.success, "update failed: {}", update.message);
    assert_eq!(update.topics_processed, 1);
    assert_eq!(update.topics_updated, 1);
    assert_eq!(update.topics_skipped, 0);
    assert_eq!(update.topics_failed, 0);
    assert_eq!(update.total_promoted, 1);
    let entry = &update.results[0];
    assert_eq!(entry.window_start_date.as_deref(), Some("2025-02-01"));
    assert_eq!(entry.window_end_date.as_deref(), Some("2025-02-28"));
    assert_eq!(entry.previous_covered_date.as_deref(), Some("2025-01-31"));
    assert_eq!(entry.new_covered_date.as_deref(), Some("2025-02-28"));
    assert!(!entry.skipped);
    assert!(entry.success);

    // Verify both entries exist in the result table
    let rows = execute_surrealql(&*app_db, "SELECT * FROM rail_disruptions;")
        .await
        .unwrap();
    let arr = rows.as_array().expect("Expected array of rows");
    assert_eq!(arr.len(), 2);

    // Step 3: Calling RunResearchTopicUpdate again with 2025-02-28 skips
    let skipped = client
        .run_research_topic_update(RunResearchTopicUpdateRequest {
            run_all_enabled: Some(true),
            target_end_date: Some("2025-02-28".to_string()),
            provider: Some("local1".to_string()),
            ..Default::default()
        })
        .await
        .expect("Second RunResearchTopicUpdate failed")
        .into_inner();
    assert!(skipped.success);
    assert_eq!(skipped.topics_processed, 1);
    assert_eq!(skipped.topics_updated, 0);
    assert_eq!(skipped.topics_skipped, 1);
    assert_eq!(skipped.topics_failed, 0);
    assert!(skipped.results[0].skipped);
    assert_eq!(skipped.results[0].status, "up_to_date");

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

#[tokio::test]
async fn test_rerun_by_topic_preserves_settings_and_appends_target_database() {
    use ai::grpc::{
        AutonomousResearchRequest, GetResearchTopicRequest, UpsertResearchTopicRequest,
    };
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let seen_target_db = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen_target_db_cl = std::sync::Arc::clone(&seen_target_db);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = listener.local_addr().unwrap();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let llm_handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = match accept_res {
                Ok(pair) => pair,
                Err(_) => break,
            };
            let req = read_full_http_request(&mut stream).await;
            if req.contains("TARGET SURREALDB DATABASE: 'analytics_db'") {
                seen_target_db_cl.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            let content = if req.contains("Decompose this autonomous research goal") {
                json!([{
                    "slice_id": "s1",
                    "label": "Feb 2025",
                    "query_focus": "Incidents Feb 2025",
                    "start_date": "2025-02-01",
                    "end_date": "2025-02-28"
                }])
                .to_string()
            } else if req.contains("Discover all distinct real-world occurrences") {
                json!({"occurrences": [], "dead_ends": []}).to_string()
            } else if req.contains("expand_slices") {
                json!({
                    "verdict": "converged",
                    "summary": "Done",
                    "coverage_notes": [],
                    "new_slices": []
                })
                .to_string()
            } else {
                json!({"verdict": "verified", "credibility_score": 0.9, "explanation": "ok"})
                    .to_string()
            };
            let body = mock_chat_completion_text("chatcmpl-keep", "mock-keep", &content);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let (grpc_addr, _app_db, server_handle) =
        spawn_grpc_test_server("topic_keep_ns", "topic_keep_db", llm_addr).await;
    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    // Seed a disabled topic with non-default settings.
    client
        .upsert_research_topic(UpsertResearchTopicRequest {
            topic: "custom_alerts".to_string(),
            goal: "Track custom infrastructure alerts".to_string(),
            result_table: "custom_alerts".to_string(),
            min_credibility_score: Some(0.83),
            require_verification: Some(false),
            enable_enrichment: Some(false),
            auto_define_verification_fields: Some(false),
            enabled: Some(false),
            initial_start_date: Some("2025-01-01".to_string()),
            ..Default::default()
        })
        .await
        .expect("UpsertResearchTopic failed");

    // Re-run with ONLY topic + new dates + target_database (goal, result_table, save_topic omitted).
    let rerun = client
        .run_autonomous_research(AutonomousResearchRequest {
            topic: Some("custom_alerts".to_string()),
            start_date: Some("2025-02-01".to_string()),
            end_date: Some("2025-02-28".to_string()),
            target_database: Some("analytics_db".to_string()),
            max_rounds: Some(1),
            verify_citations: Some(false),
            provider: Some("local1".to_string()),
            ..Default::default()
        })
        .await
        .expect("Re-run by topic failed")
        .into_inner();
    assert!(rerun.success, "rerun failed: {}", rerun.message);
    assert!(
        seen_target_db.load(std::sync::atomic::Ordering::SeqCst),
        "target_database instruction must be appended even when goal is empty and loaded from topic"
    );

    // Even explicit save_topic: Some(true) with only topic + new dates preserves all 6 settings.
    let rerun_save = client
        .run_autonomous_research(AutonomousResearchRequest {
            topic: Some("custom_alerts".to_string()),
            save_topic: Some(true),
            start_date: Some("2025-03-01".to_string()),
            end_date: Some("2025-03-31".to_string()),
            max_rounds: Some(1),
            verify_citations: Some(false),
            provider: Some("local1".to_string()),
            ..Default::default()
        })
        .await
        .expect("Re-run with explicit save_topic failed")
        .into_inner();
    assert!(
        rerun_save.success,
        "rerun_save failed: {}",
        rerun_save.message
    );

    let after = client
        .get_research_topic(GetResearchTopicRequest {
            topic: "custom_alerts".to_string(),
            ..Default::default()
        })
        .await
        .expect("GetResearchTopic failed")
        .into_inner()
        .topic
        .expect("expected topic");

    assert!(!after.enabled, "stored.enabled must stay false");
    assert_eq!(after.initial_start_date.as_deref(), Some("2025-01-01"));
    assert_eq!(after.min_credibility_score, Some(0.83));
    assert_eq!(after.require_verification, Some(false));
    assert_eq!(after.enable_enrichment, Some(false));
    assert_eq!(after.auto_define_verification_fields, Some(false));
    assert_eq!(after.last_covered_date.as_deref(), Some("2025-03-31"));

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

#[tokio::test]
async fn test_research_dataset_fast_persists_and_returns_compact_metadata() {
    use ai::grpc::ResearchDatasetRequest;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let seen_prompt = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let seen_prompt_cl = std::sync::Arc::clone(&seen_prompt);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = listener.local_addr().unwrap();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let llm_handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = match accept_res {
                Ok(pair) => pair,
                Err(_) => break,
            };
            let req = read_full_http_request(&mut stream).await;
            *seen_prompt_cl.lock().unwrap() = req;
            let content = json!([
                {
                    "title": "Case One",
                    "year": 2002,
                    "category": "donations",
                    "amount_eur": 420000,
                    "source_url": "https://example.de/case-1"
                },
                {
                    "title": "Case Two",
                    "year": 2018,
                    "category": "procurement",
                    "amount_eur": 150000,
                    "source_url": "https://example.de/case-2"
                },
                {
                    "title": "Case Three (capped)",
                    "year": 2021,
                    "category": "lobbying",
                    "amount_eur": 75000,
                    "source_url": "https://example.de/case-3"
                }
            ])
            .to_string();
            let body = mock_chat_completion_text("chatcmpl-rd", "mock-rd", &content);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let (grpc_addr, app_db, server_handle) =
        spawn_grpc_test_server("rd_ns", "rd_db", llm_addr).await;
    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    let resp = client
        .research_dataset(ResearchDatasetRequest {
            query: "German SPD corruption cases".to_string(),
            table_name: None,
            namespace: None,
            database: None,
            fields: vec![
                "title".to_string(),
                "year".to_string(),
                "category".to_string(),
                "amount_eur".to_string(),
                "source_url".to_string(),
            ],
            define_table_sql: None,
            depth: Some("fast".to_string()),
            max_records: Some(2),
            tool_search: Some("none".to_string()),
            provider: Some("local1".to_string()),
            model: None,
        })
        .await
        .expect("ResearchDataset RPC failed")
        .into_inner();

    assert!(resp.success, "Expected success, got: {}", resp.message);
    assert_eq!(resp.namespace, "rd_ns");
    assert_eq!(resp.database, "rd_db");
    assert_eq!(resp.table_name, "research_german_spd_corruption_cases");
    assert_eq!(resp.records_count, 2);
    assert_eq!(
        resp.columns,
        vec!["title", "year", "category", "amount_eur", "source_url"]
    );
    assert_eq!(
        resp.suggested_query,
        "SELECT * FROM research_german_spd_corruption_cases;"
    );
    assert!(
        !resp.records_json.contains('\n'),
        "records_json must be compact JSON"
    );
    assert_eq!(
        resp.sources,
        vec!["https://example.de/case-1", "https://example.de/case-2"]
    );

    let parsed: Vec<serde_json::Value> = serde_json::from_str(&resp.records_json).unwrap();
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0]["year"], json!(2002));
    assert_eq!(parsed[0]["amount_eur"], json!(420000));

    let prompt_sent = seen_prompt.lock().unwrap().clone();
    assert!(prompt_sent.contains("JSON numbers"));
    assert!(!prompt_sent.contains("Do NOT output keys like 'title'"));

    let db_rows = execute_surrealql(
        &*app_db,
        "SELECT * FROM research_german_spd_corruption_cases;",
    )
    .await
    .unwrap();
    assert_eq!(db_rows.as_array().unwrap().len(), 2);

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

#[tokio::test]
async fn test_research_dataset_returns_static_records_when_db_persistence_fails() {
    use ai::config::LocalLlmConfig;
    use ai::grpc::ResearchDatasetRequest;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = listener.local_addr().unwrap();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let llm_handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = match accept_res {
                Ok(pair) => pair,
                Err(_) => break,
            };
            let _req = read_full_http_request(&mut stream).await;
            let content = json!([
                {
                    "title": "Fallback Row",
                    "year": 2024,
                    "amount_eur": 99000,
                    "source_url": "https://example.org/fallback"
                }
            ])
            .to_string();
            let body = mock_chat_completion_text("chatcmpl-fb", "mock-fb", &content);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    // Bind a closed local port so remote SurrealDB connection fails cleanly and fast.
    let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_db_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);

    let db = init_memory_db("default_ns", "default_db").await.unwrap();
    let app_db = Arc::new(AppDb::Local(db));

    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();
    drop(grpc_listener);

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Local1,
        local1: Some(LocalLlmConfig {
            base_url: Some(format!("http://{llm_addr}/v1")),
            api_key: Some("test-key".to_string()),
            model: Some("mock-fb".to_string()),
            fallback_models: None,
        }),
        db: DatabaseConfig {
            endpoint: format!("http://{closed_db_addr}"),
            namespace: "default_ns".to_string(),
            database: "default_db".to_string(),
            username: Some("root".to_string()),
            password: Some("root".to_string()),
            auth_level: Some("auto".to_string()),
        },
        grpc: GrpcConfig {
            host: grpc_addr.ip().to_string(),
            port: grpc_addr.port(),
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db);
    let server = TablePopulatorServiceServer::new(service);
    let server_handle = tokio::spawn(async move {
        let _ = Server::builder().add_service(server).serve(grpc_addr).await;
    });
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    // Request an overridden namespace so get_db_for_request tries to reach the closed remote endpoint.
    let resp = client
        .research_dataset(ResearchDatasetRequest {
            query: "Fallback static dataset test".to_string(),
            table_name: Some("fallback_static_tbl".to_string()),
            namespace: Some("solidflow".to_string()),
            database: Some("research".to_string()),
            fields: vec![
                "title".to_string(),
                "year".to_string(),
                "amount_eur".to_string(),
                "source_url".to_string(),
            ],
            define_table_sql: None,
            depth: Some("fast".to_string()),
            max_records: Some(10),
            tool_search: Some("none".to_string()),
            provider: Some("local1".to_string()),
            model: None,
        })
        .await
        .expect("ResearchDataset should still succeed when DB persistence fails")
        .into_inner();

    assert!(resp.success);
    assert!(
        resp.message.contains("SurrealDB persistence failed"),
        "Expected clear persistence warning, got: {}",
        resp.message
    );
    assert_eq!(resp.suggested_query, "");
    assert_eq!(resp.records_count, 1);
    assert_eq!(
        resp.columns,
        vec!["title", "year", "amount_eur", "source_url"]
    );
    assert_eq!(resp.sources, vec!["https://example.org/fallback"]);
    let parsed: Vec<serde_json::Value> = serde_json::from_str(&resp.records_json).unwrap();
    assert_eq!(parsed[0]["title"], json!("Fallback Row"));

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

#[tokio::test]
async fn test_start_autonomous_research_non_blocking_returns_goal_id_and_completes_in_background() {
    use ai::grpc::{AutonomousResearchRequest, GetAutonomousResearchStatusRequest};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = listener.local_addr().unwrap();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let llm_handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = match accept_res {
                Ok(pair) => pair,
                Err(_) => break,
            };
            let req = read_full_http_request(&mut stream).await;
            let content = if req.contains("Decompose this autonomous research goal") {
                tokio::time::sleep(tokio::time::Duration::from_millis(120)).await;
                json!([{
                    "slice_id": "s1",
                    "label": "Overview",
                    "query_focus": "Background slice"
                }])
                .to_string()
            } else if req.contains("Discover all distinct real-world occurrences") {
                json!({"occurrences": [], "dead_ends": []}).to_string()
            } else {
                json!({
                    "verdict": "converged",
                    "summary": "Background research finished",
                    "coverage_notes": ["Completed overview"],
                    "new_slices": []
                })
                .to_string()
            };
            let body = mock_chat_completion_text("chatcmpl-bg", "mock-bg", &content);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let (grpc_addr, _app_db, server_handle) =
        spawn_grpc_test_server("bg_auton_ns", "bg_auton_db", llm_addr).await;
    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    let started = std::time::Instant::now();
    let start_resp = client
        .start_autonomous_research(AutonomousResearchRequest {
            goal: "Research background test topic".to_string(),
            result_table: "bg_results".to_string(),
            max_rounds: Some(1),
            verify_citations: Some(false),
            provider: Some("local1".to_string()),
            ..Default::default()
        })
        .await
        .expect("StartAutonomousResearch RPC failed")
        .into_inner();
    let rpc_elapsed = started.elapsed();

    assert!(start_resp.success);
    assert!(!start_resp.goal_id.is_empty());
    assert_eq!(start_resp.status, "running");
    assert_eq!(start_resp.namespace, "bg_auton_ns");
    assert_eq!(start_resp.database, "bg_auton_db");
    assert_eq!(start_resp.result_table, "bg_results");
    assert_eq!(start_resp.state_table, "bg_results_goal_state");
    assert_eq!(start_resp.candidates_table, "bg_results_candidates");
    assert!(
        rpc_elapsed < std::time::Duration::from_secs(2),
        "StartAutonomousResearch should return promptly without blocking, took {rpc_elapsed:?}"
    );

    // Poll GetAutonomousResearchStatus until the detached background task converges.
    let mut final_status = String::new();
    for _ in 0..40 {
        let st = client
            .get_autonomous_research_status(GetAutonomousResearchStatusRequest {
                goal_id: start_resp.goal_id.clone(),
                state_table: start_resp.state_table.clone(),
                result_table: Some(start_resp.result_table.clone()),
                namespace: None,
                database: None,
            })
            .await
            .expect("GetAutonomousResearchStatus failed")
            .into_inner();
        assert!(
            st.found,
            "Initialized goal must immediately exist in state_table"
        );
        final_status = st.status;
        if final_status != "running" {
            break;
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
    }
    assert_eq!(final_status, "converged");

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

#[tokio::test]
async fn test_reflection_includes_source_info_and_bypasses_auth_while_rpcs_require_auth() {
    use ai::config::GrpcAuthConfig;
    use ai::grpc::{ClientAuth, connect_client_with_auth, create_auth_layer};
    use prost::Message as _;
    use tokio_stream::wrappers::ReceiverStream;
    use tonic_reflection::pb::v1::server_reflection_client::ServerReflectionClient as ReflectionClientV1;
    use tonic_reflection::pb::v1::{
        ServerReflectionRequest as ReflectionReqV1,
        server_reflection_request::MessageRequest as MessageReqV1,
        server_reflection_response::MessageResponse as MessageRespV1,
    };

    // 1. Server with auth active and default allow_unauthenticated_reflection = true
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let db = init_memory_db("refl_auth_ns", "refl_auth_db")
        .await
        .unwrap();
    let app_db = Arc::new(AppDb::Local(db));

    let auth_config = GrpcAuthConfig {
        enabled: Some(true),
        admin_user: "admin".to_string(),
        admin_password: Some("refl-secret-pw".to_string()),
        ..Default::default()
    };
    assert!(auth_config.allow_unauthenticated_reflection);

    let config = Arc::new(AppConfig {
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "refl_auth_ns".to_string(),
            database: "refl_auth_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        grpc: GrpcConfig {
            host: addr.ip().to_string(),
            port: addr.port(),
            auth: auth_config.clone(),
            ..Default::default()
        },
        ..Default::default()
    });

    let service = TablePopulatorServiceImpl::new(config, app_db);
    let svc = TablePopulatorServiceServer::new(service);
    let reflection_v1 = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(ai::grpc::FILE_DESCRIPTOR_SET)
        .build_v1()
        .unwrap();
    let reflection_v1alpha = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(ai::grpc::FILE_DESCRIPTOR_SET)
        .build_v1alpha()
        .unwrap();
    let auth_layer = create_auth_layer(&auth_config).unwrap();

    let server_handle = tokio::spawn(async move {
        let _ = Server::builder()
            .layer(auth_layer)
            .add_service(reflection_v1)
            .add_service(reflection_v1alpha)
            .add_service(svc)
            .serve(addr)
            .await;
    });
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();

    // Unauthenticated v1 reflection succeeds and returns descriptor with source_code_info comments
    let mut refl_client = ReflectionClientV1::new(channel);
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    tx.send(ReflectionReqV1 {
        host: String::new(),
        message_request: Some(MessageReqV1::FileContainingSymbol(
            "table_populator.TablePopulatorService".to_string(),
        )),
    })
    .await
    .unwrap();
    drop(tx);

    let mut stream = refl_client
        .server_reflection_info(ReceiverStream::new(rx))
        .await
        .expect("Unauthenticated v1 reflection should succeed by default")
        .into_inner();
    let resp = stream.message().await.unwrap().unwrap();
    let fds_bytes = match resp.message_response {
        Some(MessageRespV1::FileDescriptorResponse(fdr)) => fdr.file_descriptor_proto,
        other => panic!("Unexpected reflection response: {other:?}"),
    };
    assert!(!fds_bytes.is_empty());

    #[derive(prost::Message)]
    struct MinimalLocation {
        #[prost(string, optional, tag = "3")]
        leading_comments: Option<String>,
    }
    #[derive(prost::Message)]
    struct MinimalSourceCodeInfo {
        #[prost(message, repeated, tag = "1")]
        location: Vec<MinimalLocation>,
    }
    #[derive(prost::Message)]
    struct MinimalFileDescriptorProto {
        #[prost(message, optional, tag = "9")]
        source_code_info: Option<MinimalSourceCodeInfo>,
    }

    let fd = MinimalFileDescriptorProto::decode(fds_bytes[0].as_slice()).unwrap();
    let comments: Vec<String> = fd
        .source_code_info
        .expect("Descriptor must include source_code_info with proto doc comments")
        .location
        .into_iter()
        .filter_map(|loc| loc.leading_comments)
        .collect();
    assert!(
        comments.iter().any(|c| c.contains("chart-ready")),
        "Expected ResearchDataset doc comment in reflection source_code_info, got: {comments:?}"
    );
    assert!(
        comments.iter().any(|c| c.contains("Non-blocking variant")),
        "Expected StartAutonomousResearch doc comment in reflection source_code_info"
    );

    // Unauthenticated TablePopulatorService RPC is strictly rejected
    let mut unauth_client = connect_client(&format!("http://{addr}")).await.unwrap();
    let err = unauth_client
        .list_tables(ListTablesRequest {
            namespace: None,
            database: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    // Authenticated TablePopulatorService RPC succeeds
    let mut auth_client = connect_client_with_auth(
        &format!("http://{addr}"),
        Some(ClientAuth::Basic {
            user: "admin".to_string(),
            pass: "refl-secret-pw".to_string(),
        }),
    )
    .await
    .unwrap();
    assert!(
        auth_client
            .list_tables(ListTablesRequest {
                namespace: None,
                database: None,
            })
            .await
            .is_ok()
    );

    server_handle.abort();

    // 2. Server with allow_unauthenticated_reflection = false rejects unauthenticated reflection
    let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    drop(listener2);

    let auth_deny_cfg = GrpcAuthConfig {
        enabled: Some(true),
        admin_user: "admin".to_string(),
        admin_password: Some("refl-secret-pw".to_string()),
        allow_unauthenticated_reflection: false,
        ..Default::default()
    };
    let reflection_v1_deny = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(ai::grpc::FILE_DESCRIPTOR_SET)
        .build_v1()
        .unwrap();
    let auth_deny_layer = create_auth_layer(&auth_deny_cfg).unwrap();
    let server2_handle = tokio::spawn(async move {
        let _ = Server::builder()
            .layer(auth_deny_layer)
            .add_service(reflection_v1_deny)
            .serve(addr2)
            .await;
    });
    tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

    let channel2 = tonic::transport::Channel::from_shared(format!("http://{addr2}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut refl_client2 = ReflectionClientV1::new(channel2);
    let (tx2, rx2) = tokio::sync::mpsc::channel(1);
    tx2.send(ReflectionReqV1 {
        host: String::new(),
        message_request: Some(MessageReqV1::ListServices(String::new())),
    })
    .await
    .unwrap();
    drop(tx2);
    let mut denied_stream = match refl_client2
        .server_reflection_info(ReceiverStream::new(rx2))
        .await
    {
        Err(status) => {
            assert_eq!(status.code(), tonic::Code::Unauthenticated);
            server2_handle.abort();
            return;
        }
        Ok(resp) => resp.into_inner(),
    };
    let err = denied_stream.message().await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    server2_handle.abort();
}

#[tokio::test]
async fn test_research_dataset_validation_and_thorough_depth() {
    use ai::grpc::ResearchDatasetRequest;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = listener.local_addr().unwrap();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let llm_handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = match accept_res {
                Ok(pair) => pair,
                Err(_) => break,
            };
            let _req = read_full_http_request(&mut stream).await;
            let content = json!([
                {
                    "title": "Thorough Case",
                    "year": 2023,
                    "amount_eur": 310000,
                    "source_url": "https://example.de/thorough-1"
                }
            ])
            .to_string();
            let body = mock_chat_completion_text("chatcmpl-rd-th", "mock-rd-th", &content);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let (grpc_addr, _app_db, server_handle) =
        spawn_grpc_test_server("rd_th_ns", "rd_th_db", llm_addr).await;
    let mut client = connect_client(&format!("http://{grpc_addr}"))
        .await
        .expect("Failed to connect gRPC client");

    // 1. Empty query rejected
    let err = client
        .research_dataset(ResearchDatasetRequest {
            query: "   ".to_string(),
            table_name: None,
            namespace: None,
            database: None,
            fields: vec![],
            define_table_sql: None,
            depth: None,
            max_records: None,
            tool_search: None,
            provider: Some("local1".to_string()),
            model: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // 2. Invalid depth rejected
    let err = client
        .research_dataset(ResearchDatasetRequest {
            query: "Valid query".to_string(),
            table_name: None,
            namespace: None,
            database: None,
            fields: vec![],
            define_table_sql: None,
            depth: Some("ultra".to_string()),
            max_records: None,
            tool_search: None,
            provider: Some("local1".to_string()),
            model: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // 3. max_records = 0 rejected
    let err = client
        .research_dataset(ResearchDatasetRequest {
            query: "Valid query".to_string(),
            table_name: None,
            namespace: None,
            database: None,
            fields: vec![],
            define_table_sql: None,
            depth: Some("fast".to_string()),
            max_records: Some(0),
            tool_search: None,
            provider: Some("local1".to_string()),
            model: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    // 4. Thorough depth runs ManagerAgent::run_for_table_extraction and persists rows
    let resp = client
        .research_dataset(ResearchDatasetRequest {
            query: "Thorough dataset test".to_string(),
            table_name: Some("thorough_cases".to_string()),
            namespace: None,
            database: None,
            fields: vec![
                "title".to_string(),
                "year".to_string(),
                "amount_eur".to_string(),
                "source_url".to_string(),
            ],
            define_table_sql: None,
            depth: Some("thorough".to_string()),
            max_records: Some(10),
            tool_search: Some("none".to_string()),
            provider: Some("local1".to_string()),
            model: None,
        })
        .await
        .expect("ResearchDataset thorough RPC failed")
        .into_inner();
    assert!(resp.success);
    assert_eq!(resp.table_name, "thorough_cases");
    assert_eq!(resp.records_count, 1);
    assert_eq!(resp.suggested_query, "SELECT * FROM thorough_cases;");
    assert_eq!(
        resp.columns,
        vec!["title", "year", "amount_eur", "source_url"]
    );
    assert_eq!(resp.sources, vec!["https://example.de/thorough-1"]);

    server_handle.abort();
    let _ = shutdown_tx.send(());
    let _ = llm_handle.await;
}

#[tokio::test]
async fn test_populate_table_interval_parallel_execution_and_ordering() {
    use ai::db::{AppDb, init_memory_db};
    use ai::grpc::{PopulateTableIntervalRequest, TablePopulatorServiceImpl};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tonic::Request;

    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let srv_in_flight = Arc::clone(&in_flight);
    let srv_peak = Arc::clone(&peak);
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let llm_server = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = llm_listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = accept_res.unwrap();
            let cur_in_flight = Arc::clone(&srv_in_flight);
            let cur_peak = Arc::clone(&srv_peak);
            tokio::spawn(async move {
                let req_str = read_full_http_request(&mut stream).await;
                let now = cur_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                cur_peak.fetch_max(now, Ordering::SeqCst);
                let tf = ["2024-01", "2024-02", "2024-03", "2024-04"]
                    .into_iter()
                    .find(|m| req_str.contains(m))
                    .unwrap_or("2024-00");
                tokio::time::sleep(std::time::Duration::from_millis(120)).await;
                cur_in_flight.fetch_sub(1, Ordering::SeqCst);

                let content = serde_json::json!([{
                    "title": format!("Event {tf}"),
                    "incident_date": format!("{tf}-15")
                }])
                .to_string();
                let body = mock_chat_completion_text(&format!("id-{tf}"), "local-int", &content);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    let app_db = Arc::new(AppDb::Local(
        init_memory_db("par_int_ns", "par_int_db").await.unwrap(),
    ));
    let config = Arc::new(AppConfig {
        provider: ModelProvider::Local1,
        local1: Some(ai::config::LocalLlmConfig {
            base_url: Some(format!("http://{llm_addr}/v1")),
            api_key: Some("k".to_string()),
            model: Some("local-int".to_string()),
            fallback_models: None,
        }),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "par_int_ns".to_string(),
            database: "par_int_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        ..Default::default()
    });
    let service = TablePopulatorServiceImpl::new(config, app_db);

    // Validation: max_parallel == 0 rejected
    let err = service
        .populate_table_interval(Request::new(PopulateTableIntervalRequest {
            prompt: "Events for {{timeframe}}".to_string(),
            table_name: "par_events".to_string(),
            interval: "monthly".to_string(),
            start_date: "2024-01".to_string(),
            end_date: "2024-04".to_string(),
            max_parallel: Some(0),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    let ddl = "DEFINE TABLE par_events SCHEMAFULL; \
               DEFINE FIELD title ON TABLE par_events TYPE string; \
               DEFINE FIELD incident_date ON TABLE par_events TYPE string;";

    // Unary call runs concurrently and preserves chronological order
    let resp = service
        .populate_table_interval(Request::new(PopulateTableIntervalRequest {
            prompt: "Events for {{timeframe}}".to_string(),
            table_name: "par_events".to_string(),
            interval: "monthly".to_string(),
            start_date: "2024-01".to_string(),
            end_date: "2024-04".to_string(),
            define_table_sql: Some(ddl.to_string()),
            provider: Some("local1".to_string()),
            enable_grounding: Some(false),
            max_parallel: Some(4),
            ..Default::default()
        }))
        .await
        .expect("parallel populate_table_interval should succeed")
        .into_inner();
    assert!(resp.success);
    assert_eq!(resp.completed_iterations, 4);
    assert_eq!(resp.total_records_count, 4);
    let timeframes: Vec<&str> = resp
        .iterations
        .iter()
        .map(|i| i.timeframe.as_str())
        .collect();
    assert_eq!(timeframes, vec!["2024-01", "2024-02", "2024-03", "2024-04"]);
    assert!(
        peak.load(Ordering::SeqCst) >= 2,
        "Expected concurrent interval steps (peak >= 2), got {}",
        peak.load(Ordering::SeqCst)
    );

    // Streaming call also returns all 4 steps
    use tokio_stream::StreamExt;
    let mut stream = service
        .populate_table_interval_stream(Request::new(PopulateTableIntervalRequest {
            prompt: "Events for {{timeframe}}".to_string(),
            table_name: "par_events".to_string(),
            interval: "monthly".to_string(),
            start_date: "2024-01".to_string(),
            end_date: "2024-04".to_string(),
            provider: Some("local1".to_string()),
            enable_grounding: Some(false),
            max_parallel: Some(4),
            ..Default::default()
        }))
        .await
        .expect("parallel populate_table_interval_stream should succeed")
        .into_inner();
    let mut streamed_tfs = std::collections::HashSet::new();
    while let Some(item) = stream.next().await {
        let iter_res = item.unwrap();
        assert!(iter_res.success);
        streamed_tfs.insert(iter_res.timeframe);
    }
    assert_eq!(streamed_tfs.len(), 4);

    let _ = shutdown_tx.send(());
    let _ = llm_server.await;
}

#[tokio::test]
async fn test_fact_check_entries_parallel_execution_and_ordering() {
    use ai::db::{AppDb, execute_surrealql, init_memory_db};
    use ai::grpc::{FactCheckEntriesRequest, TablePopulatorServiceImpl};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tonic::Request;

    let llm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let srv_in_flight = Arc::clone(&in_flight);
    let srv_peak = Arc::clone(&peak);
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    let llm_server = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = llm_listener.accept() => res,
                _ = &mut shutdown_rx => break,
            };
            let (mut stream, _) = accept_res.unwrap();
            let cur_in_flight = Arc::clone(&srv_in_flight);
            let cur_peak = Arc::clone(&srv_peak);
            tokio::spawn(async move {
                let _req = read_full_http_request(&mut stream).await;
                let now = cur_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                cur_peak.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(120)).await;
                cur_in_flight.fetch_sub(1, Ordering::SeqCst);
                let content = serde_json::json!({
                    "verdict": "confirmed",
                    "status": "Checked",
                    "explanation": "Verified",
                    "sources": ["https://example.org/fc"]
                })
                .to_string();
                let body = mock_chat_completion_text("fc-par", "local-fc", &content);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    let app_db = Arc::new(AppDb::Local(
        init_memory_db("par_fc_ns", "par_fc_db").await.unwrap(),
    ));
    execute_surrealql(
        &*app_db,
        "CREATE fc_par:r1 SET title = 'R1', status = 'Pending'; \
         CREATE fc_par:r2 SET title = 'R2', status = 'Pending'; \
         CREATE fc_par:r3 SET title = 'R3', status = 'Pending'; \
         CREATE fc_par:r4 SET title = 'R4', status = 'Pending';",
    )
    .await
    .unwrap();

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Local1,
        local1: Some(ai::config::LocalLlmConfig {
            base_url: Some(format!("http://{llm_addr}/v1")),
            api_key: Some("k".to_string()),
            model: Some("local-fc".to_string()),
            fallback_models: None,
        }),
        db: DatabaseConfig {
            endpoint: "mem://".to_string(),
            namespace: "par_fc_ns".to_string(),
            database: "par_fc_db".to_string(),
            username: None,
            password: None,
            auth_level: None,
        },
        ..Default::default()
    });
    let service = TablePopulatorServiceImpl::new(config, app_db);

    // Validation: max_parallel == 0 rejected
    let err = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "fc_par".to_string(),
            status_filter: Some("Pending".to_string()),
            max_parallel: Some(0),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);

    let req_ids = vec![
        "fc_par:r1".to_string(),
        "fc_par:r2".to_string(),
        "fc_par:r3".to_string(),
        "fc_par:r4".to_string(),
    ];
    let resp = service
        .fact_check_entries(Request::new(FactCheckEntriesRequest {
            table_name: "fc_par".to_string(),
            record_ids: req_ids.clone(),
            provider: Some("local1".to_string()),
            update_db_status: Some(true),
            max_parallel: Some(4),
            ..Default::default()
        }))
        .await
        .expect("parallel fact_check_entries should succeed")
        .into_inner();
    assert!(resp.success);
    assert_eq!(resp.total_checked, 4);
    assert_eq!(resp.confirmed_count, 4);
    assert!(
        peak.load(Ordering::SeqCst) >= 2,
        "Expected concurrent fact-check calls (peak >= 2), got {}",
        peak.load(Ordering::SeqCst)
    );
    let got_ids: Vec<&str> = resp.results.iter().map(|r| r.record_id.as_str()).collect();
    assert_eq!(
        got_ids,
        vec!["fc_par:r1", "fc_par:r2", "fc_par:r3", "fc_par:r4"]
    );

    use tokio_stream::StreamExt;
    let mut stream = service
        .fact_check_entries_stream(Request::new(FactCheckEntriesRequest {
            table_name: "fc_par".to_string(),
            record_ids: req_ids,
            provider: Some("local1".to_string()),
            update_db_status: Some(false),
            max_parallel: Some(4),
            ..Default::default()
        }))
        .await
        .expect("parallel fact_check_entries_stream should succeed")
        .into_inner();
    let mut streamed = 0usize;
    while let Some(item) = stream.next().await {
        assert!(item.unwrap().success);
        streamed += 1;
    }
    assert_eq!(streamed, 4);

    let _ = shutdown_tx.send(());
    let _ = llm_server.await;
}

#[tokio::test]
async fn test_run_research_topic_update_max_parallel_topics_validation() {
    use ai::db::{AppDb, init_memory_db};
    use ai::grpc::{RunResearchTopicUpdateRequest, TablePopulatorServiceImpl};
    use tonic::Request;

    let app_db = Arc::new(AppDb::Local(
        init_memory_db("val_mpt_ns", "val_mpt_db").await.unwrap(),
    ));
    let service = TablePopulatorServiceImpl::new(Arc::new(AppConfig::default()), app_db);
    let err = service
        .run_research_topic_update(Request::new(RunResearchTopicUpdateRequest {
            run_all_enabled: Some(true),
            max_parallel_topics: Some(0),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("max_parallel_topics"));
}
