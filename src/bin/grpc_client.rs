use ai::config::AppConfig;
use ai::grpc::{
    ClientAuth, ExecuteSurrealQlRequest, GetTableInfoRequest, ListTablesRequest,
    PopulateTableIntervalRequest, PopulateTableRequest, connect_client_with_auth,
};
use clap::Parser;

#[derive(Parser, Debug)]
#[command(name = "grpc_client")]
#[command(about = "CLI client for Tonic gRPC Table Populator & SurrealDB Agent")]
struct Cli {
    /// gRPC server address
    #[arg(short, long, default_value = "http://127.0.0.1:50051")]
    addr: String,

    /// Admin password for Basic Auth (can also be set via ADMIN_PASSWORD env var)
    #[arg(short = 'P', long = "password")]
    password: Option<String>,

    /// Admin username for Basic Auth (defaults to "admin", can also be set via ADMIN_USER env var)
    #[arg(short = 'u', long = "user")]
    user: Option<String>,

    /// OAuth 2.0 Bearer token (can also be set via OAUTH_TOKEN or BEARER_TOKEN env var)
    #[arg(short = 'T', long = "token")]
    token: Option<String>,

    /// Target SurrealDB table name
    #[arg(short, long)]
    table: Option<String>,

    /// Prompt for structured extraction
    #[arg(short, long)]
    prompt: Option<String>,

    /// Optional SurrealQL DDL statements (e.g. "DEFINE TABLE ... SCHEMAFULL; DEFINE FIELD ...")
    #[arg(short = 'd', long)]
    ddl: Option<String>,

    /// Optional namespace override
    #[arg(short = 'n', long)]
    namespace: Option<String>,

    /// Optional database override
    #[arg(long)]
    database: Option<String>,

    /// List all defined tables in SurrealDB
    #[arg(short = 'l', long)]
    list_tables: bool,

    /// Get schema and prompt comment for a specific table
    #[arg(short = 'i', long)]
    info: Option<String>,

    /// Optional LLM provider override: "gemini", "qwen", "local1", "local2"
    #[arg(long = "provider")]
    provider: Option<String>,

    /// S3 connection name configured in config.toml (e.g. "default", "archive")
    #[arg(long = "s3-connection")]
    s3_connection: Option<String>,

    /// S3 URIs (e.g. "s3://my-bucket/reports/2026-10-18.csv") or object keys to fetch and populate table from
    #[arg(short = 'f', long = "file")]
    files: Vec<String>,

    /// Optional fallback S3 bucket override
    #[arg(long = "s3-bucket")]
    s3_bucket: Option<String>,

    /// Optional provider base URL override (e.g. for Qwen / DashScope compatible mode or coding plan)
    #[arg(long = "base-url")]
    base_url: Option<String>,

    /// Optional model override
    #[arg(short = 'm', long)]
    model: Option<String>,

    /// Ordered fallback LLM models to try when the primary model hits quota/rate limit (comma-separated or repeated)
    #[arg(
        long = "fallback-models",
        visible_aliases = ["fallback-model", "fall-back-models"],
        value_delimiter = ','
    )]
    pub fallback_models: Vec<String>,

    /// Optional fields to omit from model schema and DB payload (e.g. -O status -O crime_id)
    #[arg(short = 'O', long = "omit-field")]
    omit_fields: Vec<String>,

    /// Optional interval step for time iteration: "daily", "weekly", "monthly", "yearly"
    #[arg(short = 'I', long)]
    interval: Option<String>,

    /// Start date for interval stepping (e.g. "2000-01" or "2000-01-01")
    #[arg(long)]
    start_date: Option<String>,

    /// End date for interval stepping (e.g. "2000-12" or "2000-12-31")
    #[arg(long)]
    end_date: Option<String>,

    /// Optional thinking level: "minimal", "low", "medium", "high"
    #[arg(long = "thinking-level")]
    thinking_level: Option<String>,

    /// External search provider selection: "exa" ("exa.ai"), "octen" ("octen.ai"), "both" ("all"), or "none"
    #[arg(long = "tool-search")]
    tool_search: Option<String>,

    /// Optional generic API key override for the selected tool_search provider
    #[arg(long = "tool-search-api-key")]
    tool_search_api_key: Option<String>,

    /// Enable Exa.ai research tools (exa_search and exa_get_contents) for the agent
    #[arg(long = "exa")]
    exa: bool,

    /// Optional Exa.ai API key override (can also be set via EXA_API_KEY or config.toml)
    #[arg(long = "exa-api-key")]
    exa_api_key: Option<String>,

    /// Enable Octen.ai research tools (octen_search and octen_extract) for the agent
    #[arg(long = "octen")]
    octen: bool,

    /// Optional Octen.ai API key override (can also be set via OCTEN_API_KEY or config.toml)
    #[arg(long = "octen-api-key")]
    octen_api_key: Option<String>,

    /// Execute arbitrary SurrealQL query
    #[arg(short = 'q', long)]
    query: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();
    let config = AppConfig::load().await.unwrap_or_default();

    let auth = if let Some(token) = cli
        .token
        .or_else(|| std::env::var("OAUTH_TOKEN").ok())
        .or_else(|| std::env::var("BEARER_TOKEN").ok())
    {
        Some(ClientAuth::Bearer(token))
    } else if let Some(pass) = cli
        .password
        .or_else(|| config.grpc.auth.admin_password.clone())
        .or_else(|| std::env::var("ADMIN_PASSWORD").ok())
        .or_else(|| std::env::var("GRPC_ADMIN_PASSWORD").ok())
    {
        let user = cli
            .user
            .or_else(|| std::env::var("ADMIN_USER").ok())
            .unwrap_or_else(|| config.grpc.auth.admin_user.clone());
        Some(ClientAuth::Basic { user, pass })
    } else {
        None
    };

    println!("Connecting to gRPC server at {}...", cli.addr);
    if let Some(ref a) = auth {
        match a {
            ClientAuth::Basic { user, .. } => println!("Using Basic Authentication (user: {user})"),
            ClientAuth::Bearer(_) => println!("Using OAuth 2.0 Bearer Authentication"),
        }
    }
    let mut client = connect_client_with_auth(&cli.addr, auth).await?;
    println!("Connected successfully.\n");

    if cli.list_tables {
        println!("=== Listing Defined Tables ===");
        let resp = client
            .list_tables(ListTablesRequest {
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!("Tables ({}): {:?}", resp.tables.len(), resp.tables);
        return Ok(());
    }

    if let Some(tbl) = &cli.info {
        println!("=== Table Schema & Provenance Info for '{tbl}' ===");
        let resp = client
            .get_table_info(GetTableInfoRequest {
                table_name: tbl.clone(),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!("Table Name: {}", resp.table_name);
        println!(
            "Prompt Comment: {}",
            if resp.comment.is_empty() {
                "(none)"
            } else {
                &resp.comment
            }
        );
        println!("Fields: {:?}", resp.fields);
        println!("\nRaw Schema:\n{}", resp.schema_json);
        return Ok(());
    }

    if let Some(sql) = &cli.query {
        println!("=== Executing SurrealQL Query ===");
        println!("SQL: {sql}");
        let resp = client
            .execute_surreal_ql(ExecuteSurrealQlRequest {
                sql: sql.clone(),
                namespace: cli.namespace.clone(),
                database: cli.database.clone(),
            })
            .await?
            .into_inner();
        println!("Success: {}", resp.success);
        println!("Message: {}", resp.message);
        println!("Result:\n{}", resp.result_json);
        return Ok(());
    }

    // Default operation: PopulateTable
    let table = cli.table.unwrap_or_else(|| "homecides".to_string());

    let has_files = !cli.files.is_empty();
    let prompt = cli.prompt.unwrap_or_else(|| {
        if has_files {
            String::new()
        } else {
            config.prompt_typed.query.clone()
        }
    });

    let effective_provider = cli.provider.as_deref().unwrap_or(match config.provider {
        ai::config::ModelProvider::Gemini => "gemini",
        ai::config::ModelProvider::Qwen => "qwen",
        ai::config::ModelProvider::Local1 => "local1",
        ai::config::ModelProvider::Local2 => "local2",
    });

    let model = cli.model.as_deref().unwrap_or(match effective_provider {
        "qwen" => {
            if config.model.contains("gemini") {
                &config.qwen_model
            } else {
                &config.model
            }
        }
        "local1" => config
            .local1
            .as_ref()
            .and_then(|c| c.model.as_deref())
            .unwrap_or(&config.model),
        "local2" => config
            .local2
            .as_ref()
            .and_then(|c| c.model.as_deref())
            .unwrap_or(&config.model),
        _ => &config.model,
    });

    let target_ns = cli.namespace.as_deref().unwrap_or(&config.db.namespace);
    let target_db = cli.database.as_deref().unwrap_or(&config.db.database);

    if let Some(interval) = cli.interval {
        let start_date = cli
            .start_date
            .ok_or("--start-date is required when --interval is specified")?;
        let end_date = cli
            .end_date
            .ok_or("--end-date is required when --interval is specified")?;

        println!("=== Populating SurrealDB Table iteratively over Intervals ===");
        println!("Target Namespace: {target_ns}");
        println!("Target Database: {target_db}");
        println!("Target Table: {table}");
        println!("Provider: {effective_provider}");
        println!("Model: {model}");
        if let Some(ref bu) = cli.base_url {
            println!("Base URL: {bu}");
        }
        println!("Interval: {interval}");
        println!("Date Range: {start_date} to {end_date}");
        if !cli.omit_fields.is_empty() {
            println!("Omit Fields: {:?}", cli.omit_fields);
        }
        if let Some(ddl) = &cli.ddl {
            println!("Provided DDL: {ddl}");
        }

        let has_tool_search = cli
            .tool_search
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        let use_exa = cli.exa
            || cli
                .exa_api_key
                .as_deref()
                .is_some_and(|k| !k.trim().is_empty());
        let use_octen = cli.octen
            || cli
                .octen_api_key
                .as_deref()
                .is_some_and(|k| !k.trim().is_empty());
        if let Some(ref ts) = cli.tool_search
            && !ts.trim().is_empty()
        {
            println!("Tool Search: {ts}");
        }
        if use_exa {
            println!("Exa.ai Research Tools: ENABLED");
        }
        if use_octen {
            println!("Octen.ai Research Tools: ENABLED");
        }
        let fallback_models = AppConfig::parse_model_list(&cli.fallback_models);
        if !fallback_models.is_empty() {
            println!("Fallback Models: {:?}", fallback_models);
        }

        let req = PopulateTableIntervalRequest {
            prompt,
            table_name: table,
            interval,
            start_date,
            end_date,
            namespace: cli.namespace,
            database: cli.database,
            define_table_sql: cli.ddl,
            model: cli.model,
            temperature: None,
            preamble: None,
            enable_grounding: Some(true),
            omit_fields: cli.omit_fields.clone(),
            thinking_level: cli.thinking_level.clone(),
            provider: cli.provider,
            base_url: cli.base_url.clone(),
            s3_connection: cli.s3_connection.clone(),
            file_names: cli.files.clone(),
            s3_bucket: cli.s3_bucket.clone(),
            exa_api_key: cli.exa_api_key.clone(),
            enable_exa: if use_exa { Some(true) } else { None },
            tool_search: cli.tool_search.clone(),
            tool_search_api_key: cli.tool_search_api_key.clone(),
            octen_api_key: cli.octen_api_key.clone(),
            enable_octen: if use_octen { Some(true) } else { None },
            fallback_models,
        };

        let resp = if has_tool_search {
            client.populate_table_interval(req).await?.into_inner()
        } else if use_octen && !use_exa {
            client
                .populate_table_interval_octen(req)
                .await?
                .into_inner()
        } else if use_exa && !use_octen {
            client.populate_table_interval_exa(req).await?.into_inner()
        } else {
            client.populate_table_interval(req).await?.into_inner()
        };

        println!("\n=== Interval Iterations Completed ===");
        println!("Success: {}", resp.success);
        println!("Message: {}", resp.message);
        println!(
            "Completed Iterations: {}/{}",
            resp.completed_iterations,
            resp.completed_iterations + resp.failed_iterations
        );
        println!("Total Records Inserted: {}", resp.total_records_count);

        println!("\n=== Breakdown by Iteration ===");
        for (i, iter) in resp.iterations.iter().enumerate() {
            println!(
                "[{}/{}] Timeframe: {} ({} to {}) -> success={}, records={}, msg={}",
                i + 1,
                resp.iterations.len(),
                iter.timeframe,
                iter.start_date,
                iter.end_date,
                iter.success,
                iter.records_count,
                iter.message
            );
        }

        return Ok(());
    }

    println!("=== Populating SurrealDB Table via gRPC ===");
    println!("Target Namespace: {target_ns}");
    println!("Target Database: {target_db}");
    println!("Target Table: {table}");
    println!("Provider: {effective_provider}");
    println!("Model: {model}");
    if let Some(ref bu) = cli.base_url {
        println!("Base URL: {bu}");
    }
    if !cli.omit_fields.is_empty() {
        println!("Omit Fields: {:?}", cli.omit_fields);
    }
    if let Some(tl) = &cli.thinking_level {
        println!("Thinking Level: {tl}");
    }
    if let Some(ddl) = &cli.ddl {
        println!("Provided DDL: {ddl}");
    }
    if has_files {
        if let Some(ref conn) = cli.s3_connection {
            println!("S3 Connection: {conn}");
        }
        if let Some(ref b) = cli.s3_bucket {
            println!("S3 Bucket: {b}");
        }
        println!("S3 Files ({}): {:?}", cli.files.len(), cli.files);
    }

    let has_tool_search = cli
        .tool_search
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());
    let use_exa = cli.exa
        || cli
            .exa_api_key
            .as_deref()
            .is_some_and(|k| !k.trim().is_empty());
    let use_octen = cli.octen
        || cli
            .octen_api_key
            .as_deref()
            .is_some_and(|k| !k.trim().is_empty());
    if let Some(ref ts) = cli.tool_search
        && !ts.trim().is_empty()
    {
        println!("Tool Search: {ts}");
    }
    if use_exa {
        println!("Exa.ai Research Tools: ENABLED");
    }
    if use_octen {
        println!("Octen.ai Research Tools: ENABLED");
    }
    let fallback_models = AppConfig::parse_model_list(&cli.fallback_models);
    if !fallback_models.is_empty() {
        println!("Fallback Models: {:?}", fallback_models);
    }

    let req = PopulateTableRequest {
        prompt,
        table_name: table,
        namespace: cli.namespace,
        database: cli.database,
        define_table_sql: cli.ddl,
        model: cli.model,
        temperature: None,
        preamble: None,
        enable_grounding: if has_files { None } else { Some(true) },
        omit_fields: cli.omit_fields,
        thinking_level: cli.thinking_level,
        provider: cli.provider,
        base_url: cli.base_url,
        s3_connection: cli.s3_connection,
        file_names: cli.files,
        s3_bucket: cli.s3_bucket,
        exa_api_key: cli.exa_api_key,
        enable_exa: if use_exa { Some(true) } else { None },
        tool_search: cli.tool_search,
        tool_search_api_key: cli.tool_search_api_key,
        octen_api_key: cli.octen_api_key,
        enable_octen: if use_octen { Some(true) } else { None },
        fallback_models,
    };

    let resp = if has_tool_search {
        client.populate_table(req).await?.into_inner()
    } else if use_octen && !use_exa {
        client.populate_table_octen(req).await?.into_inner()
    } else if use_exa && !use_octen {
        client.populate_table_exa(req).await?.into_inner()
    } else {
        client.populate_table(req).await?.into_inner()
    };

    println!("\n=== Response ===");
    println!("Success: {}", resp.success);
    println!("Message: {}", resp.message);
    println!("Records Inserted: {}", resp.records_count);
    println!("Saved Table Comment: {}", resp.table_comment);
    println!("\nInserted Records Data:\n{}", resp.data_json);

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_args<'a>(extra: &[&'a str]) -> Vec<&'a str> {
        let mut args = vec!["grpc_client", "--table", "events", "--prompt", "extract"];
        args.extend_from_slice(extra);
        args
    }

    #[test]
    fn test_cli_parses_fallback_models_comma_and_repeated() {
        let cli = Cli::try_parse_from(base_args(&[
            "--fallback-models",
            "qwen3.5-flash,qwen-plus",
            "--fallback-model",
            "qwen-turbo",
        ]))
        .expect("Failed to parse --fallback-models flags");

        assert_eq!(
            AppConfig::parse_model_list(&cli.fallback_models),
            vec!["qwen3.5-flash", "qwen-plus", "qwen-turbo"]
        );
    }

    #[test]
    fn test_cli_parses_fall_back_models_alias() {
        let cli = Cli::try_parse_from(base_args(&[
            "--fall-back-models",
            "qwen3.5-flash, qwen-plus",
        ]))
        .expect("Failed to parse --fall-back-models alias");

        assert_eq!(
            AppConfig::parse_model_list(&cli.fallback_models),
            vec!["qwen3.5-flash", "qwen-plus"]
        );
    }
}
