use ai::config::AppConfig;
use ai::db::init_db_from_config;
use ai::grpc::start_grpc_server;
use std::sync::Arc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let worker_threads = AppConfig::resolve_grpc_worker_threads();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .build()?;
    runtime.block_on(async_main())
}

async fn async_main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let mut config = AppConfig::load().await?;
    let active_workers = tokio::runtime::Handle::current().metrics().num_workers();
    let _vault_renewer = config.vault.start_token_renewer().await?;
    if _vault_renewer.is_some() {
        println!("OpenBao/Vault automated token renewal: active.");
    }

    println!("=== Tonic gRPC SurrealDB Table Populator Server ===");
    println!("Tokio runtime: multi_thread (worker_threads = {active_workers})");
    println!(
        "Concurrency defaults: tool_concurrency={}, interval_max_parallel={}, fact_check_max_parallel={}, autonomous_max_parallel={}, max_parallel_topics={}",
        config.research.tool_concurrency,
        config.research.interval_max_parallel,
        config.research.fact_check_max_parallel,
        config.research.autonomous_max_parallel,
        config.research.max_parallel_topics
    );
    println!(
        "SurrealDB Target: {} (ns: {}, db: {})",
        config.db.endpoint, config.db.namespace, config.db.database
    );
    println!(
        "Provider: {} (Gemini Model: {}, Qwen Model: {})",
        config.provider, config.model, config.qwen_model
    );
    println!("Listening on: {}:{}", config.grpc.host, config.grpc.port);
    tracing::info!(
        worker_threads = active_workers,
        tool_concurrency = config.research.tool_concurrency,
        interval_max_parallel = config.research.interval_max_parallel,
        fact_check_max_parallel = config.research.fact_check_max_parallel,
        autonomous_max_parallel = config.research.autonomous_max_parallel,
        max_parallel_topics = config.research.max_parallel_topics,
        http2_keepalive_interval_secs = config.grpc.http2_keepalive_interval_secs,
        http2_keepalive_timeout_secs = config.grpc.http2_keepalive_timeout_secs,
        tcp_keepalive_secs = config.grpc.tcp_keepalive_secs,
        "Configured multi-thread Tokio runtime and concurrency defaults"
    );

    let db = init_db_from_config(&config.db).await?;
    println!("Database authentication check: passed.");
    println!("Database connected successfully.");

    if let Some(report) = ai::grpc::check_oauth_at_startup(&mut config.grpc.auth).await? {
        println!(
            "OAuth authentication check: passed (provider: {}, client: {}).",
            report.issuer.as_deref().unwrap_or("configured"),
            report.client_id.as_deref().unwrap_or("none")
        );
    }

    start_grpc_server(Arc::new(config), Arc::new(db)).await?;

    Ok(())
}
