pub mod auth;
pub mod client;
pub mod extractor;
pub mod file_attachment;
pub mod intervals;
pub mod s3_fetcher;
pub mod service;

pub use crate::agents::tools::exa as exa_tool;
pub use crate::agents::tools::octen as octen_tool;

pub mod pb {
    tonic::include_proto!("table_populator");
}

pub use auth::{
    AuthIdentity, AuthValidator, GrpcAuthInterceptor, OAuthCheckReport, OidcDiscoveryDocument,
    check_oauth_at_startup, create_auth_layer, discover_oidc_endpoints, is_reflection_path,
};
pub use client::{AgentGrpcClient, ClientAuth, connect_client, connect_client_with_auth};
pub use exa_tool::{
    ExaContentsArgs, ExaContentsOutput, ExaContentsTool, ExaResultItem, ExaSearchArgs,
    ExaSearchOutput, ExaSearchTool, ExaToolError, normalize_exa_date,
};
pub use extractor::{
    FactCheckOutcome, SearchToolsSelection, extract_table_data, extract_table_data_with_exa,
    extract_table_data_with_search_tools, fact_check_record, fact_check_record_with_exa,
    fact_check_record_with_search_tools, parse_json_response,
};
pub use file_attachment::{DocumentAttachment, prepare_document_attachment};
pub use intervals::{
    DateIntervalStep, IntervalType, generate_interval_steps, inject_timeframe_into_prompt,
    parse_interval,
};
pub use octen_tool::{
    OctenExtractArgs, OctenExtractOutput, OctenExtractTool, OctenResultItem, OctenSearchArgs,
    OctenSearchOutput, OctenSearchTool, OctenToolError, parse_octen_results,
};
pub use pb::table_populator_service_server::{TablePopulatorService, TablePopulatorServiceServer};
pub use pb::*;
pub use s3_fetcher::{fetch_s3_documents, parse_s3_uri};
pub use service::{TablePopulatorServiceImpl, sanitize_and_map_records};

use crate::config::AppConfig;
use crate::db::AppDb;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tonic::transport::Server;

pub const FILE_DESCRIPTOR_SET: &[u8] =
    tonic::include_file_descriptor_set!("table_populator_descriptor");

fn configure_grpc_server_builder(config: &AppConfig) -> Server {
    Server::builder()
        .tcp_keepalive(
            (config.grpc.tcp_keepalive_secs > 0)
                .then(|| Duration::from_secs(config.grpc.tcp_keepalive_secs)),
        )
        .http2_keepalive_interval(
            (config.grpc.http2_keepalive_interval_secs > 0)
                .then(|| Duration::from_secs(config.grpc.http2_keepalive_interval_secs)),
        )
        .http2_keepalive_timeout(
            (config.grpc.http2_keepalive_timeout_secs > 0)
                .then(|| Duration::from_secs(config.grpc.http2_keepalive_timeout_secs)),
        )
        .http2_adaptive_window(Some(true))
}

/// Starts the Tonic gRPC server on the configured address and port.
pub async fn start_grpc_server(
    config: Arc<AppConfig>,
    db: Arc<AppDb>,
) -> Result<(), Box<dyn std::error::Error>> {
    let addr_str = format!("{}:{}", config.grpc.host, config.grpc.port);
    let addr: SocketAddr = addr_str.parse()?;

    let service = TablePopulatorServiceImpl::new(config.clone(), db);
    let svc = TablePopulatorServiceServer::new(service);
    let reflection_v1 = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .build_v1()?;
    let reflection_v1alpha = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .build_v1alpha()?;

    println!("Starting Tonic gRPC TablePopulator server on {addr}...");
    tracing::info!(
        host = %config.grpc.host,
        port = %config.grpc.port,
        http2_keepalive_interval_secs = config.grpc.http2_keepalive_interval_secs,
        http2_keepalive_timeout_secs = config.grpc.http2_keepalive_timeout_secs,
        tcp_keepalive_secs = config.grpc.tcp_keepalive_secs,
        "Tonic gRPC server listening"
    );

    if config.grpc.auth.is_active() {
        println!("gRPC Authentication: ACTIVE");
        if config.grpc.auth.admin_password.is_some() {
            println!(
                " - Basic Auth: ENABLED (admin user: '{}')",
                config.grpc.auth.admin_user
            );
        }
        if config.grpc.auth.oauth.is_configured() {
            println!(" - OAuth 2.0 Bearer: ENABLED");
        }
        println!(
            " - Unauthenticated Reflection: {}",
            if config.grpc.auth.allow_unauthenticated_reflection {
                "ALLOWED"
            } else {
                "DISABLED"
            }
        );
        let auth_layer = create_auth_layer(&config.grpc.auth)?;
        configure_grpc_server_builder(&config)
            .layer(auth_layer)
            .add_service(reflection_v1)
            .add_service(reflection_v1alpha)
            .add_service(svc)
            .serve(addr)
            .await?;
    } else {
        println!("gRPC Authentication: DISABLED (public access)");
        configure_grpc_server_builder(&config)
            .add_service(reflection_v1)
            .add_service(reflection_v1alpha)
            .add_service(svc)
            .serve(addr)
            .await?;
    }

    Ok(())
}
