use ai::agents::manager::{
    ListRolesArgs, ListRolesTool, RoleExecutionOutput, SpawnCoordinator, SpawnParallelArgs,
    SpawnRoleAgentTool, SpawnRoleAgentsParallelTool,
};
use ai::config::LocalLlmConfig;
use ai::{
    AgentError, AgentRole, AgentRunOptions, AppConfig, ExhaustedModelTracker, ManagerAgent,
    ManagerConfig, ModelProvider, RoleExecutionRecord, RoleExecutor, RoleRegistry, RoleSpec,
    RoleTaskRequest,
};
use rig::tool::{PortableTool, ToolErrorKind};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

#[derive(Clone)]
struct MockRoleResponse {
    delay_ms: u64,
    result: Result<String, String>,
    model_used: String,
    provider: String,
}

impl Default for MockRoleResponse {
    fn default() -> Self {
        Self {
            delay_ms: 0,
            result: Ok("default mock output".to_string()),
            model_used: "mock-model".to_string(),
            provider: "mock-provider".to_string(),
        }
    }
}

struct MockRoleExecutor {
    responses: Mutex<HashMap<String, MockRoleResponse>>,
    active_count: AtomicUsize,
    max_observed_active: AtomicUsize,
    recorded_calls: Mutex<Vec<(String, String, Option<String>)>>,
}

impl MockRoleExecutor {
    fn new() -> Self {
        Self {
            responses: Mutex::new(HashMap::new()),
            active_count: AtomicUsize::new(0),
            max_observed_active: AtomicUsize::new(0),
            recorded_calls: Mutex::new(Vec::new()),
        }
    }

    async fn set_response(&self, key: impl Into<String>, response: MockRoleResponse) {
        self.responses.lock().await.insert(key.into(), response);
    }

    fn max_observed_active(&self) -> usize {
        self.max_observed_active.load(Ordering::SeqCst)
    }

    async fn calls(&self) -> Vec<(String, String, Option<String>)> {
        self.recorded_calls.lock().await.clone()
    }
}

#[async_trait::async_trait]
impl RoleExecutor for MockRoleExecutor {
    async fn execute_role(
        &self,
        spec: &RoleSpec,
        request: &RoleTaskRequest,
        _base_options: &AgentRunOptions,
    ) -> Result<RoleExecutionOutput, AgentError> {
        let current = self.active_count.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_observed_active
            .fetch_max(current, Ordering::SeqCst);

        self.recorded_calls.lock().await.push((
            spec.role.as_str().to_string(),
            request.task.clone(),
            request.context.clone(),
        ));

        let configured = {
            let guard = self.responses.lock().await;
            guard
                .get(&request.task)
                .or_else(|| guard.get(spec.role.as_str()))
                .cloned()
        }
        .unwrap_or_else(|| MockRoleResponse {
            delay_ms: 0,
            result: Ok(format!(
                "output from {} for '{}'",
                spec.role.as_str(),
                request.task
            )),
            model_used: request
                .model_override
                .clone()
                .or_else(|| spec.model.clone())
                .unwrap_or_else(|| "mock-role-model".to_string()),
            provider: request
                .provider_override
                .clone()
                .or_else(|| spec.provider.clone())
                .unwrap_or_else(|| "local1".to_string()),
        });

        if configured.delay_ms > 0 {
            tokio::time::sleep(tokio::time::Duration::from_millis(configured.delay_ms)).await;
        }

        self.active_count.fetch_sub(1, Ordering::SeqCst);

        match configured.result {
            Ok(output) => Ok(RoleExecutionOutput {
                output,
                model_used: configured.model_used,
                provider: configured.provider,
                duration_ms: configured.delay_ms.max(1),
            }),
            Err(err_msg) => Err(AgentError::Execution(err_msg)),
        }
    }
}

async fn read_http_request_body(stream: &mut TcpStream) -> serde_json::Value {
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

    let body_slice = &buf[header_end..header_end + content_length];
    serde_json::from_slice(body_slice).expect("Mock HTTP server expected valid JSON request body")
}

async fn write_http_response(stream: &mut TcpStream, status_line: &str, body: &str) {
    let resp = format!(
        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(resp.as_bytes()).await.unwrap();
}

fn chat_completion_text_json(id: &str, model: &str, content: &str) -> String {
    json!({
        "id": id,
        "object": "chat.completion",
        "created": 1700000000,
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
            "prompt_tokens": 20,
            "completion_tokens": 10,
            "total_tokens": 30
        }
    })
    .to_string()
}

fn chat_completion_tool_call_json(
    id: &str,
    model: &str,
    tool_call_id: &str,
    tool_name: &str,
    arguments: serde_json::Value,
) -> String {
    json!({
        "id": id,
        "object": "chat.completion",
        "created": 1700000000,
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
            "prompt_tokens": 25,
            "completion_tokens": 15,
            "total_tokens": 40
        }
    })
    .to_string()
}

fn has_manager_spawn_tools(req_json: &serde_json::Value) -> bool {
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

fn count_tool_messages(req_json: &serde_json::Value) -> usize {
    req_json["messages"]
        .as_array()
        .map(|msgs| msgs.iter().filter(|m| m["role"] == "tool").count())
        .unwrap_or(0)
}

fn messages_text_dump(req_json: &serde_json::Value) -> String {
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

fn local1_test_config(base_url: String, model: &str, fallbacks: Vec<String>) -> Arc<AppConfig> {
    Arc::new(AppConfig {
        provider: ModelProvider::Local1,
        local1: Some(LocalLlmConfig {
            base_url: Some(base_url),
            api_key: Some("test-local-key".to_string()),
            model: Some(model.to_string()),
            fallback_models: if fallbacks.is_empty() {
                None
            } else {
                Some(fallbacks)
            },
        }),
        ..AppConfig::default()
    })
}

fn assert_flat_typed_schema(schema: &serde_json::Value, path: &str) {
    let obj = schema
        .as_object()
        .unwrap_or_else(|| panic!("Schema at {path} must be a JSON object: {schema}"));
    assert!(
        !obj.contains_key("$ref"),
        "Schema at {path} must not contain recursive $ref: {schema}"
    );
    let schema_type = obj
        .get("type")
        .and_then(|t| t.as_str())
        .unwrap_or_else(|| panic!("Schema at {path} missing explicit string 'type': {schema}"));
    assert!(
        !schema_type.is_empty(),
        "Schema at {path} has empty 'type': {schema}"
    );

    if let Some(props) = obj.get("properties").and_then(|p| p.as_object()) {
        for (prop_name, prop_schema) in props {
            assert_flat_typed_schema(prop_schema, &format!("{path}.{prop_name}"));
        }
    }
    if let Some(items) = obj.get("items") {
        assert_flat_typed_schema(items, &format!("{path}[]"));
    }
}

#[test]
fn test_role_registry_defaults_aliases_and_custom_override() {
    // Alias parsing via FromStr
    assert_eq!(
        "researcher".parse::<AgentRole>().unwrap(),
        AgentRole::Researcher
    );
    assert_eq!(
        "Researcher".parse::<AgentRole>().unwrap(),
        AgentRole::Researcher
    );
    assert_eq!(
        "fact-checker".parse::<AgentRole>().unwrap(),
        AgentRole::FactChecker
    );
    assert_eq!(
        "FactChecker".parse::<AgentRole>().unwrap(),
        AgentRole::FactChecker
    );
    assert_eq!(
        "fact_checker".parse::<AgentRole>().unwrap(),
        AgentRole::FactChecker
    );
    assert_eq!(
        "fact checker".parse::<AgentRole>().unwrap(),
        AgentRole::FactChecker
    );
    assert_eq!(
        "extractor".parse::<AgentRole>().unwrap(),
        AgentRole::Extractor
    );
    assert_eq!("analyst".parse::<AgentRole>().unwrap(), AgentRole::Analyst);
    assert_eq!(
        "reviewer".parse::<AgentRole>().unwrap(),
        AgentRole::Reviewer
    );
    assert_eq!(
        "summarizer".parse::<AgentRole>().unwrap(),
        AgentRole::Summarizer
    );
    assert_eq!(
        "  custom_role  ".parse::<AgentRole>().unwrap(),
        AgentRole::Custom("custom_role".to_string())
    );
    assert!("".parse::<AgentRole>().is_err());
    assert!("   ".parse::<AgentRole>().is_err());
    assert!("---".parse::<AgentRole>().is_err());

    assert_eq!(AgentRole::FactChecker.as_str(), "fact_checker");
    assert_eq!(AgentRole::FactChecker.to_string(), "fact_checker");

    // Empty registry
    let empty = RoleRegistry::empty();
    assert!(empty.list().is_empty());
    assert!(empty.get_by_name("researcher").is_none());
    assert!(
        empty
            .describe_for_manager()
            .contains("No specialized agent roles")
    );

    // Default registry
    let mut registry = RoleRegistry::with_defaults();
    assert_eq!(registry.list().len(), 7);
    assert_eq!(
        registry.get_by_name("data-architect").unwrap().role,
        AgentRole::DataArchitect
    );
    let data_arch = registry.get(&AgentRole::DataArchitect).unwrap();
    assert!(data_arch.allow_mcp_tools);
    assert!(!data_arch.allow_search_tools);
    assert!(!data_arch.enable_grounding);
    assert_eq!(data_arch.max_turns, Some(15));
    assert!(registry.describe_for_manager().contains("mcp_tools"));
    assert_eq!(
        registry.get_by_name("fact-checker").unwrap().role,
        AgentRole::FactChecker
    );
    assert_eq!(
        registry.get_by_name("FactChecker").unwrap().role,
        AgentRole::FactChecker
    );
    assert_eq!(
        registry.get_by_name("fact_checker").unwrap().role,
        AgentRole::FactChecker
    );
    assert!(registry.get(&AgentRole::Summarizer).is_some());
    assert!(registry.get_by_name("").is_none());

    // Register a custom role and verify separator/case-insensitive lookup
    registry.register(
        RoleSpec::new(
            AgentRole::Custom("custom_role".to_string()),
            "Custom domain specialist",
            "Handle custom domain logic.",
        )
        .with_model("custom-model-v1")
        .with_temperature(0.3),
    );
    assert_eq!(registry.list().len(), 8);
    assert_eq!(
        registry
            .get_by_name("Custom-Role")
            .unwrap()
            .model
            .as_deref(),
        Some("custom-model-v1")
    );
    assert_eq!(
        registry
            .get(&AgentRole::Custom("custom_role".to_string()))
            .unwrap()
            .temperature,
        Some(0.3)
    );

    // Override an existing built-in role cleanly without creating duplicates
    let overridden = RoleSpec::new(
        AgentRole::Researcher,
        "Overridden researcher description",
        "Custom researcher preamble",
    )
    .with_provider("qwen")
    .with_model("qwen-plus");
    let registry = registry.with_role(overridden);
    assert_eq!(registry.list().len(), 8);
    let researcher = registry.get(&AgentRole::Researcher).unwrap();
    assert_eq!(researcher.description, "Overridden researcher description");
    assert_eq!(researcher.provider.as_deref(), Some("qwen"));
    assert_eq!(researcher.model.as_deref(), Some("qwen-plus"));
    assert!(registry.describe_for_manager().contains("custom_role"));
}

#[tokio::test]
async fn test_spawn_single_parallel_concurrency_order_and_budget() {
    let mock_exec = Arc::new(MockRoleExecutor::new());
    // Out-of-order delays to verify output ordering matches input order, not completion order
    mock_exec
        .set_response(
            "task-0",
            MockRoleResponse {
                delay_ms: 80,
                result: Ok("out-0".to_string()),
                model_used: "m0".to_string(),
                provider: "local1".to_string(),
            },
        )
        .await;
    mock_exec
        .set_response(
            "task-1",
            MockRoleResponse {
                delay_ms: 15,
                result: Ok("out-1".to_string()),
                model_used: "m1".to_string(),
                provider: "local1".to_string(),
            },
        )
        .await;
    mock_exec
        .set_response(
            "task-2",
            MockRoleResponse {
                delay_ms: 60,
                result: Ok("out-2".to_string()),
                model_used: "m2".to_string(),
                provider: "local1".to_string(),
            },
        )
        .await;
    mock_exec
        .set_response(
            "task-3",
            MockRoleResponse {
                delay_ms: 5,
                result: Ok("out-3".to_string()),
                model_used: "m3".to_string(),
                provider: "local1".to_string(),
            },
        )
        .await;

    let cfg = Arc::new(AppConfig::default());
    let manager = ManagerAgent::with_config(
        cfg,
        ManagerConfig::new().with_max_spawns(5).with_max_parallel(2),
    )
    .with_executor(mock_exec.clone());

    let opts = AgentRunOptions::new();

    // 1. Single spawn
    let single = manager
        .spawn_role(
            "researcher",
            "single-task",
            Some("prior evidence".to_string()),
            &opts,
        )
        .await
        .expect("single spawn should succeed");
    assert_eq!(single.spawn_id, 1);
    assert_eq!(single.role, "researcher");
    assert!(single.success);
    assert_eq!(single.error, None);

    // 2. Parallel spawn bounded by max_parallel = 2, preserving input order
    let parallel_reqs = vec![
        RoleTaskRequest {
            role: "researcher".to_string(),
            task: "task-0".to_string(),
            context: None,
            model_override: None,
            provider_override: None,
        },
        RoleTaskRequest {
            role: "analyst".to_string(),
            task: "task-1".to_string(),
            context: None,
            model_override: None,
            provider_override: None,
        },
        RoleTaskRequest {
            role: "extractor".to_string(),
            task: "task-2".to_string(),
            context: None,
            model_override: None,
            provider_override: None,
        },
        RoleTaskRequest {
            role: "fact-checker".to_string(),
            task: "task-3".to_string(),
            context: None,
            model_override: None,
            provider_override: None,
        },
    ];

    let records = manager
        .spawn_roles_parallel(parallel_reqs, &opts)
        .await
        .expect("parallel spawns should succeed");

    assert_eq!(records.len(), 4);
    assert_eq!(records[0].task, "task-0");
    assert_eq!(records[0].output, "out-0");
    assert_eq!(records[1].task, "task-1");
    assert_eq!(records[1].output, "out-1");
    assert_eq!(records[2].task, "task-2");
    assert_eq!(records[2].output, "out-2");
    assert_eq!(records[3].task, "task-3");
    assert_eq!(records[3].output, "out-3");
    assert_eq!(records[3].role, "fact_checker");
    assert_eq!(
        mock_exec.max_observed_active(),
        2,
        "Parallel concurrency should hit and never exceed max_parallel=2"
    );

    let calls = mock_exec.calls().await;
    assert_eq!(calls[0].2.as_deref(), Some("prior evidence"));

    // 3. Atomic max_spawns enforcement across concurrent parallel batches
    let budget_exec = Arc::new(MockRoleExecutor::new());
    budget_exec
        .set_response(
            "slow-a",
            MockRoleResponse {
                delay_ms: 40,
                result: Ok("a".to_string()),
                ..Default::default()
            },
        )
        .await;
    budget_exec
        .set_response(
            "slow-b",
            MockRoleResponse {
                delay_ms: 40,
                result: Ok("b".to_string()),
                ..Default::default()
            },
        )
        .await;

    let coordinator = Arc::new(SpawnCoordinator::new(
        RoleRegistry::with_defaults(),
        budget_exec,
        AgentRunOptions::new(),
        3,
        3,
    ));

    // Requesting more than remaining fails upfront without consuming slots
    let err = coordinator
        .spawn_many_parallel(vec![
            RoleTaskRequest {
                role: "researcher".to_string(),
                task: "t1".to_string(),
                context: None,
                model_override: None,
                provider_override: None,
            };
            4
        ])
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        AgentError::BudgetExceeded {
            requested: 4,
            remaining: 3
        }
    ));
    assert_eq!(coordinator.remaining_spawns(), 3);

    // Concurrent calls requesting 2 slots each against 3 remaining: exactly 1 wins, 1 gets BudgetExceeded
    let batch1 = vec![
        RoleTaskRequest {
            role: "researcher".to_string(),
            task: "slow-a".to_string(),
            context: None,
            model_override: None,
            provider_override: None,
        },
        RoleTaskRequest {
            role: "analyst".to_string(),
            task: "slow-b".to_string(),
            context: None,
            model_override: None,
            provider_override: None,
        },
    ];
    let batch2 = batch1.clone();
    let (r1, r2) = tokio::join!(
        coordinator.spawn_many_parallel(batch1),
        coordinator.spawn_many_parallel(batch2)
    );

    let successes = [r1.is_ok(), r2.is_ok()].into_iter().filter(|b| *b).count();
    assert_eq!(successes, 1, "Only one batch of 2 can fit in budget 3");
    let failed_err = r1.err().or_else(|| r2.err()).unwrap();
    assert!(matches!(
        failed_err,
        AgentError::BudgetExceeded {
            requested: 2,
            remaining: 1
        }
    ));
    assert_eq!(coordinator.remaining_spawns(), 1);
    assert_eq!(coordinator.history_snapshot().await.len(), 2);
}

#[tokio::test]
async fn test_unknown_role_returns_role_not_found() {
    let mock_exec = Arc::new(MockRoleExecutor::new());
    let cfg = Arc::new(AppConfig::default());
    let manager = ManagerAgent::new(cfg).with_executor(mock_exec.clone());

    let err = manager
        .spawn_role("nonexistent_role", "do work", None, &AgentRunOptions::new())
        .await
        .unwrap_err();
    assert!(
        matches!(err, AgentError::RoleNotFound(ref role) if role == "nonexistent_role"),
        "Expected RoleNotFound, got: {err:?}"
    );

    // Parallel batch containing one unknown role fails before reserving slots or executing any task
    let coordinator = SpawnCoordinator::new(
        RoleRegistry::with_defaults(),
        mock_exec.clone(),
        AgentRunOptions::new(),
        4,
        2,
    );
    let batch_err = coordinator
        .spawn_many_parallel(vec![
            RoleTaskRequest {
                role: "researcher".to_string(),
                task: "valid task".to_string(),
                context: None,
                model_override: None,
                provider_override: None,
            },
            RoleTaskRequest {
                role: "ghost_agent".to_string(),
                task: "invalid role task".to_string(),
                context: None,
                model_override: None,
                provider_override: None,
            },
        ])
        .await
        .unwrap_err();
    assert!(matches!(batch_err, AgentError::RoleNotFound(ref r) if r == "ghost_agent"));
    assert_eq!(coordinator.remaining_spawns(), 4);
    assert!(mock_exec.calls().await.is_empty());
}

#[tokio::test]
async fn test_portable_tools_direct_calls_and_unredacted_error_mapping() {
    let mock_exec = Arc::new(MockRoleExecutor::new());
    let coordinator = Arc::new(SpawnCoordinator::new(
        RoleRegistry::with_defaults(),
        mock_exec,
        AgentRunOptions::new(),
        2,
        2,
    ));

    let list_tool = ListRolesTool::new(Arc::clone(&coordinator));
    let spawn_tool = SpawnRoleAgentTool::new(Arc::clone(&coordinator));
    let parallel_tool = SpawnRoleAgentsParallelTool::new(Arc::clone(&coordinator));

    // Verify Rig/Gemini flat typed JSON schemas
    assert_flat_typed_schema(&list_tool.parameters(), "list_available_roles");
    assert_flat_typed_schema(&spawn_tool.parameters(), "spawn_role_agent");
    assert_flat_typed_schema(&parallel_tool.parameters(), "spawn_role_agents_parallel");

    // 1. ListRolesTool valid call
    let list_out = list_tool.call(ListRolesArgs {}).await.unwrap();
    assert_eq!(list_out.roles.len(), 7);
    assert!(
        list_out
            .roles
            .iter()
            .any(|r| r.role == "data_architect" && r.allow_mcp_tools && !r.allow_search_tools)
    );
    assert_eq!(list_out.remaining_spawns, 2);
    assert_eq!(list_out.max_spawns, 2);
    assert!(list_out.summary.contains("researcher"));

    // 2. Empty task rejected without redaction
    let empty_err = spawn_tool
        .call(RoleTaskRequest {
            role: "researcher".to_string(),
            task: "   ".to_string(),
            context: None,
            model_override: None,
            provider_override: None,
        })
        .await
        .unwrap_err();
    let mapped_empty = spawn_tool.map_error(empty_err);
    assert_eq!(mapped_empty.kind(), ToolErrorKind::InvalidArgs);
    let empty_feedback = mapped_empty.model_feedback().unwrap();
    assert_ne!(empty_feedback, "the tool failed");
    assert!(
        empty_feedback.contains("task must not be empty"),
        "Unexpected model feedback: {empty_feedback}"
    );
    assert_eq!(coordinator.remaining_spawns(), 2);

    // 3. Unknown role mapped cleanly without redaction
    let role_err = spawn_tool
        .call(RoleTaskRequest {
            role: "unknown_bot".to_string(),
            task: "valid task".to_string(),
            context: None,
            model_override: None,
            provider_override: None,
        })
        .await
        .unwrap_err();
    let mapped_role = spawn_tool.map_error(role_err);
    assert_eq!(mapped_role.kind(), ToolErrorKind::NotFound);
    assert!(
        mapped_role
            .model_feedback()
            .unwrap()
            .contains("unknown_bot")
    );

    // 4. Valid single spawn consumes 1 slot
    let single_rec = spawn_tool
        .call(RoleTaskRequest {
            role: "researcher".to_string(),
            task: "collect primary facts".to_string(),
            context: None,
            model_override: None,
            provider_override: None,
        })
        .await
        .unwrap();
    assert!(single_rec.success);
    assert_eq!(coordinator.remaining_spawns(), 1);

    // 5. Parallel tool empty requests & empty inner task rejected cleanly
    let empty_parallel = parallel_tool
        .call(SpawnParallelArgs { requests: vec![] })
        .await
        .unwrap_err();
    let mapped_empty_parallel = parallel_tool.map_error(empty_parallel);
    assert_eq!(mapped_empty_parallel.kind(), ToolErrorKind::InvalidArgs);
    assert!(
        mapped_empty_parallel
            .model_feedback()
            .unwrap()
            .contains("at least one")
    );

    // 6. Parallel tool exceeding remaining budget (requesting 2 when 1 remains) maps without redaction
    let budget_err = parallel_tool
        .call(SpawnParallelArgs {
            requests: vec![
                RoleTaskRequest {
                    role: "analyst".to_string(),
                    task: "analyze A".to_string(),
                    context: None,
                    model_override: None,
                    provider_override: None,
                },
                RoleTaskRequest {
                    role: "reviewer".to_string(),
                    task: "review B".to_string(),
                    context: None,
                    model_override: None,
                    provider_override: None,
                },
            ],
        })
        .await
        .unwrap_err();
    let mapped_budget = parallel_tool.map_error(budget_err);
    assert_eq!(mapped_budget.kind(), ToolErrorKind::PermissionDenied);
    let budget_feedback = mapped_budget.model_feedback().unwrap();
    assert_ne!(budget_feedback, "the tool failed");
    assert!(
        budget_feedback.contains("requested 2, remaining 1"),
        "Unexpected budget feedback: {budget_feedback}"
    );

    // 7. Valid parallel spawn consuming the final slot
    let parallel_out = parallel_tool
        .call(SpawnParallelArgs {
            requests: vec![RoleTaskRequest {
                role: "summarizer".to_string(),
                task: "summarize findings".to_string(),
                context: Some(single_rec.output.clone()),
                model_override: None,
                provider_override: None,
            }],
        })
        .await
        .unwrap();
    assert_eq!(parallel_out.results.len(), 1);
    assert_eq!(parallel_out.remaining_spawns, 0);
}

#[tokio::test]
async fn test_manager_llm_end_to_end_multi_turn_tool_calling() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server_handle = tokio::spawn(async move {
        // Expect 6 HTTP requests total:
        // 1: Manager Turn 1 -> returns spawn_role_agents_parallel (researcher + analyst)
        // 2 & 3: Parallel role completions (researcher, analyst)
        // 4: Manager Turn 2 -> returns spawn_role_agent (fact_checker with context)
        // 5: Role completion (fact_checker)
        // 6: Manager Turn 3 -> returns final synthesized response
        for _ in 0..6 {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let req_json = read_http_request_body(&mut stream).await;
                let model = req_json["model"]
                    .as_str()
                    .unwrap_or("local-mgr-model")
                    .to_string();

                let body = if has_manager_spawn_tools(&req_json) {
                    let tool_msgs = count_tool_messages(&req_json);
                    let dump = messages_text_dump(&req_json);
                    match tool_msgs {
                        0 => chat_completion_tool_call_json(
                            "chatcmpl-mgr-turn1",
                            &model,
                            "call_parallel_1",
                            "spawn_role_agents_parallel",
                            json!({
                                "requests": [
                                    {
                                        "role": "researcher",
                                        "task": "Gather Berlin GDP 2024 facts"
                                    },
                                    {
                                        "role": "analyst",
                                        "task": "Analyze Berlin growth trend"
                                    }
                                ]
                            }),
                        ),
                        1 => {
                            assert!(
                                dump.contains("Research finding: Berlin GDP grew 1.8%"),
                                "Turn 2 manager should see researcher output: {dump}"
                            );
                            assert!(
                                dump.contains("Analysis: Growth led by tech sector"),
                                "Turn 2 manager should see analyst output: {dump}"
                            );
                            chat_completion_tool_call_json(
                                "chatcmpl-mgr-turn2",
                                &model,
                                "call_factcheck_2",
                                "spawn_role_agent",
                                json!({
                                    "role": "fact_checker",
                                    "task": "Verify Berlin GDP 1.8% figure",
                                    "context": "Researcher reported 1.8% growth; Analyst highlighted tech sector."
                                }),
                            )
                        }
                        2 => {
                            assert!(
                                dump.contains("Fact-check verdict: confirmed 1.8%"),
                                "Turn 3 manager should see fact_checker output: {dump}"
                            );
                            chat_completion_text_json(
                                "chatcmpl-mgr-turn3",
                                &model,
                                "Final synthesized report: Berlin GDP grew 1.8% in 2024 (verified by fact-checker), driven by the tech sector.",
                            )
                        }
                        other => panic!("Unexpected manager tool_msg count {other}: {dump}"),
                    }
                } else {
                    // Spawned role agents MUST NOT receive manager spawn tools
                    let dump = messages_text_dump(&req_json);
                    if dump.contains("Gather Berlin GDP 2024 facts") {
                        chat_completion_text_json(
                            "chatcmpl-role-researcher",
                            &model,
                            "Research finding: Berlin GDP grew 1.8% in 2024.",
                        )
                    } else if dump.contains("Analyze Berlin growth trend") {
                        chat_completion_text_json(
                            "chatcmpl-role-analyst",
                            &model,
                            "Analysis: Growth led by tech sector.",
                        )
                    } else if dump.contains("Verify Berlin GDP 1.8% figure") {
                        assert!(
                            dump.contains("Researcher reported 1.8% growth"),
                            "fact_checker should receive context from manager: {dump}"
                        );
                        chat_completion_text_json(
                            "chatcmpl-role-factchecker",
                            &model,
                            "Fact-check verdict: confirmed 1.8% via official statistics.",
                        )
                    } else {
                        panic!("Unexpected role agent request: {dump}");
                    }
                };

                write_http_response(&mut stream, "200 OK", &body).await;
            });
        }
    });

    let config = local1_test_config(format!("http://{addr}/v1"), "local-mgr-model", vec![]);
    let manager = ManagerAgent::new(config);
    let options = AgentRunOptions::new().with_provider("local1");

    let result = manager
        .run("Research and verify Berlin 2024 economic growth.", &options)
        .await
        .expect("End-to-end manager run should succeed");

    server_handle.await.unwrap();

    assert_eq!(result.manager_model, "local-mgr-model");
    assert!(result.final_response.contains("Final synthesized report"));
    assert!(result.final_response.contains("1.8%"));
    assert_eq!(result.spawned_runs.len(), 3);
    assert_eq!(result.spawned_runs[0].role, "researcher");
    assert_eq!(result.spawned_runs[0].model_used, "local-mgr-model");
    assert!(result.spawned_runs[0].success);
    assert_eq!(result.spawned_runs[1].role, "analyst");
    assert_eq!(result.spawned_runs[1].model_used, "local-mgr-model");
    assert!(result.spawned_runs[1].success);
    assert_eq!(result.spawned_runs[2].role, "fact_checker");
    assert_eq!(result.spawned_runs[2].model_used, "local-mgr-model");
    assert!(result.spawned_runs[2].success);
}

#[tokio::test]
async fn test_quota_fallback_and_shared_exhausted_model_tracker() {
    // Part A: Manager hits 429 on primary model -> falls back -> spawned roles skip exhausted primary
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let primary_hits = Arc::new(AtomicUsize::new(0));
    let fallback_hits = Arc::new(AtomicUsize::new(0));
    let primary_hits_srv = Arc::clone(&primary_hits);
    let fallback_hits_srv = Arc::clone(&fallback_hits);

    let server_a = tokio::spawn(async move {
        // Expect:
        // 1: Manager primary (429)
        // 2: Manager Turn 1 on fallback -> calls spawn_role_agent("researcher")
        // 3: Researcher on fallback (skipped primary!)
        // 4: Manager Turn 2 on fallback -> calls spawn_role_agent("analyst")
        // 5: Analyst on fallback (skipped primary!)
        // 6: Manager Turn 3 on fallback -> final response
        for _ in 0..6 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let req_json = read_http_request_body(&mut stream).await;
            let model = req_json["model"].as_str().unwrap_or("").to_string();

            if model == "quota-model-1" {
                primary_hits_srv.fetch_add(1, Ordering::SeqCst);
                let err_body = json!({
                    "error": {
                        "message": "429 Too Many Requests: quota exhausted for quota-model-1",
                        "type": "rate_limit_error",
                        "code": "rate_limit_exceeded"
                    }
                })
                .to_string();
                write_http_response(&mut stream, "429 Too Many Requests", &err_body).await;
                continue;
            }

            assert_eq!(model, "healthy-model-2");
            fallback_hits_srv.fetch_add(1, Ordering::SeqCst);

            let body = if has_manager_spawn_tools(&req_json) {
                match count_tool_messages(&req_json) {
                    0 => chat_completion_tool_call_json(
                        "chatcmpl-fb-mgr-1",
                        &model,
                        "call_res_1",
                        "spawn_role_agent",
                        json!({
                            "role": "researcher",
                            "task": "Research fallback topic"
                        }),
                    ),
                    1 => chat_completion_tool_call_json(
                        "chatcmpl-fb-mgr-2",
                        &model,
                        "call_ana_2",
                        "spawn_role_agent",
                        json!({
                            "role": "analyst",
                            "task": "Analyze fallback topic"
                        }),
                    ),
                    _ => chat_completion_text_json(
                        "chatcmpl-fb-mgr-3",
                        &model,
                        "Fallback synthesis complete",
                    ),
                }
            } else {
                let dump = messages_text_dump(&req_json);
                if dump.contains("Research fallback topic") {
                    chat_completion_text_json("chatcmpl-fb-res", &model, "researcher ok")
                } else {
                    chat_completion_text_json("chatcmpl-fb-ana", &model, "analyst ok")
                }
            };

            write_http_response(&mut stream, "200 OK", &body).await;
        }
    });

    let config_a = local1_test_config(
        format!("http://{addr}/v1"),
        "quota-model-1",
        vec!["healthy-model-2".to_string()],
    );
    let shared_tracker = ExhaustedModelTracker::new();
    let opts_a = AgentRunOptions::new()
        .with_provider("local1")
        .with_exhausted_models(shared_tracker.clone());

    let res_a = ManagerAgent::new(config_a)
        .run("Coordinate research and analysis", &opts_a)
        .await
        .expect("Manager should fall back cleanly and share ExhaustedModelTracker");

    server_a.await.unwrap();

    assert_eq!(res_a.manager_model, "healthy-model-2");
    assert_eq!(res_a.final_response, "Fallback synthesis complete");
    assert_eq!(res_a.spawned_runs.len(), 2);
    assert!(
        res_a
            .spawned_runs
            .iter()
            .all(|r| r.model_used == "healthy-model-2" && r.success)
    );
    assert_eq!(
        primary_hits.load(Ordering::SeqCst),
        1,
        "Exhausted primary model must be hit only once and skipped by all spawned role agents"
    );
    assert_eq!(fallback_hits.load(Ordering::SeqCst), 5);
    assert!(shared_tracker.is_exhausted("quota-model-1"));

    // Part B: Role agent hits 429 first -> shared tracker skips exhausted model on next role spawn
    let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_b = listener_b.local_addr().unwrap();
    let role_429_hits = Arc::new(AtomicUsize::new(0));
    let role_429_hits_srv = Arc::clone(&role_429_hits);

    let server_b = tokio::spawn(async move {
        // Expect:
        // 1: Manager Turn 1 (mgr-ok) -> spawns researcher
        // 2: Researcher on role-429 -> 429
        // 3: Researcher on role-ok -> 200
        // 4: Manager Turn 2 (mgr-ok) -> spawns analyst
        // 5: Analyst directly on role-ok (skips role-429!) -> 200
        // 6: Manager Turn 3 (mgr-ok) -> final response
        for _ in 0..6 {
            let (mut stream, _) = listener_b.accept().await.unwrap();
            let req_json = read_http_request_body(&mut stream).await;
            let model = req_json["model"].as_str().unwrap_or("").to_string();

            if model == "role-429" {
                role_429_hits_srv.fetch_add(1, Ordering::SeqCst);
                let err_body = json!({
                    "error": {
                        "message": "429 Too Many Requests: role-429 exhausted",
                        "type": "rate_limit_error"
                    }
                })
                .to_string();
                write_http_response(&mut stream, "429 Too Many Requests", &err_body).await;
                continue;
            }

            let body = if has_manager_spawn_tools(&req_json) {
                match count_tool_messages(&req_json) {
                    0 => chat_completion_tool_call_json(
                        "chatcmpl-b-mgr-1",
                        &model,
                        "call_b_1",
                        "spawn_role_agent",
                        json!({"role": "researcher", "task": "step 1"}),
                    ),
                    1 => chat_completion_tool_call_json(
                        "chatcmpl-b-mgr-2",
                        &model,
                        "call_b_2",
                        "spawn_role_agent",
                        json!({"role": "analyst", "task": "step 2"}),
                    ),
                    _ => chat_completion_text_json("chatcmpl-b-mgr-3", &model, "role fallback ok"),
                }
            } else {
                chat_completion_text_json("chatcmpl-b-role", &model, "role output")
            };
            write_http_response(&mut stream, "200 OK", &body).await;
        }
    });

    let role_registry = RoleRegistry::empty()
        .with_role(
            RoleSpec::new(AgentRole::Researcher, "Researcher", "Researcher preamble")
                .with_model("role-429"),
        )
        .with_role(
            RoleSpec::new(AgentRole::Analyst, "Analyst", "Analyst preamble").with_model("role-429"),
        );

    let config_b = local1_test_config(
        format!("http://{addr_b}/v1"),
        "mgr-ok",
        vec!["role-ok".to_string()],
    );
    let tracker_b = ExhaustedModelTracker::new();
    let manager_b =
        ManagerAgent::with_config(config_b, ManagerConfig::new().with_roles(role_registry));
    let opts_b = AgentRunOptions::new()
        .with_provider("local1")
        .with_exhausted_models(tracker_b.clone());

    let res_b = manager_b
        .run("Run sequential roles with role-level 429 fallback", &opts_b)
        .await
        .expect("Role-level 429 fallback should succeed");

    server_b.await.unwrap();

    assert_eq!(res_b.manager_model, "mgr-ok");
    assert_eq!(res_b.spawned_runs.len(), 2);
    assert_eq!(res_b.spawned_runs[0].model_used, "role-ok");
    assert_eq!(res_b.spawned_runs[1].model_used, "role-ok");
    assert_eq!(
        role_429_hits.load(Ordering::SeqCst),
        1,
        "Second role spawn must skip role-429 already marked exhausted by first role"
    );
    assert!(tracker_b.is_exhausted("role-429"));
}

#[tokio::test]
async fn test_run_for_table_extraction_end_to_end() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        // 1: Manager Turn 1 -> calls spawn_role_agent("extractor")
        // 2: Extractor role completion
        // 3: Manager Turn 2 -> returns strict JSON array
        for _ in 0..3 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let req_json = read_http_request_body(&mut stream).await;
            let model = req_json["model"]
                .as_str()
                .unwrap_or("extract-model")
                .to_string();

            let body = if has_manager_spawn_tools(&req_json) {
                let dump = messages_text_dump(&req_json);
                assert!(
                    dump.contains("STRICT SCHEMA CONFORMANCE REQUIRED FOR TABLE 'incident_source'"),
                    "Manager objective should include schema prompt section: {dump}"
                );
                match count_tool_messages(&req_json) {
                    0 => chat_completion_tool_call_json(
                        "chatcmpl-ext-mgr-1",
                        &model,
                        "call_ext_1",
                        "spawn_role_agent",
                        json!({
                            "role": "extractor",
                            "task": "Extract incident_source rows for Berlin Feb 2000"
                        }),
                    ),
                    _ => chat_completion_text_json(
                        "chatcmpl-ext-mgr-2",
                        &model,
                        r#"[{"url":"https://news.example.de/berlin-2000","discovery_query":"Berlin Feb 2000","incident_date":"2000-02-15","raw_text":"Verified incident summary in Berlin.","status":"Pending"}]"#,
                    ),
                }
            } else {
                chat_completion_text_json(
                    "chatcmpl-ext-role",
                    &model,
                    "Extracted candidate row: Berlin 2000-02-15 at https://news.example.de/berlin-2000",
                )
            };

            write_http_response(&mut stream, "200 OK", &body).await;
        }
    });

    let config = local1_test_config(format!("http://{addr}/v1"), "extract-model", vec![]);
    let manager = ManagerAgent::new(config);
    let fields = vec![
        "url (TYPE string)".to_string(),
        "discovery_query (TYPE string)".to_string(),
        "incident_date (TYPE datetime)".to_string(),
        "raw_text (TYPE string)".to_string(),
        "status (TYPE string DEFAULT 'Pending')".to_string(),
    ];

    let (records, run_result): (Vec<serde_json::Value>, _) = manager
        .run_for_table_extraction(
            "incident_source",
            "Find verified February 2000 Berlin incidents",
            &fields,
            &AgentRunOptions::new().with_provider("local1"),
        )
        .await
        .expect("run_for_table_extraction should succeed");

    server.await.unwrap();

    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0]["url"],
        json!("https://news.example.de/berlin-2000")
    );
    assert_eq!(records[0]["incident_date"], json!("2000-02-15"));
    assert_eq!(records[0]["status"], json!("Pending"));
    assert_eq!(run_result.spawned_runs.len(), 1);
    assert_eq!(run_result.spawned_runs[0].role, "extractor");

    // Verify RoleExecutionRecord serialization roundtrip
    let serialized = serde_json::to_string(&run_result).unwrap();
    let roundtrip: serde_json::Value = serde_json::from_str(&serialized).unwrap();
    assert_eq!(roundtrip["spawned_runs"][0]["role"], "extractor");
    let _rec_check: RoleExecutionRecord = run_result.spawned_runs[0].clone();
}

#[tokio::test]
async fn test_qwen_manager_disables_native_search_and_clamps_max_turns() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        // 1: Qwen Manager Turn 1 -> calls spawn_role_agent("analyst")
        // 2: Analyst completion
        // 3: Qwen Manager Turn 2 -> final response
        for _ in 0..3 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let req_json = read_http_request_body(&mut stream).await;
            let model = req_json["model"]
                .as_str()
                .unwrap_or("qwen3.7-flash")
                .to_string();

            assert_eq!(
                req_json.get("enable_thinking"),
                Some(&json!(false)),
                "Expected enable_thinking:false on Qwen wire request: {req_json}"
            );

            let body = if has_manager_spawn_tools(&req_json) {
                assert!(
                    req_json.get("enable_search").is_none(),
                    "Manager with Rig tools must NOT send enable_search: {req_json}"
                );
                match count_tool_messages(&req_json) {
                    0 => chat_completion_tool_call_json(
                        "chatcmpl-qwen-1",
                        &model,
                        "call_qwen_analyst",
                        "spawn_role_agent",
                        json!({
                            "role": "analyst",
                            "task": "Analyze Qwen wire behavior"
                        }),
                    ),
                    _ => chat_completion_text_json(
                        "chatcmpl-qwen-2",
                        &model,
                        "Qwen manager verified successfully",
                    ),
                }
            } else {
                chat_completion_text_json("chatcmpl-qwen-role", &model, "Analyst check passed")
            };

            write_http_response(&mut stream, "200 OK", &body).await;
        }
    });

    let config = Arc::new(AppConfig {
        provider: ModelProvider::Qwen,
        qwen_api_key: "mock-qwen-key".to_string(),
        qwen_base_url: format!("http://{addr}/v1"),
        model: "qwen3.7-flash".to_string(),
        qwen_model: "qwen3.7-flash".to_string(),
        ..AppConfig::default()
    });

    // Deliberately pass max_manager_turns(1) and enable_grounding(true) to confirm clamping >= 2
    // and disabling native search on manager when Rig tools are attached.
    let manager = ManagerAgent::with_config(config, ManagerConfig::new().with_max_manager_turns(1));
    let opts = AgentRunOptions::new()
        .with_provider("qwen")
        .with_enable_grounding(true);

    let res = manager
        .run("Verify Qwen manager tool loop", &opts)
        .await
        .expect("Qwen manager run should succeed even with max_manager_turns(1) clamped to 2");

    server.await.unwrap();

    assert_eq!(res.final_response, "Qwen manager verified successfully");
    assert_eq!(res.spawned_runs.len(), 1);
    assert_eq!(res.spawned_runs[0].role, "analyst");
}

#[tokio::test]
async fn test_parallel_partial_failure_records_outcomes_and_take_history() {
    let mock_exec = Arc::new(MockRoleExecutor::new());
    mock_exec
        .set_response(
            "ok-task",
            MockRoleResponse {
                delay_ms: 10,
                result: Ok("ok-result".to_string()),
                ..Default::default()
            },
        )
        .await;
    mock_exec
        .set_response(
            "fail-task",
            MockRoleResponse {
                delay_ms: 5,
                result: Err("upstream failure".to_string()),
                ..Default::default()
            },
        )
        .await;

    let coordinator = SpawnCoordinator::new(
        RoleRegistry::with_defaults(),
        mock_exec,
        AgentRunOptions::new(),
        4,
        2,
    );

    let records = coordinator
        .spawn_many_parallel(vec![
            RoleTaskRequest {
                role: "researcher".to_string(),
                task: "ok-task".to_string(),
                context: None,
                model_override: None,
                provider_override: None,
            },
            RoleTaskRequest {
                role: "analyst".to_string(),
                task: "fail-task".to_string(),
                context: None,
                model_override: None,
                provider_override: None,
            },
        ])
        .await
        .expect("spawn_many_parallel returns per-task records including failures");

    assert_eq!(records.len(), 2);
    assert!(records[0].success);
    assert_eq!(records[0].output, "ok-result");
    assert_eq!(records[0].error, None);

    assert!(!records[1].success);
    assert!(records[1].output.is_empty());
    assert!(
        records[1]
            .error
            .as_deref()
            .unwrap()
            .contains("upstream failure")
    );

    assert_eq!(coordinator.history_snapshot().await.len(), 2);
    let drained = coordinator.take_history().await;
    assert_eq!(drained.len(), 2);
    assert!(coordinator.history_snapshot().await.is_empty());
}
