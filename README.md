# AI SurrealDB Table Populator & Research Agent Microservice

[![Rust](https://img.shields.io/badge/Rust-2024_Edition-orange.svg)](https://www.rust-lang.org/)
[![Tonic](https://img.shields.io/badge/gRPC-Tonic_0.14-blue.svg)](https://github.com/hyperium/tonic)
[![SurrealDB](https://img.shields.io/badge/SurrealDB-v3.2.4-ff0055.svg)](https://surrealdb.com/)
[![Google Gemini](https://img.shields.io/badge/Google_Gemini-3.7--flash-4285F4.svg)](https://ai.google.dev/)
[![Alibaba Qwen](https://img.shields.io/badge/Alibaba_Qwen-DashScope-6C5CE7.svg)](https://dashscope.aliyun.com/)
[![Exa.ai](https://img.shields.io/badge/Exa.ai-Web_Research-00C49F.svg)](https://exa.ai/)
[![Octen.ai](https://img.shields.io/badge/Octen.ai-Web_Research-FF6B35.svg)](https://octen.ai/)
[![S3 Storage](https://img.shields.io/badge/AWS_S3-MinIO_Compatible-563D7C.svg)](https://aws.amazon.com/s3/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

An intelligent, production-ready ETL and autonomous research agent microservice that extracts factual, structured datasets from natural language prompts, web search engines, or document archives, and populates [SurrealDB](https://surrealdb.com/) tables.

Powered by **Rig**, **Tonic gRPC**, and multi-provider LLM backends ([Google Gemini 3+](https://ai.google.dev/), [Alibaba DashScope / Qwen](https://dashscope.aliyun.com/), and OpenAI-compatible local models), the service supports **autonomous goal-driven multi-round research** (`RunAutonomousResearch*`, `VerifyResearchEntries`) backed by staging/checkpoint tables and append-only verification date history, a **DB-backed Research Topic Registry & incremental update jobs** (`_autonomous_research_topics`, `Upsert/List/Get/DeleteResearchTopic`, `RunResearchTopicUpdate`), configurable external search tools via `tool_search` (`exa`, `octen`, `both`, or `none`) — equipping **Exa.ai** (`exa_search`, `exa_get_contents`) and/or **Octen.ai** (`octen_search`, `octen_extract`) — **keyless scientific literature search** (`alphaXiv`, `OpenAlex`, `bioRxiv`, `PubMed`), **MCP client integration** (`streamable_http` / `stdio`), **DB-backed agent skills** (`_agent_skills`), native Google Search / Qwen search grounding, **S3 document attachments** (CSV, JSON, PDF), **automated fact-checking**, **time-series interval stepping**, strict gRPC security middleware (OAuth 2.0 & Basic Auth), and dynamic secret resolution via **OpenBao / HashiCorp Vault**.

---

## Architecture Overview

```mermaid
flowchart TD
    subgraph Clients["Clients & Tooling"]
        CLI["CLI: grpc_client"]
        CURL["grpcurl / Postman"]
        SDK["Custom gRPC Client"]
    end

    subgraph AuthLayer["tonic-middleware Security Layer"]
        MW["RequestInterceptorLayer"]
        BasicAuth["Admin Basic Auth Validator<br/>(base64 admin:password)"]
        OAuth["OAuth 2.0 Bearer Validator<br/>(JWKS / PEM / HMAC)"]
    end

    subgraph CoreService["Tonic gRPC Server (TablePopulatorService)"]
        PopService["TablePopulatorService<br/>- PopulateTable / Exa / Octen<br/>- RunManagerAgent (ManagerAgent)<br/>- RunAutonomousResearch / Stream / Status<br/>- VerifyResearchEntries<br/>- Research Topics & Incremental Updates<br/>- Skills & Research Ledger<br/>- Intervals & Fact-Checking (Batch/Stream)<br/>- Schema Introspection & SurrealQL"]
        Reflection["gRPC Server Reflection (v1 & v1alpha)"]
    end

    subgraph AgentRuntime["Refactored Agent Runtime (src/agents/)"]
        Autonomous["AutonomousResearchEngine<br/>(goal_planner, occurrence_discoverer,<br/>credibility_evaluator, case_enricher,<br/>record_verifier, goal_judge)"]
        Manager["ManagerAgent<br/>(list_available_roles, spawn_role_agent,<br/>spawn_role_agents_parallel, read_spawn_output)"]
        SpecializedAgents["Specialized Role Sub-Agents & Single Agents<br/>(researcher, fact_checker, extractor, analyst,<br/>reviewer, summarizer, data_architect, custom)"]
        SharedRuntime["Shared Runtime & EvidenceLedger<br/>(Provider Dispatch, ExhaustedModelTracker,<br/>Citation Verification, Exa/Octen/Paper/MCP Tools)"]
    end

    subgraph LLMProviders["Multi-Model LLM Providers"]
        Gemini["Google Gemini 3+<br/>(gemini-3.7-flash, gemini-3.5-flash-lite)"]
        Qwen["Alibaba Qwen / DashScope<br/>(qwen-plus, qwen-turbo, qwen-max)"]
        LocalLLM["Company-Hosted Local LLMs<br/>(vLLM, Ollama, LiteLLM via local1/local2)"]
    end

    subgraph ResearchTools["Web Research, Literature, MCP & Document Grounding"]
        ExaSearch["Exa.ai Search (/search)<br/>(Date filters, domains, text & highlights)"]
        ExaContents["Exa.ai Contents (/contents)<br/>(Full document text retrieval)"]
        OctenSearch["Octen.ai Search (/search)<br/>(Time/domain filters, highlights & content)"]
        OctenExtract["Octen.ai Extract (/extract)<br/>(Structured page extraction & markdown)"]
        Literature["Scientific Literature (keyless)<br/>(alphaXiv, OpenAlex, bioRxiv, PubMed)"]
        McpServers["MCP Servers (solid-api via HTTP/stdio)<br/>(Schema, CRUD & query tools)"]
        GoogleGround["Native Provider Search<br/>(Gemini google_search / Qwen enable_search)"]
        S3Storage["S3 Storage (AWS S3, MinIO, Ceph)<br/>(PDF, CSV, text attachments)"]
    end

    subgraph StorageSecrets["Data & Secret Infrastructure"]
        SurrealDB[("SurrealDB (mem:// or ws://)<br/>(Result, *_candidates, *_goal_state,<br/>_autonomous_research_topics, _agent_skills,<br/>_research_runs, _research_dead_ends)")]
        Vault["OpenBao / HashiCorp Vault<br/>(Secret Resolution & Lease Auto-Renew)"]
    end

    CLI -->|Authorization Metadata| MW
    CURL -->|Authorization Metadata| MW
    SDK -->|Authorization Metadata| MW

    MW --> BasicAuth
    MW --> OAuth

    BasicAuth -->|Authenticated Identity| PopService
    OAuth -->|Authenticated Identity| PopService
    BasicAuth -->|Authenticated Identity| Reflection
    OAuth -->|Authenticated Identity| Reflection

    PopService -->|Closed-Loop Goal Runs & Updates| Autonomous
    PopService -->|Orchestrate / Extract / Verify| Manager
    PopService -->|Single-Agent Dispatch| SpecializedAgents
    Autonomous --> SharedRuntime
    Manager -->|Bounded Parallel Spawns| SpecializedAgents
    Manager --> SharedRuntime
    SpecializedAgents --> SharedRuntime
    SharedRuntime -->|LLM Calls| Gemini
    SharedRuntime -->|LLM Calls| Qwen
    SharedRuntime -->|LLM Calls| LocalLLM

    Gemini & Qwen -.->|tool_search=none| GoogleGround
    Gemini & Qwen & LocalLLM <-->|tool_search: exa / both| ExaSearch
    Gemini & Qwen & LocalLLM <-->|tool_search: octen / both| OctenSearch
    Gemini & Qwen & LocalLLM <-->|tool_search: exa / both| ExaContents
    Gemini & Qwen & LocalLLM <-->|tool_search: octen / both| OctenExtract
    Gemini & Qwen & LocalLLM <-->|enable_literature=true| Literature
    SpecializedAgents <-->|data_architect / MCP| McpServers
    PopService <-->|Fetch Documents| S3Storage

    PopService -->|Introspect, Stage, Persist & Watermark| SurrealDB
    Autonomous -->|Stage, Checkpoint & Promote| SurrealDB
    PopService -.->|Fetch & Renew Secrets| Vault
```

### Agent & Database Module Architecture (`src/agents/`, `src/db/`)

All LLM prompt execution, structured extraction, investigative fact-checking, evidence verification, autonomous goal-driven research, search/literature/MCP tools, hierarchical orchestration, and persistence are consolidated under `src/agents/` and `src/db/`:

| Module | Responsibility |
| :--- | :--- |
| `src/agents/error.rs` | Unified `Send + Sync + 'static` `AgentError` enum (`Config`, `UnsupportedModel`, `InvalidThinkingLevel`, `Provider`, `QuotaOrRateLimit`, `JsonParse`, `Tool`, `RoleNotFound`, `BudgetExceeded`, `Timeout`, `Execution`). |
| `src/agents/runtime.rs` | Shared provider clients (`build_gemini_client`, `build_qwen_client`, `build_local_client`), `AgentRunOptions`, `ExhaustedModelTracker`, quota/rate-limit detection, JSON response parsing, and `execute_agent_prompt_with_fallbacks`. |
| `src/agents/evidence.rs` | `EvidenceLedger` canonical URL/paper-ID tracking and deterministic filtering of unobserved citation URLs across `sources`, `source_urls`, `url`, and `source_url`. |
| `src/agents/schema.rs` | SurrealDB schema prompt formatting (`build_schema_prompt_section`), field parsing (`parse_field_info`), semantic hints (including verification and topic-agnostic fields), and example synthesis. |
| `src/agents/extractor.rs` | `TableExtractorAgent` and backwards-compatible `extract_table_data*` entry points. |
| `src/agents/fact_checker.rs` | `FactCheckerAgent`, `FactCheckOutcome`, `RecordVerificationOutcome`, `verify_record`, shared `normalize_verification_verdict` / `clamp_credibility_score` / `parse_credibility_score` helpers, and `fact_check_record*` entry points. |
| `src/agents/autonomous/{mod,types,topics,engine}.rs` | `AutonomousResearchEngine`, request/DB-driven `TopicProfile` (`resolve_topic_profile_from_inputs`, zero hardcoded domain presets), `build_autonomous_role_registry`, `AutonomousGoalConfig`, `TopicUpdateConfig`, and `VerifyEntriesConfig`. |
| `src/agents/prompt.rs` & `prompt_typed.rs` | Standalone unstructured and typed (`GdpRecord`, `Homecides`) agents built on the shared runtime. |
| `src/agents/tools/{mod,exa,octen,literature,mcp}.rs` | `SearchToolsSelection`, `ResolvedSearchTools`, `ExaSearchTool`, `ExaContentsTool`, `OctenSearchTool`, `OctenExtractTool`, `PaperDiscoverTool`, `PaperReadTool`, `StreamableHttpMcpClient`, `StdioMcpClient`, and `build_agent_with_tools`. |
| `src/agents/manager/{mod,roles,spawn_tool,orchestrator,ledger_tools,skill_tools}.rs` | `ManagerAgent`, `ManagerConfig`, `RoleRegistry`, `RoleSpec`, `SpawnCoordinator`, and Rig `PortableTool` orchestration tools (`list_available_roles`, `spawn_role_agent`, `spawn_role_agents_parallel`, `read_spawn_output`, `query_research_ledger`, `record_research_dead_end`, `list_skills`, `read_skill`). |
| `src/db/{autonomous_research,research_ledger,skills}.rs` | `ResearchTopicRecord` CRUD & monotonic watermarks (`_autonomous_research_topics`), staging/goal-state persistence, result promotion & append-only verification history, incremental update date-window computation, research ledger (`_research_runs`, `_research_dead_ends`), and skills storage (`_agent_skills`). |

---

## Core Features

- **Multi-Model LLM Provider Abstraction**:
  - **Google Gemini**: Full support for Gemini 3+ models (`gemini-3.7-flash`, `gemini-3.8-flash`, `gemini-3.5-flash-lite`) with configurable reasoning/thinking levels (`minimal`, `low`, `medium`, `high`) and native Google Search grounding.
  - **Alibaba Qwen / DashScope**: OpenAI-compatible integration with `qwen-plus`, `qwen-turbo`, `qwen-max`, regional/coding endpoints (`qwen_base_url`), and native `enable_search` grounding when external search tools are disabled.
  - **Company-Hosted Local LLMs**: Direct routing to internal OpenAI-compatible endpoints (`local1`, `local2`) supporting vLLM, Ollama, TGI, or LiteLLM.
  - **Automatic Quota & Rate-Limit Model Fallback (`fallback_models` / `fall_back_models`)**: Configure an ordered fallback model list in `config.toml` (top-level `fallback_models`, `[qwen].fallback_models`, `[local1]` / `[local2]`), via environment variables (`FALLBACK_MODELS`, `QWEN_FALLBACK_MODELS`), via `grpc_client` (`--fallback-models`), or per gRPC request (`repeated string fallback_models`). When a model hits its quota or rate limit (e.g., Qwen free-tier quota exhaustion / HTTP `429`), the agent automatically falls back through the chain in order; in multi-step `PopulateTableInterval*` and `FactCheckEntries*` requests, exhausted models are remembered so subsequent steps start with the next non-exhausted model.
- **External Web Research Tools (`tool_search`: Exa.ai & Octen.ai)**:
  - Unified `tool_search` selection across `config.toml`, `TOOL_SEARCH` / `APP_TOOL_SEARCH` env vars, `grpc_client` CLI, and gRPC requests:
    - `"exa"` (aliases: `"exa.ai"`, `"exa_ai"`, `"exa-ai"`): equips `exa_search` and `exa_get_contents`.
    - `"octen"` (aliases: `"octen.ai"`, `"octen_ai"`, `"octen-ai"`): equips `octen_search` and `octen_extract`.
    - `"both"` (aliases: `"all"`, `"exa,octen"`, `"octen,exa"`, `"exa+octen"`, `"octen+exa"`): equips all four research tools simultaneously.
    - `"none"` (default; aliases: `""`, `"off"`, `"false"`, `"disabled"`): disables external search tools and falls back to native provider search (`google_search` / `enable_search`) when `enable_grounding` is enabled.
  - **Exa.ai Tools**: `exa_search` (`POST /search` with date/domain filtering, category filter, text excerpts, and highlights) and `exa_get_contents` (`POST /contents` for full article text retrieval). Convenience RPCs: `PopulateTableExa`, `PopulateTableIntervalExa`, and `PopulateTableIntervalExaStream`.
  - **Octen.ai Tools**: `octen_search` (`POST /search` with `count` 1–25, `start_time`, `end_time`, `time_range`, `include_domains`, `exclude_domains`, highlights, and full content) and `octen_extract` (`POST /extract` with `urls`, `mode`, `format`, and optional `query`). Convenience RPCs: `PopulateTableOcten`, `PopulateTableIntervalOcten`, and `PopulateTableIntervalOctenStream`.
  - **Multi-turn agent budget & concurrent tool execution**: `default_max_turns = 10` across Gemini, Qwen, `local1`, and `local2`; Rig executes multiple tool calls emitted within the same LLM turn concurrently up to `research.tool_concurrency` (default `4`, overridable via `AGENT_TOOL_CONCURRENCY`); whenever Exa or Octen tools are enabled, native `google_search` / `enable_search` is automatically disabled to avoid provider tool conflicts.
  - Flexible API key & base URL resolution: `config.toml` (`exa_api_key` / `[exa]`, `octen_api_key` / `[octen]`), environment variables (`EXA_API_KEY`, `OCTEN_API_KEY`, `OCTEN_BASE_URL`), OpenBao/Vault (`exa_api_key`, `octen_api_key`), or per-request gRPC overrides (`tool_search`, `tool_search_api_key`, `exa_api_key`, `enable_exa`, `octen_api_key`, `enable_octen`).
- **Hierarchical Multi-Agent Orchestration (`ManagerAgent` & Role-Spawning Sub-Agents)**:
  - `ManagerAgent` decomposes complex objectives across specialized sub-agents using Rig `PortableTool`s (`list_available_roles`, `spawn_role_agent`, `spawn_role_agents_parallel`) via the `RunManagerAgent` gRPC RPC or `grpc_client --manager`.
  - **7 Built-in Specialized Roles** (`RoleRegistry::with_defaults()`):
    - `researcher`: Discovers primary sources and gathers factual evidence (search tools & grounding enabled).
    - `fact_checker`: Independently verifies factual claims, dates, entities, and source URLs (search tools & grounding enabled).
    - `extractor`: Maps unstructured findings into strict schema-conforming structured JSON records (search tools & grounding enabled).
    - `analyst`: Compares evidence across sources, identifies anomalies/patterns, and reasons over findings.
    - `reviewer`: Audits drafts for accuracy, completeness, and schema compliance.
    - `summarizer`: Synthesizes verified multi-agent outputs into a concise final deliverable.
    - `data_architect`: Connects to `solid-api`'s MCP server (`allow_mcp_tools: true`, `allow_search_tools: false`, `enable_grounding: false`, `max_turns: 15`) to create dedicated SurrealDB databases, define `SCHEMAFULL` tables/fields/indexes, persist researched records, and verify row counts.
  - **MCP Client Integration (`streamable_http` & `stdio`)**: Connects to external MCP tool servers such as `solid-api` (`[mcp.servers.solid_api]`, `SOLID_API_MCP_*` env vars, or `RunManagerAgentRequest` flags `--enable-mcp`, `--mcp-url`, `--target-database`), keeping sessions alive across sub-agent spawns and gating MCP tools exclusively to roles with `allow_mcp_tools: true`.
  - **Custom Roles & Role Filtering**: Register custom `AgentRoleSpec` definitions (per-role `provider`, `model`, `temperature`, `thinking_level`, `enable_grounding`, `allow_search_tools`, `max_turns`) and restrict the active role set via `enabled_roles` (`--roles`).
  - **Parallel Execution, Spawn Budgets & Concurrency Controls**: `SpawnCoordinator` enforces an atomic `max_spawns` budget (default `8`), bounds concurrent sub-agents with a Tokio `Semaphore` (`max_parallel`, default `4`), configures Rig's `tool_concurrency` to `max_parallel` so multiple `spawn_role_agent` calls emitted in one turn execute concurrently, caps orchestrator turns (`max_manager_turns`, default `12`, clamped `>= 2`), prevents recursive sub-agent spawning, and shares one `ExhaustedModelTracker` across the manager and all spawned sub-agents.
  - **Dual Execution Modes**: Run free-form analytical/research objectives, or pass `table_name` (with optional `define_table_sql` and `omit_fields`) to extract, sanitize, and persist structured records directly into SurrealDB via `ManagerAgent::run_for_table_extraction`.
- **Autonomous Goal-Driven Multi-Round Research, DB Topic Registry & Incremental Updates**:
  - Qoder-style closed-loop engine (`plan -> parallel discover -> deduplicate -> evaluate -> enrich -> verify -> promote -> fresh-eyes judge / expand_slices`) exposed via `RunAutonomousResearch`, streaming `RunAutonomousResearchStream`, `GetAutonomousResearchStatus`, and standalone/periodic `VerifyResearchEntries`.
  - **3-Table SurrealDB Architecture**: Uses staging `candidates_table` (`<result_table>_candidates`), checkpoint `state_table` (`<result_table>_goal_state`) for timeout recovery & `resume_goal_id`, and verified `result_table` with append-only verification history (`verification_status`, `last_verified_at`, `verification_dates`, `verification_count`, `credibility_score`, `dedup_key`, `verifications`).
  - **100% Request- & DB-Driven Topic Registry**: Zero hardcoded domain presets in server code — topic slugs, discovery guidance, evaluation criteria, enrichment objectives, and schemas come from requests and persist in `_autonomous_research_topics` (or custom `topics_table`) via `Upsert/List/Get/DeleteResearchTopic`.
  - **Incremental Update Jobs (`RunResearchTopicUpdate`)**: Tracks a monotonic `last_covered_date` watermark per topic (updated only on `converged` runs) and updates single, selected, or all enabled topics over `[start_date, target_end_date]` with optional `overlap_days`, `force_rerun`, and per-topic failure isolation.
- **Automated Investigative Fact-Checking**:
  - `FactCheckEntries` and server-streaming `FactCheckEntriesStream` audit existing database records (filtered by `record_ids`, `start_date`/`end_date` on `incident_date` or `fetched_at` via `date_field`, `status_filter`, and `limit`) against real-time web sources.
  - Supports native grounding as well as `tool_search` (`exa`, `octen`, `both`, `none`), `tool_search_api_key`, `exa_api_key`/`enable_exa`, and `octen_api_key`/`enable_octen`.
  - Generates verdicts (`confirmed`, `disputed`, `unverifiable`), explanations, and source links, automatically updating SurrealDB record statuses (`Checked` or `Discarded_Irrelevant`) unless `update_db_status = false`.
- **S3 Document Attachments & Multimodal Extraction**:
  - Ingests documents by S3 URI (e.g. `s3://my-bucket/reports/2026.csv`) or bare object keys using named connection profiles (`[s3.<name>]`, e.g. AWS S3, MinIO, Ceph, Wasabi).
  - Handles multimodal PDFs (base64 document blocks) and UTF-8 text documents without hallucinating external facts.
- **Bounded Multi-Threaded Execution, Connection Pooling & Kubernetes Keepalives**:
  - Explicit multi-thread Tokio runtime in `grpc_server` (`[grpc].worker_threads` / `GRPC_WORKER_THREADS` / `TOKIO_WORKER_THREADS`), defaulting to `available_parallelism().max(4)` so CPU-limited Docker/Kubernetes pods still schedule concurrent async I/O across at least 4 worker threads, and logging active worker threads & concurrency defaults at startup.
  - Configurable HTTP/2 & TCP keepalives on both Tonic server and `grpc_client` (`http2_keepalive_interval_secs`, `http2_keepalive_timeout_secs`, `tcp_keepalive_secs`, adaptive HTTP/2 flow-control windows) for reliable long-running RPCs behind Kubernetes services/proxies.
  - Shared per-server `reqwest::Client` pools for LLM calls and external search/literature tools, cached authenticated `AppDb` connections per `(namespace, database)` override, concurrent S3 downloads (`fetch_s3_documents`, up to 4 in flight), concurrent multi-server MCP connections, and multiplexed `StdioMcpClient` JSON-RPC framing by request `id`.
- **Time-Series Interval Stepping & Fact-Checking (Bounded Parallel, Batch & Streaming)**:
  - Executes date-range extraction queries (`daily`, `weekly`, `monthly`, or `yearly`) concurrently up to `max_parallel` (default `research.interval_max_parallel = 4`; set `1` for strict sequential stepping) via `PopulateTableInterval` (ordered response) or live `PopulateTableIntervalStream` (emits steps as they complete and aborts remaining tasks on disconnect).
  - Executes `FactCheckEntries` (ordered response) and `FactCheckEntriesStream` concurrently up to `max_parallel` (default `research.fact_check_max_parallel = 4`).
- **SurrealDB Schema Introspection & Strict Field Conformance**:
  - Introspects table column definitions (`SCHEMAFULL` / `SCHEMALESS`) to sanitize and map LLM JSON outputs directly to database fields, storing the initiating prompt as the table's `COMMENT` for data provenance.
- **Omit Fields Support**:
  - Exclude autogenerated or foreign key fields (e.g. `status DEFAULT 'Pending'`, `fetched_at DEFAULT time::now()`, `crime_id`) from prompt schemas so SurrealDB applies defaults without model interference.
- **gRPC Security Middleware (`tonic-middleware`)**:
  - Uniform authentication across all application RPCs and gRPC reflection endpoints.
  - **OAuth 2.0 Bearer Tokens**: Validates JWTs via remote OIDC/OAuth2 JWKS endpoints (Keycloak, Auth0, Google), PEM public keys (RSA/EC), or HMAC shared secrets.
  - **Admin Basic Auth**: Authenticates administrative callers using `Basic <base64>` credentials.
- **OpenBao / HashiCorp Vault Secret Management**:
  - Authenticates via **AppRole (`role_id` + `secret_id`)** as the primary method (with static `token` strictly as a fallback when AppRole credentials are not configured), resolves secrets at startup, and runs a background token renewer that automatically extends lease durations before expiration.
- **Dual Storage Modes**:
  - Operates on an embedded in-memory database (`mem://`) for testing, or remote SurrealDB clusters (`ws://`, `wss://`, `http://`, `https://`).

---

## Prerequisites

- **Rust**: Toolchain 1.85+ (Rust 2024 edition compatible)
- **Protobuf Compiler**: Handled automatically via `protoc-bin-vendored` in `build.rs`
- **LLM API Keys**:
  - [Google AI Studio API Key](https://aistudio.google.com/) (for Gemini)
  - [Alibaba DashScope API Key](https://dashscope.aliyun.com/) (for Qwen)
- *(Optional)* **Exa.ai API Key**: Obtainable from [Exa.ai](https://exa.ai/) for Exa web research tools
- *(Optional)* **Octen.ai API Key**: Obtainable from [Octen.ai](https://octen.ai/) for Octen web search & extraction tools
- *(Optional)* **SurrealDB**: Version 3.2+ if connecting to an external database instance
- *(Optional)* **OpenBao / Vault**: Version 2.0+ if dynamic secret fetching is enabled
- *(Optional)* **S3-Compatible Storage**: AWS S3, MinIO, or Ceph for document extraction

---

## Quickstart

### 1. Clone & Configure

```bash
git clone https://github.com/christhirst/ai.git
cd ai

# Copy example configuration
cp config.toml.example config/config.toml
```

Edit `config/config.toml` or export environment variables:

```bash
export GEMINI_API_KEY="your_gemini_api_key"
export QWEN_API_KEY="your_qwen_api_key"
export EXA_API_KEY="your_exa_api_key"
export OCTEN_API_KEY="your_octen_api_key"
# Optional default external search tool provider ("exa", "octen", "both", or "none"):
# export TOOL_SEARCH="both"
export ADMIN_PASSWORD="your_secure_admin_password"
```

### 2. Start the gRPC Server

```bash
cargo run --bin grpc_server
```

Example startup log:
```text
=== Tonic gRPC SurrealDB Table Populator Server ===
SurrealDB Target: mem:// (ns: data, db: ai)
Provider: gemini (Gemini Model: gemini-3.7-flash, Qwen Model: qwen-plus)
Listening on: 127.0.0.1:50051
Database authentication check: passed.
Database connected successfully.
Starting Tonic gRPC TablePopulator server on 127.0.0.1:50051...
gRPC Authentication: ACTIVE
 - Basic Auth: ENABLED (admin user: 'admin')
```

---

## Using the CLI (`grpc_client`)

The `grpc_client` CLI supports all authentication methods, LLM providers (`gemini`, `qwen`, `local1`, `local2`), autonomous goal-driven research (`--autonomous`, `--verify-entries`, `--autonomous-status`), DB-backed topic registry & incremental update jobs (`--upsert-topic`, `--list-topics`, `--get-topic`, `--delete-topic`, `--run-topic-update`), `ManagerAgent` orchestration (`--manager`), keyless literature tools (`--literature`), database-backed skills (`--upload-skill`, `--list-skills`, `--get-skill`, `--delete-skill`), automatic model fallback (`--fallback-models`), external search tools (`--tool-search`, `--exa`, `--octen`), S3 attachments, and interval stepping.

### 1. Basic Operations & Schema Inspection

```bash
# List all defined tables
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" --list-tables

# Inspect schema and prompt comment for a specific table
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" -i "incident_source"

# Execute arbitrary SurrealQL query
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" -q "SELECT count() FROM incident_source GROUP ALL;"
```

### 2. Standard Table Population (Gemini, Qwen, or Local LLMs)

```bash
# Populate table using default provider (Gemini) with native Google Search grounding
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --table "german_gdp" \
  --prompt "Provide Germany GDP in billions USD from 2020 to 2024"

# Populate table using Qwen provider
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --provider qwen \
  --model "qwen-plus" \
  --table "german_gdp" \
  --prompt "Provide Germany GDP in billions USD from 2020 to 2024"

# Populate table using Qwen with an ordered quota/rate-limit fallback list
# (aliases: --fallback-model, --fall-back-models)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --provider qwen \
  --model "qwen3.5-plus" \
  --fallback-models "qwen3.5-flash,qwen-plus,qwen-turbo" \
  --table "german_gdp" \
  --prompt "Provide Germany GDP in billions USD from 2020 to 2024"

# Populate table using a company-hosted local LLM (local1 or local2)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --provider local1 \
  --table "incident_source" \
  --prompt "Extract verified incidents from Berlin in January 2024"
```

### 3. External Web Research Agents (`tool_search`, Exa.ai & Octen.ai)

Equip the research agent with **Exa.ai** (`exa_search`, `exa_get_contents`), **Octen.ai** (`octen_search`, `octen_extract`), or **both**:

```bash
# Use Exa.ai research agent (`PopulateTableExa`; key from config / EXA_API_KEY / Vault)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --exa \
  --table "incident_source" \
  --prompt "Find news reports of bank robberies in Berlin in April 2000"

# Use Octen.ai research agent (`PopulateTableOcten`; key from config / OCTEN_API_KEY / Vault)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --octen \
  --table "incident_source" \
  --prompt "Find news reports of bank robberies in Berlin in April 2000"

# Select provider dynamically with --tool-search <exa|octen|both|none>
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --tool-search both \
  --table "incident_source" \
  --prompt "Find official police reports of major cyber incidents in Germany in 2024"

# Override an external search API key per request
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --tool-search octen \
  --tool-search-api-key "your_custom_octen_key" \
  --table "incident_source" \
  --prompt "Find official police reports of major cyber incidents in Germany in 2024"
```

> [!NOTE]
> `grpc_client` also accepts `--exa-api-key <KEY>` and `--octen-api-key <KEY>` for provider-specific key overrides (and `--tool-search none` to explicitly disable a default `tool_search` set in `config.toml` or `TOOL_SEARCH`).

### 4. Time-Series Interval Runs (Batch & Iterative)

Populate time-series tables step-by-step (`daily`, `weekly`, `monthly`, or `yearly`):

```bash
# Monthly interval stepping with bounded parallelism (defaults to config research.interval_max_parallel = 4; set 1 for sequential)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --table "incident_source" \
  -I monthly \
  --start-date "2001-01" \
  --end-date "2001-06" \
  --max-parallel 4 \
  -O status -O crime_id \
  --prompt "Reported homicides in Germany for {{timeframe}}"

# Interval run powered by Exa.ai (`PopulateTableIntervalExa`)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --exa \
  --table "incident_source" \
  -I monthly \
  --start-date "2000-01" \
  --end-date "2000-03" \
  --prompt "Major industrial incidents in Germany for {{timeframe}}"

# Interval run powered by Octen.ai (`PopulateTableIntervalOcten`) or both providers
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --octen \
  --table "incident_source" \
  -I monthly \
  --start-date "2000-01" \
  --end-date "2000-03" \
  --prompt "Major industrial incidents in Germany for {{timeframe}}"

# Interval run with quota fallback (exhausted models are remembered and skipped in later steps)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --provider qwen \
  --model "qwen3.5-plus" \
  --fallback-models "qwen3.5-flash,qwen-plus,qwen-turbo" \
  --table "incident_source" \
  -I monthly \
  --start-date "2000-01" \
  --end-date "2000-03" \
  --prompt "Major industrial incidents in Germany for {{timeframe}}"
```

### 5. S3 Document Ingestion

Populate tables directly from documents stored in S3/MinIO:

```bash
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --table "financial_reports" \
  --s3-connection "default" \
  -f "s3://company-documents/reports/2026-q1.csv" \
  --prompt "Extract total revenue and operating profit by division"
```

### 6. Fact-Checking via gRPC (`grpcurl`)

Run `FactCheckEntries` or `FactCheckEntriesStream` with any `tool_search` option (`exa`, `octen`, `both`, `none`):

```bash
grpcurl -plaintext \
  -H "authorization: Basic $(printf 'admin:%s' "$ADMIN_PASSWORD" | base64)" \
  -d '{
    "table_name": "incident_source",
    "status_filter": "Pending",
    "limit": 10,
    "tool_search": "both",
    "fallback_models": ["qwen3.5-flash", "qwen-plus"],
    "update_db_status": true
  }' \
  127.0.0.1:50051 table_populator.TablePopulatorService/FactCheckEntries
```

> [!NOTE]
> In multi-step `FactCheckEntries` / `FactCheckEntriesStream` and `PopulateTableInterval*` requests, once a model exhausts its quota during an earlier step, subsequent steps remember it and start with the next non-exhausted model in the chain.

### 7. Multi-Agent Orchestration (`grpc_client --manager` & `RunManagerAgent`)

Invoke `ManagerAgent` to coordinate specialized sub-agents across research, extraction, verification, analysis, review, and synthesis:

```bash
# Free-form multi-agent objective with budget, concurrency, and role filtering
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --manager \
  --max-spawns 6 \
  --max-parallel 3 \
  --max-manager-turns 10 \
  --roles "researcher,analyst,fact_checker,summarizer" \
  --tool-search both \
  --prompt "Research Germany's 2024 renewable energy share, verify key statistics, and summarize the findings"

# ManagerAgent table extraction mode (populates SurrealDB when --table is supplied)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --manager \
  --provider qwen \
  --model "qwen3.5-plus" \
  --fallback-models "qwen3.5-flash,qwen-plus" \
  --max-spawns 5 \
  --max-parallel 2 \
  --table "incident_source" \
  -O status -O fetched_at \
  --exa \
  --prompt "Extract verified major rail disruptions in Germany in Q1 2024"

# ManagerAgent over S3 document attachments (without --table)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --manager \
  --s3-connection "default" \
  -f "s3://company-documents/reports/2026-q1.csv" \
  --prompt "Audit revenue anomalies across divisions and produce an executive summary"
```

Via `grpcurl` (including `custom_roles` and `enabled_roles`):

```bash
grpcurl -plaintext \
  -H "authorization: Basic $(printf 'admin:%s' "$ADMIN_PASSWORD" | base64)" \
  -d '{
    "objective": "Investigate and audit Q1 2024 energy grid incidents",
    "provider": "qwen",
    "max_spawns": 6,
    "max_parallel": 3,
    "max_manager_turns": 10,
    "tool_search": "both",
    "enabled_roles": ["researcher", "fact_checker", "grid_auditor", "summarizer"],
    "custom_roles": [{
      "role": "grid_auditor",
      "description": "Evaluates grid reliability metrics and regulatory compliance",
      "system_preamble": "You are a power grid reliability auditor. Verify MW capacity, outage duration, and official regulator citations.",
      "temperature": 0.1,
      "allow_search_tools": true,
      "max_turns": 6
    }]
  }' \
  127.0.0.1:50051 table_populator.TablePopulatorService/RunManagerAgent
```

---

## Configuration Reference

The application resolves configuration using the following priority order:
1. **Explicit gRPC Request Overrides** (`tool_search`, `tool_search_api_key`, `exa_api_key`, `enable_exa`, `octen_api_key`, `enable_octen`, `model`, `fallback_models`, `provider`, `base_url`, `thinking_level`, `namespace`, `database`)
2. **Environment Variables** (`ADMIN_PASSWORD`, `GEMINI_API_KEY`, `QWEN_API_KEY`, `FALLBACK_MODELS`, `QWEN_FALLBACK_MODELS`, `TOOL_SEARCH`, `EXA_API_KEY`, `OCTEN_API_KEY`, etc.)
3. **OpenBao / HashiCorp Vault Secrets** (if `vault.enabled = true`)
4. **Configuration File** (`config/config.toml` or `config.toml`)
5. **Hardcoded Defaults**

### Configuration File (`config.toml`)

```toml
# Default LLM Provider: "gemini", "qwen", "local1", "local2"
provider = "gemini"

# Google Gemini Settings
gemini_api_key = "YOUR_GEMINI_API_KEY"
model = "gemini-3.7-flash"
temperature = 0.0
preamble = "You are a helpful assistant."

# Alibaba Qwen / DashScope Settings
qwen_api_key = "YOUR_QWEN_API_KEY"
qwen_base_url = "https://dashscope-intl.aliyuncs.com/compatible-mode/v1"
qwen_model = "qwen-plus"

# Ordered quota/rate-limit fallback list (alias: fall_back_models; array or comma-separated string)
fallback_models = []
# fallback_models = ["qwen3.5-plus", "qwen3.5-flash", "qwen-plus", "qwen-turbo"]

# Alternatively, configure Qwen in a dedicated [qwen] table:
# [qwen]
# base_url = "https://coding.dashscope.aliyuncs.com/v1"
# model = "qwen-plus"
# api_key = "YOUR_QWEN_API_KEY"
# fallback_models = ["qwen3.5-plus", "qwen3.5-flash", "qwen-plus", "qwen-turbo"] # alias: fall_back_models

# External Web Research Tool Provider:
# Options: "none" (default), "exa" ("exa.ai"), "octen" ("octen.ai"), or "both" ("all")
# tool_search = "none"

# Exa.ai Web Research Settings (`exa_search`, `exa_get_contents`)
exa_api_key = "YOUR_EXA_API_KEY"
exa_base_url = "https://api.exa.ai"

# Alternatively, configure Exa in a dedicated [exa] table:
# [exa]
# api_key = "YOUR_EXA_API_KEY"
# base_url = "https://api.exa.ai"

# Octen.ai Web Research Settings (`octen_search`, `octen_extract`)
octen_api_key = "YOUR_OCTEN_API_KEY"
octen_base_url = "https://api.octen.ai"

# Alternatively, configure Octen in a dedicated [octen] table:
# [octen]
# api_key = "YOUR_OCTEN_API_KEY"
# base_url = "https://api.octen.ai"

# Company-Hosted LLMs (vLLM, Ollama, LiteLLM)
# [local1]
# base_url = "http://internal-llm1.corp:8000/v1"
# model = "meta-llama/Llama-3.3-70B-Instruct"
# api_key = "optional_key"
# fallback_models = ["meta-llama/Llama-3.1-8B-Instruct"] # alias: fall_back_models
#
# [local2]
# base_url = "http://internal-llm2.corp:8000/v1"
# model = "mistralai/Mistral-Small-24B-Instruct-2501"
# api_key = "optional_key"
# fallback_models = ["mistralai/Mistral-7B-Instruct-v0.3"] # alias: fall_back_models

# S3 Storage Connections (AWS S3, MinIO, Ceph, Wasabi)
# [s3.default]
# endpoint = "https://s3.eu-central-1.amazonaws.com"
# region = "eu-central-1"
# bucket = "my-company-documents"
# access_key = "YOUR_ACCESS_KEY"
# secret_key = "YOUR_SECRET_KEY"
# path_style = false

# SurrealDB Database Connection
[db]
endpoint = "mem://" # or "ws://localhost:8000" / "wss://app.example.com/rpc"
namespace = "data"
database = "ai"
# username = "root"
# password = "root_password"

# Tonic gRPC Server
[grpc]
host = "127.0.0.1"
port = 50051
# Tokio worker threads (defaults to available_parallelism().max(4) for CPU-limited pods)
# worker_threads = 4
# HTTP/2 & TCP keepalives (0 disables interval / tcp keepalive)
# http2_keepalive_interval_secs = 30
# http2_keepalive_timeout_secs = 10
# tcp_keepalive_secs = 60

# Authentication Middleware (tonic-middleware)
[grpc.auth]
enabled = true              # Set to false to allow unauthenticated access
admin_user = "admin"        # Default username for Basic Auth
admin_password = ""         # Set here or via ADMIN_PASSWORD env var

[grpc.auth.oauth]
jwks_url = "https://auth.example.com/.well-known/jwks.json"
issuer = "https://auth.example.com"
audience = "ai-grpc-service"
# jwt_secret = "YOUR_SHARED_HMAC_SECRET" # For HS256 tokens
# jwt_public_key = "-----BEGIN PUBLIC KEY-----\n..." # For RSA/EC tokens
# static_tokens = ["dev_secret_token_123"]

# OpenBao / HashiCorp Vault Settings
[vault]
enabled = false
address = "https://secrets.example.com"
# Primary authentication: AppRole (recommended via env vars OPENBAO_ROLE_ID / OPENBAO_SECRET_ID or VAULT_ROLE_ID / VAULT_SECRET_ID)
# role_id = "YOUR_APPROLE_ROLE_ID"
# secret_id = "YOUR_APPROLE_SECRET_ID"
auth_mount = "approle"      # Optional AppRole auth mount path (alias: approle_mount)
# Fallback authentication: static token (used only when role_id and secret_id are not set)
# token = "YOUR_VAULT_TOKEN"
mount = "secret"
path = "ai"
namespace = "corp"
kv_version = 2
auto_renew = true
# renew_increment = "1h"

# OpenResearch-inspired research & orchestration settings
[research]
enable_literature = false            # Enable keyless scholarly tools (alphaXiv, OpenAlex, bioRxiv, PubMed)
alphaxiv_api_url = "https://api.alphaxiv.org"
alphaxiv_web_url = "https://www.alphaxiv.org"
openalex_api_url = "https://api.openalex.org"
# openalex_api_key = ""              # Optional: raises OpenAlex daily rate limits (env: OPENALEX_API_KEY / OpenBao)
# openalex_mailto = "you@example.com" # Optional polite-pool email (env: OPENALEX_MAILTO)
biorxiv_api_url = "https://api.biorxiv.org"
pubmed_api_url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils"
ncbi_email = "ai-agent@example.com"  # Recommended contact email for NCBI E-utilities (env: NCBI_EMAIL)
ledger_enabled = false               # Opt-in SurrealDB persistence (`_research_runs`, `_research_dead_ends`)
verify_citations = true              # Drop unobserved citation URLs when external search/literature tools ran
fresh_eyes_review = false            # Run unbiased fresh-eyes Reviewer pass before finalizing ManagerAgent output
# audit_provider = "qwen"            # Optional cross-provider override for Reviewer / FactChecker roles
# audit_model = "qwen-plus"          # Optional model override for Reviewer / FactChecker roles
max_spawn_output_bytes = 8192        # Inline byte budget per spawned output (full output via `read_spawn_output`)
# default_timeout_secs = 300         # Optional default run-level timeout in seconds for ManagerAgent
skills_enabled = true                # Load progressive-disclosure skills from SurrealDB (`_agent_skills`)
# autonomous_max_rounds = 5
# autonomous_max_spawns_per_round = 12
# autonomous_max_total_spawns = 60
# autonomous_max_parallel = 4
# autonomous_slices_per_round = 4
# autonomous_min_credibility_score = 0.6
# tool_concurrency = 4          # Concurrent Rig tool calls per LLM turn (env: AGENT_TOOL_CONCURRENCY)
# interval_max_parallel = 4     # Concurrent steps in PopulateTableInterval* (env: INTERVAL_MAX_PARALLEL)
# fact_check_max_parallel = 4   # Concurrent records in FactCheckEntries* (env: FACT_CHECK_MAX_PARALLEL)
# max_parallel_topics = 2       # Concurrent independent topics in RunResearchTopicUpdate (env: MAX_PARALLEL_TOPICS)

# Optional MCP client configuration (see `config.toml.example` for full streamable_http & stdio options)
# [mcp]
# enabled = false
# default_timeout_secs = 30

[vault.keys]
# gemini_api_key = ["gemini_api_key", "api_key"]
# qwen_api_key = ["qwen_api_key", "dashscope_api_key", "qwen"]
# qwen_base_url = ["qwen_base_url", "dashscope_base_url"]
# exa_api_key = ["exa_api_key", "exa_key", "exa", "EXA_API_KEY", "api_key_exa"]
# octen_api_key = ["octen_api_key", "octen_key", "octen", "OCTEN_API_KEY", "api_key_octen"]
# db_password = ["db_password", "password", "SURREAL_PASS"]
# grpc_admin_password = ["grpc_admin_password", "admin_password"]
```

> [!NOTE]
> `fallback_models` (and its alias `fall_back_models`) accepts either a TOML array (`["qwen3.5-plus", "qwen3.5-flash", "qwen-plus"]`) or a comma-separated string (`"qwen3.5-plus,qwen3.5-flash,qwen-plus"`). It can be set at the top level (`fallback_models`), inside `[qwen]`, or inside `[local1]` / `[local2]`.

### Environment Variables

| Variable | Description | Example / Default |
| :--- | :--- | :--- |
| `PROVIDER` / `APP_PROVIDER` | Default LLM provider | `gemini`, `qwen`, `local1`, `local2` |
| `GEMINI_API_KEY` | Google Gemini API key | `AIzaSy...` |
| `QWEN_API_KEY` / `DASHSCOPE_API_KEY` | Alibaba Qwen / DashScope API key | `sk-...` |
| `QWEN_BASE_URL` / `DASHSCOPE_BASE_URL` | Qwen OpenAI-compatible base URL | `https://dashscope-intl.aliyuncs.com/compatible-mode/v1` |
| `QWEN_MODEL` | Default Qwen model | `qwen-plus` |
| `FALLBACK_MODELS` / `FALL_BACK_MODELS` / `APP_FALLBACK_MODELS` | Ordered fallback models tried on quota/rate-limit errors (comma-separated or JSON array) | `qwen3.5-plus,qwen3.5-flash,qwen-plus` |
| `QWEN_FALLBACK_MODELS` / `APP_QWEN_FALLBACK_MODELS` | Qwen fallback model list override (comma-separated or JSON array) | `["qwen3.5-flash", "qwen-plus", "qwen-turbo"]` |
| `TOOL_SEARCH` / `APP_TOOL_SEARCH` | Default external research tool provider | `exa`, `octen`, `both`, `none` |
| `EXA_API_KEY` / `APP_EXA_API_KEY` / `EXA_KEY` | Exa.ai Web Research API key | `exa-...` |
| `EXA_BASE_URL` / `APP_EXA_BASE_URL` / `EXA_URL` | Exa.ai base URL | `https://api.exa.ai` |
| `OCTEN_API_KEY` / `APP_OCTEN_API_KEY` / `OCTEN_KEY` | Octen.ai Web Research API key | `octen-...` |
| `OCTEN_BASE_URL` / `APP_OCTEN_BASE_URL` / `OCTEN_URL` | Octen.ai base URL | `https://api.octen.ai` |
| `LOCAL1_BASE_URL` / `LOCAL1_URL` *(and `LOCAL2_*`)* | Base URL for `local1` / `local2` LLM endpoint | `http://localhost:8000/v1` |
| `LOCAL1_API_KEY` *(and `LOCAL2_API_KEY`)* | API key for `local1` / `local2` LLM endpoint | `none` or `sk-...` |
| `LOCAL1_MODEL` *(and `LOCAL2_MODEL`)* | Model identifier for `local1` / `local2` | `meta-llama/Llama-3.3-70B-Instruct` |
| `ADMIN_PASSWORD` | Admin password for Basic Auth (`grpc_admin_password`) | `secret123` |
| `ADMIN_USER` | Admin username for Basic Auth | `admin` |
| `GRPC_AUTH_ENABLED` | Explicitly toggle gRPC authentication | `true` / `false` |
| `OAUTH_JWKS_URL` | JWKS URL for OAuth 2.0 JWT signature verification | `https://auth.example.com/.well-known/jwks.json` |
| `OAUTH_ISSUER` | Expected JWT `iss` claim | `https://auth.example.com` |
| `OAUTH_AUDIENCE` | Expected JWT `aud` claim | `ai-grpc-service` |
| `OAUTH_JWT_SECRET` | HMAC shared secret for HS256 tokens | `my_jwt_secret` |
| `OAUTH_JWT_PUBLIC_KEY` | PEM public key for RS256/ES256 tokens | `-----BEGIN PUBLIC KEY-----...` |
| `SURREAL_URL` / `SURREALDB_URL` | SurrealDB connection URL | `ws://localhost:8000` or `mem://` |
| `SURREAL_USER` / `SURREALDB_USER`| SurrealDB username | `root` |
| `SURREAL_PASS` / `SURREALDB_PASS`| SurrealDB password | `root` |
| `SURREAL_NS` | SurrealDB namespace | `data` |
| `SURREAL_DB` | SurrealDB database name | `ai` |
| `AWS_ENDPOINT_URL` / `S3_ENDPOINT`| S3 endpoint for default S3 storage | `http://localhost:9000` |
| `AWS_REGION` / `S3_REGION` | S3 region | `us-east-1` or `eu-central-1` |
| `AWS_S3_BUCKET` / `S3_BUCKET` | Default S3 bucket name | `documents` |
| `AWS_ACCESS_KEY_ID` | S3 access key | `minioadmin` |
| `AWS_SECRET_ACCESS_KEY` | S3 secret key | `minioadmin` |
| `GRPC_HOST` | gRPC server bind address | `127.0.0.1` or `0.0.0.0` |
| `GRPC_PORT` | gRPC server listening port | `50051` |
| `GRPC_WORKER_THREADS` / `TOKIO_WORKER_THREADS` | Tokio worker thread count for `grpc_server` | `available_parallelism().max(4)` |
| `GRPC_HTTP2_KEEPALIVE_INTERVAL_SECS` | HTTP/2 ping interval for gRPC server (`0` disables) | `30` |
| `GRPC_HTTP2_KEEPALIVE_TIMEOUT_SECS` | HTTP/2 ping timeout for gRPC server | `10` |
| `GRPC_TCP_KEEPALIVE_SECS` | TCP keepalive idle time for gRPC server (`0` disables) | `60` |
| `VAULT_ENABLED` / `OPENBAO_ENABLED` / `APP_VAULT_ENABLED` | Enable OpenBao / Vault secret resolution | `true` / `false` |
| `VAULT_ADDR` / `OPENBAO_ADDR` / `APP_VAULT_ADDR` | OpenBao / Vault server address | `https://vault.internal:8200` |
| `VAULT_ROLE_ID` / `OPENBAO_ROLE_ID` / `APP_VAULT_ROLE_ID` *(aliases: `VAULT_APPROLE_ROLE_ID`, `OPENBAO_APPROLE_ROLE_ID`)* | **Primary auth**: AppRole Role ID (must be set together with `*_SECRET_ID`) | `a1b2c3d4-...` |
| `VAULT_SECRET_ID` / `OPENBAO_SECRET_ID` / `APP_VAULT_SECRET_ID` *(aliases: `VAULT_APPROLE_SECRET_ID`, `OPENBAO_APPROLE_SECRET_ID`)* | **Primary auth**: AppRole Secret ID (must be set together with `*_ROLE_ID`) | `e5f6g7h8-...` |
| `VAULT_AUTH_MOUNT` / `OPENBAO_AUTH_MOUNT` / `APP_VAULT_AUTH_MOUNT` *(aliases: `VAULT_APPROLE_MOUNT`, `OPENBAO_APPROLE_MOUNT`, `APP_VAULT_APPROLE_MOUNT`)* | AppRole auth engine mount path (`/v1/auth/<mount>/login`) | `approle` |
| `VAULT_TOKEN` / `OPENBAO_TOKEN` / `APP_VAULT_TOKEN` | **Fallback auth**: Static OpenBao / Vault token (used only when `role_id` and `secret_id` are not configured) | `s.xyz...` |
| `VAULT_NAMESPACE` / `OPENBAO_NAMESPACE` / `APP_VAULT_NAMESPACE` | OpenBao / Vault namespace | `corp` |
| `VAULT_MOUNT` / `OPENBAO_MOUNT` / `APP_VAULT_MOUNT` | KV secret engine mount path | `secret` |
| `VAULT_PATH` / `OPENBAO_PATH` / `APP_VAULT_PATH` | Secret path inside KV mount | `ai` |
| `VAULT_KV_VERSION` / `OPENBAO_KV_VERSION` / `APP_VAULT_KV_VERSION` | KV secret engine version (`1` or `2`) | `2` |
| `VAULT_AUTO_RENEW` / `OPENBAO_AUTO_RENEW` / `APP_VAULT_AUTO_RENEW` | Automatically renew OpenBao / Vault token lease | `true` |
| `VAULT_RENEW_INCREMENT` / `OPENBAO_RENEW_INCREMENT` / `APP_VAULT_RENEW_INCREMENT` | Optional lease renewal increment | `1h` |
| `RESEARCH_ENABLE_LITERATURE` / `ENABLE_LITERATURE` | Enable keyless scholarly literature tools (`paper_discover`, `paper_read`) | `true` / `false` |
| `ALPHAXIV_API_URL` / `ALPHAXIV_WEB_URL` | Override alphaXiv API / web endpoints | `https://api.alphaxiv.org` |
| `OPENALEX_API_URL` / `OPENALEX_API_KEY` / `OPENALEX_MAILTO` | OpenAlex endpoint, optional API key (raises rate limits), and polite-pool email | `https://api.openalex.org` |
| `BIORXIV_API_URL` / `PUBMED_API_URL` / `NCBI_EMAIL` | bioRxiv / PubMed E-utilities endpoints and contact email | `ai-agent@example.com` |
| `RESEARCH_LEDGER_ENABLED` / `LEDGER_ENABLED` | Opt-in persistent SurrealDB research ledger (`_research_runs`, `_research_dead_ends`) | `false` |
| `RESEARCH_VERIFY_CITATIONS` / `VERIFY_CITATIONS` | Drop unobserved citation URLs when external search/literature tools ran | `true` |
| `RESEARCH_FRESH_EYES_REVIEW` / `FRESH_EYES_REVIEW` | Run unbiased fresh-eyes `Reviewer` pass over raw evidence before finalizing | `false` |
| `RESEARCH_AUDIT_PROVIDER` / `AUDIT_PROVIDER` | Optional cross-provider override for `Reviewer` and `FactChecker` roles | `qwen` |
| `RESEARCH_AUDIT_MODEL` / `AUDIT_MODEL` | Optional model override for `Reviewer` and `FactChecker` roles | `qwen-plus` |
| `RESEARCH_MAX_SPAWN_OUTPUT_BYTES` / `MAX_SPAWN_OUTPUT_BYTES` | Inline head+tail compaction byte budget per spawned sub-agent output | `8192` |
| `RESEARCH_TIMEOUT_SECS` / `MANAGER_TIMEOUT_SECS` | Optional default run-level timeout (seconds) for `ManagerAgent` | `300` |
| `RESEARCH_SKILLS_ENABLED` / `SKILLS_ENABLED` | Enable database-backed skills (`_agent_skills`) for `ManagerAgent` | `true` |
| `AGENT_TOOL_CONCURRENCY` / `RESEARCH_TOOL_CONCURRENCY` | Max parallel Rig tool calls within a single LLM turn | `4` |
| `INTERVAL_MAX_PARALLEL` / `RESEARCH_INTERVAL_MAX_PARALLEL` | Max parallel steps in `PopulateTableInterval*` | `4` |
| `FACT_CHECK_MAX_PARALLEL` / `RESEARCH_FACT_CHECK_MAX_PARALLEL` | Max parallel records in `FactCheckEntries*` | `4` |
| `AUTONOMOUS_MAX_PARALLEL` / `RESEARCH_AUTONOMOUS_MAX_PARALLEL` | Max parallel workers per autonomous research stage & `VerifyResearchEntries` | `4` |
| `MAX_PARALLEL_TOPICS` / `RESEARCH_MAX_PARALLEL_TOPICS` | Max parallel independent topics in `RunResearchTopicUpdate` | `2` |

> [!NOTE]
> OpenBao / Vault authentication follows strict fail-fast rules:
> - When both `role_id` and `secret_id` are set, AppRole login is used and any login error fails startup immediately (it does **not** fall back to `token`).
> - Setting only one of `role_id` or `secret_id` fails startup with an incomplete credentials error, even if a static `token` is also present.
> - Static `token` is used only as a fallback when neither `role_id` nor `secret_id` is configured.

---

## gRPC Service API (`TablePopulatorService`)

Defined in [proto/table_populator.proto](proto/table_populator.proto):

### RPC Methods

| RPC Method | Request | Response | Description |
| :--- | :--- | :--- | :--- |
| `PopulateTable` | `PopulateTableRequest` | `PopulateTableResponse` | Extracts structured data from a prompt or S3 files and populates the target table (supports `tool_search`, `enable_exa`, `enable_octen`). |
| `PopulateTableExa` | `PopulateTableRequest` | `PopulateTableResponse` | Populates table using a research agent equipped with Exa.ai search and content tools (`exa_search`, `exa_get_contents`). |
| `PopulateTableOcten` | `PopulateTableRequest` | `PopulateTableResponse` | Populates table using a research agent equipped with Octen.ai search and extraction tools (`octen_search`, `octen_extract`). |
| `PopulateTableInterval` | `PopulateTableIntervalRequest` | `PopulateTableIntervalResponse` | Iterates over a date range stepping by daily, weekly, monthly, or yearly. |
| `PopulateTableIntervalStream` | `PopulateTableIntervalRequest` | `stream IntervalIterationResult` | Streams each interval iteration result as it completes. |
| `PopulateTableIntervalExa` | `PopulateTableIntervalRequest` | `PopulateTableIntervalResponse` | Iterates over date intervals using an Exa.ai-equipped research agent. |
| `PopulateTableIntervalExaStream` | `PopulateTableIntervalRequest` | `stream IntervalIterationResult` | Streaming variant of `PopulateTableIntervalExa`. |
| `PopulateTableIntervalOcten` | `PopulateTableIntervalRequest` | `PopulateTableIntervalResponse` | Iterates over date intervals using an Octen.ai-equipped research agent. |
| `PopulateTableIntervalOctenStream` | `PopulateTableIntervalRequest` | `stream IntervalIterationResult` | Streaming variant of `PopulateTableIntervalOcten`. |
| `FactCheckEntries` | `FactCheckEntriesRequest` | `FactCheckEntriesResponse` | Audits existing database records against real-time web sources (native search or `tool_search`) and updates status. |
| `FactCheckEntriesStream` | `FactCheckEntriesRequest` | `stream FactCheckResult` | Streams fact-checking results record-by-record as they are verified. |
| `RunManagerAgent` | `RunManagerAgentRequest` | `RunManagerAgentResponse` | Runs the `ManagerAgent` orchestrator to delegate subtasks to built-in or custom role sub-agents (in parallel or sequentially) and optionally populate a SurrealDB table. |
| `RunAutonomousResearch` | `AutonomousResearchRequest` | `AutonomousResearchResponse` | Runs the closed-loop autonomous goal-driven research loop (`plan -> discover -> deduplicate -> evaluate -> enrich -> verify -> promote -> judge`), loading/saving user-defined topics in `_autonomous_research_topics`. |
| `RunAutonomousResearchStream` | `AutonomousResearchRequest` | `stream AutonomousProgressEvent` | Streaming variant emitting structured progress events (`goal_started`, `plan_created`, `round_started`, `record_verified`, `record_promoted`, `goal_completed`). |
| `GetAutonomousResearchStatus` | `GetAutonomousResearchStatusRequest` | `GetAutonomousResearchStatusResponse` | Retrieves persisted checkpoint state, progress counters, and work slices for a goal ID from `state_table` (or `<result_table>_goal_state`). |
| `VerifyResearchEntries` | `VerifyResearchEntriesRequest` | `VerifyResearchEntriesResponse` | Batch verifies or re-verifies existing records in a result table, appending new timestamps and audit entries to verification history. |
| `UpsertResearchTopic` | `UpsertResearchTopicRequest` | `UpsertResearchTopicResponse` | Inserts or updates a persistent DB-backed research topic definition in `topics_table` (default `_autonomous_research_topics`), preserving run history and watermarks. |
| `ListResearchTopics` | `ListResearchTopicsRequest` | `ListResearchTopicsResponse` | Lists DB-backed research topics from `topics_table`, optionally filtering to `enabled_only`. |
| `GetResearchTopic` | `GetResearchTopicRequest` | `GetResearchTopicResponse` | Retrieves a single research topic definition and watermark metadata by slug. |
| `DeleteResearchTopic` | `DeleteResearchTopicRequest` | `DeleteResearchTopicResponse` | Deletes a research topic definition by slug from `topics_table`. |
| `RunResearchTopicUpdate` | `RunResearchTopicUpdateRequest` | `RunResearchTopicUpdateResponse` | Runs incremental autonomous updates across selected `topics` or all enabled topics (`run_all_enabled`), computing the next date window from `last_covered_date` and advancing watermarks. |
| `UploadSkill` | `UploadSkillRequest` | `UploadSkillResponse` | Uploads (inserts or replaces) a markdown `SKILL.md` playbook into SurrealDB (`_agent_skills`), auto-parsing optional YAML frontmatter (`name:`, `description:`). |
| `ListSkills` | `ListSkillsRequest` | `ListSkillsResponse` | Lists agent skills stored in SurrealDB (`_agent_skills`), optionally filtered by `enabled_only` or `tag`. |
| `GetSkill` | `GetSkillRequest` | `GetSkillResponse` | Retrieves a single stored agent skill by name. |
| `DeleteSkill` | `DeleteSkillRequest` | `DeleteSkillResponse` | Deletes a stored agent skill by name. |
| `ListResearchRuns` | `ListResearchRunsRequest` | `ListResearchRunsResponse` | Queries recent research runs and recorded dead ends from SurrealDB (`_research_runs`, `_research_dead_ends`). |
| `GetTableInfo` | `GetTableInfoRequest` | `GetTableInfoResponse` | Returns table field definitions, raw schema JSON, and prompt provenance comment. |
| `ListTables` | `ListTablesRequest` | `ListTablesResponse` | Lists all defined tables in the SurrealDB database. |
| `ExecuteSurrealQl` | `ExecuteSurrealQlRequest` | `ExecuteSurrealQlResponse` | Runs an arbitrary SurrealQL query and returns formatted JSON results. |

### `RunManagerAgent` Proto Fields

- **`RunManagerAgentRequest`**:
  - Core & LLM: `objective`, `provider`, `model`, `temperature`, `preamble`, `enable_grounding`, `thinking_level`, `base_url`, `fallback_models`
  - S3 & Search Tools: `s3_connection`, `file_names`, `s3_bucket`, `tool_search`, `tool_search_api_key`, `enable_exa`, `exa_api_key`, `enable_octen`, `octen_api_key`
  - Orchestration Controls: `max_spawns`, `max_parallel`, `max_manager_turns`, `enabled_roles`, `repeated AgentRoleSpec custom_roles`
  - Optional Table Extraction Mode: `table_name`, `namespace`, `database`, `define_table_sql`, `omit_fields`
- **`AgentRoleSpec`**:
  - `role`, `description`, `system_preamble`, `provider`, `model`, `temperature`, `thinking_level`, `enable_grounding`, `allow_search_tools`, `max_turns`
- **`RunManagerAgentResponse` & `SpawnedRoleRun`**:
  - Response: `success`, `final_response`, `manager_model`, `repeated SpawnedRoleRun spawned_runs`, `total_duration_ms`, `message`, plus optional `table_name`, `records_count`, and `data_json` when `table_name` was specified, and research metadata (`verified_sources`, `unverified_sources`, `fresh_eyes_verdict`, `fresh_eyes_summary`, `ledger_run_id`).
  - Per-spawn trace (`SpawnedRoleRun`): `spawn_id`, `role`, `task`, `output`, `model_used`, `provider`, `duration_ms`, `success`, and optional `error`.

### Research & Orchestration Features (OpenResearch-Inspired)

All 8 capabilities are built into the shared runtime and `ManagerAgent`:

1. **Keyless Scientific Literature Tools** (`--literature` / `enable_literature = true` / `tool_search = "literature"` or `"exa,literature"`):
   - Exposes `paper_discover` (concurrent fan-out across **alphaXiv** keyword + embedding search with automatic **acronym-split** queries, **OpenAlex**, **bioRxiv**, and **PubMed** E-utilities with `quick-xml` parsing, date windows, ranking priorities, and cross-source deduplication) and `paper_read` (alphaXiv overview markdown with automatic full-text fallback, GitHub repo resolution, bioRxiv details, OpenAlex work lookup, and PubMed `efetch`).
   - Requires **no API keys** (optional `OPENALEX_API_KEY` / `OPENALEX_MAILTO` / `NCBI_EMAIL` raise rate limits).
2. **`EvidenceLedger` Citation Verification** (`verify_citations = true` by default; disable with `--no-verify-citations`):
   - Canonicalizes and tracks every URL/paper ID returned by `exa_*`, `octen_*`, and `paper_*` calls.
   - When external search/literature tools ran, **filters out unobserved URLs** from `FactCheckOutcome.sources` (reported in `unverified_sources`) and extracted record `url`/`source_url`/`sources` fields, while leaving native-grounding-only runs untouched.
3. **Unbiased "Fresh-Eyes" Reviewer & Cross-Provider Auditing** (`--fresh-eyes`, `--audit-provider`, `--audit-model`):
   - Passes **only** the original objective, raw sub-agent outputs, and observed tool URLs (hiding the manager's own narrative summary) to `Reviewer` (`accept | refine | pivot`), triggering one targeted follow-up pass if defects are found.
   - Routes `Reviewer` and `FactChecker` roles to an independent provider/model when `audit_provider` / `audit_model` is configured.
4. **Opt-In Persistent SurrealDB Research Ledger** (`--enable-ledger` / `[research] ledger_enabled = true`):
   - Lazily stores completed runs in `_research_runs` and ruled-out queries in `_research_dead_ends`.
   - Exposes `query_research_ledger` and `record_research_dead_end` to `ManagerAgent`, and `ListResearchRuns` via gRPC (`grpc_client --list-research-runs`).
5. **Phase-Aware Budget Nudging & Duplicate-Task Warnings**:
   - Every `list_available_roles`, `spawn_role_agent`, and `spawn_role_agents_parallel` response reports the current phase (`explore` → `converge` → `finalize`) and flags repeated `(role, task)` dispatches.
6. **UTF-8-Safe Head+Tail Output Compaction & `read_spawn_output`**:
   - Keeps full uncompacted sub-agent outputs in `SpawnCoordinator` (and `RunManagerAgentResponse.spawned_runs`) while returning head+tail compacted excerpts capped at `max_spawn_output_bytes` (default `8192`) to the manager LLM. The manager can page through any full output on demand via `read_spawn_output(spawn_id, offset, max_bytes)`.
7. **Shared HTTP `429` + `Retry-After` Backoff & Run-Level Timeouts**:
   - Exa, Octen, and Literature HTTP clients automatically retry `429 Too Many Requests` honoring `Retry-After` (seconds or RFC-2822 HTTP-date) with bounded jitter.
   - `timeout_secs` (`--timeout-secs` / `default_timeout_secs`) enforces a hard run deadline returning gRPC `DEADLINE_EXCEEDED`.
8. **Database-Backed Progressive-Disclosure Skills** (`_agent_skills`):
   - Read live from SurrealDB via `list_skills` / `read_skill` (or preloaded via `--skill <name>` / `RunManagerAgentRequest.skills`) and managed via `UploadSkill`, `ListSkills`, `GetSkill`, and `DeleteSkill` gRPC RPCs.

### Agent Skills (Database-Backed) — Where to Download & How to Upload

Skills are stored as markdown documents in SurrealDB (`_agent_skills`). `UploadSkill` automatically parses standard `SKILL.md` YAML frontmatter (`name:` and `description:`), so you can download and upload skills directly without editing them.

#### Where to Download Ready-Made Skills

- **alphaXiv / OpenResearch Shipped Skills** (recommended for research workflows):
  Browse all skills at: <https://github.com/alphaXiv/OpenResearch/tree/main/shipped-prompts/skills>
  - `orx-lit-review` — structured literature retrieval, ranking, citation rules, and reading strategy
  - `orx-reports` — evidence-grounded research reporting
  - `orx-swarm` — multi-agent parallel research planning and role assignment
  - `orx-swarm-director` — phase-aware orchestration, dead-end pruning, and convergence discipline
  - `orx-experiment-runs` — fresh-eyes progress review rubric (`references/review.md`)
- **Agent Skills Directory / Community `SKILL.md` Format**:
  Browse the open `SKILL.md` specification and community playbooks at: <https://agentskills.io>

#### Download & Upload with `grpc_client`

```bash
# 1. Download skills from alphaXiv/OpenResearch
mkdir -p ./downloaded-skills
curl -fsSL https://raw.githubusercontent.com/alphaXiv/OpenResearch/main/shipped-prompts/skills/orx-lit-review/SKILL.md \
  -o ./downloaded-skills/orx-lit-review.md
curl -fsSL https://raw.githubusercontent.com/alphaXiv/OpenResearch/main/shipped-prompts/skills/orx-reports/SKILL.md \
  -o ./downloaded-skills/orx-reports.md
curl -fsSL https://raw.githubusercontent.com/alphaXiv/OpenResearch/main/shipped-prompts/skills/orx-swarm-director/SKILL.md \
  -o ./downloaded-skills/orx-swarm-director.md

# 2. Upload them to SurrealDB via gRPC (YAML frontmatter `name` & `description` are auto-parsed)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --upload-skill ./downloaded-skills/orx-lit-review.md \
  --skill-tag research --skill-tag literature \
  --skill-source-url "https://github.com/alphaXiv/OpenResearch/blob/main/shipped-prompts/skills/orx-lit-review/SKILL.md"

cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --upload-skill ./downloaded-skills/orx-reports.md --skill-tag reporting

# 3. Inspect, read, or delete stored skills
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" --list-skills
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" --get-skill orx-lit-review
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" --delete-skill orx-reports

# 4. Run ManagerAgent with keyless literature tools, DB skills, fresh-eyes review, and ledger persistence
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --manager --literature --enable-ledger --fresh-eyes \
  --audit-provider qwen --audit-model qwen-plus \
  --timeout-secs 300 --skill orx-lit-review \
  --prompt "Survey recent test-time compute scaling papers from 2024-2026 and summarize key trade-offs with citations."

# 5. Inspect recorded research runs & dead ends
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" --list-research-runs
```

#### Upload with `grpcurl`

```bash
SKILL_JSON=$(python3 -c '
import json
with open("./downloaded-skills/orx-lit-review.md") as f:
    print(json.dumps({"content": f.read(), "tags": ["research", "literature"]}))
')
grpcurl -plaintext \
  -H "authorization: Basic $(printf 'admin:%s' "$ADMIN_PASSWORD" | base64 -w0)" \
  -d "$SKILL_JSON" \
  127.0.0.1:50051 table_populator.TablePopulatorService/UploadSkill
```

### Autonomous Goal-Driven Research (`RunAutonomousResearch` & `VerifyResearchEntries`)

For long-running, high-recall investigative datasets, the service provides a closed-loop multi-round research engine backed by a **3-table SurrealDB architecture**:

1. **`candidates_table`** (temp table #1; defaults to `<result_table>_candidates`): Stages raw discovered occurrences, handles deterministic `(goal_id, dedup_key)` deduplication, credibility scores, and enrichment payloads before promotion.
2. **`state_table`** (temp table #2; defaults to `<result_table>_goal_state`): Persists `GoalStateRecord` checkpoints, work slices (`pending` / `in_progress` / `completed` / `exhausted` / `failed`), spawn usage, coverage notes, and dead ends so interrupted runs can be inspected (`GetAutonomousResearchStatus`) or resumed (`resume_goal_id`).
3. **`result_table`**: Holds only verified, schema-conforming records promoted from staging, with optional `cleanup_temp_tables = true` to prune staging rows once converged.

#### Closed-Loop Phases & Verification Gate

Each round coordinates specialized autonomous roles registered via `build_autonomous_role_registry(...)` (leaving the 7-role `RoleRegistry::with_defaults()` untouched):

1. **Plan** (`goal_planner` or deterministic date intervals from `start_date` / `end_date` / `interval`) → orthogonal `WorkSlice` queue persisted in `state_table`.
2. **Discover** (`occurrence_discoverer`) → parallel slice search, `EvidenceLedger` URL verification, and deduplicated upsert into `candidates_table` by `(goal_id, dedup_key)`.
3. **Evaluate** (`credibility_evaluator`) → relevance and credibility scoring (`0.0..=1.0`); rejects irrelevant, `disputed`, or below-threshold leads.
4. **Enrich** (`case_enricher`, optional via `enable_enrichment`) → domain-neutral follow-up research driven purely by the request/DB `enrichment_objectives`.
5. **Verify & Promote** (`record_verifier`, optional `extractor` for custom schemas) → strict promotion gate: when `require_verification = true` (default), `disputed`, `unverifiable`, and `credibility_score < min_credibility_score` candidates are **rejected** rather than promoted (`partially_verified` is promoted only when score meets the threshold). Omitted fields (`omit_fields`) are stripped even on `SCHEMALESS` result tables.
6. **Judge Convergence** (`goal_judge`, when `fresh_eyes_judge = true`) → decides `converged`, `continue`, or `expand_slices` (appending deduplicated gap-closing slices for the next round).

#### DB-Backed Research Topic Registry (`_autonomous_research_topics`)

Autonomous research topics are **request-driven and persisted in SurrealDB** — there are no hardcoded domain presets inside the server. Supply a `topic` slug along with `description`, `discovery_guidance`, `evaluation_criteria`, `enrichment_objectives`, and `recommended_result_fields` in `RunAutonomousResearch`, or manage definitions directly with the registry RPCs:

- `save_topic` default behavior: defaults to `true` when `topic`, `goal`, **and** `result_table` are all provided, and `false` when re-running by `topic` alone so stored settings (`enabled`, `initial_start_date`, `min_credibility_score`, `require_verification`, `enable_enrichment`, `auto_define_verification_fields`) are preserved without accidental overwrite.
- `UpsertResearchTopic`: Creates or updates a topic definition in `topics_table` (default `_autonomous_research_topics`), preserving `created_at`, `initial_start_date` (when already set), `total_runs`, `total_promoted_records`, and any newer `last_covered_date` watermark.
- `ListResearchTopics`: Lists stored topics (optionally filtered with `enabled_only`).
- `GetResearchTopic` / `DeleteResearchTopic`: Fetches or deletes a topic definition by normalized slug.
- **Re-running a saved topic**: Once persisted, `RunAutonomousResearch` allows omitting `result_table` and `goal` when `topic` is set — missing fields (including `goal` before appending `target_database` instructions) and topic settings are loaded from `_autonomous_research_topics`.
- **Incremental update jobs (`RunResearchTopicUpdate`)**: Runs incremental updates for specific `topics` or all enabled topics (`run_all_enabled = true`) with bounded parallelism (`max_parallel_topics`, default `2`). Independent topics targeting distinct `result_table`s execute concurrently, while topics sharing the same `result_table` are serialized automatically to avoid write races, and output entries always preserve input order:
  - `last_covered_date` advances **monotonically** and **only** when a run finishes with `status = "converged"`; non-converged runs (`stopped_budget`, `stopped_max_rounds`, `stopped_timeout`, `failed`) still record `last_run_at`, `last_goal_id`, and `last_run_status` without poisoning `last_covered_date`.
  - Computes `[start_date, target_end_date]` strictly from `last_covered_date` (never `last_run_at`). When a topic has never converged, falls back to `initial_start_date` → `fallback_start_date` → `target_end_date - 30 days`.
  - Supports `overlap_days` and `force_rerun`, skips already up-to-date (`status = "up_to_date"`) or disabled (`status = "disabled"`, unless `force_rerun = true`) topics, isolates missing (`status = "not_found"`) or failed topics per entry, and reports non-converged updates as `success = false` under `topics_failed`.

#### Verification History Fields

When `auto_define_verification_fields = true` (default), `SCHEMAFULL` result tables automatically receive:

- `verification_status` (`verified`, `partially_verified`, `disputed`, `unverifiable`)
- `last_verified_at` (latest verification timestamp)
- `verification_dates` (append-only array of all verification timestamps)
- `verification_count` (incremented on every verification pass)
- `credibility_score` (`0.0..=1.0`)
- `dedup_key` (normalized deduplication key)
- `verifications` (append-only audit entries with verifier role, model, provider, verdict, score, sources, and notes)

#### CLI Examples (`grpc_client`)

```bash
# Run autonomous research with request-provided topic guidance (auto-saved to _autonomous_research_topics)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --autonomous --stream \
  --topic german_homicides \
  --topics-table _autonomous_research_topics \
  --save-topic \
  --table german_homicides \
  --candidates-table german_homicides_candidates \
  --state-table german_homicides_goal_state \
  --discovery-guidance "Search official police press portals, Staatsanwaltschaft releases, and court announcements." \
  --evaluation-criteria "Confirm incident is a documented homicide in Germany within the date window." \
  --enrichment-objective "Trace arrest, court verdict, conviction charge, and sentence." \
  --start-date 2020-01-01 --end-date 2026-12-31 --interval yearly \
  --max-rounds 6 --max-spawns-per-round 12 --max-total-spawns 60 \
  --slices-per-round 4 --max-parallel 4 --min-credibility 0.7 \
  --tool-search both --provider qwen --model qwen-plus \
  --audit-provider gemini --audit-model gemini-3.7-flash \
  --prompt "Discover and verify homicides in Germany with court convictions and sentences"

# Manage DB-backed research topics directly
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --upsert-topic --topic energy_grants --table energy_grants \
  --discovery-guidance "Search official federal subsidy portals and Bundestag Drucksachen." \
  --evaluation-criteria "Verify granting ministry, recipient, fiscal year, and EUR amount." \
  --enrichment-objective "Capture approved vs. disbursed EUR amounts and grant identifier." \
  --start-date 2025-01-01 --min-credibility 0.75 \
  --prompt "Discover and verify public energy grants in Germany"

cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" --list-topics
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" --get-topic energy_grants
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" --delete-topic energy_grants

# Run incremental updates for all enabled topics concurrently (or pass --topic <slug> for one topic)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --run-topic-update --all-topics \
  --target-end-date 2026-12-31 --overlap-days 7 \
  --max-rounds 4 --max-parallel-topics 2 --tool-search both

# Re-run a saved topic without repeating --table / --prompt
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --autonomous --topic energy_grants --no-save-topic \
  --start-date 2026-01-01 --end-date 2026-03-31

# Check persisted checkpoint status & work slices
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --autonomous-status "<GOAL_ID>" \
  --table german_homicides

# Resume a checkpointed goal
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --autonomous --table german_homicides \
  --resume-goal-id "<GOAL_ID>"

# Re-verify entries older than 30 days (appends new timestamps to verification_dates)
cargo run --bin grpc_client -- -P "$ADMIN_PASSWORD" \
  --verify-entries --table german_homicides \
  --topic german_homicides --reverify-older-than-days 30 \
  --allow-record-enrichment --tool-search both
```

#### Example `grpcurl` Payloads

Ready-to-use JSON payloads are included under `proto/`:

- [request_autonomous_homicides.json](proto/request_autonomous_homicides.json) — Germany 2000–2026 homicides with explicit domain guidance, criteria, and `save_topic: true`.
- [request_autonomous_ngo_spending.json](proto/request_autonomous_ngo_spending.json) — Public spending for NGOs in Germany with explicit primary-source guidance and `save_topic: true`.
- [request_topic_update.json](proto/request_topic_update.json) — Incremental update job running all enabled topics through `target_end_date` with `overlap_days`.

```bash
# Run an initial autonomous research job (persists the topic in _autonomous_research_topics)
grpcurl -plaintext \
  -H "authorization: Basic $(printf 'admin:%s' "$ADMIN_PASSWORD" | base64 -w0)" \
  -d @proto/request_autonomous_homicides.json \
  127.0.0.1:50051 table_populator.TablePopulatorService/RunAutonomousResearch

# Run an incremental update across all enabled topics
grpcurl -plaintext \
  -H "authorization: Basic $(printf 'admin:%s' "$ADMIN_PASSWORD" | base64 -w0)" \
  -d @proto/request_topic_update.json \
  127.0.0.1:50051 table_populator.TablePopulatorService/RunResearchTopicUpdate

# List registered topics
grpcurl -plaintext \
  -H "authorization: Basic $(printf 'admin:%s' "$ADMIN_PASSWORD" | base64 -w0)" \
  -d '{"enabled_only": true}' \
  127.0.0.1:50051 table_populator.TablePopulatorService/ListResearchTopics
```

### External Search & Key Request Fields

Available on `PopulateTableRequest`, `PopulateTableIntervalRequest`, `FactCheckEntriesRequest`, `RunManagerAgentRequest`, `AutonomousResearchRequest`, `VerifyResearchEntriesRequest`, and `RunResearchTopicUpdateRequest`:

| Proto Field | CLI Flag (`grpc_client`) | Description |
| :--- | :--- | :--- |
| `tool_search` | `--tool-search <exa\|octen\|both\|none>` | Selects external web research tools: `"exa"` (`"exa.ai"`), `"octen"` (`"octen.ai"`), `"both"` (`"all"`), or `"none"`. |
| `tool_search_api_key` | `--tool-search-api-key <KEY>` | Fallback API key override when using `tool_search` (overridden by `exa_api_key` / `octen_api_key` if set). |
| `enable_exa` | `--exa` | Enables Exa.ai tools (`exa_search`, `exa_get_contents`); automatically `true` on `PopulateTableExa*` RPCs. |
| `exa_api_key` | `--exa-api-key <KEY>` | Per-request Exa.ai API key override. |
| `enable_octen` | `--octen` | Enables Octen.ai tools (`octen_search`, `octen_extract`); automatically `true` on `PopulateTableOcten*` RPCs. |
| `octen_api_key` | `--octen-api-key <KEY>` | Per-request Octen.ai API key override. |
| `enable_literature` | `--literature` | Enables keyless scientific literature tools (`paper_discover`, `paper_read` via alphaXiv, OpenAlex, bioRxiv, PubMed). |

### Model Quota Fallback Request Fields

Available via `repeated string fallback_models` on `PopulateTableRequest`, `PopulateTableIntervalRequest`, `FactCheckEntriesRequest`, `RunManagerAgentRequest`, `AutonomousResearchRequest`, `VerifyResearchEntriesRequest`, and `RunResearchTopicUpdateRequest`:

| Proto Field | CLI Flag (`grpc_client`) | Description |
| :--- | :--- | :--- |
| `repeated string fallback_models` | `--fallback-models <M1,M2,...>` *(aliases: `--fallback-model`, `--fall-back-models`)* | Ordered list of fallback models to try when the primary model reaches its quota or rate limit (e.g., Qwen free-tier quota exhaustion / HTTP `429`). Overrides `fallback_models` from config/env for that request when non-empty. |

- **Automatic Fallback Chain**: When the primary model hits a quota or rate-limit error (e.g., HTTP `429`, `AllocationQuota.FreeTierOnly`, `Throttling`, `insufficient_quota`), the agent automatically retries with the next model in `fallback_models` in order.
- **Multi-Step Exhaustion Memory**: In multi-step `PopulateTableInterval*` and `FactCheckEntries*` requests, once a model exhausts its quota during a step, subsequent steps remember it and start directly with the next non-exhausted model in the chain.

> [!TIP]
> When using Gemini 3+ reasoning models, you can also configure `thinking_level` (`minimal`, `low`, `medium`, `high` — default `low` when grounding or external search is active) via `--thinking-level` or the proto `thinking_level` field.

---

## Authentication & Security Guide

The gRPC server uses [`tonic-middleware`](https://crates.io/crates/tonic-middleware) to intercept all incoming requests across every service and reflection endpoint before they reach handlers.

### 1. Basic Authentication (Admin)

Send the HTTP standard `authorization` header with Base64-encoded `admin:password`:

- **CLI (`grpc_client`)**:
  ```bash
  cargo run --bin grpc_client -- -P "my_admin_password" -u "admin" --list-tables
  ```
- **grpcurl**:
  ```bash
  # Base64 of admin:secret123 is YWRtaW46c2VjcmV0MTIz
  grpcurl -plaintext -H "authorization: Basic YWRtaW46c2VjcmV0MTIz" 127.0.0.1:50051 list
  ```

### 2. OAuth 2.0 Bearer Authentication

Send the HTTP standard `authorization` header with `Bearer <token>`:

- **CLI (`grpc_client`)**:
  ```bash
  cargo run --bin grpc_client -- -T "$OAUTH_JWT_TOKEN" --list-tables
  ```
- **grpcurl**:
  ```bash
  grpcurl -plaintext -H "authorization: Bearer $OAUTH_JWT_TOKEN" 127.0.0.1:50051 list
  ```

### 3. Rejection Behavior

Any request lacking credentials or with an expired/invalid token is immediately terminated with gRPC Status `16 UNAUTHENTICATED`:
```text
ERROR:
  Code: Unauthenticated
  Message: Missing authorization metadata in request
```

---

## Standalone CLI Commands

In addition to the gRPC client and server, standalone execution variants are available:

```bash
# Unstructured text prompt runner
cargo run --bin prompt

# Strongly-typed structured prompt runner (GDP / Homicides)
cargo run --bin prompt_typed

# Default runner configured in config.toml (variant = "typed" | "normal" | "all")
cargo run
```

---

## Testing & Verification

Run the comprehensive automated test suite (including Exa.ai and Octen.ai mock server tests, `ToolSearchProvider` resolution tests, multi-turn tool call tests, Vault lease renewals, and SurrealDB CRUD):

```bash
cargo test --all-targets
```

To run specific integration test suites:
```bash
cargo test --test autonomous_research_tests
cargo test --test manager_agent_tests
cargo test --test db_tests
cargo test --test grpc_tests
```

Run formatting and linting checks:
```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
```

---

## Docker & Kubernetes Deployment

Build the container image:
```bash
docker build -t ai-grpc-service .
```

Run with environment variables (an example config is baked into `/app/config.toml.example`; mount `/app/config/config.toml` if supplying a config file):
```bash
docker run -d \
  -p 50051:50051 \
  -e GEMINI_API_KEY="your_gemini_api_key" \
  -e QWEN_API_KEY="your_qwen_api_key" \
  -e EXA_API_KEY="your_exa_api_key" \
  -e OCTEN_API_KEY="your_octen_api_key" \
  -e TOOL_SEARCH="both" \
  -e ADMIN_PASSWORD="your_admin_password" \
  -e SURREAL_URL="ws://host.docker.internal:8000" \
  -e GRPC_WORKER_THREADS="4" \
  -e INTERVAL_MAX_PARALLEL="4" \
  -e FACT_CHECK_MAX_PARALLEL="4" \
  ai-grpc-service
```

> [!TIP]
> **CPU-limited Docker/Kubernetes pods**: Even when a pod has a `<= 1 vCPU` cgroup quota (where `available_parallelism()` reports `1`), `grpc_server` starts at least **4 Tokio worker threads** by default for concurrent async I/O and enables HTTP/2 (`30s` interval / `10s` timeout) and TCP (`60s`) keepalives to prevent proxies or load balancers from silently dropping idle/long-running `PopulateTableInterval*` streams. Override worker count and concurrency defaults via `[grpc]` / `[research]` in `config.toml` or the environment variables above.

---

## License

MIT
