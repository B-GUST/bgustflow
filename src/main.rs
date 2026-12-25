mod dag;
mod executor;
mod persistence;

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use axum::{
    routing::{get, post},
    extract::{Path, State},
    http::StatusCode,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use surrealdb::engine::remote::http::{Client, Http};
use surrealdb::Surreal;
use tower_http::trace::TraceLayer;
use tracing::info;
use utoipa::{OpenApi, ToSchema};

use crate::dag::{FlowDefinition, FlowGraph};
use crate::executor::{FlowExecutionState, FlowExecutor};

/// Shared server state: live executions, registered blueprints and the DB handle.
#[derive(Clone)]
pub struct AppState {
    /// In-memory registry of executions, keyed by execution id.
    pub executions: Arc<RwLock<HashMap<String, FlowExecutionState>>>,
    /// In-memory registry of flow blueprints, keyed by flow id.
    pub flows: Arc<RwLock<HashMap<String, FlowDefinition>>>,
    /// Optional SurrealDB handle; when absent the service runs memory-only.
    pub db: Option<Surreal<Client>>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize logging
    bgust_common::telemetry::init();

    info!("🚀 Starting bgustflow (Workflow & Agent Orchestrator) microservice...");

    // Connect to SurrealDB (optional, fallback to in-memory if offline)
    let db_conn = connect_db().await;

    let state = AppState {
        executions: Arc::new(RwLock::new(HashMap::new())),
        flows: Arc::new(RwLock::new(HashMap::new())),
        db: db_conn,
    };

    // Hydrate in-memory flow registry from SurrealDB (best-effort)
    if let Some(db) = &state.db {
        let flows = state.flows.clone();
        let db_clone = db.clone();
        tokio::spawn(async move {
            match persistence::list_flow_ids(&db_clone).await {
                Ok(ids) => {
                    let mut guard = flows.write().await;
                    for id in ids {
                        match persistence::fetch_flow_definition(&db_clone, &id).await {
                            Ok(Some(def)) => {
                                guard.insert(def.id.clone(), def);
                            }
                            Ok(None) => {}
                            Err(e) => tracing::warn!("⚠️ Failed to hydrate flow '{}': {:?}", id, e),
                        }
                    }
                    info!("💾 Hydrated {} flows from SurrealDB", guard.len());
                }
                Err(e) => tracing::warn!("⚠️ Failed to list flow ids: {:?}", e),
            }
        });
    }

    // Build routes: public (health + OpenAPI docs) vs protected (flows + threads)
    let swagger = utoipa_swagger_ui::SwaggerUi::new("/docs")
        .url("/api/openapi.json", ApiDoc::openapi());

    let protected: Router<AppState> = Router::new()
        .route("/v1/flows", post(register_flow))
        .route("/v1/flows/validate", post(validate_flow))
        .route("/v1/flows/:id", get(get_flow))
        .route("/v1/flows/:id/graph", get(get_flow_graph))
        .route("/v1/threads", get(list_executions).post(create_thread_run))
        .route("/v1/threads/:id/state", get(get_execution_state))
        .route("/v1/threads/:id/nodes", get(get_execution_node_statuses))
        .route_layer(axum::middleware::from_fn(bgust_common::auth::auth_middleware));

    let app = Router::new()
        .merge(swagger)
        .route("/health", get(health))
        .merge(protected)
        .layer(axum::extract::DefaultBodyLimit::max(2 * 1024 * 1024))
        .layer(TraceLayer::new_for_http())
        .layer(bgust_common::config::cors_layer())
        .with_state(state);

    let preferred = bgust_common::config::port_or(
        "BGUST_FLOW_PORT",
        bgust_common::config::DEFAULT_FLOW_PORT,
    );
    let port = bgust_common::registry::bind_available(preferred, 100);
    let _ = bgust_common::registry::register_service(
        "bgustflow",
        &format!("http://127.0.0.1:{port}"),
        "/health",
        "/api/openapi.json",
        "Workflow & Agent Orchestrator",
        &["flow", "orchestrator", "dag"],
    );

    let host = bgust_common::config::env_or("BGUST_FLOW_HOST", "127.0.0.1");
    let listener = tokio::net::TcpListener::bind(format!("{}:{}", host, port)).await?;
    info!("📡 Web server listening on http://{}:{}", host, port);
    
    axum::serve(listener, app).await?;
    Ok(())
}

async fn connect_db() -> Option<Surreal<Client>> {
    let endpoint = bgust_common::config::surreal_endpoint();
    let user = bgust_common::config::surreal_user();
    let pass = bgust_common::config::surreal_pass();
    let ns = bgust_common::config::surreal_namespace();
    let db_name = bgust_common::config::env_or("SURREALDB_DB", "bgustflow");

    info!("🔌 Connecting to SurrealDB at {}...", endpoint);
    match Surreal::new::<Http>(&endpoint).await {
        Ok(db) => {
            if let Err(e) = db.signin(surrealdb::opt::auth::Root {
                username: user.clone(),
                password: pass.clone(),
            }).await {
                info!("⚠️ Failed to authenticate to SurrealDB: {:?}. Running in memory-only mode.", e);
                None
            } else if let Err(e) = db.use_ns(&ns).use_db(&db_name).await {
                info!("⚠️ Failed to use SurrealDB namespace/db: {:?}. Running in memory-only mode.", e);
                None
            } else {
                info!("💾 Connected to SurrealDB successfully!");
                Some(db)
            }
        }
        Err(e) => {
            info!("⚠️ SurrealDB not available at {} ({:?}). Running in memory-only mode.", endpoint, e);
            None
        }
    }
}

#[utoipa::path(
    get,
    path = "/health",
    responses(
        (status = 200, description = "Service health check", body = String)
    )
)]
async fn health() -> &'static str {
    "{\"status\":\"ok\",\"service\":\"bgustflow\"}"
}

#[utoipa::path(
    post,
    path = "/v1/flows",
    request_body = FlowDefinition,
    responses(
        (status = 200, description = "Flow blueprint registered", body = Value),
        (status = 500, description = "Internal server error")
    )
)]
async fn register_flow(
    State(state): State<AppState>,
    Json(payload): Json<FlowDefinition>,
) -> Result<Json<Value>, StatusCode> {
    let flow_id = payload.id.clone();
    let flow_count = payload.nodes.len();

    if let Some(db) = &state.db {
        if let Err(e) = persistence::upsert_flow_definition(db, &payload).await {
            tracing::error!("⚠️ [bgustflow] Failed to persist flow '{}': {:?}", flow_id, e);
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
        info!("💾 [bgustflow] Persisted flow '{}' ({} nodes)", flow_id, flow_count);
    }

    let mut flows = state.flows.write().await;
    flows.insert(flow_id.clone(), payload);
    info!("Registered new flow blueprint: '{}'", flow_id);
    Ok(Json(serde_json::json!({
        "status": "Registered",
        "flow_id": flow_id
    })))
}

#[utoipa::path(
    post,
    path = "/v1/flows/validate",
    request_body = FlowDefinition,
    responses(
        (status = 200, description = "Flow definition is valid", body = Value),
        (status = 400, description = "Flow definition is invalid (cycle or edge to missing node)", body = Value)
    ),
    tag = "Flows"
)]
async fn validate_flow(Json(payload): Json<FlowDefinition>) -> (StatusCode, Json<Value>) {
    match FlowGraph::build(payload) {
        Ok(graph) => match graph.get_execution_order() {
            Ok(order) => (
                StatusCode::OK,
                Json(serde_json::json!({ "valid": true, "execution_order": order })),
            ),
            Err(e) => (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "valid": false, "error": e.to_string() })),
            ),
        },
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "valid": false, "error": e.to_string() })),
        ),
    }
}

#[utoipa::path(
    get,
    path = "/v1/flows/{id}",
    params(
        ("id" = String, Path, description = "Flow blueprint ID")
    ),
    responses(
        (status = 200, description = "Flow blueprint retrieved", body = FlowDefinition),
        (status = 404, description = "Flow not found")
    ),
    tag = "Flows"
)]
async fn get_flow(
    Path(flow_id): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<FlowDefinition>, StatusCode> {
    {
        let flows = state.flows.read().await;
        if let Some(f) = flows.get(&flow_id) {
            return Ok(Json(f.clone()));
        }
    }

    if let Some(db) = &state.db {
        match persistence::fetch_flow_definition(db, &flow_id).await {
            Ok(Some(def)) => {
                let mut flows = state.flows.write().await;
                flows.insert(flow_id.clone(), def.clone());
                return Ok(Json(def));
            }
            Ok(None) => return Err(StatusCode::NOT_FOUND),
            Err(e) => {
                tracing::error!("DB error retrieving flow: {:?}", e);
                return Err(StatusCode::INTERNAL_SERVER_ERROR);
            }
        }
    }

    Err(StatusCode::NOT_FOUND)
}

#[utoipa::path(
    get,
    path = "/v1/flows/{id}/graph",
    params(
        ("id" = String, Path, description = "Flow blueprint ID")
    ),
    responses(
        (status = 200, description = "Flow graph (definition + metadata)", body = Value),
        (status = 500, description = "Internal server error")
    ),
    tag = "Flows"
)]
async fn get_flow_graph(
    Path(flow_id): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<Value>, StatusCode> {
    let db = match &state.db {
        Some(d) => d,
        None => return Err(StatusCode::SERVICE_UNAVAILABLE),
    };
    let graph = persistence::fetch_full_graph(db, &flow_id)
        .await
        .map_err(|e| {
            tracing::error!("DB error retrieving graph: {:?}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json(graph))
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
struct CreateThreadRunRequest {
    flow_id: String,
    initial_context: Option<HashMap<String, Value>>,
}

#[utoipa::path(
    post,
    path = "/v1/threads",
    request_body = CreateThreadRunRequest,
    responses(
        (status = 200, description = "Thread execution started", body = Value),
        (status = 404, description = "Flow blueprint not found"),
        (status = 500, description = "Internal server error")
    )
)]
async fn create_thread_run(
    State(state): State<AppState>,
    Json(payload): Json<CreateThreadRunRequest>,
) -> Result<Json<Value>, StatusCode> {
    let flow_def = {
        let flows = state.flows.read().await;
        flows.get(&payload.flow_id).cloned()
    };

    let flow_def = match flow_def {
        Some(f) => f,
        None => {
            if payload.flow_id == "legal_processing_pipeline" {
                get_default_legal_flow()
            } else {
                info!("Flow blueprint '{}' not found", payload.flow_id);
                return Err(StatusCode::NOT_FOUND);
            }
        }
    };

    let yaml_content = serde_yaml::to_string(&flow_def)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut executor = FlowExecutor::new(flow_def.id.clone(), state.db.clone());
    if let Some(ctx) = payload.initial_context {
        executor.context = ctx;
    }
    let execution_id = executor.execution_id.clone();

    // Setup channel for progress updates
    let (state_tx, mut state_rx) = tokio::sync::mpsc::unbounded_channel();
    executor = executor.with_sender(state_tx);

    // Initial state setup in memory
    let initial_state = FlowExecutionState {
        flow_id: flow_def.id.clone(),
        execution_id: execution_id.clone(),
        status: "Started".to_string(),
        current_node: None,
        context: executor.context.clone(),
        error: None,
        node_statuses: executor.node_statuses.clone(),
    };
    
    {
        let mut execs = state.executions.write().await;
        execs.insert(execution_id.clone(), initial_state);
    }

    // Spawn memory-map updates task
    let executions_clone = state.executions.clone();
    tokio::spawn(async move {
        while let Some(updated_state) = state_rx.recv().await {
            let mut execs = executions_clone.write().await;
            execs.insert(updated_state.execution_id.clone(), updated_state);
        }
    });

    // Spawn executor in background
    tokio::spawn(async move {
        if let Err(e) = executor.run_flow(&yaml_content).await {
            tracing::error!("❌ [bgustflow] Flow execution failed: {:?}", e);
        }
    });

    Ok(Json(serde_json::json!({
        "execution_id": execution_id,
        "status": "Started",
        "flow_id": flow_def.id
    })))
}

#[utoipa::path(
    get,
    path = "/v1/threads/{id}/state",
    params(
        ("id" = String, Path, description = "Execution ID")
    ),
    responses(
        (status = 200, description = "Execution state", body = FlowExecutionState),
        (status = 404, description = "Execution not found")
    )
)]
async fn get_execution_state(
    Path(execution_id): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<FlowExecutionState>, StatusCode> {
    let execs = state.executions.read().await;
    if let Some(exec_state) = execs.get(&execution_id) {
        return Ok(Json(exec_state.clone()));
    }

    // Fallback: Check SurrealDB directly
    if let Some(db) = &state.db {
        let record_id = format!("flow_executions:{}", execution_id);
        let record: Option<Value> = db.select(&record_id).await
            .map(|v: Vec<Value>| v.into_iter().next())
            .map_err(|e| {
                tracing::error!("DB error retrieving state: {:?}", e);
                StatusCode::INTERNAL_SERVER_ERROR
            })?;
        
        if let Some(rec) = record {
            if let Ok(exec_state) = serde_json::from_value::<FlowExecutionState>(rec) {
                return Ok(Json(exec_state));
            }
        }
    }

    Err(StatusCode::NOT_FOUND)
}

#[utoipa::path(
    get,
    path = "/v1/threads",
    responses(
        (status = 200, description = "List of execution states", body = Vec<FlowExecutionState>)
    )
)]
async fn list_executions(
    State(state): State<AppState>,
) -> Json<Vec<FlowExecutionState>> {
    let execs = state.executions.read().await;
    let list: Vec<FlowExecutionState> = execs.values().cloned().collect();
    Json(list)
}

#[utoipa::path(
    get,
    path = "/v1/threads/{id}/nodes",
    params(
        ("id" = String, Path, description = "Execution ID")
    ),
    responses(
        (status = 200, description = "Per-node execution status timeline", body = Value),
        (status = 404, description = "Execution not found"),
        (status = 500, description = "Internal server error")
    ),
    tag = "Threads"
)]
async fn get_execution_node_statuses(
    Path(execution_id): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<Value>, StatusCode> {
    let db = state.db.as_ref().ok_or(StatusCode::SERVICE_UNAVAILABLE)?;

    {
        let execs = state.executions.read().await;
        if !execs.contains_key(&execution_id) {
            return Err(StatusCode::NOT_FOUND);
        }
    }

    let statuses = persistence::fetch_node_statuses(db, &execution_id)
        .await
        .map_err(|e| {
            tracing::error!("DB error retrieving node statuses: {:?}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;
    Ok(Json(statuses))
}

fn get_default_legal_flow() -> FlowDefinition {
    serde_yaml::from_str(r#"
id: "legal_processing_pipeline"
nodes:
  - id: "incoming_webhook"
    node_type: "WebhookTrigger"
    config:
      document_id: "law_doc_v2"
      user: "august"
  - id: "query_local_model"
    node_type: "ForgeModelNode"
    config:
      model_type: "BERT"
      project_id: "bertlegal"
  - id: "clean_data"
    node_type: "ETLNode"
    config:
      filter_column: "jurisdiction"
  - id: "send_report"
    node_type: "SMTPAction"
    config:
      to: "admin@bgust.corp"
      subject: "Pipeline Legal Completado"
edges:
  - from: "incoming_webhook"
    to: "query_local_model"
  - from: "query_local_model"
    to: "clean_data"
  - from: "clean_data"
    to: "send_report"
 "#).unwrap()
}

#[derive(OpenApi)]
#[openapi(
    paths(
        health,
        register_flow,
        validate_flow,
        get_flow,
        get_flow_graph,
        create_thread_run,
        get_execution_state,
        get_execution_node_statuses,
        list_executions,
    ),
    components(
        schemas(
            FlowDefinition,
            FlowExecutionState,
            CreateThreadRunRequest,
        )
    ),
    info(
        title = "bgustflow — Workflow & Agent Orchestrator",
        description = "DAG-based workflow orchestration microservice. Supports flow registration, thread execution, per-node status tracking, and execution state with optional SurrealDB persistence.",
        version = "0.2.0",
        contact(name = "B-GUST", email = "augustbenitogroup@gmail.com", url = "https://bgustops.com")
    ),
    servers(
        (url = "http://localhost:5005", description = "Local development"),
    ),
    tags(
        (name = "Flows", description = "Workflow blueprint management"),
        (name = "Threads", description = "Execution thread lifecycle"),
    ),
)]
struct ApiDoc;
