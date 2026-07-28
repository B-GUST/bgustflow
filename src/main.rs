mod dag;
mod executor;

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use axum::{
    routing::{get, post},
    extract::{Path, State},
    http::StatusCode,
    Json, Router,
};
use serde::Deserialize;
use serde_json::Value;
use surrealdb::engine::remote::http::{Client, Http};
use surrealdb::Surreal;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use tracing::info;

use crate::dag::FlowDefinition;
use crate::executor::{FlowExecutionState, FlowExecutor};

#[derive(Clone)]
pub struct AppState {
    pub executions: Arc<RwLock<HashMap<String, FlowExecutionState>>>,
    pub flows: Arc<RwLock<HashMap<String, FlowDefinition>>>,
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

    // Build routes
    let app = Router::new()
        .route("/health", get(health))
        .route("/v1/flows", post(register_flow))
        .route("/v1/threads", get(list_executions).post(create_thread_run))
        .route("/v1/threads/:id/state", get(get_execution_state))
        .layer(TraceLayer::new_for_http())
        .layer(bgust_common::config::cors_layer())
        .with_state(state);

    let port = 5005;
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{}", port)).await?;
    info!("📡 Web server listening on http://localhost:{}", port);
    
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
                username: &user,
                password: &pass,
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

async fn health() -> &'static str {
    "{\"status\":\"ok\",\"service\":\"bgustflow\"}"
}

async fn register_flow(
    State(state): State<AppState>,
    Json(payload): Json<FlowDefinition>,
) -> Result<Json<Value>, StatusCode> {
    let flow_id = payload.id.clone();
    let mut flows = state.flows.write().await;
    flows.insert(flow_id.clone(), payload);
    info!("Registered new flow blueprint: '{}'", flow_id);
    Ok(Json(serde_json::json!({
        "status": "Registered",
        "flow_id": flow_id
    })))
}

#[derive(Debug, Deserialize)]
struct CreateThreadRunRequest {
    flow_id: String,
    initial_context: Option<HashMap<String, Value>>,
}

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

async fn list_executions(
    State(state): State<AppState>,
) -> Json<Vec<FlowExecutionState>> {
    let execs = state.executions.read().await;
    let list: Vec<FlowExecutionState> = execs.values().cloned().collect();
    Json(list)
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
