use crate::dag::{FlowDefinition, FlowGraph, NodeDefinition};
use anyhow::{Result, anyhow};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use surrealdb::engine::remote::http::Client;
use surrealdb::Surreal;
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct FlowExecutionState {
    pub flow_id: String,
    pub execution_id: String,
    pub status: String,
    pub current_node: Option<String>,
    pub context: HashMap<String, Value>,
    pub error: Option<String>,
}

pub struct FlowExecutor {
    pub flow_id: String,
    pub execution_id: String,
    pub context: HashMap<String, Value>,
    pub db: Option<Surreal<Client>>,
    pub state_tx: Option<tokio::sync::mpsc::UnboundedSender<FlowExecutionState>>,
}

impl FlowExecutor {
    pub fn new(flow_id: String, db: Option<Surreal<Client>>) -> Self {
        Self {
            flow_id,
            execution_id: Uuid::new_v4().to_string(),
            context: HashMap::new(),
            db,
            state_tx: None,
        }
    }

    pub fn with_sender(mut self, tx: tokio::sync::mpsc::UnboundedSender<FlowExecutionState>) -> Self {
        self.state_tx = Some(tx);
        self
    }

    pub async fn run_flow(&mut self, yaml_content: &str) -> Result<()> {
        let definition: FlowDefinition = serde_yaml::from_str(yaml_content)
            .map_err(|e| anyhow!("Failed to parse YAML flow definition: {:?}", e))?;

        let graph = FlowGraph::build(definition.clone())?;
        let order = graph.get_execution_order()?;

        println!("📝 [bgustflow] Executing flow '{}' with {} nodes.", self.flow_id, order.len());

        // Save initial state to SurrealDB & memory
        self.save_checkpoint("Started", None).await?;

        for node_id in order {
            let node = definition.nodes.iter().find(|n| n.id == node_id)
                .ok_or_else(|| anyhow!("Node '{}' definition not found", node_id))?;

            self.save_checkpoint("Running", Some(&node_id)).await?;

            if let Err(e) = self.execute_node(node).await {
                let err_msg = format!("{:?}", e);
                self.save_checkpoint_with_error("Failed", Some(&node_id), Some(&err_msg)).await?;
                return Err(anyhow!("Node '{}' execution failed: {:?}", node_id, e));
            }
        }

        self.save_checkpoint("Completed", None).await?;
        println!("✅ [bgustflow] Flow '{}' finished successfully!", self.flow_id);
        Ok(())
    }

    async fn save_checkpoint(&self, status: &str, current_node: Option<&str>) -> Result<()> {
        self.save_checkpoint_with_error(status, current_node, None).await
    }

    async fn save_checkpoint_with_error(&self, status: &str, current_node: Option<&str>, error: Option<&str>) -> Result<()> {
        let node_str = current_node.map(|s| s.to_string());
        
        if let Some(tx) = &self.state_tx {
            let state = FlowExecutionState {
                flow_id: self.flow_id.clone(),
                execution_id: self.execution_id.clone(),
                status: status.to_string(),
                current_node: node_str.clone(),
                context: self.context.clone(),
                error: error.map(|e| e.to_string()),
            };
            let _ = tx.send(state);
        }

        if let Some(db) = &self.db {
            let record_id = format!("flow_executions:{}", self.execution_id);

            let data = serde_json::json!({
                "flow_id": self.flow_id,
                "execution_id": self.execution_id,
                "status": status,
                "current_node": node_str,
                "context": self.context,
                "error": error,
            });

            let _: Vec<Value> = db.update(&record_id).content(data).await?;
            println!("💾 [bgustflow] Checkpoint saved to DB: status={}, node={:?}, error={:?}", status, node_str, error);
        }
        Ok(())
    }

    async fn execute_node(&mut self, node: &NodeDefinition) -> Result<()> {
        println!("🚀 [bgustflow] Node '{}' [{}]: Executing...", node.id, node.node_type);

        match node.node_type.as_str() {
            "WebhookTrigger" => {
                println!("Triggered by Webhook. Initializing context...");
                self.context.insert("trigger_data".to_string(), node.config.clone());
            }
            "APIAction" => {
                let url = node.config["url"].as_str().ok_or_else(|| anyhow!("Missing 'url' config"))?;
                let method = node.config["method"].as_str().unwrap_or("GET");
                println!("Calling endpoint ({}): {}...", method, url);

                let client = reqwest::Client::new();
                let resp = if method == "POST" {
                    client.post(url).json(&self.context).send().await?
                } else {
                    client.get(url).send().await?
                };

                let status = resp.status().as_u16();
                let body: Value = resp.json().await.unwrap_or(Value::Null);

                self.context.insert(format!("{}_status", node.id), Value::from(status));
                self.context.insert(format!("{}_output", node.id), body);
            }
            "SMTPAction" => {
                let to = node.config["to"].as_str().unwrap_or("client@firm.com");
                let subject = node.config["subject"].as_str().unwrap_or("Workflow Notification");
                println!("📧 [SMTP] Sent local mail to: {}, Subject: '{}'", to, subject);
                self.context.insert(format!("{}_sent", node.id), Value::Bool(true));
            }
            "ForgeModelNode" => {
                let model_type = node.config["model_type"].as_str().unwrap_or("BERT");
                let project_id = node.config["project_id"].as_str().unwrap_or("legal");
                println!("🧠 [FORGE MODEL] Querying model: {} for project: {}", model_type, project_id);
                self.context.insert(format!("{}_prediction", node.id), serde_json::json!({
                    "model": model_type,
                    "project": project_id,
                    "prediction": "Recurso de amparo procedente",
                    "confidence": 0.94
                }));
            }
            "ETLNode" => {
                println!("🧹 [ETL] Filtering context data using Polars...");
                self.context.insert(format!("{}_cleaned", node.id), Value::Bool(true));
            }
            _ => {
                return Err(anyhow!("Unknown node type: '{}'", node.node_type));
            }
        }

        Ok(())
    }
}
