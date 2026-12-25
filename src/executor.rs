use crate::dag::{FlowDefinition, FlowGraph, NodeDefinition};
use crate::persistence;
use anyhow::{Result, anyhow};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::net::IpAddr;
use std::time::Duration;
use surrealdb::engine::remote::http::Client;
use surrealdb::Surreal;
use utoipa::ToSchema;
use uuid::Uuid;

/// Anti-SSRF guard for outbound action URLs (`APIAction`).
///
/// Only `http`/`https` URLs pointing at public hosts are allowed. Blocked:
/// schemes other than http/https, `localhost` / `*.local` / `*.internal` hosts,
/// IPv4 loopback/private/link-local(169.254.0.0/16)/unspecified addresses and
/// IPv6 loopback/ULA(fc00::/7)/link-local(fe80::/10)/IPv4-mapped addresses.
///
/// Host classification uses `host_str()` plus `std::net::IpAddr` parsing because
/// `reqwest::Url` re-exports only `url::Url`, not `url::Host`.
pub fn validate_action_url(raw: &str) -> Result<reqwest::Url> {
    let parsed = reqwest::Url::parse(raw).map_err(|e| anyhow!("Invalid URL '{}': {}", raw, e))?;

    match parsed.scheme() {
        "http" | "https" => {}
        other => {
            return Err(anyhow!(
                "Blocked URL scheme '{}' in '{}' (only http/https allowed)",
                other,
                raw
            ));
        }
    }

    let host_raw = parsed
        .host_str()
        .ok_or_else(|| anyhow!("URL '{}' has no host", raw))?
        .to_ascii_lowercase();
    let host_str = host_raw
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.');

    if let Ok(ip) = host_str.parse::<IpAddr>() {
        match ip {
            IpAddr::V4(v4) => {
                if v4.is_loopback()
                    || v4.is_private()
                    || v4.is_link_local()
                    || v4.is_unspecified()
                {
                    return Err(anyhow!("Blocked private/loopback IP '{}' in '{}'", ip, raw));
                }
            }
            IpAddr::V6(v6) => {
                let segments = v6.segments();
                let is_ula = segments[0] & 0xfe00 == 0xfc00; // fc00::/7
                let is_link_local = segments[0] & 0xffc0 == 0xfe80; // fe80::/10
                let is_mapped_v4_bad = v6
                    .to_ipv4_mapped()
                    .map(|v4| {
                        v4.is_loopback()
                            || v4.is_private()
                            || v4.is_link_local()
                            || v4.is_unspecified()
                    })
                    .unwrap_or(false);
                if v6.is_loopback()
                    || v6.is_unspecified()
                    || is_ula
                    || is_link_local
                    || is_mapped_v4_bad
                {
                    return Err(anyhow!("Blocked private/loopback IPv6 '{}' in '{}'", ip, raw));
                }
            }
        }
    } else if host_str.is_empty()
        || host_str == "localhost"
        || host_str.ends_with(".localhost")
        || host_str.ends_with(".local")
        || host_str.ends_with(".internal")
    {
        return Err(anyhow!("Blocked internal host '{}' in '{}'", host_str, raw));
    }

    Ok(parsed)
}

/// Snapshot of a flow execution: status, active node, context and node results.
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct FlowExecutionState {
    /// Blueprint being executed.
    pub flow_id: String,
    /// Identifier of this particular run.
    pub execution_id: String,
    /// Lifecycle status: `Started`, `Running`, `Completed` or `Failed`.
    pub status: String,
    /// Node that is running or ran last, if any.
    pub current_node: Option<String>,
    /// Shared execution context passed from node to node.
    pub context: HashMap<String, Value>,
    /// Failure message when `status` is `Failed`.
    pub error: Option<String>,
    /// Per-node status keyed by node id.
    pub node_statuses: HashMap<String, String>,
}

/// Runs a [`FlowDefinition`] node by node, checkpointing state as it goes.
pub struct FlowExecutor {
    /// Blueprint being executed.
    pub flow_id: String,
    /// Identifier of this particular run.
    pub execution_id: String,
    /// Shared execution context passed from node to node.
    pub context: HashMap<String, Value>,
    /// Per-node status keyed by node id.
    pub node_statuses: HashMap<String, String>,
    /// Optional SurrealDB handle used for checkpoints.
    pub db: Option<Surreal<Client>>,
    /// Optional channel used to publish state snapshots to the caller.
    pub state_tx: Option<tokio::sync::mpsc::UnboundedSender<FlowExecutionState>>,
}

impl FlowExecutor {
    /// Creates an executor for `flow_id` with a fresh run id and empty context.
    pub fn new(flow_id: String, db: Option<Surreal<Client>>) -> Self {
        Self {
            flow_id,
            execution_id: Uuid::new_v4().to_string(),
            context: HashMap::new(),
            node_statuses: HashMap::new(),
            db,
            state_tx: None,
        }
    }

    /// Attaches the channel used to publish state snapshots to the caller.
    pub fn with_sender(mut self, tx: tokio::sync::mpsc::UnboundedSender<FlowExecutionState>) -> Self {
        self.state_tx = Some(tx);
        self
    }

    /// Executes `yaml_content` in topological order, stopping at the first failed node.
    pub async fn run_flow(&mut self, yaml_content: &str) -> Result<()> {
        let definition: FlowDefinition = serde_yaml::from_str(yaml_content)
            .map_err(|e| anyhow!("Failed to parse YAML flow definition: {:?}", e))?;

        let graph = FlowGraph::build(definition.clone())?;
        let order = graph.get_execution_order()?;

        tracing::info!("📝 [bgustflow] Executing flow '{}' with {} nodes.", self.flow_id, order.len());

        self.save_checkpoint("Started", None).await?;

        for node_id in order {
            let node = definition.nodes.iter().find(|n| n.id == node_id)
                .ok_or_else(|| anyhow!("Node '{}' definition not found", node_id))?;

            self.save_checkpoint("Running", Some(&node_id)).await?;
            self.persist_node_status(&node_id, "Running", None).await;

            let result = self.execute_node(node).await;
            match result {
                Ok(()) => {
                    self.node_statuses.insert(node_id.clone(), "Completed".to_string());
                    self.persist_node_status(&node_id, "Completed", None).await;
                }
                Err(e) => {
                    let err_msg = format!("{:?}", e);
                    self.node_statuses.insert(node_id.clone(), "Failed".to_string());
                    self.persist_node_status(&node_id, "Failed", Some(&err_msg)).await;
                    self.save_checkpoint_with_error("Failed", Some(&node_id), Some(&err_msg)).await?;
                    return Err(anyhow!("Node '{}' execution failed: {:?}", node_id, e));
                }
            }
        }

        self.save_checkpoint("Completed", None).await?;
        tracing::info!("✅ [bgustflow] Flow '{}' finished successfully!", self.flow_id);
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
                node_statuses: self.node_statuses.clone(),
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
                "node_statuses": self.node_statuses,
            });

            let _: Vec<Value> = db.update(&record_id).content(data).await?;
            tracing::info!("💾 [bgustflow] Checkpoint saved to DB: status={}, node={:?}, error={:?}", status, node_str, error);
        }
        Ok(())
    }

    async fn persist_node_status(&self, node_id: &str, status: &str, error: Option<&str>) {
        if let Some(db) = &self.db {
            if let Err(e) = persistence::record_node_status(
                db,
                &self.execution_id,
                &self.flow_id,
                node_id,
                status,
                error,
            )
            .await
            {
                tracing::warn!("⚠️ [bgustflow] Failed to persist node status for '{}': {:?}", node_id, e);
            }
        }
    }

    async fn execute_node(&mut self, node: &NodeDefinition) -> Result<()> {
        tracing::info!("🚀 [bgustflow] Node '{}' [{}]: Executing...", node.id, node.node_type);

        match node.node_type.as_str() {
            "WebhookTrigger" => {
                tracing::info!("Triggered by Webhook. Initializing context...");
                self.context.insert("trigger_data".to_string(), node.config.clone());
            }
            "APIAction" => {
                let url = node.config["url"].as_str().ok_or_else(|| anyhow!("Missing 'url' config"))?;
                let method = node.config["method"].as_str().unwrap_or("GET").to_ascii_uppercase();
                let url = validate_action_url(url)?;
                tracing::info!("Calling endpoint ({}): {}...", method, url);

                let client = reqwest::Client::builder()
                    .timeout(Duration::from_secs(15))
                    .redirect(reqwest::redirect::Policy::none())
                    .build()?;

                let resp = match method.as_str() {
                    "GET" => client.get(url.clone()).send().await?,
                    "POST" => client.post(url.clone()).json(&self.context).send().await?,
                    "PUT" => client.put(url.clone()).json(&self.context).send().await?,
                    "DELETE" => client.delete(url.clone()).send().await?,
                    other => return Err(anyhow!("Unsupported HTTP method '{}'", other)),
                };

                let status = resp.status().as_u16();
                let body: Value = resp.json().await.unwrap_or(Value::Null);

                self.context.insert(format!("{}_status", node.id), Value::from(status));
                self.context.insert(format!("{}_output", node.id), body);

                if !(200..300).contains(&status) {
                    return Err(anyhow!("APIAction call to '{}' failed with status {}", url, status));
                }
            }
            "SMTPAction" => {
                return Err(anyhow!("NotImplemented: SMTPAction requires configured SMTP relay"));
            }
            "ForgeModelNode" => {
                let model_type = node.config["model_type"].as_str().unwrap_or("BERT");
                let project_id = node.config["project_id"].as_str().unwrap_or("legal");

                // Real HTTP invocation: LLM chat completions on the inference
                // service, model prediction on the model server. Never fake output.
                let (base_url, endpoint) = if model_type == "LLM" {
                    (
                        bgust_common::config::env_or("BGUST_INFER_URL", "http://127.0.0.1:8000"),
                        "/v1/chat/completions",
                    )
                } else {
                    (
                        bgust_common::config::env_or("BGUST_SERVER_URL", "http://127.0.0.1:3000"),
                        "/v1/models/predict",
                    )
                };
                let url = format!("{}{}", base_url.trim_end_matches('/'), endpoint);
                tracing::info!("🧠 [FORGE MODEL] Querying model: {} for project: {} at {}", model_type, project_id, url);

                let client = reqwest::Client::builder()
                    .timeout(Duration::from_secs(30))
                    .build()?;

                let mut request = client.post(url.clone());
                if let Ok(token) = std::env::var("BGUST_SERVICE_TOKEN") {
                    if !token.is_empty() {
                        request = request.bearer_auth(token);
                    }
                }

                let payload = serde_json::json!({
                    "model": model_type,
                    "project_id": project_id,
                    "input": self.context,
                });

                let resp = request
                    .json(&payload)
                    .send()
                    .await
                    .map_err(|e| anyhow!("ForgeModelNode call to '{}' failed: {}", url, e))?;
                let status = resp.status().as_u16();
                let body: Value = resp.json().await.unwrap_or(Value::Null);

                if !(200..300).contains(&status) {
                    return Err(anyhow!("ForgeModelNode service at '{}' returned status {}", url, status));
                }

                self.context.insert(format!("{}_prediction", node.id), body);
            }
            "ETLNode" => {
                return Err(anyhow!("NotImplemented: ETLNode requires configured bgustengineer pipeline"));
            }
            _ => {
                return Err(anyhow!("Unknown node type: '{}'", node.node_type));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_action_url_accepts_public_https() {
        let url = validate_action_url("https://api.example.com/v1")
            .expect("public https URL must be accepted");
        assert_eq!(url.host_str(), Some("api.example.com"));
    }

    #[test]
    fn validate_action_url_rejects_private_and_unsafe_targets() {
        let rejected = [
            "http://127.0.0.1",
            "http://169.254.169.254/latest/meta-data/",
            "http://[::1]/",
            "http://localhost",
            "file:///etc/passwd",
        ];
        for raw in rejected {
            assert!(
                validate_action_url(raw).is_err(),
                "expected rejection for '{}'",
                raw
            );
        }
    }

    #[tokio::test]
    async fn smtp_action_returns_not_implemented() {
        let mut executor = FlowExecutor::new("test-flow".to_string(), None);
        let node = NodeDefinition {
            id: "smtp".to_string(),
            node_type: "SMTPAction".to_string(),
            config: serde_json::json!({ "to": "admin@example.com", "subject": "x" }),
        };
        let err = executor
            .execute_node(&node)
            .await
            .expect_err("SMTPAction must not pretend success");
        assert!(err.to_string().contains("NotImplemented"));
    }

    #[tokio::test]
    async fn etl_node_returns_not_implemented() {
        let mut executor = FlowExecutor::new("test-flow".to_string(), None);
        let node = NodeDefinition {
            id: "etl".to_string(),
            node_type: "ETLNode".to_string(),
            config: serde_json::json!({ "filter_column": "jurisdiction" }),
        };
        let err = executor
            .execute_node(&node)
            .await
            .expect_err("ETLNode must not pretend success");
        assert!(err.to_string().contains("NotImplemented"));
    }
}
