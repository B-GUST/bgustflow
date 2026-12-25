use crate::dag::{EdgeDefinition, FlowDefinition, NodeDefinition};
use anyhow::{anyhow, Result};
use serde_json::{json, Value};
use std::collections::HashSet;
use surrealdb::engine::remote::http::Client;
use surrealdb::Surreal;

/// Lists the ids of every flow blueprint persisted in SurrealDB.
pub async fn list_flow_ids(db: &Surreal<Client>) -> Result<Vec<String>> {
    let mut response = db
        .query("SELECT id FROM flow_definitions")
        .await
        .map_err(|e| anyhow!("DB error listing flow ids: {:?}", e))?;
    let rows: Vec<Value> = response
        .take(0)
        .map_err(|e| anyhow!("DB error parsing flow ids: {:?}", e))?;

    let mut ids = HashSet::new();
    for row in rows {
        if let Some(id) = row.get("id").and_then(|v| v.as_str()) {
            if let Some(name) = id.split_once(':').map(|(_, n)| n.to_string()) {
                ids.insert(name);
            }
        }
    }
    Ok(ids.into_iter().collect())
}

/// Stores `flow` in SurrealDB and returns the record id it was written to.
pub async fn upsert_flow_definition(
    db: &Surreal<Client>,
    flow: &FlowDefinition,
) -> Result<String> {
    let nodes_json = serde_json::to_string(&flow.nodes)?;
    let edges_json = serde_json::to_string(&flow.edges)?;

    let mut response = db
        .query(
            "CREATE flow_definitions CONTENT { \
                id: $id, \
                node_count: $node_count, \
                edge_count: $edge_count, \
                nodes: $nodes, \
                edges: $edges, \
                updated_at: time::now() \
            }",
        )
        .bind(("id", flow.id.as_str()))
        .bind(("node_count", flow.nodes.len() as i64))
        .bind(("edge_count", flow.edges.len() as i64))
        .bind(("nodes", nodes_json.as_str()))
        .bind(("edges", edges_json.as_str()))
        .await
        .map_err(|e| anyhow!("DB error upserting flow definition: {:?}", e))?;

    let created: Vec<Value> = response
        .take(0)
        .map_err(|e| anyhow!("DB error parsing upsert response: {:?}", e))?;

    let record_id = created
        .first()
        .and_then(|v| v.get("id").cloned())
        .ok_or_else(|| anyhow!("No record id returned for flow definition"))?;

    Ok(record_id.to_string())
}

/// Loads a single flow blueprint by id, or `None` when it is not stored.
pub async fn fetch_flow_definition(
    db: &Surreal<Client>,
    flow_id: &str,
) -> Result<Option<FlowDefinition>> {
    let query = "SELECT * FROM flow_definitions WHERE id = $id LIMIT 1";
    let mut response = db
        .query(query)
        .bind(("id", flow_id))
        .await
        .map_err(|e| anyhow!("DB error fetching flow: {:?}", e))?;

    let rows: Vec<Value> = response
        .take(0)
        .map_err(|e| anyhow!("DB error parsing flow: {:?}", e))?;

    let Some(row) = rows.into_iter().next() else {
        return Ok(None);
    };

    let nodes_raw = row
        .get("nodes")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("Missing 'nodes' in flow record"))?;
    let edges_raw = row
        .get("edges")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("Missing 'edges' in flow record"))?;

    let nodes: Vec<NodeDefinition> = serde_json::from_str(nodes_raw)
        .map_err(|e| anyhow!("Failed to parse stored nodes: {:?}", e))?;
    let edges: Vec<EdgeDefinition> = serde_json::from_str(edges_raw)
        .map_err(|e| anyhow!("Failed to parse stored edges: {:?}", e))?;

    Ok(Some(FlowDefinition {
        id: flow_id.to_string(),
        nodes,
        edges,
    }))
}

/// Returns the stored blueprint of `flow_id` wrapped in a `flow_id` envelope.
pub async fn fetch_full_graph(
    db: &Surreal<Client>,
    flow_id: &str,
) -> Result<Value> {
    let mut flow_resp = db
        .query("SELECT * FROM flow_definitions WHERE id = $id LIMIT 1")
        .bind(("id", flow_id))
        .await
        .map_err(|e| anyhow!("DB error fetching flow: {:?}", e))?;
    let flows: Vec<Value> = flow_resp
        .take(0)
        .map_err(|e| anyhow!("DB error parsing flow: {:?}", e))?;

    let flow_meta = flows.into_iter().next();

    Ok(json!({
        "flow_id": flow_id,
        "definition": flow_meta,
    }))
}

/// Writes one execution status row for a node, keeping its error if any.
pub async fn record_node_status(
    db: &Surreal<Client>,
    execution_id: &str,
    flow_id: &str,
    node_id: &str,
    status: &str,
    error: Option<&str>,
) -> Result<()> {
    let record_id = format!("flow_node_status:⟨{}⟩:⟨{}⟩", execution_id, node_id);
    let _: Vec<Value> = db
        .query(
            "CREATE flow_node_status CONTENT { \
                execution_id: $execution_id, \
                flow_id: $flow_id, \
                node_id: $node_id, \
                status: $status, \
                error: $error, \
                updated_at: time::now() \
            }",
        )
        .bind(("execution_id", execution_id))
        .bind(("flow_id", flow_id))
        .bind(("node_id", node_id))
        .bind(("status", status))
        .bind(("error", error.unwrap_or("")))
        .await
        .map_err(|e| anyhow!("DB error recording node status: {:?}", e))?
        .take(0)
        .map_err(|e| anyhow!("DB error parsing node status response: {:?}", e))?;

    let _ = record_id;
    Ok(())
}

/// Returns every per-node status row recorded for an execution, oldest first.
pub async fn fetch_node_statuses(
    db: &Surreal<Client>,
    execution_id: &str,
) -> Result<Value> {
    let mut resp = db
        .query(
            "SELECT * FROM flow_node_status WHERE execution_id = $execution_id ORDER BY updated_at ASC",
        )
        .bind(("execution_id", execution_id))
        .await
        .map_err(|e| anyhow!("DB error fetching node statuses: {:?}", e))?;
    let rows: Vec<Value> = resp
        .take(0)
        .map_err(|e| anyhow!("DB error parsing node statuses: {:?}", e))?;

    Ok(json!({
        "execution_id": execution_id,
        "node_statuses": rows,
    }))
}
