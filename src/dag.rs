use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use petgraph::graph::{DiGraph, NodeIndex};
use petgraph::algo::toposort;
use anyhow::{Result, anyhow};
use serde_json::Value;
use utoipa::ToSchema;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct NodeDefinition {
    pub id: String,
    pub node_type: String,
    pub config: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct EdgeDefinition {
    pub from: String,
    pub to: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct FlowDefinition {
    pub id: String,
    pub nodes: Vec<NodeDefinition>,
    pub edges: Vec<EdgeDefinition>,
}

pub struct FlowGraph {
    pub definition: FlowDefinition,
    pub graph: DiGraph<String, ()>,
    pub node_map: HashMap<String, NodeIndex>,
}

impl FlowGraph {
    pub fn build(definition: FlowDefinition) -> Result<Self> {
        let mut graph = DiGraph::new();
        let mut node_map = HashMap::new();

        for node in &definition.nodes {
            let idx = graph.add_node(node.id.clone());
            node_map.insert(node.id.clone(), idx);
        }

        for edge in &definition.edges {
            let from_idx = node_map.get(&edge.from)
                .ok_or_else(|| anyhow!("Node '{}' in edge from not found", edge.from))?;
            let to_idx = node_map.get(&edge.to)
                .ok_or_else(|| anyhow!("Node '{}' in edge to not found", edge.to))?;
            graph.add_edge(*from_idx, *to_idx, ());
        }

        Ok(Self {
            definition,
            graph,
            node_map,
        })
    }

    pub fn get_execution_order(&self) -> Result<Vec<String>> {
        let sorted = toposort(&self.graph, None)
            .map_err(|e| anyhow!("Flow contains a cycle (not acyclic): {:?}", e))?;

        let order = sorted.iter()
            .map(|idx| self.graph[*idx].clone())
            .collect();

        Ok(order)
    }
}
