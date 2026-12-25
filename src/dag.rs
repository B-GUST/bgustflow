use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use petgraph::graph::{DiGraph, NodeIndex};
use petgraph::algo::toposort;
use anyhow::{Result, anyhow};
use serde_json::Value;
use utoipa::ToSchema;

/// One node of a workflow blueprint: an id, a handler name and its config.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct NodeDefinition {
    /// Node identifier, unique within the flow.
    pub id: String,
    /// Handler that runs this node, e.g. `WebhookTrigger` or `APIAction`.
    pub node_type: String,
    /// Handler-specific configuration payload.
    pub config: Value,
}

/// Directed dependency between two nodes of a workflow blueprint.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct EdgeDefinition {
    /// Identifier of the node that must run first.
    pub from: String,
    /// Identifier of the node that depends on `from`.
    pub to: String,
}

/// Declarative workflow blueprint: nodes plus the edges that order them.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct FlowDefinition {
    /// Blueprint identifier, unique within the registry.
    pub id: String,
    /// Nodes belonging to this flow.
    pub nodes: Vec<NodeDefinition>,
    /// Dependencies defining the execution order of the nodes.
    pub edges: Vec<EdgeDefinition>,
}

/// A [`FlowDefinition`] compiled into a directed acyclic graph.
pub struct FlowGraph {
    /// Blueprint the graph was compiled from.
    pub definition: FlowDefinition,
    /// Directed graph of node ids.
    pub graph: DiGraph<String, ()>,
    /// Lookup from node id to its index in `graph`.
    pub node_map: HashMap<String, NodeIndex>,
}

impl FlowGraph {
    /// Compiles `definition` into a graph, failing on edges to unknown nodes.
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

    /// Returns node ids in topological order, or an error if the flow has a cycle.
    pub fn get_execution_order(&self) -> Result<Vec<String>> {
        let sorted = toposort(&self.graph, None)
            .map_err(|e| anyhow!("Flow contains a cycle (not acyclic): {:?}", e))?;

        let order = sorted.iter()
            .map(|idx| self.graph[*idx].clone())
            .collect();

        Ok(order)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str) -> NodeDefinition {
        NodeDefinition {
            id: id.to_string(),
            node_type: "WebhookTrigger".to_string(),
            config: Value::Null,
        }
    }

    fn edge(from: &str, to: &str) -> EdgeDefinition {
        EdgeDefinition {
            from: from.to_string(),
            to: to.to_string(),
        }
    }

    #[test]
    fn execution_order_for_linear_dag() {
        let def = FlowDefinition {
            id: "linear".to_string(),
            nodes: vec![node("a"), node("b"), node("c")],
            edges: vec![edge("a", "b"), edge("b", "c")],
        };
        let graph = FlowGraph::build(def).expect("linear DAG must build");
        let order = graph.get_execution_order().expect("linear DAG is acyclic");
        assert_eq!(order, vec!["a".to_string(), "b".to_string(), "c".to_string()]);
    }

    #[test]
    fn execution_order_for_diamond_dag() {
        let def = FlowDefinition {
            id: "diamond".to_string(),
            nodes: vec![node("a"), node("b"), node("c"), node("d")],
            edges: vec![
                edge("a", "b"),
                edge("a", "c"),
                edge("b", "d"),
                edge("c", "d"),
            ],
        };
        let graph = FlowGraph::build(def).expect("diamond DAG must build");
        let order = graph.get_execution_order().expect("diamond DAG is acyclic");
        assert_eq!(order.len(), 4);
        assert_eq!(order[0], "a");
        assert_eq!(order[3], "d");
        assert!(order[1] == "b" || order[1] == "c");
        assert!(order[2] == "b" || order[2] == "c");
        assert_ne!(order[1], order[2]);
    }

    #[test]
    fn cycle_returns_error() {
        let def = FlowDefinition {
            id: "cyclic".to_string(),
            nodes: vec![node("a"), node("b")],
            edges: vec![edge("a", "b"), edge("b", "a")],
        };
        let graph = FlowGraph::build(def).expect("cycle still builds");
        assert!(graph.get_execution_order().is_err());
    }

    #[test]
    fn edge_to_missing_node_returns_error() {
        let def = FlowDefinition {
            id: "dangling".to_string(),
            nodes: vec![node("a")],
            edges: vec![edge("a", "ghost")],
        };
        assert!(FlowGraph::build(def).is_err());
    }

    #[test]
    fn edge_from_missing_node_returns_error() {
        let def = FlowDefinition {
            id: "dangling_from".to_string(),
            nodes: vec![node("a")],
            edges: vec![edge("ghost", "a")],
        };
        assert!(FlowGraph::build(def).is_err());
    }
}
