//! Mermaid, Graphviz DOT, and JSON DAG emitters.

use lakeflow_dag::PipelineGraph;
use std::collections::BTreeSet;
use std::fmt::Write;

/// Renders a pipeline DAG as a Mermaid `flowchart LR` diagram.
pub fn render_mermaid(graph: &PipelineGraph) -> String {
    let mut out = String::from("flowchart LR\n");
    let mut cycle_nodes = BTreeSet::new();
    for cycle in &graph.cycles {
        for n in cycle {
            cycle_nodes.insert(n.as_str());
        }
    }

    for node in &graph.nodes {
        let id = sanitize_id(&node.name);
        let label = format!("{} ({})", node.name, node.kind);
        if node.is_external {
            let _ = writeln!(out, "    {id}([\"{label}\"])");
            let _ = writeln!(out, "    style {id} stroke-dasharray: 5 5");
        } else if node.kind == "streaming_table" {
            let _ = writeln!(out, "    {id}[(\"{label}\")]");
        } else if node.kind == "materialized_view" {
            let _ = writeln!(out, "    {id}[\"{label}\"]");
        } else {
            let _ = writeln!(out, "    {id}{{\"{label}\"}}");
        }
        if cycle_nodes.contains(node.name.as_str()) {
            let _ = writeln!(out, "    style {id} stroke:#dc2626,stroke-width:2px");
        }
    }

    for edge in &graph.edges {
        let from = sanitize_id(&edge.from);
        let to = sanitize_id(&edge.to);
        let arrow = if edge.in_cycle {
            "-.cycle.->"
        } else if let Some(ref lbl) = edge.label {
            let _ = writeln!(out, "    {from} -->|\"{lbl}\"| {to}");
            continue;
        } else if edge.is_streaming {
            "==>|\"stream\"|"
        } else {
            "-->"
        };
        let _ = writeln!(out, "    {from} {arrow} {to}");
    }

    out
}

/// Renders a pipeline DAG as Graphviz DOT.
pub fn render_dot(graph: &PipelineGraph) -> String {
    let mut out = String::from("digraph lakeflow {\n    rankdir=LR;\n");
    for node in &graph.nodes {
        let style = if node.is_external { "dashed" } else { "solid" };
        let shape = match node.kind.as_str() {
            "streaming_table" => "cylinder",
            "materialized_view" => "box",
            "external_source" => "ellipse",
            _ => "diamond",
        };
        let _ = writeln!(
            out,
            "    \"{}\" [shape={shape}, style={style}, label=\"{}\\n({})\"];",
            escape_dot(&node.name),
            escape_dot(&node.name),
            escape_dot(&node.kind)
        );
    }
    for edge in &graph.edges {
        let mut attrs = Vec::new();
        if let Some(ref lbl) = edge.label {
            attrs.push(format!("label=\"{}\"", escape_dot(lbl)));
        } else if edge.is_streaming {
            attrs.push("label=\"stream\"".to_string());
        }
        if edge.in_cycle {
            attrs.push("color=\"red\"".to_string());
            attrs.push("style=\"dashed\"".to_string());
        }
        if attrs.is_empty() {
            let _ = writeln!(
                out,
                "    \"{}\" -> \"{}\";",
                escape_dot(&edge.from),
                escape_dot(&edge.to)
            );
        } else {
            let _ = writeln!(
                out,
                "    \"{}\" -> \"{}\" [{}];",
                escape_dot(&edge.from),
                escape_dot(&edge.to),
                attrs.join(", ")
            );
        }
    }
    out.push_str("}\n");
    out
}

/// Renders a pipeline DAG as deterministic pretty JSON.
pub fn render_graph_json(graph: &PipelineGraph) -> Result<String, serde_json::Error> {
    serde_json::to_string_pretty(graph)
}

fn sanitize_id(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn escape_dot(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use lakeflow_dag::model::{PipelineEdge, PipelineNode};

    fn sample_graph() -> PipelineGraph {
        PipelineGraph {
            nodes: vec![
                PipelineNode {
                    name: "ext.raw.events".to_string(),
                    kind: "external_source".to_string(),
                    is_external: true,
                    expectation_count: 0,
                    file: String::new(),
                },
                PipelineNode {
                    name: "bronze_events".to_string(),
                    kind: "streaming_table".to_string(),
                    is_external: false,
                    expectation_count: 0,
                    file: "src/p.sql".to_string(),
                },
                PipelineNode {
                    name: "dim_users".to_string(),
                    kind: "streaming_table".to_string(),
                    is_external: false,
                    expectation_count: 1,
                    file: "src/p.py".to_string(),
                },
                PipelineNode {
                    name: "cyc\"a".to_string(),
                    kind: "materialized_view".to_string(),
                    is_external: false,
                    expectation_count: 0,
                    file: "src/p.sql".to_string(),
                },
            ],
            edges: vec![
                PipelineEdge {
                    from: "ext.raw.events".to_string(),
                    to: "bronze_events".to_string(),
                    is_streaming: true,
                    label: None,
                    in_cycle: false,
                },
                PipelineEdge {
                    from: "bronze_events".to_string(),
                    to: "dim_users".to_string(),
                    is_streaming: true,
                    label: Some("CDC SCD2".to_string()),
                    in_cycle: false,
                },
                PipelineEdge {
                    from: "cyc\"a".to_string(),
                    to: "cyc\"a".to_string(),
                    is_streaming: false,
                    label: None,
                    in_cycle: true,
                },
            ],
            cycles: vec![vec!["cyc\"a".to_string(), "cyc\"a".to_string()]],
            topological_order: vec![],
        }
    }

    #[test]
    fn renders_mermaid_with_external_stream_cdc_and_cycle() {
        let m = render_mermaid(&sample_graph());
        assert!(m.starts_with("flowchart LR\n"));
        assert!(m.contains("stroke-dasharray: 5 5"));
        assert!(m.contains("==>|\"stream\"|"));
        assert!(m.contains("-->|\"CDC SCD2\"|"));
        assert!(m.contains("-.cycle.->"));
        assert!(m.contains("stroke:#dc2626"));
    }

    #[test]
    fn renders_dot_escaping_quotes_and_highlighting_cycles() {
        let dot = render_dot(&sample_graph());
        assert!(dot.starts_with("digraph lakeflow {"));
        assert!(dot.contains("style=dashed"));
        assert!(dot.contains("label=\"CDC SCD2\""));
        assert!(dot.contains("label=\"stream\""));
        assert!(dot.contains("color=\"red\""));
        assert!(dot.contains("cyc\\\"a"));
    }
}
