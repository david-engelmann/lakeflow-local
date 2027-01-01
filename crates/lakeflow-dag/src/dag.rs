//! Typed pipeline DAG construction, cycle detection, Auto-CDC validation, and
//! topological ordering backed by `petgraph`.

use crate::expectation::validate_dataset_expectations_with_policy;
use crate::model::{
    AnalysisResult, AutoCdcFlow, Dataset, ParsedFile, PipelineEdge, PipelineGraph, PipelineNode,
};
use lakeflow_bundle::{Diagnostic, ExpectationsPolicy, InlineIgnores, Location, Severity};
use petgraph::algo::{tarjan_scc, toposort};
use petgraph::graph::{DiGraph, NodeIndex};
use std::collections::{BTreeMap, BTreeSet};

/// Aggregates parsed SQL/Python files, checks expectations & Auto-CDC invariants,
/// and builds/validates the typed pipeline DAG using default policy.
pub fn analyze_parsed_files(files: &[ParsedFile]) -> AnalysisResult {
    analyze_parsed_files_with_policy(files, &ExpectationsPolicy::default())
}

/// Aggregates parsed SQL/Python files using an explicit [`ExpectationsPolicy`].
pub fn analyze_parsed_files_with_policy(
    files: &[ParsedFile],
    policy: &ExpectationsPolicy,
) -> AnalysisResult {
    let mut diagnostics = Vec::new();
    let mut datasets = Vec::new();
    let mut auto_cdc_flows = Vec::new();

    for f in files {
        diagnostics.extend(f.diagnostics.clone());
        datasets.extend(f.datasets.clone());
        auto_cdc_flows.extend(f.auto_cdc_flows.clone());
    }

    build_and_validate_dag_with_policy(datasets, auto_cdc_flows, diagnostics, policy)
}

/// Builds and validates a pipeline DAG from extracted datasets and Auto-CDC flows using default policy.
pub fn build_and_validate_dag(
    datasets: Vec<Dataset>,
    auto_cdc_flows: Vec<AutoCdcFlow>,
    diagnostics: Vec<Diagnostic>,
) -> AnalysisResult {
    build_and_validate_dag_with_policy(
        datasets,
        auto_cdc_flows,
        diagnostics,
        &ExpectationsPolicy::default(),
    )
}

/// Builds and validates a pipeline DAG with an explicit [`ExpectationsPolicy`].
pub fn build_and_validate_dag_with_policy(
    datasets: Vec<Dataset>,
    auto_cdc_flows: Vec<AutoCdcFlow>,
    mut diagnostics: Vec<Diagnostic>,
    policy: &ExpectationsPolicy,
) -> AnalysisResult {
    if datasets.is_empty() && auto_cdc_flows.is_empty() {
        diagnostics.push(
            Diagnostic::new(
                "LF106",
                Severity::Warning,
                "No Lakeflow / DLT datasets or Auto-CDC flows were found",
            )
            .with_help("Ensure pipeline libraries contain CREATE STREAMING TABLE / MATERIALIZED VIEW / @dlt / @dp definitions."),
        );
        return AnalysisResult {
            datasets,
            auto_cdc_flows,
            graph: PipelineGraph::default(),
            diagnostics,
            inline_ignores: InlineIgnores::default(),
        };
    }

    // Index datasets by normalized name and check LF103 duplicates.
    let mut dataset_index: BTreeMap<String, Dataset> = BTreeMap::new();
    for ds in &datasets {
        validate_dataset_expectations_with_policy(ds, policy, &mut diagnostics);
        if let Some(existing) = dataset_index.get(&ds.normalized_name) {
            // Allow `create_streaming_table` target shell + separate append flow/query definition.
            if existing.is_target_shell && !ds.is_target_shell {
                dataset_index.insert(ds.normalized_name.clone(), ds.clone());
                continue;
            }
            if !existing.is_target_shell && ds.is_target_shell {
                continue;
            }
            diagnostics.push(
                Diagnostic::new(
                    "LF103",
                    Severity::Error,
                    format!(
                        "Duplicate dataset definition '{}' (already defined in {}:{})",
                        ds.name, existing.location.file, existing.location.line
                    ),
                )
                .with_location(ds.location.clone()),
            );
        } else {
            dataset_index.insert(ds.normalized_name.clone(), ds.clone());
        }
    }

    // Build petgraph DiGraph.
    let mut graph = DiGraph::<String, (bool, Option<String>)>::new();
    let mut node_map: BTreeMap<String, NodeIndex> = BTreeMap::new();
    let mut external_nodes: BTreeSet<String> = BTreeSet::new();

    for norm in dataset_index.keys() {
        let idx = graph.add_node(norm.clone());
        node_map.insert(norm.clone(), idx);
    }

    let mut edge_seen = BTreeSet::new();
    let mut incoming_count: BTreeMap<String, usize> = BTreeMap::new();
    let mut outgoing_count: BTreeMap<String, usize> = BTreeMap::new();

    // Add edges from dataset refs (`LIVE.*`, `dlt.read*`, `FROM`, `JOIN`).
    for ds in dataset_index.values() {
        for r in &ds.refs {
            if r.normalized_name.is_empty() {
                continue;
            }
            if let Some(upstream) = dataset_index.get(&r.normalized_name) {
                if r.is_streaming && !upstream.kind.is_streaming() {
                    diagnostics.push(
                        Diagnostic::new(
                            "LF105",
                            Severity::Warning,
                            format!(
                                "Streaming read of '{}' in '{}' targets non-streaming {}",
                                upstream.name,
                                ds.name,
                                upstream.kind.as_label()
                            ),
                        )
                        .with_location(r.location.clone())
                        .with_help("Read materialized views/batch tables with `dlt.read()` / non-streaming `FROM`, or declare the upstream as a STREAMING TABLE."),
                    );
                }
                if edge_seen.insert((r.normalized_name.clone(), ds.normalized_name.clone()))
                    && let (Some(&src_idx), Some(&dst_idx)) = (
                        node_map.get(&r.normalized_name),
                        node_map.get(&ds.normalized_name),
                    )
                {
                    graph.add_edge(src_idx, dst_idx, (r.is_streaming, None));
                    *outgoing_count.entry(r.normalized_name.clone()).or_default() += 1;
                    *incoming_count
                        .entry(ds.normalized_name.clone())
                        .or_default() += 1;
                }
            } else if r.is_external {
                let ext_idx = *node_map
                    .entry(r.normalized_name.clone())
                    .or_insert_with(|| {
                        external_nodes.insert(r.normalized_name.clone());
                        graph.add_node(r.normalized_name.clone())
                    });
                if edge_seen.insert((r.normalized_name.clone(), ds.normalized_name.clone()))
                    && let Some(&dst_idx) = node_map.get(&ds.normalized_name)
                {
                    graph.add_edge(ext_idx, dst_idx, (r.is_streaming, None));
                    *incoming_count
                        .entry(ds.normalized_name.clone())
                        .or_default() += 1;
                }
            } else {
                diagnostics.push(
                    Diagnostic::new(
                        "LF102",
                        Severity::Error,
                        format!(
                            "Dataset '{}' references missing upstream dataset '{}'",
                            ds.name, r.raw_name
                        ),
                    )
                    .with_location(r.location.clone())
                    .with_help("Define the upstream table/view in this pipeline or reference an external 3-part Unity Catalog table (`catalog.schema.table`)."),
                );
            }
        }
    }

    // Validate Auto-CDC flows (LF300–LF305) and add CDC edges.
    let mut cdc_targets = BTreeSet::new();
    for flow in &auto_cdc_flows {
        validate_auto_cdc_flow(flow, &dataset_index, &mut diagnostics);
        cdc_targets.insert(flow.normalized_target.clone());

        if let Some(ref src_norm) = flow.normalized_source
            && !src_norm.is_empty()
        {
            let label = match flow.stored_as_scd_type.as_deref() {
                Some("1") => Some("CDC SCD1".to_string()),
                Some("2") => Some("CDC SCD2".to_string()),
                _ => Some("CDC".to_string()),
            };
            let src_idx = if dataset_index.contains_key(src_norm) {
                node_map.get(src_norm).copied()
            } else if flow.source_is_external {
                Some(*node_map.entry(src_norm.clone()).or_insert_with(|| {
                    external_nodes.insert(src_norm.clone());
                    graph.add_node(src_norm.clone())
                }))
            } else {
                diagnostics.push(
                    Diagnostic::new(
                        "LF102",
                        Severity::Error,
                        format!(
                            "Auto-CDC flow for '{}' references missing source dataset '{}'",
                            flow.target,
                            flow.source.as_deref().unwrap_or("")
                        ),
                    )
                    .with_location(flow.location.clone()),
                );
                None
            };

            if let (Some(src_idx), Some(&dst_idx)) =
                (src_idx, node_map.get(&flow.normalized_target))
                && edge_seen.insert((src_norm.clone(), flow.normalized_target.clone()))
            {
                graph.add_edge(src_idx, dst_idx, (true, label));
                *outgoing_count.entry(src_norm.clone()).or_default() += 1;
                *incoming_count
                    .entry(flow.normalized_target.clone())
                    .or_default() += 1;
            }
        }
    }

    // Check LF104 orphaned views / temporary views (no downstream consumers).
    for ds in dataset_index.values() {
        let out_deg = outgoing_count
            .get(&ds.normalized_name)
            .copied()
            .unwrap_or(0);
        if ds.kind.is_view() && out_deg == 0 {
            diagnostics.push(
                Diagnostic::new(
                    "LF104",
                    Severity::Warning,
                    format!(
                        "Orphaned {} '{}' has no downstream consumers",
                        ds.kind.as_label(),
                        ds.name
                    ),
                )
                .with_location(ds.location.clone())
                .with_help("Reference this view downstream or remove it if unused."),
            );
        } else if ds.is_target_shell && out_deg == 0 && !cdc_targets.contains(&ds.normalized_name) {
            diagnostics.push(
                Diagnostic::new(
                    "LF104",
                    Severity::Warning,
                    format!(
                        "Streaming table shell '{}' has no incoming Auto-CDC flow or downstream consumers",
                        ds.name
                    ),
                )
                .with_location(ds.location.clone()),
            );
        }
    }

    // Detect cycles deterministically via Tarjan SCC.
    let sccs = tarjan_scc(&graph);
    let mut cycle_nodes: BTreeSet<String> = BTreeSet::new();
    let mut cycles: Vec<Vec<String>> = Vec::new();

    for scc in sccs {
        let is_self_loop = scc.len() == 1 && graph.find_edge(scc[0], scc[0]).is_some();
        if scc.len() > 1 || is_self_loop {
            let mut names: Vec<String> = scc.iter().map(|idx| graph[*idx].clone()).collect();
            names.sort();
            for n in &names {
                cycle_nodes.insert(n.clone());
            }
            let mut closed = names.clone();
            if let Some(first) = names.first() {
                closed.push(first.clone());
            }
            let loc = names
                .first()
                .and_then(|n| dataset_index.get(n))
                .map(|ds| ds.location.clone())
                .unwrap_or_else(|| Location::new("pipeline", 1, 1));
            diagnostics.push(
                Diagnostic::new(
                    "LF101",
                    Severity::Error,
                    format!("Cycle detected in pipeline DAG: {}", closed.join(" -> ")),
                )
                .with_location(loc)
                .with_help("Break the circular dependency between these datasets."),
            );
            cycles.push(closed);
        }
    }
    cycles.sort();

    // Build deterministic topological ordering (when acyclic).
    let topological_order = match toposort(&graph, None) {
        Ok(order) => order.into_iter().map(|idx| graph[idx].clone()).collect(),
        Err(_) => {
            let mut keys: Vec<String> = dataset_index.keys().cloned().collect();
            keys.sort();
            keys
        }
    };

    // Build serialized graph nodes & edges.
    let mut nodes: Vec<PipelineNode> = dataset_index
        .values()
        .map(|ds| PipelineNode {
            name: ds.normalized_name.clone(),
            kind: ds.kind.as_label().to_string(),
            is_external: false,
            expectation_count: ds.expectations.len(),
            file: ds.location.file.clone(),
        })
        .collect();
    for ext in &external_nodes {
        nodes.push(PipelineNode {
            name: ext.clone(),
            kind: "external_source".to_string(),
            is_external: true,
            expectation_count: 0,
            file: String::new(),
        });
    }
    nodes.sort_by(|a, b| a.name.cmp(&b.name));

    let mut edges: Vec<PipelineEdge> = graph
        .edge_indices()
        .filter_map(|ei| {
            let (src, dst) = graph.edge_endpoints(ei)?;
            let (is_streaming, label) = graph.edge_weight(ei)?.clone();
            let from = graph[src].clone();
            let to = graph[dst].clone();
            let in_cycle = cycle_nodes.contains(&from) && cycle_nodes.contains(&to);
            Some(PipelineEdge {
                from,
                to,
                is_streaming,
                label,
                in_cycle,
            })
        })
        .collect();
    edges.sort_by(|a, b| a.from.cmp(&b.from).then_with(|| a.to.cmp(&b.to)));

    lakeflow_bundle::sort_diagnostics(&mut diagnostics);

    AnalysisResult {
        datasets,
        auto_cdc_flows,
        graph: PipelineGraph {
            nodes,
            edges,
            cycles,
            topological_order,
        },
        diagnostics,
        inline_ignores: InlineIgnores::default(),
    }
}

fn validate_auto_cdc_flow(
    flow: &AutoCdcFlow,
    datasets: &BTreeMap<String, Dataset>,
    diagnostics: &mut Vec<Diagnostic>,
) {
    if flow.target.trim().is_empty() {
        diagnostics.push(
            Diagnostic::new(
                "LF303",
                Severity::Error,
                "Auto-CDC flow is missing required `target` streaming table",
            )
            .with_location(flow.location.clone()),
        );
    } else if let Some(ds) = datasets.get(&flow.normalized_target) {
        if !ds.kind.is_streaming() {
            diagnostics.push(
                Diagnostic::new(
                    "LF303",
                    Severity::Error,
                    format!(
                        "Auto-CDC target '{}' is declared as {}, but must be a streaming table",
                        flow.target,
                        ds.kind.as_label()
                    ),
                )
                .with_location(flow.location.clone()),
            );
        }
    } else {
        diagnostics.push(
            Diagnostic::new(
                "LF303",
                Severity::Error,
                format!(
                    "Auto-CDC target streaming table '{}' is not declared (use CREATE STREAMING TABLE or create_streaming_table)",
                    flow.target
                ),
            )
            .with_location(flow.location.clone()),
        );
    }

    if flow.source.as_deref().is_none_or(|s| s.trim().is_empty()) {
        diagnostics.push(
            Diagnostic::new(
                "LF304",
                Severity::Error,
                format!(
                    "Auto-CDC flow for '{}' is missing required `source`",
                    flow.target
                ),
            )
            .with_location(flow.location.clone()),
        );
    }

    if flow.keys.is_empty() {
        diagnostics.push(
            Diagnostic::new(
                "LF300",
                Severity::Error,
                format!(
                    "Auto-CDC flow for '{}' is missing required `keys`",
                    flow.target
                ),
            )
            .with_location(flow.location.clone())
            .with_help("Specify primary key column(s) via `KEYS (col)` or `keys=[\"col\"]`."),
        );
    }

    if flow
        .sequence_by
        .as_deref()
        .is_none_or(|s| s.trim().is_empty())
    {
        diagnostics.push(
            Diagnostic::new(
                "LF301",
                Severity::Error,
                format!(
                    "Auto-CDC flow for '{}' is missing required `sequence_by`",
                    flow.target
                ),
            )
            .with_location(flow.location.clone())
            .with_help("Specify an ordering column or struct via `SEQUENCE BY <col>` or `sequence_by=\"<col>\"`."),
        );
    }

    if let Some(ref scd) = flow.stored_as_scd_type {
        let trimmed = scd.trim().trim_matches(|c| c == '"' || c == '\'');
        if trimmed != "1" && trimmed != "2" {
            diagnostics.push(
                Diagnostic::new(
                    "LF302",
                    Severity::Error,
                    format!(
                        "Auto-CDC flow for '{}' has invalid `stored_as_scd_type` value '{scd}' (expected 1 or 2)",
                        flow.target
                    ),
                )
                .with_location(flow.location.clone()),
            );
        } else if trimmed == "1" && flow.has_track_history {
            diagnostics.push(
                Diagnostic::new(
                    "LF305",
                    Severity::Error,
                    format!(
                        "Auto-CDC flow for '{}' configures track_history with SCD Type 1 (only valid with SCD Type 2)",
                        flow.target
                    ),
                )
                .with_location(flow.location.clone()),
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::sql_parser::parse_sql_pipeline;

    #[test]
    fn detects_cycle_missing_upstream_orphan_and_bad_auto_cdc() {
        let sql = r#"
CREATE OR REFRESH MATERIALIZED VIEW table_a AS
SELECT * FROM LIVE.table_b;

CREATE OR REFRESH MATERIALIZED VIEW table_b AS
SELECT * FROM LIVE.table_a;

CREATE OR REFRESH TEMPORARY VIEW dead_view AS
SELECT * FROM LIVE.missing_source;

APPLY CHANGES INTO LIVE.unregistered_dim
FROM STREAM(LIVE.missing_cdc_src)
STORED AS SCD TYPE 3;
"#;
        let parsed = parse_sql_pipeline("broken.sql", sql);
        let result = analyze_parsed_files(&[parsed]);
        let ids: BTreeSet<&str> = result
            .diagnostics
            .iter()
            .map(|d| d.rule_id.as_str())
            .collect();
        assert!(ids.contains("LF101"), "expected cycle LF101 in {ids:?}");
        assert!(
            ids.contains("LF102"),
            "expected missing upstream LF102 in {ids:?}"
        );
        assert!(ids.contains("LF104"), "expected orphan LF104 in {ids:?}");
        assert!(
            ids.contains("LF300"),
            "expected missing keys LF300 in {ids:?}"
        );
        assert!(
            ids.contains("LF301"),
            "expected missing sequence_by LF301 in {ids:?}"
        );
        assert!(
            ids.contains("LF302"),
            "expected invalid SCD type LF302 in {ids:?}"
        );
        assert!(
            ids.contains("LF303"),
            "expected missing target streaming table LF303 in {ids:?}"
        );
    }
}
