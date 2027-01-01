//! Typed intermediate representation for Lakeflow / DLT pipelines and DAGs.

use lakeflow_bundle::{Diagnostic, InlineIgnores, Location};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Kind of dataset declared inside a Lakeflow / DLT pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatasetKind {
    StreamingTable,
    MaterializedView,
    View,
    TemporaryView,
}

impl DatasetKind {
    /// Returns `true` when the dataset represents a streaming table.
    pub const fn is_streaming(self) -> bool {
        matches!(self, Self::StreamingTable)
    }

    /// Returns `true` when the dataset is a view or temporary view.
    pub const fn is_view(self) -> bool {
        matches!(self, Self::View | Self::TemporaryView)
    }

    /// Short display label used in graphs and text output.
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::StreamingTable => "streaming_table",
            Self::MaterializedView => "materialized_view",
            Self::View => "view",
            Self::TemporaryView => "temporary_view",
        }
    }
}

/// Violation policy of a Lakeflow / DLT data quality expectation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpectationAction {
    /// Retain failing rows and log metrics (`expect` / default).
    Warn,
    /// Drop failing rows (`expect_or_drop` / `ON VIOLATION DROP ROW`).
    Drop,
    /// Fail the pipeline update (`expect_or_fail` / `ON VIOLATION FAIL UPDATE`).
    Fail,
}

impl ExpectationAction {
    /// Short display label for reports.
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Warn => "expect",
            Self::Drop => "expect_or_drop",
            Self::Fail => "expect_or_fail",
        }
    }
}

/// Data quality constraint attached to a dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Expectation {
    pub name: String,
    pub expression: String,
    pub action: ExpectationAction,
    pub location: Location,
}

/// Reference to an upstream table or view inside a dataset definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRef {
    /// Raw written reference (e.g. `LIVE.bronze_orders` or `catalog.schema.raw`).
    pub raw_name: String,
    /// Canonical short name (lowercased, `LIVE.` prefix stripped).
    pub normalized_name: String,
    /// `true` when referenced via `STREAM(...)`, `read_stream(...)`, or `readStream`.
    pub is_streaming: bool,
    /// `true` when explicitly qualified as pipeline-local (`LIVE.*`, `dlt.read*`, `dp.read*`).
    pub is_pipeline_local: bool,
    /// `true` when referencing a 3-part Unity Catalog external table or external reader.
    pub is_external: bool,
    pub location: Location,
}

/// A dataset (streaming table, materialized view, or view) parsed from SQL or Python.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dataset {
    pub name: String,
    pub normalized_name: String,
    pub kind: DatasetKind,
    pub source_lang: String,
    pub location: Location,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query_sql: Option<String>,
    pub is_pipe_sql: bool,
    pub refs: Vec<TableRef>,
    pub expectations: Vec<Expectation>,
    pub table_properties: BTreeMap<String, String>,
    /// Explicit output column names extracted from `SELECT` (lowercased), when non-wildcard.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projected_columns: Option<Vec<String>>,
    /// `true` when declared only as a target shell (e.g. `create_streaming_table(...)` without query).
    pub is_target_shell: bool,
}

/// Parsed Auto-CDC flow (`APPLY CHANGES INTO`, `AUTO CDC INTO`, `create_auto_cdc_flow`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoCdcFlow {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub target: String,
    pub normalized_target: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub normalized_source: Option<String>,
    pub source_is_external: bool,
    pub keys: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sequence_by: Option<String>,
    /// Raw SCD type string (expected `"1"` or `"2"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stored_as_scd_type: Option<String>,
    pub has_track_history: bool,
    pub location: Location,
}

/// Result of parsing a single `.sql` or `.py` pipeline source file.
#[derive(Debug, Clone, Default)]
pub struct ParsedFile {
    pub file: String,
    pub datasets: Vec<Dataset>,
    pub auto_cdc_flows: Vec<AutoCdcFlow>,
    pub diagnostics: Vec<Diagnostic>,
}

/// Directed dependency edge inside the resolved pipeline DAG.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineEdge {
    pub from: String,
    pub to: String,
    pub is_streaming: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub in_cycle: bool,
}

/// Graph node summary serialized for `graph --format json|mermaid|dot`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineNode {
    pub name: String,
    pub kind: String,
    pub is_external: bool,
    pub expectation_count: usize,
    pub file: String,
}

/// Complete typed DAG representation of a pipeline workspace.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PipelineGraph {
    pub nodes: Vec<PipelineNode>,
    pub edges: Vec<PipelineEdge>,
    pub cycles: Vec<Vec<String>>,
    pub topological_order: Vec<String>,
}

/// Full result returned by pipeline parsing and DAG validation.
#[derive(Debug, Clone, Default)]
pub struct AnalysisResult {
    pub datasets: Vec<Dataset>,
    pub auto_cdc_flows: Vec<AutoCdcFlow>,
    pub graph: PipelineGraph,
    pub diagnostics: Vec<Diagnostic>,
    pub inline_ignores: InlineIgnores,
}

/// Normalizes a table/view identifier for case-insensitive matching inside a pipeline.
///
/// Strips backticks, surrounding quotes, whitespace, and leading `LIVE.` / `live.`.
pub fn normalize_dataset_name(raw: &str) -> (String, bool) {
    let trimmed = raw
        .trim()
        .trim_matches(|c| c == '`' || c == '"' || c == '\'');
    let parts: Vec<&str> = trimmed
        .split('.')
        .map(|p| p.trim().trim_matches(|c| c == '`' || c == '"' || c == '\''))
        .filter(|p| !p.is_empty())
        .collect();

    if parts.len() == 2 && parts[0].eq_ignore_ascii_case("live") {
        (parts[1].to_ascii_lowercase(), true)
    } else if parts.len() >= 3 {
        // 3-part Unity Catalog identifier (catalog.schema.table) -> external
        (parts.join(".").to_ascii_lowercase(), false)
    } else if let Some(last) = parts.last() {
        (last.to_ascii_lowercase(), false)
    } else {
        (String::new(), false)
    }
}

/// Returns `true` if a table reference has 3 or more dot-separated parts (e.g. `catalog.schema.table`).
pub fn is_three_part_uc_name(raw: &str) -> bool {
    let trimmed = raw
        .trim()
        .trim_matches(|c| c == '`' || c == '"' || c == '\'');
    let parts: Vec<&str> = trimmed
        .split('.')
        .filter(|p| !p.trim().is_empty())
        .collect();
    parts.len() >= 3
}
