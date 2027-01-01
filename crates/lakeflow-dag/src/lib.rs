//! Lakeflow / DLT SQL & Python pipeline parser, DAG builder, expectation analyzer,
//! Auto-CDC validator, and Pipe SQL (`|>`) checker backed by `pipesql-core`.
//!
//! ```
//! let parsed = lakeflow_dag::parse_sql_pipeline(
//!     "orders.sql",
//!     "CREATE OR REFRESH STREAMING TABLE bronze AS SELECT 1 AS id;
//!      CREATE OR REFRESH MATERIALIZED VIEW silver AS FROM LIVE.bronze |> SELECT id;",
//! );
//! let result = lakeflow_dag::analyze_parsed_files(&[parsed]);
//! assert!(result.diagnostics.is_empty());
//! assert_eq!(result.graph.topological_order, vec!["bronze", "silver"]);
//! ```

pub mod dag;
pub mod expectation;
pub mod model;
pub mod py_parser;
pub mod sql_parser;

pub use dag::{
    analyze_parsed_files, analyze_parsed_files_with_policy, build_and_validate_dag,
    build_and_validate_dag_with_policy,
};
pub use model::{
    AnalysisResult, AutoCdcFlow, Dataset, DatasetKind, Expectation, ExpectationAction, ParsedFile,
    PipelineEdge, PipelineGraph, TableRef,
};
pub use py_parser::parse_python_pipeline;
pub use sql_parser::parse_sql_pipeline;

use lakeflow_bundle::{
    BundlePlan, Diagnostic, ExpectationsPolicy, InlineIgnores, Location, Severity, normalize_path,
};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use walkdir::WalkDir;

/// Parses and validates all pipeline source files discovered from a [`BundlePlan`]
/// or by scanning `root_dir` for `.sql` and `.py` files using default policy.
pub fn analyze_workspace_pipelines(root_dir: &Path, plan: Option<&BundlePlan>) -> AnalysisResult {
    analyze_workspace_pipelines_with_policy(root_dir, plan, &ExpectationsPolicy::default())
}

/// Parses and validates all pipeline source files with an explicit [`ExpectationsPolicy`],
/// also collecting inline ignore directives from every scanned file.
pub fn analyze_workspace_pipelines_with_policy(
    root_dir: &Path,
    plan: Option<&BundlePlan>,
    policy: &ExpectationsPolicy,
) -> AnalysisResult {
    let mut files = collect_pipeline_files(root_dir, plan);
    files.sort();
    files.dedup();

    let mut parse_diagnostics = Vec::new();
    let mut parsed_files = Vec::new();
    let mut inline_ignores = InlineIgnores::default();

    for path in files {
        let rel = path
            .strip_prefix(root_dir)
            .map(|p| normalize_path(&p.display().to_string()))
            .unwrap_or_else(|_| normalize_path(&path.display().to_string()));

        let content = match std::fs::read_to_string(&path) {
            Ok(s) => s,
            Err(err) => {
                parse_diagnostics.push(
                    Diagnostic::new(
                        "LF100",
                        Severity::Error,
                        format!("Failed to read pipeline file '{rel}': {err}"),
                    )
                    .with_location(Location::new(&rel, 1, 1)),
                );
                continue;
            }
        };

        inline_ignores.parse_file_ignores(&rel, &content);

        // Scan pipeline source files for hardcoded secrets too.
        for finding in lakeflow_bundle::scan_secrets_in_text(&content) {
            parse_diagnostics.push(
                Diagnostic::new(
                    "LF010",
                    Severity::Error,
                    format!(
                        "Hardcoded {} detected in pipeline source ({})",
                        finding.kind, finding.redacted_preview
                    ),
                )
                .with_location(Location::new(&rel, finding.line, finding.column))
                .with_help(
                    "Move credentials into Databricks secret scopes or environment variables.",
                ),
            );
        }

        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .unwrap_or_default();

        let parsed = match ext.as_str() {
            "sql" => parse_sql_pipeline(&rel, &content),
            "py" => parse_python_pipeline(&rel, &content),
            _ => continue,
        };
        parsed_files.push(parsed);
    }

    let mut result = analyze_parsed_files_with_policy(&parsed_files, policy);
    result.diagnostics.extend(parse_diagnostics);
    result.inline_ignores = inline_ignores;
    lakeflow_bundle::sort_diagnostics(&mut result.diagnostics);
    result
}

/// Discovers pipeline `.sql` and `.py` files from bundle libraries or directory fallback.
pub fn collect_pipeline_files(root_dir: &Path, plan: Option<&BundlePlan>) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();

    if let Some(plan) = plan {
        for pipe in &plan.pipelines {
            for lib in &pipe.libraries {
                for rp in &lib.resolved_paths {
                    let p = PathBuf::from(rp);
                    if p.is_file() {
                        if seen.insert(p.clone()) {
                            out.push(p);
                        }
                    } else if p.is_dir() {
                        for entry in WalkDir::new(&p)
                            .follow_links(false)
                            .into_iter()
                            .filter_map(Result::ok)
                        {
                            if entry.file_type().is_file() && is_pipeline_ext(entry.path()) {
                                let ep = entry.path().to_path_buf();
                                if seen.insert(ep.clone()) {
                                    out.push(ep);
                                }
                            }
                        }
                    }
                }
            }
        }
        if !out.is_empty() {
            return out;
        }
    }

    // Fallback: scan directory tree (ignoring hidden dirs, target, fixtures).
    for entry in WalkDir::new(root_dir)
        .follow_links(false)
        .into_iter()
        .filter_entry(|e| {
            let name = e.file_name().to_str().unwrap_or("");
            if e.depth() > 0 && name.starts_with('.') {
                return false;
            }
            !matches!(
                name,
                "target" | "node_modules" | "__pycache__" | "fixtures" | "dist"
            )
        })
        .filter_map(Result::ok)
    {
        if entry.file_type().is_file() && is_pipeline_ext(entry.path()) {
            let ep = entry.path().to_path_buf();
            if seen.insert(ep.clone()) {
                out.push(ep);
            }
        }
    }

    out
}

fn is_pipeline_ext(path: &Path) -> bool {
    matches!(
        path.extension()
            .and_then(|e| e.to_str())
            .map(|s| s.to_ascii_lowercase())
            .as_deref(),
        Some("sql" | "py")
    )
}
