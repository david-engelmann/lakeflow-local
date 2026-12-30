//! Text, JSON, and Markdown emitters for validation diagnostics and dry-run results.

use lakeflow_bundle::{Diagnostic, Severity, scrub_secrets};
use lakeflow_exec::DryRunReport;
use serde::Serialize;
use std::fmt::Write;

#[derive(Debug, Serialize)]
struct JsonReport<'a> {
    summary: JsonSummary,
    elapsed_ms: u128,
    diagnostics: &'a [Diagnostic],
}

#[derive(Debug, Serialize)]
struct JsonSummary {
    errors: usize,
    warnings: usize,
    notes: usize,
}

fn count_severities(diagnostics: &[Diagnostic]) -> JsonSummary {
    let mut errors = 0;
    let mut warnings = 0;
    let mut notes = 0;
    for d in diagnostics {
        match d.severity {
            Severity::Error => errors += 1,
            Severity::Warning => warnings += 1,
            Severity::Note => notes += 1,
        }
    }
    JsonSummary {
        errors,
        warnings,
        notes,
    }
}

/// Renders diagnostics in concise human-readable terminal format.
pub fn render_text(diagnostics: &[Diagnostic], elapsed_ms: u128) -> String {
    let mut out = String::new();
    for d in diagnostics {
        let loc_str = d
            .location
            .as_ref()
            .map(|l| format!(" {}:{}:{}", scrub_secrets(&l.file), l.line, l.column))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "[{}] {}{loc_str} — {}",
            d.severity.as_label(),
            d.rule_id,
            scrub_secrets(&d.message)
        );
        if let Some(ref help) = d.help {
            let _ = writeln!(out, "        hint: {}", scrub_secrets(help));
        }
    }
    let s = count_severities(diagnostics);
    if diagnostics.is_empty() {
        let _ = writeln!(out, "OK — 0 errors, 0 warnings, 0 notes ({elapsed_ms} ms)");
    } else {
        let _ = writeln!(
            out,
            "Summary: {} error(s), {} warning(s), {} note(s) ({elapsed_ms} ms)",
            s.errors, s.warnings, s.notes
        );
    }
    out
}

/// Renders diagnostics as canonical pretty JSON.
pub fn render_json(
    diagnostics: &[Diagnostic],
    elapsed_ms: u128,
) -> Result<String, serde_json::Error> {
    let report = JsonReport {
        summary: count_severities(diagnostics),
        elapsed_ms,
        diagnostics,
    };
    serde_json::to_string_pretty(&report)
}

/// Renders diagnostics as GitHub PR-ready Markdown.
pub fn render_markdown(diagnostics: &[Diagnostic], elapsed_ms: u128) -> String {
    let s = count_severities(diagnostics);
    let mut out = String::new();
    let _ = writeln!(out, "## lakeflow-local Validation Report");
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "**{} error(s)** · **{} warning(s)** · **{} note(s)** · `{elapsed_ms} ms`",
        s.errors, s.warnings, s.notes
    );
    let _ = writeln!(out);
    if diagnostics.is_empty() {
        let _ = writeln!(out, "All checks passed with no findings.");
        return out;
    }
    let _ = writeln!(out, "| Severity | Rule | Location | Message |");
    let _ = writeln!(out, "| --- | --- | --- | --- |");
    for d in diagnostics {
        let loc = d
            .location
            .as_ref()
            .map(|l| format!("`{}:{}:{}`", scrub_secrets(&l.file), l.line, l.column))
            .unwrap_or_else(|| "`-`".to_string());
        let msg = scrub_secrets(&d.message)
            .replace('|', "\\|")
            .replace('\n', " ");
        let _ = writeln!(
            out,
            "| {} | `{}` | {} | {} |",
            d.severity.as_label(),
            d.rule_id,
            loc,
            msg
        );
    }
    out
}

/// Renders dry-run expectation evaluation results in readable text format.
pub fn render_test_text(report: &DryRunReport, elapsed_ms: u128) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Loaded {} fixture(s), evaluated {} dataset(s) ({elapsed_ms} ms)",
        report.loaded_fixtures.len(),
        report.datasets.len()
    );
    for ds in &report.datasets {
        let _ = writeln!(
            out,
            "  - {} ({}): {} row(s) in, {} row(s) out",
            ds.dataset, ds.source, ds.input_rows, ds.output_rows
        );
        for metric in &ds.expectations {
            let status = if metric.failed_rows == 0 {
                "PASS"
            } else {
                match metric.action.as_str() {
                    "expect_or_fail" => "FAIL",
                    "expect_or_drop" => "DROP",
                    _ => "WARN",
                }
            };
            let _ = writeln!(
                out,
                "      [{status}] {} ({}): passed={}/{} failed={}",
                metric.name,
                metric.action,
                metric.passed_rows,
                metric.total_rows,
                metric.failed_rows
            );
        }
    }
    if !report.diagnostics.is_empty() {
        out.push('\n');
        out.push_str(&render_text(&report.diagnostics, elapsed_ms));
    }
    out
}

/// Renders dry-run report as pretty JSON.
pub fn render_test_json(report: &DryRunReport) -> Result<String, serde_json::Error> {
    serde_json::to_string_pretty(report)
}
