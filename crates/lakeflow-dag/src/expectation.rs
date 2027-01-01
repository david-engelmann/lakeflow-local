//! Expectation syntax, tautology, contradiction, and gold/PII policy analyzer (`LF200`–`LF204`).

use crate::model::{Dataset, ExpectationAction};
use lakeflow_bundle::{Diagnostic, ExpectationsPolicy, Severity};
use regex::Regex;
use std::collections::BTreeSet;
use std::sync::LazyLock;

static CMP_RE: LazyLock<Regex> = LazyLock::new(|| {
    lakeflow_bundle::compile_static_regex(
        r"(?i)^\s*([a-z_][a-z0-9_.]*)\s*(>=|<=|!=|<>|=|>|<)\s*(-?\d+(?:\.\d+)?|'[^']*')\s*$",
    )
});

static NULL_RE: LazyLock<Regex> = LazyLock::new(|| {
    lakeflow_bundle::compile_static_regex(r"(?i)^\s*([a-z_][a-z0-9_.]*)\s+IS\s+(NOT\s+)?NULL\s*$")
});

#[derive(Debug, Clone)]
enum AtomicConstraint {
    IsNull(String),
    IsNotNull(String),
    Eq(String, String),
    Neq(String, String),
    NumBound { col: String, op: CmpOp, val: f64 },
    Raw(String, bool), // (normalized predicate, negated)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CmpOp {
    Gt,
    Gte,
    Lt,
    Lte,
}

/// Validates all expectations declared on `dataset` (`LF200`–`LF204`, `LF107`) using default policy.
pub fn validate_dataset_expectations(dataset: &Dataset, diagnostics: &mut Vec<Diagnostic>) {
    validate_dataset_expectations_with_policy(dataset, &ExpectationsPolicy::default(), diagnostics);
}

/// Validates all expectations declared on `dataset` (`LF200`–`LF204`, `LF107`) with `policy`.
pub fn validate_dataset_expectations_with_policy(
    dataset: &Dataset,
    policy: &ExpectationsPolicy,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let mut seen_names = BTreeSet::new();
    let mut atoms: Vec<(String, AtomicConstraint)> = Vec::new();
    let mut has_fail_expectation = false;
    let projected_set: Option<BTreeSet<&str>> = dataset
        .projected_columns
        .as_ref()
        .map(|cols| cols.iter().map(String::as_str).collect());

    for exp in &dataset.expectations {
        let name = exp.name.trim();
        let expr = exp.expression.trim();

        if exp.action == ExpectationAction::Fail {
            has_fail_expectation = true;
        }

        if name.is_empty() || expr.is_empty() {
            diagnostics.push(
                Diagnostic::new(
                    "LF200",
                    Severity::Error,
                    format!(
                        "Dataset '{}' has an expectation with an empty {} ",
                        dataset.name,
                        if name.is_empty() {
                            "name"
                        } else {
                            "expression"
                        }
                    )
                    .trim_end()
                    .to_string(),
                )
                .with_location(exp.location.clone()),
            );
            continue;
        }

        if !has_balanced_parens(expr) {
            diagnostics.push(
                Diagnostic::new(
                    "LF200",
                    Severity::Error,
                    format!(
                        "Expectation '{name}' on dataset '{}' has unbalanced parentheses",
                        dataset.name
                    ),
                )
                .with_location(exp.location.clone()),
            );
            continue;
        }

        if !seen_names.insert(name.to_ascii_lowercase()) {
            diagnostics.push(
                Diagnostic::new(
                    "LF201",
                    Severity::Warning,
                    format!(
                        "Duplicate expectation name '{name}' on dataset '{}'",
                        dataset.name
                    ),
                )
                .with_location(exp.location.clone()),
            );
        }

        if let Some(reason) = detect_constant_predicate(expr) {
            diagnostics.push(
                Diagnostic::new(
                    "LF204",
                    Severity::Warning,
                    format!(
                        "Expectation '{name}' on dataset '{}' is {reason}",
                        dataset.name
                    ),
                )
                .with_location(exp.location.clone()),
            );
        }

        for part in split_top_level_and(expr) {
            let atom = parse_atomic_constraint(part);
            if let Some(ref cols) = projected_set
                && let Some(referenced_col) = atom_column_name(&atom)
            {
                let leaf = referenced_col.rsplit('.').next().unwrap_or(referenced_col);
                if !cols.contains(leaf) {
                    diagnostics.push(
                        Diagnostic::new(
                            "LF107",
                            Severity::Warning,
                            format!(
                                "Expectation '{name}' on dataset '{}' references column '{referenced_col}' absent from explicit SELECT projection",
                                dataset.name
                            ),
                        )
                        .with_location(exp.location.clone())
                        .with_help("Add the column to the dataset's SELECT projection or update the expectation predicate."),
                    );
                }
            }
            for (prev_name, prev_atom) in &atoms {
                if contradicts(prev_atom, &atom) {
                    diagnostics.push(
                        Diagnostic::new(
                            "LF202",
                            Severity::Error,
                            format!(
                                "Contradictory expectations '{prev_name}' and '{name}' on dataset '{}'",
                                dataset.name
                            ),
                        )
                        .with_location(exp.location.clone())
                        .with_help("Reconcile the conflicting predicates so rows can satisfy both constraints."),
                    );
                }
            }
            atoms.push((name.to_string(), atom));
        }
    }

    // Policy rule LF203: gold or PII-tagged datasets should have at least one expect_or_fail.
    if policy.require_fail_on_gold
        && !dataset.is_target_shell
        && is_gold_or_pii(dataset, policy)
        && !has_fail_expectation
    {
        diagnostics.push(
            Diagnostic::new(
                "LF203",
                Severity::Warning,
                format!(
                    "Gold/PII dataset '{}' has no `expect_or_fail` / `ON VIOLATION FAIL UPDATE` constraint",
                    dataset.name
                ),
            )
            .with_location(dataset.location.clone())
            .with_help("Add at least one failing expectation for critical invariants on gold or PII tables."),
        );
    }
}

fn atom_column_name(atom: &AtomicConstraint) -> Option<&str> {
    match atom {
        AtomicConstraint::IsNull(c)
        | AtomicConstraint::IsNotNull(c)
        | AtomicConstraint::Eq(c, _)
        | AtomicConstraint::Neq(c, _)
        | AtomicConstraint::NumBound { col: c, .. } => Some(c.as_str()),
        AtomicConstraint::Raw(_, _) => None,
    }
}

fn is_gold_or_pii(dataset: &Dataset, policy: &ExpectationsPolicy) -> bool {
    let lower_name = dataset.normalized_name.to_ascii_lowercase();
    if policy.gold_prefixes.iter().any(|p| {
        lower_name.starts_with(&p.to_ascii_lowercase())
            || lower_name.contains(&format!(".{}", p.to_ascii_lowercase()))
    }) || policy
        .gold_suffixes
        .iter()
        .any(|s| lower_name.ends_with(&s.to_ascii_lowercase()))
    {
        return true;
    }
    let layer = dataset
        .table_properties
        .get("layer")
        .or_else(|| dataset.table_properties.get("quality"))
        .map(|s| s.to_ascii_lowercase());
    if layer.as_deref() == Some("gold") {
        return true;
    }
    for prop_key in &policy.pii_properties {
        let lower_k = prop_key.to_ascii_lowercase();
        if let Some(val) = dataset.table_properties.get(&lower_k) {
            let v = val.to_ascii_lowercase();
            if matches!(v.as_str(), "true" | "yes" | "1") {
                return true;
            }
        }
    }
    dataset
        .table_properties
        .get("sensitivity")
        .is_some_and(|s| s.eq_ignore_ascii_case("pii") || s.eq_ignore_ascii_case("restricted"))
}

fn has_balanced_parens(expr: &str) -> bool {
    let mut depth = 0i32;
    let mut in_single = false;
    for ch in expr.chars() {
        if ch == '\'' {
            in_single = !in_single;
            continue;
        }
        if in_single {
            continue;
        }
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth < 0 {
                    return false;
                }
            }
            _ => {}
        }
    }
    depth == 0 && !in_single
}

fn detect_constant_predicate(expr: &str) -> Option<&'static str> {
    let compact: String = expr
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect::<String>()
        .to_ascii_lowercase();
    match compact.as_str() {
        "true" | "1=1" | "0=0" | "(true)" | "(1=1)" => Some("tautological (always true)"),
        "false" | "1=0" | "0=1" | "(false)" | "(1=0)" => Some("always false"),
        _ => None,
    }
}

fn split_top_level_and(expr: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let bytes = expr.as_bytes();
    let mut depth = 0usize;
    let mut in_single = false;
    let mut start = 0usize;
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if in_single {
            i += 1;
            continue;
        }
        if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && i + 3 <= bytes.len() {
            let prev_ok = i == 0 || bytes[i - 1].is_ascii_whitespace() || bytes[i - 1] == b')';
            let next_ok =
                i + 3 == bytes.len() || bytes[i + 3].is_ascii_whitespace() || bytes[i + 3] == b'(';
            if prev_ok && next_ok && bytes[i..i + 3].eq_ignore_ascii_case(b"AND") {
                let seg = expr[start..i].trim();
                if !seg.is_empty() {
                    parts.push(seg);
                }
                i += 3;
                start = i;
                continue;
            }
        }
        i += 1;
    }

    let tail = expr[start..].trim();
    if !tail.is_empty() {
        parts.push(tail);
    }
    parts
}

fn parse_atomic_constraint(raw: &str) -> AtomicConstraint {
    let trimmed = strip_outer_parens(raw.trim());
    if let Some(caps) = NULL_RE.captures(trimmed) {
        let col = caps
            .get(1)
            .map(|m| m.as_str().to_ascii_lowercase())
            .unwrap_or_default();
        return if caps.get(2).is_some() {
            AtomicConstraint::IsNotNull(col)
        } else {
            AtomicConstraint::IsNull(col)
        };
    }

    if let Some(caps) = CMP_RE.captures(trimmed) {
        let col = caps
            .get(1)
            .map(|m| m.as_str().to_ascii_lowercase())
            .unwrap_or_default();
        let op = caps.get(2).map(|m| m.as_str()).unwrap_or("");
        let rhs = caps.get(3).map(|m| m.as_str()).unwrap_or("");
        match op {
            "=" => return AtomicConstraint::Eq(col, rhs.to_string()),
            "!=" | "<>" => return AtomicConstraint::Neq(col, rhs.to_string()),
            ">" | ">=" | "<" | "<=" => {
                if let Ok(val) = rhs.parse::<f64>() {
                    let cmp = match op {
                        ">" => CmpOp::Gt,
                        ">=" => CmpOp::Gte,
                        "<" => CmpOp::Lt,
                        _ => CmpOp::Lte,
                    };
                    return AtomicConstraint::NumBound { col, op: cmp, val };
                }
            }
            _ => {}
        }
    }

    let upper = trimmed.to_ascii_uppercase();
    if let Some(rest) = upper.strip_prefix("NOT ") {
        let inner = strip_outer_parens(rest.trim());
        return AtomicConstraint::Raw(collapse_ws(inner), true);
    }
    AtomicConstraint::Raw(collapse_ws(&upper), false)
}

fn contradicts(a: &AtomicConstraint, b: &AtomicConstraint) -> bool {
    match (a, b) {
        (AtomicConstraint::IsNull(c1), AtomicConstraint::IsNotNull(c2))
        | (AtomicConstraint::IsNotNull(c1), AtomicConstraint::IsNull(c2)) => c1 == c2,
        (AtomicConstraint::Eq(c1, v1), AtomicConstraint::Eq(c2, v2)) => c1 == c2 && v1 != v2,
        (AtomicConstraint::Eq(c1, v1), AtomicConstraint::Neq(c2, v2))
        | (AtomicConstraint::Neq(c1, v1), AtomicConstraint::Eq(c2, v2)) => c1 == c2 && v1 == v2,
        (AtomicConstraint::Eq(c1, v1), AtomicConstraint::NumBound { col: c2, op, val })
        | (AtomicConstraint::NumBound { col: c2, op, val }, AtomicConstraint::Eq(c1, v1)) => {
            if c1 != c2 {
                return false;
            }
            let Ok(eq_val) = v1.parse::<f64>() else {
                return false;
            };
            match op {
                CmpOp::Gt => eq_val <= *val,
                CmpOp::Gte => eq_val < *val,
                CmpOp::Lt => eq_val >= *val,
                CmpOp::Lte => eq_val > *val,
            }
        }
        (
            AtomicConstraint::NumBound {
                col: c1,
                op: o1,
                val: v1,
            },
            AtomicConstraint::NumBound {
                col: c2,
                op: o2,
                val: v2,
            },
        ) => {
            if c1 != c2 {
                return false;
            }
            bounds_disjoint(*o1, *v1, *o2, *v2) || bounds_disjoint(*o2, *v2, *o1, *v1)
        }
        (AtomicConstraint::Raw(p1, neg1), AtomicConstraint::Raw(p2, neg2)) => {
            p1 == p2 && neg1 != neg2
        }
        _ => false,
    }
}

fn bounds_disjoint(o1: CmpOp, v1: f64, o2: CmpOp, v2: f64) -> bool {
    match (o1, o2) {
        // x > v1 AND x < v2 => disjoint when v1 >= v2
        (CmpOp::Gt, CmpOp::Lt) | (CmpOp::Gt, CmpOp::Lte) | (CmpOp::Gte, CmpOp::Lt) => v1 >= v2,
        // x >= v1 AND x <= v2 => disjoint when v1 > v2
        (CmpOp::Gte, CmpOp::Lte) => v1 > v2,
        _ => false,
    }
}

fn strip_outer_parens(s: &str) -> &str {
    let mut cur = s.trim();
    while cur.starts_with('(') && cur.ends_with(')') && has_balanced_parens(&cur[1..cur.len() - 1])
    {
        cur = cur[1..cur.len() - 1].trim();
    }
    cur
}

fn collapse_ws(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::model::{DatasetKind, Expectation};
    use lakeflow_bundle::Location;
    use std::collections::BTreeMap;

    #[test]
    fn detects_contradictory_and_constant_expectations() {
        let mut props = BTreeMap::new();
        props.insert("layer".to_string(), "gold".to_string());
        let ds = Dataset {
            name: "gold_orders".to_string(),
            normalized_name: "gold_orders".to_string(),
            kind: DatasetKind::MaterializedView,
            source_lang: "sql".to_string(),
            location: Location::new("test.sql", 1, 1),
            query_sql: None,
            is_pipe_sql: false,
            refs: Vec::new(),
            expectations: vec![
                Expectation {
                    name: "min_amt".to_string(),
                    expression: "amount > 100".to_string(),
                    action: ExpectationAction::Warn,
                    location: Location::new("test.sql", 2, 1),
                },
                Expectation {
                    name: "max_amt".to_string(),
                    expression: "amount < 50".to_string(),
                    action: ExpectationAction::Drop,
                    location: Location::new("test.sql", 3, 1),
                },
                Expectation {
                    name: "always_true".to_string(),
                    expression: "1 = 1".to_string(),
                    action: ExpectationAction::Warn,
                    location: Location::new("test.sql", 4, 1),
                },
            ],
            table_properties: props,
            projected_columns: None,
            is_target_shell: false,
        };
        let mut diags = Vec::new();
        validate_dataset_expectations(&ds, &mut diags);
        let ids: BTreeSet<&str> = diags.iter().map(|d| d.rule_id.as_str()).collect();
        assert!(ids.contains("LF202"), "expected LF202 in {ids:?}");
        assert!(ids.contains("LF203"), "expected LF203 in {ids:?}");
        assert!(ids.contains("LF204"), "expected LF204 in {ids:?}");
    }

    #[test]
    fn flags_unknown_column_in_explicit_projection_and_respects_policy() {
        let ds = Dataset {
            name: "mart_orders".to_string(),
            normalized_name: "mart_orders".to_string(),
            kind: DatasetKind::MaterializedView,
            source_lang: "sql".to_string(),
            location: Location::new("mart.sql", 1, 1),
            query_sql: None,
            is_pipe_sql: false,
            refs: Vec::new(),
            expectations: vec![Expectation {
                name: "valid_ghost".to_string(),
                expression: "ghost_col > 0".to_string(),
                action: ExpectationAction::Warn,
                location: Location::new("mart.sql", 2, 1),
            }],
            table_properties: BTreeMap::new(),
            projected_columns: Some(vec!["order_id".to_string(), "amount".to_string()]),
            is_target_shell: false,
        };

        let policy = ExpectationsPolicy {
            require_fail_on_gold: true,
            gold_prefixes: vec!["mart_".to_string()],
            gold_suffixes: vec![],
            pii_properties: vec!["pii".to_string()],
        };
        let mut diags = Vec::new();
        validate_dataset_expectations_with_policy(&ds, &policy, &mut diags);
        let ids: BTreeSet<&str> = diags.iter().map(|d| d.rule_id.as_str()).collect();
        assert!(ids.contains("LF107"), "expected LF107 in {ids:?}");
        assert!(ids.contains("LF203"), "expected LF203 in {ids:?}");

        let relaxed = ExpectationsPolicy {
            require_fail_on_gold: false,
            ..policy
        };
        let mut relaxed_diags = Vec::new();
        validate_dataset_expectations_with_policy(&ds, &relaxed, &mut relaxed_diags);
        assert!(!relaxed_diags.iter().any(|d| d.rule_id == "LF203"));
    }
}
