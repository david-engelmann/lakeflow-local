//! Configurable `.lakeflow.toml` policy engine and inline comment ignore directives.

use crate::diagnostic::{Diagnostic, Severity, normalize_path};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use thiserror::Error;

/// Error raised while reading or parsing `.lakeflow.toml`.
#[derive(Debug, Error)]
pub enum PolicyError {
    #[error("failed to read policy file {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("failed to parse policy TOML {path}: {source}")]
    Parse {
        path: String,
        #[source]
        source: toml::de::Error,
    },
}

/// Rule enable/disable and severity override configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RulesPolicy {
    /// Stable rule IDs to suppress (e.g. `["LF104", "LF402"]`).
    pub disable: Vec<String>,
    /// Per-rule severity overrides (e.g. `{ LF203 = "error" }`).
    pub severity_overrides: BTreeMap<String, Severity>,
}

/// Policy knobs for expectation and gold/PII checks (`LF203`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ExpectationsPolicy {
    /// Require at least one `expect_or_fail` constraint on gold/PII datasets.
    pub require_fail_on_gold: bool,
    /// Dataset name prefixes treated as gold layer.
    pub gold_prefixes: Vec<String>,
    /// Dataset name suffixes treated as gold layer.
    pub gold_suffixes: Vec<String>,
    /// Table property keys marking PII datasets.
    pub pii_properties: Vec<String>,
}

impl Default for ExpectationsPolicy {
    fn default() -> Self {
        Self {
            require_fail_on_gold: true,
            gold_prefixes: vec!["gold_".to_string()],
            gold_suffixes: vec!["_gold".to_string()],
            pii_properties: vec!["pii".to_string(), "contains_pii".to_string()],
        }
    }
}

/// Top-level `.lakeflow.toml` policy configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PolicyConfig {
    pub rules: RulesPolicy,
    pub expectations: ExpectationsPolicy,
}

/// Loads policy from `explicit_path`, or `<root_dir>/.lakeflow.toml` if present,
/// falling back to [`PolicyConfig::default()`].
pub fn load_policy(
    root_dir: &Path,
    explicit_path: Option<&Path>,
) -> Result<PolicyConfig, PolicyError> {
    let target = match explicit_path {
        Some(p) => p.to_path_buf(),
        None => {
            let candidate = root_dir.join(".lakeflow.toml");
            if !candidate.is_file() {
                return Ok(PolicyConfig::default());
            }
            candidate
        }
    };

    let raw = std::fs::read_to_string(&target).map_err(|source| PolicyError::Io {
        path: target.display().to_string(),
        source,
    })?;
    toml::from_str::<PolicyConfig>(&raw).map_err(|source| PolicyError::Parse {
        path: target.display().to_string(),
        source,
    })
}

/// Inline ignore directives collected from SQL (`--`), Python (`#`), and YAML (`#`) comments.
#[derive(Debug, Clone, Default)]
pub struct InlineIgnores {
    /// Map of `(normalized_file, 1-based line)` -> set of uppercased rule IDs (or `"*"`).
    entries: BTreeMap<(String, usize), BTreeSet<String>>,
}

impl InlineIgnores {
    /// Scans `content` for `lakeflow:ignore` and `lakeflow:ignore-next-line` directives.
    pub fn parse_file_ignores(&mut self, rel_path: &str, content: &str) {
        let file_key = normalize_path(rel_path);
        for (idx, line) in content.lines().enumerate() {
            let line_no = idx + 1;
            let Some(comment) = extract_comment(line) else {
                continue;
            };
            let trimmed = comment.trim();
            if let Some(rest) = trimmed.strip_prefix("lakeflow:ignore-next-line") {
                self.record(&file_key, line_no + 1, rest);
            } else if let Some(rest) = trimmed.strip_prefix("lakeflow:ignore") {
                self.record(&file_key, line_no, rest);
            }
        }
    }

    /// Merges another ignore table into `self`.
    pub fn extend(&mut self, other: InlineIgnores) {
        for (k, rules) in other.entries {
            self.entries.entry(k).or_default().extend(rules);
        }
    }

    /// Returns `true` when `rule_id` at `(file, line)` is suppressed by an inline directive.
    pub fn is_ignored(&self, file: &str, line: usize, rule_id: &str) -> bool {
        let key = (normalize_path(file), line);
        let Some(rules) = self.entries.get(&key) else {
            return false;
        };
        let upper = rule_id.to_ascii_uppercase();
        rules.contains("*") || rules.contains(&upper)
    }

    fn record(&mut self, file: &str, target_line: usize, spec: &str) {
        let codes: Vec<String> = spec
            .split(|c: char| c == ',' || c.is_whitespace())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .take_while(|s| *s == "*" || is_rule_token(s))
            .map(|s| s.to_ascii_uppercase())
            .collect();
        if codes.is_empty() {
            return;
        }
        self.entries
            .entry((file.to_string(), target_line))
            .or_default()
            .extend(codes);
    }
}

fn is_rule_token(s: &str) -> bool {
    s.len() >= 4
        && s.as_bytes()
            .get(..2)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"LF"))
        && s[2..].bytes().all(|b| b.is_ascii_digit())
}

fn extract_comment(line: &str) -> Option<&str> {
    let bytes = line.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\'' && !in_double {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if b == b'"' && !in_single {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if !in_single && !in_double {
            if b == b'#' {
                return Some(&line[i + 1..]);
            }
            if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
                return Some(&line[i + 2..]);
            }
        }
        i += 1;
    }
    None
}

/// Filters disabled/ignored diagnostics and applies configured severity overrides.
pub fn apply_policy(
    diagnostics: Vec<Diagnostic>,
    policy: &PolicyConfig,
    ignores: &InlineIgnores,
) -> Vec<Diagnostic> {
    let disabled: BTreeSet<String> = policy
        .rules
        .disable
        .iter()
        .map(|s| s.to_ascii_uppercase())
        .collect();
    let overrides: BTreeMap<String, Severity> = policy
        .rules
        .severity_overrides
        .iter()
        .map(|(k, v)| (k.to_ascii_uppercase(), *v))
        .collect();

    let mut out = Vec::with_capacity(diagnostics.len());
    for mut diag in diagnostics {
        let upper = diag.rule_id.to_ascii_uppercase();
        if disabled.contains(&upper) {
            continue;
        }
        if let Some(ref loc) = diag.location
            && ignores.is_ignored(&loc.file, loc.line, &upper)
        {
            continue;
        }
        if let Some(&new_sev) = overrides.get(&upper) {
            diag.severity = new_sev;
        }
        out.push(diag);
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn loads_policy_toml_and_applies_disable_and_override() {
        let tmp = TempDir::new().unwrap();
        std::fs::write(
            tmp.path().join(".lakeflow.toml"),
            r#"
[rules]
disable = ["lf104"]

[rules.severity_overrides]
LF203 = "error"

[expectations]
require_fail_on_gold = true
gold_prefixes = ["gold_", "mart_"]
pii_properties = ["pii", "classification"]
"#,
        )
        .unwrap();

        let policy = load_policy(tmp.path(), None).unwrap();
        assert_eq!(policy.expectations.gold_prefixes, vec!["gold_", "mart_"]);

        let ignores = InlineIgnores::default();
        let diags = vec![
            Diagnostic::new("LF104", Severity::Warning, "orphan"),
            Diagnostic::new("LF203", Severity::Warning, "missing fail"),
            Diagnostic::new("LF102", Severity::Error, "missing upstream"),
        ];
        let filtered = apply_policy(diags, &policy, &ignores);
        assert_eq!(filtered.len(), 2);
        assert_eq!(filtered[0].rule_id, "LF203");
        assert_eq!(filtered[0].severity, Severity::Error);
        assert_eq!(filtered[1].rule_id, "LF102");
    }

    #[test]
    fn parses_inline_and_next_line_ignores_for_sql_python_yaml() {
        let mut ignores = InlineIgnores::default();
        ignores.parse_file_ignores(
            "src/pipe.sql",
            "SELECT 1; -- lakeflow:ignore LF402\n-- lakeflow:ignore-next-line LF102, LF104\nSELECT * FROM LIVE.foo;\n",
        );
        ignores.parse_file_ignores(
            "databricks.yml",
            "# lakeflow:ignore-next-line *\napi_token: 'demo'\n",
        );
        ignores.parse_file_ignores(
            "src/pipe.py",
            "x = 'http://not#comment' # lakeflow:ignore LF203\n",
        );

        assert!(ignores.is_ignored("src/pipe.sql", 1, "LF402"));
        assert!(!ignores.is_ignored("src/pipe.sql", 1, "LF101"));
        assert!(ignores.is_ignored("src/pipe.sql", 3, "LF102"));
        assert!(ignores.is_ignored("src/pipe.sql", 3, "LF104"));
        assert!(ignores.is_ignored("databricks.yml", 2, "LF010"));
        assert!(ignores.is_ignored("src/pipe.py", 1, "LF203"));
    }
}
