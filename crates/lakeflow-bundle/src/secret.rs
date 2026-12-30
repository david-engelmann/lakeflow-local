//! Secret scanning and redaction utilities.
//!
//! Ensures tokens, cloud keys, private keys, JWTs, and workspace hosts are detected
//! during validation (`LF010`) and scrubbed from all emitted diagnostics, SARIF, and plans.

use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;

/// A single secret pattern match discovered in text or YAML.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretFinding {
    pub kind: &'static str,
    pub line: usize,
    pub column: usize,
    pub redacted_preview: String,
}

struct SecretPattern {
    kind: &'static str,
    regex: Regex,
    replacement: &'static str,
}

static PATTERNS: LazyLock<Vec<SecretPattern>> = LazyLock::new(|| {
    vec![
        SecretPattern {
            kind: "Databricks personal access token",
            regex: compile_static_regex(r"dapi[A-Za-z0-9]{12,}"),
            replacement: "[REDACTED_DATABRICKS_TOKEN]",
        },
        SecretPattern {
            kind: "Databricks OAuth token",
            regex: compile_static_regex(r"dose[A-Za-z0-9]{12,}"),
            replacement: "[REDACTED_DATABRICKS_TOKEN]",
        },
        SecretPattern {
            kind: "AWS access key ID",
            regex: compile_static_regex(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"),
            replacement: "[REDACTED_AWS_KEY]",
        },
        SecretPattern {
            kind: "GitHub token",
            regex: compile_static_regex(r"\bgh[pousr]_[A-Za-z0-9]{20,}\b"),
            replacement: "[REDACTED_GITHUB_TOKEN]",
        },
        SecretPattern {
            kind: "Slack token",
            regex: compile_static_regex(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
            replacement: "[REDACTED_SLACK_TOKEN]",
        },
        SecretPattern {
            kind: "PEM private key",
            regex: compile_static_regex(
                r"(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
            ),
            replacement: "[REDACTED_PRIVATE_KEY]",
        },
        SecretPattern {
            kind: "Bearer JWT",
            regex: compile_static_regex(
                r"Bearer\s+[A-Za-z0-9\-_=]{12,}\.[A-Za-z0-9\-_=]{12,}\.[A-Za-z0-9\-_=]{12,}",
            ),
            replacement: "Bearer [REDACTED_JWT]",
        },
    ]
});

static WORKSPACE_HOST_RE: LazyLock<Regex> = LazyLock::new(|| {
    compile_static_regex(
        r"https?://([a-zA-Z0-9-]+)\.(cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)",
    )
});

pub fn compile_static_regex(pattern: &str) -> Regex {
    Regex::new(pattern).unwrap_or_else(|err| panic!("invalid built-in regex `{pattern}`: {err}"))
}

/// Scrubs all known secret-shaped tokens and Databricks workspace hostnames from `input`.
pub fn scrub_secrets(input: &str) -> String {
    let mut out = input.to_string();
    for pat in PATTERNS.iter() {
        out = pat.regex.replace_all(&out, pat.replacement).into_owned();
    }
    out = WORKSPACE_HOST_RE
        .replace_all(&out, |caps: &regex::Captures<'_>| {
            let sub = caps.get(1).map(|m| m.as_str()).unwrap_or("");
            if sub.eq_ignore_ascii_case("example")
                || sub.eq_ignore_ascii_case("workspace")
                || sub.eq_ignore_ascii_case("redacted")
                || sub.contains("placeholder")
            {
                caps.get(0).map(|m| m.as_str()).unwrap_or("").to_string()
            } else {
                format!(
                    "https://[REDACTED_HOST].{}",
                    caps.get(2)
                        .map(|m| m.as_str())
                        .unwrap_or("cloud.databricks.com")
                )
            }
        })
        .into_owned();
    out
}

/// Scans plain text for secret-shaped credentials and returns 1-based line/column positions.
pub fn scan_secrets_in_text(text: &str) -> Vec<SecretFinding> {
    let mut findings = Vec::new();
    for pat in PATTERNS.iter() {
        for m in pat.regex.find_iter(text) {
            let (line, column) = byte_offset_to_line_col(text, m.start());
            findings.push(SecretFinding {
                kind: pat.kind,
                line,
                column,
                redacted_preview: pat.replacement.to_string(),
            });
        }
    }
    findings.sort_by_key(|f| (f.line, f.column, f.kind));
    findings
}

/// Returns `true` if a YAML/JSON key name typically holds secret material.
pub fn is_secret_key_name(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "password"
            | "passwd"
            | "secret"
            | "client_secret"
            | "api_key"
            | "apikey"
            | "api_token"
            | "access_token"
            | "auth_token"
            | "bearer_token"
            | "databricks_token"
            | "aws_secret_access_key"
            | "aws_access_key_id"
            | "private_key"
            | "token"
    )
}

/// Returns `true` when a string value looks like a dynamic placeholder rather than a literal secret.
pub fn is_safe_placeholder(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return true;
    }
    // Variable interpolation like ${var.token} or {{secrets/scope/key}}
    if (trimmed.starts_with("${") && trimmed.ends_with('}'))
        || (trimmed.starts_with("{{") && trimmed.ends_with("}}"))
        || trimmed.starts_with("env:")
    {
        return true;
    }
    false
}

/// Scans a parsed YAML/JSON document for hardcoded values under secret-like keys.
pub fn scan_secret_keys_in_json(value: &Value, raw_yaml: &str) -> Vec<(String, SecretFinding)> {
    let mut out = Vec::new();
    walk_secret_keys(value, "", raw_yaml, &mut out);
    out
}

fn walk_secret_keys(
    value: &Value,
    path: &str,
    raw_yaml: &str,
    out: &mut Vec<(String, SecretFinding)>,
) {
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                let next_path = if path.is_empty() {
                    k.clone()
                } else {
                    format!("{path}.{k}")
                };
                if is_secret_key_name(k)
                    && let Value::String(s) = v
                    && !is_safe_placeholder(s)
                    && s.trim().len() >= 6
                {
                    let (line, col) = find_line_for_key(raw_yaml, k);
                    out.push((
                        next_path.clone(),
                        SecretFinding {
                            kind: "hardcoded secret key value",
                            line,
                            column: col,
                            redacted_preview: "[REDACTED]".to_string(),
                        },
                    ));
                }
                walk_secret_keys(v, &next_path, raw_yaml, out);
            }
        }
        Value::Array(items) => {
            for (idx, item) in items.iter().enumerate() {
                let next_path = format!("{path}[{idx}]");
                walk_secret_keys(item, &next_path, raw_yaml, out);
            }
        }
        _ => {}
    }
}

/// Redacts secret-named keys and secret-shaped string values inside a JSON value tree.
pub fn redact_json_secrets(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut next = serde_json::Map::new();
            for (k, v) in map {
                if is_secret_key_name(k) {
                    match v {
                        Value::String(s) if is_safe_placeholder(s) => {
                            next.insert(k.clone(), Value::String(s.clone()));
                        }
                        Value::Null => {
                            next.insert(k.clone(), Value::Null);
                        }
                        _ => {
                            next.insert(k.clone(), Value::String("[REDACTED]".to_string()));
                        }
                    }
                } else {
                    next.insert(k.clone(), redact_json_secrets(v));
                }
            }
            Value::Object(next)
        }
        Value::Array(items) => Value::Array(items.iter().map(redact_json_secrets).collect()),
        Value::String(s) => Value::String(scrub_secrets(s)),
        other => other.clone(),
    }
}

fn find_line_for_key(raw: &str, key: &str) -> (usize, usize) {
    let needle = format!("{key}:");
    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim_start();
        if trimmed.starts_with(&needle) {
            let col = line.len().saturating_sub(trimmed.len()) + 1;
            return (idx + 1, col);
        }
    }
    (1, 1)
}

/// Converts a byte offset in `text` to 1-based `(line, column)`.
pub fn byte_offset_to_line_col(text: &str, offset: usize) -> (usize, usize) {
    let clamped = offset.min(text.len());
    let prefix = &text[..clamped];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let col = match prefix.rfind('\n') {
        Some(pos) => prefix[pos + 1..].chars().count() + 1,
        None => prefix.chars().count() + 1,
    };
    (line, col)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn scrubs_databricks_aws_jwt_and_host() {
        let dapi = format!("dapi{}", "a1b2c3d4".repeat(4));
        let aws = format!("{}IOSFODNN7EXAMPLE", "AKIA");
        let jwt = format!(
            "Bearer {}.{}.{}",
            "eyJhbGciOiJIUzI1NiJ9",
            "eyJzdWIiOiIxMjM0NTY3ODkwIn0",
            "SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"
        );
        let host = format!(
            "https://{}.{}/api/2.0",
            "dbc-12345678-abcd", "cloud.databricks.com"
        );
        let input = format!("tok={dapi} aws={aws} {jwt} url={host}");

        let scrubbed = scrub_secrets(&input);
        assert!(!scrubbed.contains(&dapi));
        assert!(!scrubbed.contains(&aws));
        assert!(!scrubbed.contains("eyJhbGciOiJIUzI1NiJ9"));
        assert!(!scrubbed.contains("dbc-12345678-abcd"));
        assert!(scrubbed.contains("[REDACTED_DATABRICKS_TOKEN]"));
        assert!(scrubbed.contains("[REDACTED_AWS_KEY]"));
        assert!(scrubbed.contains("Bearer [REDACTED_JWT]"));
        assert!(scrubbed.contains("https://[REDACTED_HOST].cloud.databricks.com"));
    }

    #[test]
    fn preserves_example_host_placeholder() {
        let input = "host: https://example.cloud.databricks.com";
        assert_eq!(scrub_secrets(input), input);
    }

    proptest! {
        #[test]
        fn scrub_never_panics_and_is_idempotent(s in ".*") {
            let once = scrub_secrets(&s);
            let twice = scrub_secrets(&once);
            prop_assert_eq!(once, twice);
        }

        #[test]
        fn injected_dapi_is_always_scrubbed(suffix in "[A-Za-z0-9]{16,40}") {
            let token = format!("dapi{suffix}");
            let msg = format!("leak: {token} end");
            let scrubbed = scrub_secrets(&msg);
            prop_assert!(!scrubbed.contains(&token));
            prop_assert!(scrubbed.contains("[REDACTED_DATABRICKS_TOKEN]"));
        }
    }
}
