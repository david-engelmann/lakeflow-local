//! Lightweight zero-dependency JSON-RPC 2.0 / LSP 3.17 stdio server for `lakeflow-local lsp`.
//!
//! Supports `initialize`, `initialized`, `textDocument/didOpen`, `textDocument/didChange`,
//! `textDocument/didSave`, `textDocument/didClose`, `textDocument/hover` (rule catalog docs),
//! `shutdown`, and `exit`.

use lakeflow_bundle::{
    BundleLoadOptions, Diagnostic, InlineIgnores, Severity, apply_policy, load_and_validate_bundle,
    load_policy, lookup_rule, scan_secrets_in_text, scrub_secrets,
};
use lakeflow_dag::{analyze_parsed_files_with_policy, parse_python_pipeline, parse_sql_pipeline};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Write};
use std::path::PathBuf;

/// Runs the LSP server over standard input/output until `exit` or EOF.
pub fn run_lsp_stdio() -> Result<(), Box<dyn std::error::Error>> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = BufReader::new(stdin.lock());
    let mut writer = io::BufWriter::new(stdout.lock());
    let mut docs: BTreeMap<String, String> = BTreeMap::new();
    let mut shutdown_requested = false;

    while let Some(msg) = read_lsp_message(&mut reader)? {
        let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
        let id = msg.get("id").cloned();

        match method {
            "initialize" => {
                if let Some(req_id) = id {
                    let result = json!({
                        "capabilities": {
                            "textDocumentSync": 1,
                            "hoverProvider": true
                        },
                        "serverInfo": {
                            "name": "lakeflow-local",
                            "version": env!("CARGO_PKG_VERSION")
                        }
                    });
                    send_response(&mut writer, req_id, result)?;
                }
            }
            "initialized" => {}
            "shutdown" => {
                shutdown_requested = true;
                if let Some(req_id) = id {
                    send_response(&mut writer, req_id, Value::Null)?;
                }
            }
            "exit" => {
                let _ = shutdown_requested;
                break;
            }
            "textDocument/didOpen" => {
                if let Some(td) = msg.get("params").and_then(|p| p.get("textDocument"))
                    && let (Some(uri), Some(text)) = (
                        td.get("uri").and_then(Value::as_str),
                        td.get("text").and_then(Value::as_str),
                    )
                {
                    docs.insert(uri.to_string(), text.to_string());
                    let diags = validate_document(uri, text);
                    publish_diagnostics(&mut writer, uri, &diags)?;
                }
            }
            "textDocument/didChange" => {
                if let Some(params) = msg.get("params")
                    && let Some(uri) = params
                        .get("textDocument")
                        .and_then(|t| t.get("uri"))
                        .and_then(Value::as_str)
                    && let Some(text) = params
                        .get("contentChanges")
                        .and_then(Value::as_array)
                        .and_then(|arr| arr.last())
                        .and_then(|c| c.get("text"))
                        .and_then(Value::as_str)
                {
                    docs.insert(uri.to_string(), text.to_string());
                    let diags = validate_document(uri, text);
                    publish_diagnostics(&mut writer, uri, &diags)?;
                }
            }
            "textDocument/didSave" => {
                if let Some(params) = msg.get("params")
                    && let Some(uri) = params
                        .get("textDocument")
                        .and_then(|t| t.get("uri"))
                        .and_then(Value::as_str)
                {
                    let text = params
                        .get("text")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .or_else(|| docs.get(uri).cloned());
                    if let Some(content) = text {
                        docs.insert(uri.to_string(), content.clone());
                        let diags = validate_document(uri, &content);
                        publish_diagnostics(&mut writer, uri, &diags)?;
                    }
                }
            }
            "textDocument/didClose" => {
                if let Some(uri) = msg
                    .get("params")
                    .and_then(|p| p.get("textDocument"))
                    .and_then(|t| t.get("uri"))
                    .and_then(Value::as_str)
                {
                    docs.remove(uri);
                    publish_diagnostics(&mut writer, uri, &[])?;
                }
            }
            "textDocument/hover" => {
                if let Some(req_id) = id {
                    let hover = handle_hover(&docs, msg.get("params"));
                    send_response(&mut writer, req_id, hover)?;
                }
            }
            _ => {
                if let Some(req_id) = id {
                    send_response(&mut writer, req_id, Value::Null)?;
                }
            }
        }
    }

    Ok(())
}

fn validate_document(uri: &str, content: &str) -> Vec<Diagnostic> {
    let path = uri_to_path(uri);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(uri)
        .to_string();
    let root_dir = path
        .parent()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    let policy = load_policy(&root_dir, None).unwrap_or_default();

    let mut ignores = InlineIgnores::default();
    ignores.parse_file_ignores(&file_name, content);

    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();

    let mut diags = Vec::new();
    match ext.as_str() {
        "sql" => {
            let parsed = parse_sql_pipeline(&file_name, content);
            diags.extend(
                analyze_parsed_files_with_policy(&[parsed], &policy.expectations).diagnostics,
            );
            for f in scan_secrets_in_text(content) {
                diags.push(
                    Diagnostic::new(
                        "LF010",
                        Severity::Error,
                        format!("Hardcoded {} detected ({})", f.kind, f.redacted_preview),
                    )
                    .with_location(lakeflow_bundle::Location::new(&file_name, f.line, f.column)),
                );
            }
        }
        "py" => {
            let parsed = parse_python_pipeline(&file_name, content);
            diags.extend(
                analyze_parsed_files_with_policy(&[parsed], &policy.expectations).diagnostics,
            );
            for f in scan_secrets_in_text(content) {
                diags.push(
                    Diagnostic::new(
                        "LF010",
                        Severity::Error,
                        format!("Hardcoded {} detected ({})", f.kind, f.redacted_preview),
                    )
                    .with_location(lakeflow_bundle::Location::new(&file_name, f.line, f.column)),
                );
            }
        }
        "yml" | "yaml" => {
            if path.is_file()
                && let Ok(loaded) = load_and_validate_bundle(&BundleLoadOptions {
                    path: path.clone(),
                    target: None,
                    var_overrides: BTreeMap::new(),
                })
            {
                diags.extend(loaded.diagnostics);
            } else {
                for f in scan_secrets_in_text(content) {
                    diags.push(
                        Diagnostic::new(
                            "LF010",
                            Severity::Error,
                            format!("Hardcoded {} detected ({})", f.kind, f.redacted_preview),
                        )
                        .with_location(lakeflow_bundle::Location::new(
                            &file_name, f.line, f.column,
                        )),
                    );
                }
            }
        }
        _ => {}
    }

    apply_policy(diags, &policy, &ignores)
}

fn handle_hover(docs: &BTreeMap<String, String>, params: Option<&Value>) -> Value {
    let Some(params) = params else {
        return Value::Null;
    };
    let Some(uri) = params
        .get("textDocument")
        .and_then(|t| t.get("uri"))
        .and_then(Value::as_str)
    else {
        return Value::Null;
    };
    let Some(pos) = params.get("position") else {
        return Value::Null;
    };
    let line_idx = pos.get("line").and_then(Value::as_u64).unwrap_or(0) as usize;
    let char_idx = pos.get("character").and_then(Value::as_u64).unwrap_or(0) as usize;

    let Some(text) = docs.get(uri) else {
        return Value::Null;
    };
    let Some(line) = text.lines().nth(line_idx) else {
        return Value::Null;
    };
    let Some(word) = word_at_col(line, char_idx) else {
        return Value::Null;
    };
    let upper = word.to_ascii_uppercase();
    let Some(meta) = lookup_rule(&upper) else {
        return Value::Null;
    };

    json!({
        "contents": {
            "kind": "markdown",
            "value": format!(
                "**{}** (`{}` — `{}`)\n\n{}\n\n{}",
                meta.id,
                meta.name,
                meta.default_severity.as_sarif_level(),
                meta.short_description,
                meta.full_description
            )
        }
    })
}

fn word_at_col(line: &str, col: usize) -> Option<String> {
    let chars: Vec<char> = line.chars().collect();
    if chars.is_empty() {
        return None;
    }
    let idx = col.min(chars.len().saturating_sub(1));
    if !chars[idx].is_ascii_alphanumeric() {
        return None;
    }
    let mut start = idx;
    while start > 0 && chars[start - 1].is_ascii_alphanumeric() {
        start -= 1;
    }
    let mut end = idx + 1;
    while end < chars.len() && chars[end].is_ascii_alphanumeric() {
        end += 1;
    }
    Some(chars[start..end].iter().collect())
}

fn uri_to_path(uri: &str) -> PathBuf {
    let stripped = uri.strip_prefix("file://").unwrap_or(uri);
    PathBuf::from(stripped)
}

fn publish_diagnostics(writer: &mut impl Write, uri: &str, diags: &[Diagnostic]) -> io::Result<()> {
    let lsp_diags: Vec<Value> = diags
        .iter()
        .map(|d| {
            let (line0, col0) = d
                .location
                .as_ref()
                .map(|l| (l.line.saturating_sub(1), l.column.saturating_sub(1)))
                .unwrap_or((0, 0));
            let sev = match d.severity {
                Severity::Error => 1,
                Severity::Warning => 2,
                Severity::Note => 3,
            };
            let mut message = scrub_secrets(&d.message);
            if let Some(ref help) = d.help {
                message.push_str("\nHint: ");
                message.push_str(&scrub_secrets(help));
            }
            json!({
                "range": {
                    "start": { "line": line0, "character": col0 },
                    "end": { "line": line0, "character": col0 + 1 }
                },
                "severity": sev,
                "code": d.rule_id,
                "source": "lakeflow-local",
                "message": message
            })
        })
        .collect();

    let payload = json!({
        "jsonrpc": "2.0",
        "method": "textDocument/publishDiagnostics",
        "params": {
            "uri": uri,
            "diagnostics": lsp_diags
        }
    });
    write_lsp_message(writer, &payload)
}

fn send_response(writer: &mut impl Write, id: Value, result: Value) -> io::Result<()> {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result
    });
    write_lsp_message(writer, &payload)
}

fn read_lsp_message(reader: &mut impl BufRead) -> io::Result<Option<Value>> {
    let mut content_length: Option<usize> = None;
    loop {
        let mut header = String::new();
        let bytes = reader.read_line(&mut header)?;
        if bytes == 0 {
            return Ok(None);
        }
        let trimmed = header.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':')
            && k.trim().eq_ignore_ascii_case("Content-Length")
            && let Ok(len) = v.trim().parse::<usize>()
        {
            content_length = Some(len);
        }
    }

    let Some(len) = content_length else {
        return Ok(None);
    };
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body)?;
    let value: Value =
        serde_json::from_slice(&body).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Some(value))
}

fn write_lsp_message(writer: &mut impl Write, value: &Value) -> io::Result<()> {
    let bytes =
        serde_json::to_vec(value).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    write!(writer, "Content-Length: {}\r\n\r\n", bytes.len())?;
    writer.write_all(&bytes)?;
    writer.flush()
}
