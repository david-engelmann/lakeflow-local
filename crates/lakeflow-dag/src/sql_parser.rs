//! Structured Databricks SQL / Lakeflow / DLT parser and `pipesql-core` validator.
//!
//! Handles:
//! - `CREATE [OR REFRESH] [TEMPORARY] [LIVE] [STREAMING] TABLE ... [CONSTRAINT ... EXPECT ...] AS <query>`
//! - `CREATE [OR REFRESH] [TEMPORARY] [LIVE] MATERIALIZED VIEW ... AS <query>`
//! - `CREATE [OR REFRESH] [TEMPORARY] [LIVE] VIEW ... AS <query>`
//! - `CREATE [OR REFRESH] FLOW <name> AS AUTO CDC INTO <target> FROM [STREAM](<src>) ...`
//! - `APPLY CHANGES INTO [LIVE.]<target> FROM [STREAM](<src>) ...`
//! - Pipe Syntax (`|>`) validation via `pipesql-core` (`LF400` / `LF401`).
//! - Standard SQL syntax check via `sqlparser` (`DatabricksDialect`, `LF402`).

use crate::model::{
    AutoCdcFlow, Dataset, DatasetKind, Expectation, ExpectationAction, ParsedFile, TableRef,
    is_three_part_uc_name, normalize_dataset_name,
};
use lakeflow_bundle::{Diagnostic, Location, Severity};
use pipesql_core::{CompileError, PipeDialect};
use sqlparser::dialect::DatabricksDialect;
use sqlparser::parser::Parser;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone)]
struct SqlToken {
    text: String,
    start: usize,
    end: usize,
    line: usize,
    col: usize,
    kind: TokKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TokKind {
    Word,
    IdentQuoted,
    StringLit,
    Number,
    PipeArrow,
    Punct,
}

impl SqlToken {
    fn is_kw(&self, kw: &str) -> bool {
        self.kind == TokKind::Word && self.text.eq_ignore_ascii_case(kw)
    }

    fn upper(&self) -> String {
        self.text.to_ascii_uppercase()
    }
}

/// Parses a single Databricks Lakeflow / DLT SQL file into datasets, Auto-CDC flows, and diagnostics.
pub fn parse_sql_pipeline(file: &str, source: &str) -> ParsedFile {
    let mut parsed = ParsedFile {
        file: file.to_string(),
        ..ParsedFile::default()
    };

    let statements = split_sql_statements(source, file, &mut parsed.diagnostics);
    for (stmt_start_line, stmt_start_col, stmt_text) in statements {
        let trimmed = stmt_text.trim();
        if trimmed.is_empty() {
            continue;
        }
        let tokens = tokenize_sql(trimmed, stmt_start_line, stmt_start_col);
        if tokens.is_empty() {
            continue;
        }

        if tokens[0].is_kw("CREATE") {
            parse_create_stmt(file, trimmed, &tokens, &mut parsed);
        } else if tokens[0].is_kw("APPLY") && tokens.get(1).is_some_and(|t| t.is_kw("CHANGES")) {
            parse_apply_changes_stmt(file, &tokens, 0, None, &mut parsed);
        } else if tokens.iter().any(|t| t.kind == TokKind::PipeArrow) {
            validate_pipe_sql(
                file,
                trimmed,
                stmt_start_line,
                stmt_start_col,
                &mut parsed.diagnostics,
            );
        }
    }

    parsed
}

fn split_sql_statements(
    source: &str,
    file: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Vec<(usize, usize, String)> {
    let mut stmts = Vec::new();
    let bytes = source.as_bytes();
    let mut i = 0;
    let mut line = 1usize;
    let mut col = 1usize;
    let mut stmt_start = 0usize;
    let mut stmt_line = 1usize;
    let mut stmt_col = 1usize;
    let mut has_code = false;

    while i < bytes.len() {
        let b = bytes[i];
        // Line comment `--`
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
                col += 1;
            }
            continue;
        }
        // Block comment `/* ... */`
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            let start_line = line;
            let start_col = col;
            i += 2;
            col += 2;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    i += 2;
                    col += 2;
                    closed = true;
                    break;
                }
                let ch = source[i..].chars().next().unwrap_or(' ');
                if ch == '\n' {
                    line += 1;
                    col = 1;
                } else {
                    col += 1;
                }
                i += ch.len_utf8();
            }
            if !closed {
                diagnostics.push(
                    Diagnostic::new(
                        "LF100",
                        Severity::Error,
                        "Unterminated SQL block comment `/*`",
                    )
                    .with_location(Location::new(file, start_line, start_col)),
                );
                break;
            }
            continue;
        }
        // Single/double/backtick quoted literal
        if matches!(b, b'\'' | b'"' | b'`') {
            if !has_code {
                stmt_start = i;
                stmt_line = line;
                stmt_col = col;
                has_code = true;
            }
            let quote = b;
            let start_line = line;
            let start_col = col;
            i += 1;
            col += 1;
            let mut closed = false;
            while i < bytes.len() {
                let c = bytes[i];
                if c == b'\\' && quote != b'`' && i + 1 < bytes.len() {
                    let next_ch = source[i + 1..].chars().next().unwrap_or(' ');
                    if next_ch == '\n' {
                        line += 1;
                        col = 1;
                    } else {
                        col += 2;
                    }
                    i += 1 + next_ch.len_utf8();
                    continue;
                }
                if c == quote {
                    if bytes.get(i + 1) == Some(&quote) {
                        i += 2;
                        col += 2;
                        continue;
                    }
                    i += 1;
                    col += 1;
                    closed = true;
                    break;
                }
                let ch = source[i..].chars().next().unwrap_or(' ');
                if ch == '\n' {
                    line += 1;
                    col = 1;
                } else {
                    col += 1;
                }
                i += ch.len_utf8();
            }
            if !closed {
                diagnostics.push(
                    Diagnostic::new(
                        "LF100",
                        Severity::Error,
                        format!("Unterminated SQL literal starting with `{}`", quote as char),
                    )
                    .with_location(Location::new(file, start_line, start_col)),
                );
                break;
            }
            continue;
        }

        if b == b';' {
            if has_code {
                stmts.push((stmt_line, stmt_col, source[stmt_start..i].to_string()));
                has_code = false;
            }
            i += 1;
            col += 1;
            continue;
        }

        if !b.is_ascii_whitespace() && !has_code {
            stmt_start = i;
            stmt_line = line;
            stmt_col = col;
            has_code = true;
        }

        if b == b'\n' {
            line += 1;
            col = 1;
        } else {
            col += 1;
        }
        i += 1;
    }

    if has_code && stmt_start < source.len() {
        stmts.push((stmt_line, stmt_col, source[stmt_start..].to_string()));
    }

    stmts
}

fn tokenize_sql(text: &str, base_line: usize, base_col: usize) -> Vec<SqlToken> {
    let mut tokens = Vec::new();
    let bytes = text.as_bytes();
    let mut i = 0;
    let mut line = base_line;
    let mut col = base_col;

    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            if b == b'\n' {
                line += 1;
                col = 1;
            } else {
                col += 1;
            }
            i += 1;
            continue;
        }
        // Comments
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
                col += 1;
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            col += 2;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    i += 2;
                    col += 2;
                    closed = true;
                    break;
                }
                let ch = text[i..].chars().next().unwrap_or(' ');
                if ch == '\n' {
                    line += 1;
                    col = 1;
                } else {
                    col += 1;
                }
                i += ch.len_utf8();
            }
            if !closed {
                i = bytes.len();
            }
            continue;
        }
        // Pipe arrow `|>`
        if b == b'|' && bytes.get(i + 1) == Some(&b'>') {
            tokens.push(SqlToken {
                text: "|>".to_string(),
                start: i,
                end: i + 2,
                line,
                col,
                kind: TokKind::PipeArrow,
            });
            i += 2;
            col += 2;
            continue;
        }
        // Quoted strings / identifiers
        if matches!(b, b'\'' | b'"' | b'`') {
            let quote = b;
            let start = i;
            let sline = line;
            let scol = col;
            i += 1;
            col += 1;
            while i < bytes.len() {
                let c = bytes[i];
                if c == b'\\' && quote != b'`' && i + 1 < bytes.len() {
                    let next_ch = text[i + 1..].chars().next().unwrap_or(' ');
                    if next_ch == '\n' {
                        line += 1;
                        col = 1;
                    } else {
                        col += 2;
                    }
                    i += 1 + next_ch.len_utf8();
                    continue;
                }
                if c == quote {
                    if bytes.get(i + 1) == Some(&quote) {
                        i += 2;
                        col += 2;
                        continue;
                    }
                    i += 1;
                    col += 1;
                    break;
                }
                let ch = text[i..].chars().next().unwrap_or(' ');
                if ch == '\n' {
                    line += 1;
                    col = 1;
                } else {
                    col += 1;
                }
                i += ch.len_utf8();
            }
            let kind = if quote == b'\'' {
                TokKind::StringLit
            } else {
                TokKind::IdentQuoted
            };
            tokens.push(SqlToken {
                text: text[start..i].to_string(),
                start,
                end: i,
                line: sline,
                col: scol,
                kind,
            });
            continue;
        }
        // Word / identifier
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            let scol = col;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
            {
                i += 1;
                col += 1;
            }
            tokens.push(SqlToken {
                text: text[start..i].to_string(),
                start,
                end: i,
                line,
                col: scol,
                kind: TokKind::Word,
            });
            continue;
        }
        // Number
        if b.is_ascii_digit() {
            let start = i;
            let scol = col;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'.') {
                i += 1;
                col += 1;
            }
            tokens.push(SqlToken {
                text: text[start..i].to_string(),
                start,
                end: i,
                line,
                col: scol,
                kind: TokKind::Number,
            });
            continue;
        }
        // Single char punctuation (UTF-8 safe)
        let ch = text[i..].chars().next().unwrap_or(' ');
        let len = ch.len_utf8();
        tokens.push(SqlToken {
            text: ch.to_string(),
            start: i,
            end: i + len,
            line,
            col,
            kind: TokKind::Punct,
        });
        i += len;
        col += 1;
    }

    tokens
}

fn parse_create_stmt(file: &str, stmt_text: &str, tokens: &[SqlToken], parsed: &mut ParsedFile) {
    let mut i = 1; // skip CREATE
    if tokens.get(i).is_some_and(|t| t.is_kw("OR")) {
        i += 1;
        if tokens
            .get(i)
            .is_some_and(|t| t.is_kw("REFRESH") || t.is_kw("REPLACE"))
        {
            i += 1;
        }
    }

    let mut is_temporary = false;
    let mut is_streaming = false;
    let mut is_materialized = false;

    while i < tokens.len() {
        let tok = &tokens[i];
        if tok.is_kw("TEMPORARY") || tok.is_kw("TEMP") {
            is_temporary = true;
            i += 1;
        } else if tok.is_kw("PRIVATE") || tok.is_kw("LIVE") || tok.is_kw("GLOBAL") {
            i += 1;
        } else if tok.is_kw("STREAMING") {
            is_streaming = true;
            i += 1;
        } else if tok.is_kw("MATERIALIZED") {
            is_materialized = true;
            i += 1;
        } else {
            break;
        }
    }

    let Some(obj_tok) = tokens.get(i) else {
        return;
    };

    let kind = if obj_tok.is_kw("FLOW") {
        parse_create_flow(file, stmt_text, tokens, i + 1, parsed);
        return;
    } else if obj_tok.is_kw("TABLE") {
        if is_streaming {
            DatasetKind::StreamingTable
        } else {
            DatasetKind::MaterializedView
        }
    } else if obj_tok.is_kw("VIEW") {
        if is_materialized {
            DatasetKind::MaterializedView
        } else if is_temporary {
            DatasetKind::TemporaryView
        } else {
            DatasetKind::View
        }
    } else {
        return;
    };

    i += 1;
    // Skip IF NOT EXISTS
    if tokens.get(i).is_some_and(|t| t.is_kw("IF"))
        && tokens.get(i + 1).is_some_and(|t| t.is_kw("NOT"))
        && tokens.get(i + 2).is_some_and(|t| t.is_kw("EXISTS"))
    {
        i += 3;
    }

    let Some((raw_name, name_loc, next_i)) = read_qualified_name(file, tokens, i) else {
        parsed.diagnostics.push(
            Diagnostic::new(
                "LF100",
                Severity::Error,
                "Missing dataset name after CREATE statement",
            )
            .with_location(Location::new(file, obj_tok.line, obj_tok.col)),
        );
        return;
    };
    let (normalized_name, _) = normalize_dataset_name(&raw_name);
    i = next_i;

    let mut expectations = Vec::new();
    let mut table_properties = BTreeMap::new();
    let mut query_sql: Option<String> = None;
    let mut query_loc: Option<(usize, usize)> = None;
    let mut query_tokens: &[SqlToken] = &[];

    // Optional column/constraint list `(...)`
    if tokens.get(i).is_some_and(|t| t.text == "(")
        && let Some(close_idx) = find_matching_paren(tokens, i)
    {
        parse_constraints_in_parens(
            file,
            stmt_text,
            &tokens[i + 1..close_idx],
            &mut expectations,
            &mut parsed.diagnostics,
        );
        i = close_idx + 1;
    }

    // Scan header clauses until top-level `AS`
    while i < tokens.len() {
        let tok = &tokens[i];
        if tok.is_kw("TBLPROPERTIES")
            && tokens.get(i + 1).is_some_and(|t| t.text == "(")
            && let Some(close_idx) = find_matching_paren(tokens, i + 1)
        {
            parse_tblproperties(&tokens[i + 2..close_idx], &mut table_properties);
            i = close_idx + 1;
            continue;
        }
        if tok.is_kw("AS") {
            let body_start = i + 1;
            if let Some(first_body) = tokens.get(body_start) {
                let raw_q = stmt_text[first_body.start..].trim();
                query_sql = Some(raw_q.to_string());
                query_loc = Some((first_body.line, first_body.col));
                query_tokens = &tokens[body_start..];
            }
            break;
        }
        i += 1;
    }

    let is_pipe_sql = query_tokens.iter().any(|t| t.kind == TokKind::PipeArrow);
    let mut refs = Vec::new();
    if let Some(ref q_sql) = query_sql {
        let (ql, qc) = query_loc.unwrap_or((name_loc.line, name_loc.column));
        refs = extract_table_refs(file, query_tokens);
        if is_pipe_sql {
            validate_pipe_sql(file, q_sql, ql, qc, &mut parsed.diagnostics);
        } else {
            validate_standard_sql(file, q_sql, ql, qc, &mut parsed.diagnostics);
        }
    }

    let projected_columns = query_sql
        .as_deref()
        .and_then(|q| extract_projected_columns(q, is_pipe_sql));
    let is_target_shell = query_sql.is_none();
    parsed.datasets.push(Dataset {
        name: raw_name,
        normalized_name,
        kind,
        source_lang: "sql".to_string(),
        location: name_loc,
        query_sql,
        is_pipe_sql,
        refs,
        expectations,
        table_properties,
        projected_columns,
        is_target_shell,
    });
}

fn parse_create_flow(
    file: &str,
    stmt_text: &str,
    tokens: &[SqlToken],
    mut i: usize,
    parsed: &mut ParsedFile,
) {
    let Some((flow_name, flow_loc, next_i)) = read_qualified_name(file, tokens, i) else {
        return;
    };
    i = next_i;
    if !tokens.get(i).is_some_and(|t| t.is_kw("AS")) {
        return;
    }
    i += 1;
    // Modern Lakeflow SQL: `AS AUTO CDC INTO <target> ...`
    if tokens.get(i).is_some_and(|t| t.is_kw("AUTO"))
        && tokens.get(i + 1).is_some_and(|t| t.is_kw("CDC"))
    {
        parse_apply_changes_stmt(file, tokens, i, Some(flow_name), parsed);
        return;
    }
    // `AS INSERT INTO [ONCE] <target> [BY NAME] <query>`
    if tokens.get(i).is_some_and(|t| t.is_kw("INSERT"))
        && tokens.get(i + 1).is_some_and(|t| t.is_kw("INTO"))
    {
        i += 2;
        if tokens.get(i).is_some_and(|t| t.is_kw("ONCE")) {
            i += 1;
        }
        let Some((target, _, after_target)) = read_qualified_name(file, tokens, i) else {
            return;
        };
        i = after_target;
        if tokens.get(i).is_some_and(|t| t.is_kw("BY"))
            && tokens.get(i + 1).is_some_and(|t| t.is_kw("NAME"))
        {
            i += 2;
        }
        if let Some(first_body) = tokens.get(i) {
            let q_sql = stmt_text[first_body.start..].trim().to_string();
            let q_tokens = &tokens[i..];
            let is_pipe_sql = q_tokens.iter().any(|t| t.kind == TokKind::PipeArrow);
            if is_pipe_sql {
                validate_pipe_sql(
                    file,
                    &q_sql,
                    first_body.line,
                    first_body.col,
                    &mut parsed.diagnostics,
                );
            }
            let refs = extract_table_refs(file, q_tokens);
            let (norm, _) = normalize_dataset_name(&target);
            // Attach flow refs as an edge by adding a synthetic flow reference dataset only if target isn't declared yet?
            // Better: record it as a view-like dataset if absent, or attach via AutoCdc? For v0.1.0, keep flow name as non-view edge record:
            let projected_columns = extract_projected_columns(&q_sql, is_pipe_sql);
            parsed.datasets.push(Dataset {
                name: format!("{target} (flow {flow_name})"),
                normalized_name: norm,
                kind: DatasetKind::StreamingTable,
                source_lang: "sql".to_string(),
                location: flow_loc,
                query_sql: Some(q_sql),
                is_pipe_sql,
                refs,
                expectations: Vec::new(),
                table_properties: BTreeMap::new(),
                projected_columns,
                is_target_shell: false,
            });
        }
    }
}

fn parse_apply_changes_stmt(
    file: &str,
    tokens: &[SqlToken],
    start: usize,
    flow_name: Option<String>,
    parsed: &mut ParsedFile,
) {
    let head = &tokens[start];
    let loc = Location::new(file, head.line, head.col);
    let mut i = start;
    // Skip `APPLY CHANGES` or `AUTO CDC`
    i += 2;
    if !tokens.get(i).is_some_and(|t| t.is_kw("INTO")) {
        parsed.diagnostics.push(
            Diagnostic::new(
                "LF100",
                Severity::Error,
                "Expected `INTO <target>` in Auto-CDC statement",
            )
            .with_location(loc),
        );
        return;
    }
    i += 1;
    let Some((target, _, next_i)) = read_qualified_name(file, tokens, i) else {
        parsed.diagnostics.push(
            Diagnostic::new(
                "LF303",
                Severity::Error,
                "Auto-CDC statement is missing target table name",
            )
            .with_location(loc),
        );
        return;
    };
    let (normalized_target, _) = normalize_dataset_name(&target);
    i = next_i;

    let mut source: Option<String> = None;
    let mut normalized_source: Option<String> = None;
    let mut source_is_external = false;
    let mut keys = Vec::new();
    let mut sequence_by: Option<String> = None;
    let mut stored_as_scd_type: Option<String> = None;
    let mut has_track_history = false;

    while i < tokens.len() {
        let tok = &tokens[i];
        if tok.is_kw("FROM") {
            i += 1;
            if tokens.get(i).is_some_and(|t| t.is_kw("STREAM"))
                && tokens.get(i + 1).is_some_and(|t| t.text == "(")
                && let Some(close_idx) = find_matching_paren(tokens, i + 1)
            {
                let inner = join_tokens_compact(&tokens[i + 2..close_idx]);
                let (norm, _) = normalize_dataset_name(&inner);
                source_is_external = is_three_part_uc_name(&inner);
                source = Some(inner);
                normalized_source = Some(norm);
                i = close_idx + 1;
                continue;
            }
            if let Some((src_name, _, after_src)) = read_qualified_name(file, tokens, i) {
                let (norm, _) = normalize_dataset_name(&src_name);
                source_is_external = is_three_part_uc_name(&src_name);
                source = Some(src_name);
                normalized_source = Some(norm);
                i = after_src;
                continue;
            }
        } else if tok.is_kw("KEYS")
            && tokens.get(i + 1).is_some_and(|t| t.text == "(")
            && let Some(close_idx) = find_matching_paren(tokens, i + 1)
        {
            for t in &tokens[i + 2..close_idx] {
                if t.text != "," && !t.text.is_empty() {
                    keys.push(t.text.trim_matches('`').to_string());
                }
            }
            i = close_idx + 1;
            continue;
        } else if tok.is_kw("SEQUENCE") && tokens.get(i + 1).is_some_and(|t| t.is_kw("BY")) {
            i += 2;
            if tokens.get(i).is_some_and(|t| t.is_kw("STRUCT"))
                && tokens.get(i + 1).is_some_and(|t| t.text == "(")
                && let Some(close_idx) = find_matching_paren(tokens, i + 1)
            {
                sequence_by = Some(join_tokens_spaced(&tokens[i..=close_idx]));
                i = close_idx + 1;
                continue;
            }
            if let Some(seq_tok) = tokens.get(i) {
                sequence_by = Some(seq_tok.text.trim_matches('`').to_string());
                i += 1;
                continue;
            }
        } else if tok.is_kw("STORED")
            && tokens.get(i + 1).is_some_and(|t| t.is_kw("AS"))
            && tokens.get(i + 2).is_some_and(|t| t.is_kw("SCD"))
            && tokens.get(i + 3).is_some_and(|t| t.is_kw("TYPE"))
        {
            if let Some(type_tok) = tokens.get(i + 4) {
                stored_as_scd_type = Some(type_tok.text.clone());
                i += 5;
                continue;
            }
        } else if tok.is_kw("TRACK") && tokens.get(i + 1).is_some_and(|t| t.is_kw("HISTORY")) {
            has_track_history = true;
            i += 2;
            continue;
        }
        i += 1;
    }

    parsed.auto_cdc_flows.push(AutoCdcFlow {
        name: flow_name,
        target,
        normalized_target,
        source,
        normalized_source,
        source_is_external,
        keys,
        sequence_by,
        stored_as_scd_type,
        has_track_history,
        location: loc,
    });
}

fn parse_constraints_in_parens(
    file: &str,
    stmt_text: &str,
    tokens: &[SqlToken],
    expectations: &mut Vec<Expectation>,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let mut i = 0;
    while i < tokens.len() {
        if !tokens[i].is_kw("CONSTRAINT") {
            i += 1;
            continue;
        }
        let loc = Location::new(file, tokens[i].line, tokens[i].col);
        let cname = tokens
            .get(i + 1)
            .map(|t| t.text.trim_matches('`').to_string())
            .unwrap_or_default();
        if !tokens.get(i + 2).is_some_and(|t| t.is_kw("EXPECT")) {
            i += 1;
            continue;
        }
        i += 3;
        if !tokens.get(i).is_some_and(|t| t.text == "(") {
            diagnostics.push(
                Diagnostic::new(
                    "LF200",
                    Severity::Error,
                    format!(
                        "CONSTRAINT '{cname}' EXPECT is missing parenthesized predicate `(...)`"
                    ),
                )
                .with_location(loc),
            );
            continue;
        }
        let Some(close_idx) = find_matching_paren(tokens, i) else {
            diagnostics.push(
                Diagnostic::new(
                    "LF200",
                    Severity::Error,
                    format!("Unclosed parenthesis in CONSTRAINT '{cname}' EXPECT predicate"),
                )
                .with_location(loc),
            );
            return;
        };
        let expr_start = tokens[i].end;
        let expr_end = tokens[close_idx].start;
        let expr = if expr_end >= expr_start && expr_end <= stmt_text.len() {
            stmt_text[expr_start..expr_end].trim().to_string()
        } else {
            join_tokens_spaced(&tokens[i + 1..close_idx])
        };
        i = close_idx + 1;

        let mut action = ExpectationAction::Warn;
        if tokens.get(i).is_some_and(|t| t.is_kw("ON"))
            && tokens.get(i + 1).is_some_and(|t| t.is_kw("VIOLATION"))
        {
            i += 2;
            let verb = tokens.get(i).map(SqlToken::upper).unwrap_or_default();
            match verb.as_str() {
                "DROP" => {
                    action = ExpectationAction::Drop;
                    i += 1;
                    if tokens.get(i).is_some_and(|t| t.is_kw("ROW")) {
                        i += 1;
                    }
                }
                "FAIL" => {
                    action = ExpectationAction::Fail;
                    i += 1;
                    if tokens.get(i).is_some_and(|t| t.is_kw("UPDATE")) {
                        i += 1;
                    }
                }
                "RETAIN" => {
                    action = ExpectationAction::Warn;
                    i += 1;
                }
                other => {
                    diagnostics.push(
                        Diagnostic::new(
                            "LF200",
                            Severity::Error,
                            format!(
                                "Invalid ON VIOLATION action '{other}' on constraint '{cname}'"
                            ),
                        )
                        .with_location(loc.clone())
                        .with_help(
                            "Use `DROP ROW`, `FAIL UPDATE`, or omit `ON VIOLATION` to retain rows.",
                        ),
                    );
                }
            }
        }

        expectations.push(Expectation {
            name: cname,
            expression: expr,
            action,
            location: loc,
        });
    }
}

fn parse_tblproperties(tokens: &[SqlToken], props: &mut BTreeMap<String, String>) {
    let mut i = 0;
    while i + 2 < tokens.len() {
        let key = unquote(&tokens[i].text).to_ascii_lowercase();
        if tokens[i + 1].text == "=" {
            let val = unquote(&tokens[i + 2].text);
            props.insert(key, val);
            i += 3;
            if tokens.get(i).is_some_and(|t| t.text == ",") {
                i += 1;
            }
        } else {
            i += 1;
        }
    }
}

/// Extracts table/view references from SQL query tokens while ignoring CTE names.
pub fn extract_table_refs_from_sql(
    file: &str,
    sql: &str,
    start_line: usize,
    start_col: usize,
) -> Vec<TableRef> {
    let tokens = tokenize_sql(sql, start_line, start_col);
    extract_table_refs(file, &tokens)
}

fn extract_table_refs(file: &str, tokens: &[SqlToken]) -> Vec<TableRef> {
    let ctes = collect_cte_names(tokens);
    let mut refs = Vec::new();
    let mut seen = BTreeSet::new();
    let mut i = 0;

    while i < tokens.len() {
        let tok = &tokens[i];
        // Direct `LIVE.<name>` reference anywhere (even inside functions)
        if tok.is_kw("LIVE")
            && tokens.get(i + 1).is_some_and(|t| t.text == ".")
            && let Some(name_tok) = tokens.get(i + 2)
        {
            let raw = format!("LIVE.{}", name_tok.text.trim_matches('`'));
            let (norm, _) = normalize_dataset_name(&raw);
            let is_streaming = i >= 2 && tokens[i - 1].text == "(" && tokens[i - 2].is_kw("STREAM");
            let key = (norm.clone(), is_streaming);
            if !norm.is_empty() && seen.insert(key) {
                refs.push(TableRef {
                    raw_name: raw,
                    normalized_name: norm,
                    is_streaming,
                    is_pipeline_local: true,
                    is_external: false,
                    location: Location::new(file, tok.line, tok.col),
                });
            }
            i += 3;
            continue;
        }

        if tok.is_kw("FROM") || tok.is_kw("JOIN") {
            let mut j = i + 1;
            // `FROM STREAM(tbl)`
            if tokens.get(j).is_some_and(|t| t.is_kw("STREAM"))
                && tokens.get(j + 1).is_some_and(|t| t.text == "(")
                && let Some(close_idx) = find_matching_paren(tokens, j + 1)
            {
                let inner = join_tokens_compact(&tokens[j + 2..close_idx]);
                if !inner.is_empty() && !inner.contains('(') {
                    let (norm, was_live) = normalize_dataset_name(&inner);
                    let external = is_three_part_uc_name(&inner);
                    if !ctes.contains(&norm) && seen.insert((norm.clone(), true)) {
                        refs.push(TableRef {
                            raw_name: inner,
                            normalized_name: norm,
                            is_streaming: true,
                            is_pipeline_local: was_live,
                            is_external: external,
                            location: Location::new(file, tok.line, tok.col),
                        });
                    }
                }
                i = close_idx + 1;
                continue;
            }
            // Skip subqueries `FROM (SELECT ...)` and table functions `FROM read_files(...)`
            if tokens.get(j).is_some_and(|t| t.text == "(") {
                i += 1;
                continue;
            }
            if let Some((name, loc, after)) = read_qualified_name(file, tokens, j) {
                // Skip table-valued functions like `read_files(...)` or `cloud_files(...)`
                if tokens.get(after).is_some_and(|t| t.text == "(") {
                    j = after;
                    i = j;
                    continue;
                }
                let upper = name.to_ascii_uppercase();
                if !matches!(upper.as_str(), "UNNEST" | "VALUES" | "LATERAL") {
                    let (norm, was_live) = normalize_dataset_name(&name);
                    let external = is_three_part_uc_name(&name);
                    if !norm.is_empty()
                        && !ctes.contains(&norm)
                        && seen.insert((norm.clone(), false))
                    {
                        refs.push(TableRef {
                            raw_name: name,
                            normalized_name: norm,
                            is_streaming: false,
                            is_pipeline_local: was_live,
                            is_external: external,
                            location: loc,
                        });
                    }
                }
                i = after;
                continue;
            }
        }
        i += 1;
    }

    refs
}

fn collect_cte_names(tokens: &[SqlToken]) -> BTreeSet<String> {
    let mut ctes = BTreeSet::new();
    let mut i = 0;
    while i < tokens.len() {
        if tokens[i].is_kw("WITH") {
            let mut j = i + 1;
            if tokens.get(j).is_some_and(|t| t.is_kw("RECURSIVE")) {
                j += 1;
            }
            while j < tokens.len() {
                let Some(name_tok) = tokens.get(j) else {
                    break;
                };
                if name_tok.kind != TokKind::Word && name_tok.kind != TokKind::IdentQuoted {
                    break;
                }
                let cte_name = name_tok.text.trim_matches('`').to_ascii_lowercase();
                j += 1;
                if tokens.get(j).is_some_and(|t| t.text == "(")
                    && let Some(close) = find_matching_paren(tokens, j)
                {
                    j = close + 1;
                }
                if tokens.get(j).is_some_and(|t| t.is_kw("AS")) {
                    j += 1;
                    if tokens.get(j).is_some_and(|t| t.text == "(")
                        && let Some(close) = find_matching_paren(tokens, j)
                    {
                        ctes.insert(cte_name);
                        j = close + 1;
                        if tokens.get(j).is_some_and(|t| t.text == ",") {
                            j += 1;
                            continue;
                        }
                    }
                }
                break;
            }
        }
        i += 1;
    }
    ctes
}

fn validate_pipe_sql(
    file: &str,
    query_sql: &str,
    line: usize,
    col: usize,
    diagnostics: &mut Vec<Diagnostic>,
) {
    // Normalize `STREAM(tbl)` -> `tbl` and `LIVE.tbl` -> `tbl` so `pipesql-core` validates pure pipe operators cleanly.
    let normalized = normalize_for_sql_check(query_sql);
    match pipesql_core::check(&normalized, PipeDialect::Databricks) {
        Ok(()) => {}
        Err(CompileError::UnsupportedInDialect {
            operator,
            dialect,
            help,
            ..
        }) => {
            let mut diag = Diagnostic::new(
                "LF401",
                Severity::Error,
                format!("Pipe SQL operator `{operator}` is not supported in `{dialect}` dialect"),
            )
            .with_location(Location::new(file, line, col));
            if let Some(h) = help {
                diag = diag.with_help(h);
            }
            diagnostics.push(diag);
        }
        Err(err) => {
            diagnostics.push(
                Diagnostic::new(
                    "LF400",
                    Severity::Error,
                    format!("Pipe SQL syntax error: {err}"),
                )
                .with_location(Location::new(file, line, col)),
            );
        }
    }
}

fn validate_standard_sql(
    file: &str,
    query_sql: &str,
    line: usize,
    col: usize,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let normalized = normalize_for_sql_check(query_sql);
    // Skip sqlparser check if template interpolation `${...}` or Databricks-only `cloud_files` / `STREAM(` remains.
    if normalized.contains("${") || normalized.to_ascii_uppercase().contains("READ_FILES(") {
        return;
    }
    let dialect = DatabricksDialect {};
    if let Err(err) = Parser::parse_sql(&dialect, &normalized) {
        diagnostics.push(
            Diagnostic::new(
                "LF402",
                Severity::Warning,
                format!("SQL syntax warning: {err}"),
            )
            .with_location(Location::new(file, line, col))
            .with_help("Verify Databricks SQL syntax near this dataset query."),
        );
    }
}

/// Replaces `STREAM(x)` with `x` and `LIVE.x` with `x` for SQL syntax checking.
pub fn normalize_for_sql_check(sql: &str) -> String {
    let mut out = sql.to_string();
    // Case-insensitive replacement for `LIVE.` prefix outside quotes is simple and safe via regex.
    static LIVE_RE: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| lakeflow_bundle::compile_static_regex(r"(?i)\bLIVE\."));
    static STREAM_RE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        lakeflow_bundle::compile_static_regex(r"(?i)\bSTREAM\s*\(\s*([^()]+?)\s*\)")
    });
    out = STREAM_RE.replace_all(&out, "$1").into_owned();
    out = LIVE_RE.replace_all(&out, "").into_owned();
    out
}

/// Extracts explicit output column names (lowercased) from the final `SELECT` list.
///
/// Returns `None` when the projection contains `*` or cannot be determined unambiguously.
pub fn extract_projected_columns(query_sql: &str, is_pipe_sql: bool) -> Option<Vec<String>> {
    let tokens = tokenize_sql(query_sql, 1, 1);
    if tokens.is_empty() {
        return None;
    }

    let select_slice = if is_pipe_sql {
        // Use the last top-level `|> SELECT ...` stage.
        let mut last_select: Option<usize> = None;
        let mut depth = 0usize;
        for (idx, tok) in tokens.iter().enumerate() {
            if tok.text == "(" {
                depth += 1;
            } else if tok.text == ")" {
                depth = depth.saturating_sub(1);
            } else if depth == 0
                && tok.kind == TokKind::PipeArrow
                && tokens.get(idx + 1).is_some_and(|t| t.is_kw("SELECT"))
            {
                last_select = Some(idx + 2);
            }
        }
        let start = last_select?;
        let mut end = start;
        let mut d = 0usize;
        while end < tokens.len() {
            let t = &tokens[end];
            if t.text == "(" {
                d += 1;
            } else if t.text == ")" {
                d = d.saturating_sub(1);
            } else if d == 0 && t.kind == TokKind::PipeArrow {
                break;
            }
            end += 1;
        }
        &tokens[start..end]
    } else {
        // Skip optional leading `WITH cte AS (...), ...`
        let mut i = 0usize;
        if tokens[0].is_kw("WITH") {
            let mut d = 0usize;
            while i < tokens.len() {
                if tokens[i].text == "(" {
                    d += 1;
                } else if tokens[i].text == ")" {
                    d = d.saturating_sub(1);
                } else if d == 0 && tokens[i].is_kw("SELECT") {
                    break;
                }
                i += 1;
            }
        }
        if !tokens.get(i).is_some_and(|t| t.is_kw("SELECT")) {
            return None;
        }
        let start = i + 1;
        let mut end = start;
        let mut d = 0usize;
        while end < tokens.len() {
            let t = &tokens[end];
            if t.text == "(" {
                d += 1;
            } else if t.text == ")" {
                d = d.saturating_sub(1);
            } else if d == 0
                && (t.is_kw("FROM")
                    || t.is_kw("WHERE")
                    || t.is_kw("GROUP")
                    || t.is_kw("ORDER")
                    || t.is_kw("LIMIT")
                    || t.is_kw("UNION")
                    || t.is_kw("EXCEPT")
                    || t.is_kw("INTERSECT"))
            {
                break;
            }
            end += 1;
        }
        &tokens[start..end]
    };

    // Strip leading DISTINCT / ALL modifiers.
    let mut start = 0usize;
    while select_slice
        .get(start)
        .is_some_and(|t| t.is_kw("DISTINCT") || t.is_kw("ALL"))
    {
        start += 1;
    }
    let list_tokens = &select_slice[start..];
    if list_tokens.is_empty() {
        return None;
    }

    // Split top-level comma-separated projection items.
    let mut items: Vec<&[SqlToken]> = Vec::new();
    let mut item_start = 0usize;
    let mut depth = 0usize;
    for (idx, tok) in list_tokens.iter().enumerate() {
        if tok.text == "(" {
            depth += 1;
        } else if tok.text == ")" {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && tok.text == "," {
            items.push(&list_tokens[item_start..idx]);
            item_start = idx + 1;
        }
    }
    items.push(&list_tokens[item_start..]);

    let mut cols = Vec::new();
    for item in items {
        if item.is_empty() {
            continue;
        }
        // Any wildcard projection (`*` or `t.*`) makes the full output schema unknown statically.
        let mut d = 0usize;
        for tok in item {
            if tok.text == "(" {
                d += 1;
            } else if tok.text == ")" {
                d = d.saturating_sub(1);
            } else if d == 0 && tok.text == "*" {
                return None;
            }
        }

        // Check explicit top-level `AS <alias>`.
        let mut alias: Option<String> = None;
        let mut d = 0usize;
        for idx in 0..item.len() {
            let tok = &item[idx];
            if tok.text == "(" {
                d += 1;
            } else if tok.text == ")" {
                d = d.saturating_sub(1);
            } else if d == 0
                && tok.is_kw("AS")
                && let Some(name_tok) = item.get(idx + 1)
            {
                alias = Some(unquote(&name_tok.text).to_ascii_lowercase());
            }
        }

        let col_name = if let Some(a) = alias {
            a
        } else {
            // Take trailing identifier (e.g. `t.amount` -> `amount`, or implicit alias `expr col`).
            let last = item.last()?;
            if last.kind != TokKind::Word && last.kind != TokKind::IdentQuoted {
                return None;
            }
            unquote(&last.text).to_ascii_lowercase()
        };
        if !col_name.is_empty() && !cols.contains(&col_name) {
            cols.push(col_name);
        }
    }

    if cols.is_empty() { None } else { Some(cols) }
}

fn read_qualified_name(
    file: &str,
    tokens: &[SqlToken],
    mut i: usize,
) -> Option<(String, Location, usize)> {
    let first = tokens.get(i)?;
    if first.kind != TokKind::Word && first.kind != TokKind::IdentQuoted {
        return None;
    }
    let loc = Location::new(file, first.line, first.col);
    let mut parts = vec![first.text.trim_matches('`').to_string()];
    i += 1;
    while tokens.get(i).is_some_and(|t| t.text == ".") {
        if let Some(next) = tokens.get(i + 1)
            && (next.kind == TokKind::Word || next.kind == TokKind::IdentQuoted)
        {
            parts.push(next.text.trim_matches('`').to_string());
            i += 2;
        } else {
            break;
        }
    }
    Some((parts.join("."), loc, i))
}

fn find_matching_paren(tokens: &[SqlToken], open_idx: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (idx, tok) in tokens.iter().enumerate().skip(open_idx) {
        if tok.text == "(" {
            depth += 1;
        } else if tok.text == ")" {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Some(idx);
            }
        }
    }
    None
}

fn join_tokens_compact(tokens: &[SqlToken]) -> String {
    tokens
        .iter()
        .map(|t| t.text.as_str())
        .collect::<Vec<_>>()
        .join("")
}

fn join_tokens_spaced(tokens: &[SqlToken]) -> String {
    tokens
        .iter()
        .map(|t| t.text.as_str())
        .collect::<Vec<_>>()
        .join(" ")
}

fn unquote(s: &str) -> String {
    s.trim()
        .trim_matches(|c| c == '\'' || c == '"' || c == '`')
        .to_string()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn parses_medallion_sql_and_pipe_syntax() {
        let sql = r#"
CREATE OR REFRESH STREAMING TABLE bronze_orders AS
SELECT * FROM STREAM(catalog.raw.orders);

CREATE OR REFRESH MATERIALIZED VIEW silver_orders (
  CONSTRAINT valid_amount EXPECT (amount > 0) ON VIOLATION DROP ROW
)
TBLPROPERTIES ('layer' = 'silver')
AS
FROM LIVE.bronze_orders
|> WHERE amount IS NOT NULL
|> SELECT order_id, amount;
"#;
        let parsed = parse_sql_pipeline("orders.sql", sql);
        assert!(
            parsed.diagnostics.is_empty(),
            "diags: {:?}",
            parsed.diagnostics
        );
        assert_eq!(parsed.datasets.len(), 2);
        assert_eq!(parsed.datasets[1].normalized_name, "silver_orders");
        assert!(parsed.datasets[1].is_pipe_sql);
        assert_eq!(parsed.datasets[1].expectations.len(), 1);
        assert_eq!(
            parsed.datasets[1].expectations[0].action,
            ExpectationAction::Drop
        );
        assert_eq!(parsed.datasets[1].refs[0].normalized_name, "bronze_orders");
    }

    #[test]
    fn catches_unsupported_databricks_pipe_operator() {
        let sql = r#"
CREATE OR REFRESH MATERIALIZED VIEW bad_pipe AS
FROM LIVE.bronze_orders
|> RENAME amount AS total_amount;
"#;
        let parsed = parse_sql_pipeline("bad.sql", sql);
        assert!(
            parsed.diagnostics.iter().any(|d| d.rule_id == "LF401"),
            "expected LF401 in {:?}",
            parsed.diagnostics
        );
    }

    #[test]
    fn parses_apply_changes_and_auto_cdc_flow() {
        let sql = r#"
CREATE OR REFRESH STREAMING TABLE dim_customers;
APPLY CHANGES INTO LIVE.dim_customers
FROM STREAM(LIVE.bronze_customers)
KEYS (customer_id)
SEQUENCE BY updated_at
STORED AS SCD TYPE 2;
"#;
        let parsed = parse_sql_pipeline("cdc.sql", sql);
        assert_eq!(parsed.datasets.len(), 1);
        assert_eq!(parsed.auto_cdc_flows.len(), 1);
        let flow = &parsed.auto_cdc_flows[0];
        assert_eq!(flow.normalized_target, "dim_customers");
        assert_eq!(flow.normalized_source.as_deref(), Some("bronze_customers"));
        assert_eq!(flow.keys, vec!["customer_id"]);
        assert_eq!(flow.sequence_by.as_deref(), Some("updated_at"));
        assert_eq!(flow.stored_as_scd_type.as_deref(), Some("2"));
    }

    #[test]
    fn extracts_explicit_projected_columns_and_skips_wildcards() {
        assert_eq!(
            extract_projected_columns(
                "SELECT o.order_id, SUM(amount) AS total_revenue FROM orders o GROUP BY o.order_id",
                false
            ),
            Some(vec!["order_id".to_string(), "total_revenue".to_string()])
        );
        assert_eq!(
            extract_projected_columns(
                "FROM bronze |> WHERE id > 0 |> SELECT order_id, amount AS amt",
                true
            ),
            Some(vec!["order_id".to_string(), "amt".to_string()])
        );
        assert_eq!(
            extract_projected_columns("SELECT * FROM orders", false),
            None
        );
    }

    proptest! {
        #[test]
        fn sql_parser_never_panics(input in ".{0,256}") {
            let _ = parse_sql_pipeline("fuzz.sql", &input);
        }
    }
}
