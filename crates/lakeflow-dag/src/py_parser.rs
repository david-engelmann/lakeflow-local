//! Structured Python tokenizer and Lakeflow / DLT AST extractor.
//!
//! Supports both classic `dlt` (`import dlt`) and modern Lakeflow Declarative Pipelines
//! (`from pyspark import pipelines as dp`).

use crate::model::{
    AutoCdcFlow, Dataset, DatasetKind, Expectation, ExpectationAction, ParsedFile, TableRef,
    is_three_part_uc_name, normalize_dataset_name,
};
use crate::sql_parser::extract_table_refs_from_sql;
use lakeflow_bundle::{Diagnostic, Location, Severity};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq)]
enum PyTokKind {
    Ident,
    StringLit(String),
    Number(String),
    Punct(char),
    Newline,
}

#[derive(Debug, Clone)]
struct PyToken {
    kind: PyTokKind,
    raw: String,
    line: usize,
    col: usize,
}

impl PyToken {
    fn ident(&self) -> Option<&str> {
        match self.kind {
            PyTokKind::Ident => Some(self.raw.as_str()),
            _ => None,
        }
    }

    fn is_punct(&self, ch: char) -> bool {
        matches!(self.kind, PyTokKind::Punct(c) if c == ch)
    }

    fn string_val(&self) -> Option<&str> {
        match &self.kind {
            PyTokKind::StringLit(s) => Some(s.as_str()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
struct Decorator {
    module: String,
    func: String,
    args: Vec<PyArg>,
    line: usize,
    col: usize,
}

#[derive(Debug, Clone)]
enum PyArg {
    Positional(PyExpr),
    Keyword { name: String, value: PyExpr },
}

#[derive(Debug, Clone)]
enum PyExpr {
    Str(String),
    Num(String),
    Bool(bool),
    Ident(String),
    List(Vec<PyExpr>),
    Dict(Vec<(String, PyExpr)>),
    Other(String),
}

impl PyExpr {
    fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    fn as_scalar_string(&self) -> Option<String> {
        match self {
            Self::Str(s) | Self::Num(s) | Self::Ident(s) | Self::Other(s) => {
                if s.is_empty() {
                    None
                } else {
                    Some(s.clone())
                }
            }
            Self::Bool(b) => Some(b.to_string()),
            _ => None,
        }
    }
}

/// Parses a single Python pipeline file for `@dlt.*`, `@dp.*`, reads, and Auto-CDC flows.
pub fn parse_python_pipeline(file: &str, source: &str) -> ParsedFile {
    let mut parsed = ParsedFile {
        file: file.to_string(),
        ..ParsedFile::default()
    };

    let tokens = tokenize_python(source, file, &mut parsed.diagnostics);
    if tokens.is_empty() {
        return parsed;
    }

    // Track aliases imported for `dlt` and `pyspark.pipelines` (defaulting to `dlt` and `dp`).
    let mut aliases: BTreeSet<String> = ["dlt", "dp"].into_iter().map(str::to_string).collect();
    collect_import_aliases(&tokens, &mut aliases);

    parse_python_tokens(file, &aliases, &tokens, &mut parsed);
    parsed
}

fn parse_python_tokens(
    file: &str,
    aliases: &BTreeSet<String>,
    tokens: &[PyToken],
    parsed: &mut ParsedFile,
) {
    let mut i = 0;
    let mut pending_decorators: Vec<Decorator> = Vec::new();

    while i < tokens.len() {
        if tokens[i].kind == PyTokKind::Newline {
            i += 1;
            continue;
        }

        // Static module-level loop expansion: `for <var> in ["a", "b"]:`
        if tokens[i].ident() == Some("for")
            && let Some((loop_var, values, after_header)) = parse_static_for_header(tokens, i)
        {
            let loop_indent = tokens[i].col;
            let body_start = after_header;
            let mut body_end = body_start;
            while body_end < tokens.len() {
                if tokens[body_end].kind == PyTokKind::Newline {
                    body_end += 1;
                    continue;
                }
                if tokens[body_end].col <= loop_indent {
                    break;
                }
                while body_end < tokens.len() && tokens[body_end].kind != PyTokKind::Newline {
                    body_end += 1;
                }
            }
            let body_slice = &tokens[body_start..body_end];
            for item in values {
                let expanded = substitute_loop_var(body_slice, &loop_var, &item);
                parse_python_tokens(file, aliases, &expanded, parsed);
            }
            i = body_end;
            continue;
        }

        // Decorator line `@<mod>.<fn>(...)`
        if tokens[i].is_punct('@') {
            if let Some((dec, next_i)) = parse_decorator(tokens, i) {
                pending_decorators.push(dec);
                i = next_i;
                continue;
            }
            i += 1;
            continue;
        }

        // Function definition `def <name>(...):`
        if tokens[i].ident() == Some("def") {
            let def_indent = tokens[i].col;
            let fn_name = tokens
                .get(i + 1)
                .and_then(PyToken::ident)
                .unwrap_or("dataset")
                .to_string();
            let def_line = tokens[i].line;
            let def_col = tokens[i].col;
            let decorators = std::mem::take(&mut pending_decorators);

            // Advance past header to newline after `:`
            while i < tokens.len() && tokens[i].kind != PyTokKind::Newline {
                i += 1;
            }
            if i < tokens.len() {
                i += 1;
            }

            // Collect body tokens belonging to this indented function block.
            let body_start = i;
            let mut body_end = body_start;
            while body_end < tokens.len() {
                if tokens[body_end].kind == PyTokKind::Newline {
                    body_end += 1;
                    continue;
                }
                if tokens[body_end].col <= def_indent {
                    break;
                }
                while body_end < tokens.len() && tokens[body_end].kind != PyTokKind::Newline {
                    body_end += 1;
                }
            }

            handle_decorated_function(
                file,
                aliases,
                &decorators,
                &fn_name,
                Location::new(file, def_line, def_col),
                &tokens[body_start..body_end],
                parsed,
            );
            i = body_end;
            continue;
        }

        // Clear stray decorators if followed by non-def/non-decorator statement.
        if !pending_decorators.is_empty() {
            pending_decorators.clear();
        }

        // Module-level call `<alias>.<func>(...)`
        if let Some(mod_name) = tokens[i].ident()
            && aliases.contains(mod_name)
            && tokens.get(i + 1).is_some_and(|t| t.is_punct('.'))
            && let Some(func_tok) = tokens.get(i + 2)
            && let Some(func_name) = func_tok.ident()
            && tokens.get(i + 3).is_some_and(|t| t.is_punct('('))
        {
            let call_loc = Location::new(file, tokens[i].line, tokens[i].col);
            let (args, next_i) = parse_call_args(tokens, i + 3);
            handle_module_call(file, func_name, &args, call_loc, parsed);
            i = next_i;
            continue;
        }

        i += 1;
    }
}

fn parse_static_for_header(
    tokens: &[PyToken],
    start: usize,
) -> Option<(String, Vec<String>, usize)> {
    let var_name = tokens.get(start + 1)?.ident()?.to_string();
    if tokens.get(start + 2)?.ident()? != "in" {
        return None;
    }
    if !tokens.get(start + 3)?.is_punct('[') {
        return None;
    }
    let mut i = start + 4;
    let mut values = Vec::new();
    while i < tokens.len() {
        while i < tokens.len() && tokens[i].kind == PyTokKind::Newline {
            i += 1;
        }
        if tokens.get(i).is_some_and(|t| t.is_punct(']')) {
            i += 1;
            break;
        }
        let lit = tokens.get(i)?.string_val()?.to_string();
        values.push(lit);
        i += 1;
        while i < tokens.len() && tokens[i].kind == PyTokKind::Newline {
            i += 1;
        }
        if tokens.get(i).is_some_and(|t| t.is_punct(',')) {
            i += 1;
        } else if !tokens.get(i).is_some_and(|t| t.is_punct(']')) {
            return None;
        }
    }
    if !tokens.get(i).is_some_and(|t| t.is_punct(':')) || values.is_empty() {
        return None;
    }
    i += 1;
    while i < tokens.len() && tokens[i].kind != PyTokKind::Newline {
        i += 1;
    }
    if i < tokens.len() {
        i += 1;
    }
    Some((var_name, values, i))
}

fn substitute_loop_var(tokens: &[PyToken], var_name: &str, value: &str) -> Vec<PyToken> {
    let needle = format!("{{{var_name}}}");
    tokens
        .iter()
        .map(|tok| match &tok.kind {
            PyTokKind::StringLit(s) if s.contains(&needle) => {
                let replaced = s.replace(&needle, value);
                PyToken {
                    kind: PyTokKind::StringLit(replaced.clone()),
                    raw: replaced,
                    line: tok.line,
                    col: tok.col,
                }
            }
            _ => tok.clone(),
        })
        .collect()
}

fn collect_import_aliases(tokens: &[PyToken], aliases: &mut BTreeSet<String>) {
    let mut i = 0;
    while i < tokens.len() {
        if tokens[i].ident() == Some("import") {
            let mut j = i + 1;
            if tokens.get(j).and_then(PyToken::ident) == Some("dlt") {
                if tokens.get(j + 1).and_then(PyToken::ident) == Some("as")
                    && let Some(alias) = tokens.get(j + 2).and_then(PyToken::ident)
                {
                    aliases.insert(alias.to_string());
                    j += 3;
                } else {
                    aliases.insert("dlt".to_string());
                    j += 1;
                }
            }
            i = j;
            continue;
        }
        if tokens[i].ident() == Some("from")
            && tokens.get(i + 1).and_then(PyToken::ident) == Some("pyspark")
            && tokens.get(i + 2).and_then(PyToken::ident) == Some("import")
            && tokens.get(i + 3).and_then(PyToken::ident) == Some("pipelines")
        {
            if tokens.get(i + 4).and_then(PyToken::ident) == Some("as")
                && let Some(alias) = tokens.get(i + 5).and_then(PyToken::ident)
            {
                aliases.insert(alias.to_string());
                i += 6;
                continue;
            }
            aliases.insert("pipelines".to_string());
            i += 4;
            continue;
        }
        i += 1;
    }
}

fn handle_decorated_function(
    file: &str,
    aliases: &BTreeSet<String>,
    decorators: &[Decorator],
    fn_name: &str,
    def_loc: Location,
    body_tokens: &[PyToken],
    parsed: &mut ParsedFile,
) {
    let mut dataset_kind: Option<DatasetKind> = None;
    let mut explicit_name: Option<String> = None;
    let mut table_properties = BTreeMap::new();
    let mut expectations = Vec::new();
    let mut dec_loc = def_loc;

    for dec in decorators {
        if !aliases.contains(&dec.module) {
            continue;
        }
        let loc = Location::new(file, dec.line, dec.col);
        match dec.func.as_str() {
            "table" => {
                dataset_kind = Some(DatasetKind::StreamingTable);
                dec_loc = loc;
                extract_dataset_args(&dec.args, &mut explicit_name, &mut table_properties);
                // Check if table decorator specifies `temporary=True`
                if matches!(get_kw(&dec.args, "temporary"), Some(PyExpr::Bool(true))) {
                    dataset_kind = Some(DatasetKind::TemporaryView);
                }
            }
            "materialized_view" => {
                dataset_kind = Some(DatasetKind::MaterializedView);
                dec_loc = loc;
                extract_dataset_args(&dec.args, &mut explicit_name, &mut table_properties);
            }
            "view" => {
                dataset_kind = Some(DatasetKind::View);
                dec_loc = loc;
                extract_dataset_args(&dec.args, &mut explicit_name, &mut table_properties);
            }
            "temporary_view" => {
                dataset_kind = Some(DatasetKind::TemporaryView);
                dec_loc = loc;
                extract_dataset_args(&dec.args, &mut explicit_name, &mut table_properties);
            }
            "expect" => {
                push_single_expectation(&dec.args, ExpectationAction::Warn, loc, &mut expectations);
            }
            "expect_or_drop" => {
                push_single_expectation(&dec.args, ExpectationAction::Drop, loc, &mut expectations);
            }
            "expect_or_fail" => {
                push_single_expectation(&dec.args, ExpectationAction::Fail, loc, &mut expectations);
            }
            "expect_all" => {
                push_all_expectations(&dec.args, ExpectationAction::Warn, loc, &mut expectations);
            }
            "expect_all_or_drop" => {
                push_all_expectations(&dec.args, ExpectationAction::Drop, loc, &mut expectations);
            }
            "expect_all_or_fail" => {
                push_all_expectations(&dec.args, ExpectationAction::Fail, loc, &mut expectations);
            }
            "append_flow" => {
                if let Some(target) = get_kw(&dec.args, "target").and_then(PyExpr::as_str) {
                    explicit_name = Some(target.to_string());
                    dataset_kind = Some(DatasetKind::StreamingTable);
                    dec_loc = loc;
                }
            }
            _ => {}
        }
    }

    let Some(kind) = dataset_kind else {
        // Not a dataset function; still scan body for Auto-CDC calls inside helper functions.
        scan_body_for_auto_cdc(file, aliases, body_tokens, parsed);
        return;
    };

    let name = explicit_name.unwrap_or_else(|| fn_name.to_string());
    let (normalized_name, _) = normalize_dataset_name(&name);
    let refs = extract_body_refs(file, aliases, body_tokens);

    parsed.datasets.push(Dataset {
        name,
        normalized_name,
        kind,
        source_lang: "python".to_string(),
        location: dec_loc,
        query_sql: None,
        is_pipe_sql: false,
        refs,
        expectations,
        table_properties,
        projected_columns: None,
        is_target_shell: false,
    });
}

fn scan_body_for_auto_cdc(
    file: &str,
    aliases: &BTreeSet<String>,
    tokens: &[PyToken],
    parsed: &mut ParsedFile,
) {
    let mut i = 0;
    while i < tokens.len() {
        if let Some(m) = tokens[i].ident()
            && aliases.contains(m)
            && tokens.get(i + 1).is_some_and(|t| t.is_punct('.'))
            && let Some(func_name) = tokens.get(i + 2).and_then(PyToken::ident)
            && tokens.get(i + 3).is_some_and(|t| t.is_punct('('))
        {
            let loc = Location::new(file, tokens[i].line, tokens[i].col);
            let (args, next_i) = parse_call_args(tokens, i + 3);
            handle_module_call(file, func_name, &args, loc, parsed);
            i = next_i;
            continue;
        }
        i += 1;
    }
}

fn handle_module_call(
    _file: &str,
    func_name: &str,
    args: &[PyArg],
    loc: Location,
    parsed: &mut ParsedFile,
) {
    match func_name {
        "create_streaming_table" => {
            let name = get_kw(args, "name")
                .or_else(|| get_pos(args, 0))
                .and_then(PyExpr::as_str);
            if let Some(name) = name {
                let mut props = BTreeMap::new();
                extract_dataset_args(args, &mut None, &mut props);
                let (normalized_name, _) = normalize_dataset_name(name);
                parsed.datasets.push(Dataset {
                    name: name.to_string(),
                    normalized_name,
                    kind: DatasetKind::StreamingTable,
                    source_lang: "python".to_string(),
                    location: loc,
                    query_sql: None,
                    is_pipe_sql: false,
                    refs: Vec::new(),
                    expectations: Vec::new(),
                    table_properties: props,
                    projected_columns: None,
                    is_target_shell: true,
                });
            }
        }
        "apply_changes" | "create_auto_cdc_flow" | "create_auto_cdc_from_snapshot_flow" => {
            let target = get_kw(args, "target")
                .and_then(PyExpr::as_str)
                .unwrap_or("")
                .to_string();
            let (normalized_target, _) = normalize_dataset_name(&target);
            let source = get_kw(args, "source")
                .and_then(PyExpr::as_str)
                .map(str::to_string);
            let source_is_external = source.as_deref().is_some_and(is_three_part_uc_name);
            let normalized_source = source.as_deref().map(|s| normalize_dataset_name(s).0);
            let keys = match get_kw(args, "keys") {
                Some(PyExpr::List(items)) => items
                    .iter()
                    .filter_map(PyExpr::as_str)
                    .map(str::to_string)
                    .collect(),
                Some(PyExpr::Str(s)) => vec![s.clone()],
                _ => Vec::new(),
            };
            let sequence_by = get_kw(args, "sequence_by").and_then(PyExpr::as_scalar_string);
            let stored_as_scd_type =
                get_kw(args, "stored_as_scd_type").and_then(PyExpr::as_scalar_string);
            let has_track_history = get_kw(args, "track_history_column_list").is_some()
                || get_kw(args, "track_history_except_column_list").is_some();
            let name = get_kw(args, "name")
                .and_then(PyExpr::as_str)
                .map(str::to_string);

            parsed.auto_cdc_flows.push(AutoCdcFlow {
                name,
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
        _ => {}
    }
}

fn extract_body_refs(file: &str, aliases: &BTreeSet<String>, tokens: &[PyToken]) -> Vec<TableRef> {
    let mut refs = Vec::new();
    let mut seen = BTreeSet::new();
    let mut i = 0;

    while i < tokens.len() {
        // `dlt.read("x")`, `dlt.read_stream("x")`, `dp.read("x")`, `dp.read_stream("x")`
        if let Some(m) = tokens[i].ident()
            && aliases.contains(m)
            && tokens.get(i + 1).is_some_and(|t| t.is_punct('.'))
            && let Some(func) = tokens.get(i + 2).and_then(PyToken::ident)
            && matches!(func, "read" | "read_stream" | "readStream")
            && tokens.get(i + 3).is_some_and(|t| t.is_punct('('))
        {
            let loc = Location::new(file, tokens[i].line, tokens[i].col);
            let (args, next_i) = parse_call_args(tokens, i + 3);
            if let Some(tbl) = get_pos(&args, 0).and_then(PyExpr::as_str) {
                let (norm, _) = normalize_dataset_name(tbl);
                let is_streaming = func == "read_stream" || func == "readStream";
                let is_external = is_three_part_uc_name(tbl);
                if !norm.is_empty() && seen.insert((norm.clone(), is_streaming)) {
                    refs.push(TableRef {
                        raw_name: tbl.to_string(),
                        normalized_name: norm,
                        is_streaming,
                        is_pipeline_local: !is_external,
                        is_external,
                        location: loc,
                    });
                }
            }
            i = next_i;
            continue;
        }

        // `spark.read.table("x")` / `spark.readStream.table("x")`
        if tokens[i].ident() == Some("spark")
            && tokens.get(i + 1).is_some_and(|t| t.is_punct('.'))
            && let Some(reader) = tokens.get(i + 2).and_then(PyToken::ident)
        {
            if matches!(reader, "read" | "readStream")
                && tokens.get(i + 3).is_some_and(|t| t.is_punct('.'))
                && tokens.get(i + 4).and_then(PyToken::ident) == Some("table")
                && tokens.get(i + 5).is_some_and(|t| t.is_punct('('))
            {
                let loc = Location::new(file, tokens[i].line, tokens[i].col);
                let (args, next_i) = parse_call_args(tokens, i + 5);
                if let Some(tbl) = get_pos(&args, 0).and_then(PyExpr::as_str) {
                    let (norm, was_live) = normalize_dataset_name(tbl);
                    let is_streaming = reader == "readStream";
                    let is_external = !was_live && is_three_part_uc_name(tbl);
                    if !norm.is_empty() && seen.insert((norm.clone(), is_streaming)) {
                        refs.push(TableRef {
                            raw_name: tbl.to_string(),
                            normalized_name: norm,
                            is_streaming,
                            is_pipeline_local: was_live,
                            is_external,
                            location: loc,
                        });
                    }
                }
                i = next_i;
                continue;
            }
            // `spark.sql("SELECT * FROM LIVE.foo")`
            if reader == "sql" && tokens.get(i + 3).is_some_and(|t| t.is_punct('(')) {
                let sql_line = tokens[i].line;
                let sql_col = tokens[i].col;
                let (args, next_i) = parse_call_args(tokens, i + 3);
                if let Some(sql_str) = get_pos(&args, 0).and_then(PyExpr::as_str) {
                    for r in extract_table_refs_from_sql(file, sql_str, sql_line, sql_col) {
                        if seen.insert((r.normalized_name.clone(), r.is_streaming)) {
                            refs.push(r);
                        }
                    }
                }
                i = next_i;
                continue;
            }
        }

        i += 1;
    }

    refs
}

fn extract_dataset_args(
    args: &[PyArg],
    name_out: &mut Option<String>,
    props_out: &mut BTreeMap<String, String>,
) {
    if let Some(name) = get_kw(args, "name")
        .or_else(|| get_pos(args, 0))
        .and_then(PyExpr::as_str)
    {
        *name_out = Some(name.to_string());
    }
    if let Some(PyExpr::Dict(entries)) = get_kw(args, "table_properties") {
        for (k, v) in entries {
            if let Some(sv) = v.as_scalar_string() {
                props_out.insert(k.to_ascii_lowercase(), sv);
            }
        }
    }
}

fn push_single_expectation(
    args: &[PyArg],
    action: ExpectationAction,
    loc: Location,
    out: &mut Vec<Expectation>,
) {
    let name = get_pos(args, 0)
        .or_else(|| get_kw(args, "name"))
        .and_then(PyExpr::as_str)
        .unwrap_or("")
        .to_string();
    let expr = get_pos(args, 1)
        .or_else(|| get_kw(args, "condition"))
        .and_then(PyExpr::as_str)
        .unwrap_or("")
        .to_string();
    out.push(Expectation {
        name,
        expression: expr,
        action,
        location: loc,
    });
}

fn push_all_expectations(
    args: &[PyArg],
    action: ExpectationAction,
    loc: Location,
    out: &mut Vec<Expectation>,
) {
    if let Some(PyExpr::Dict(entries)) = get_pos(args, 0).or_else(|| get_kw(args, "expectations")) {
        for (k, v) in entries {
            out.push(Expectation {
                name: k.clone(),
                expression: v.as_str().unwrap_or("").to_string(),
                action,
                location: loc.clone(),
            });
        }
    }
}

fn get_pos(args: &[PyArg], index: usize) -> Option<&PyExpr> {
    let mut cur = 0;
    for arg in args {
        if let PyArg::Positional(expr) = arg {
            if cur == index {
                return Some(expr);
            }
            cur += 1;
        }
    }
    None
}

fn get_kw<'a>(args: &'a [PyArg], name: &str) -> Option<&'a PyExpr> {
    args.iter().find_map(|arg| match arg {
        PyArg::Keyword { name: n, value } if n == name => Some(value),
        _ => None,
    })
}

fn parse_decorator(tokens: &[PyToken], start: usize) -> Option<(Decorator, usize)> {
    let line = tokens[start].line;
    let col = tokens[start].col;
    let mut i = start + 1;
    let module = tokens.get(i)?.ident()?.to_string();
    i += 1;
    if !tokens.get(i).is_some_and(|t| t.is_punct('.')) {
        return None;
    }
    i += 1;
    let func = tokens.get(i)?.ident()?.to_string();
    i += 1;

    let mut args = Vec::new();
    if tokens.get(i).is_some_and(|t| t.is_punct('(')) {
        let (parsed_args, next_i) = parse_call_args(tokens, i);
        args = parsed_args;
        i = next_i;
    }
    Some((
        Decorator {
            module,
            func,
            args,
            line,
            col,
        },
        i,
    ))
}

fn parse_call_args(tokens: &[PyToken], open_idx: usize) -> (Vec<PyArg>, usize) {
    let mut args = Vec::new();
    let mut i = open_idx + 1;

    while i < tokens.len() {
        while i < tokens.len() && tokens[i].kind == PyTokKind::Newline {
            i += 1;
        }
        if i >= tokens.len() || tokens[i].is_punct(')') {
            return (args, (i + 1).min(tokens.len()));
        }
        // Check keyword argument `ident = expr`
        if let Some(kw) = tokens[i].ident()
            && tokens.get(i + 1).is_some_and(|t| t.is_punct('='))
            && !tokens.get(i + 2).is_some_and(|t| t.is_punct('='))
        {
            let kw_name = kw.to_string();
            let (expr, next_i) = parse_expr(tokens, i + 2);
            args.push(PyArg::Keyword {
                name: kw_name,
                value: expr,
            });
            i = next_i;
        } else {
            let (expr, next_i) = parse_expr(tokens, i);
            args.push(PyArg::Positional(expr));
            i = next_i;
        }
        while i < tokens.len() && tokens[i].kind == PyTokKind::Newline {
            i += 1;
        }
        if !tokens.get(i).is_some_and(|t| t.is_punct(')')) {
            i += 1;
        }
    }

    (args, i)
}

fn parse_expr(tokens: &[PyToken], mut i: usize) -> (PyExpr, usize) {
    while i < tokens.len() && tokens[i].kind == PyTokKind::Newline {
        i += 1;
    }
    let Some(tok) = tokens.get(i) else {
        return (PyExpr::Other(String::new()), i);
    };

    if let Some(s) = tok.string_val() {
        let mut combined = s.to_string();
        let mut next = i + 1;
        // Support adjacent Python string literal concatenation.
        while let Some(adj) = tokens.get(next).and_then(PyToken::string_val) {
            combined.push_str(adj);
            next += 1;
        }
        return (PyExpr::Str(combined), next);
    }

    if let PyTokKind::Number(n) = &tok.kind {
        return (PyExpr::Num(n.clone()), i + 1);
    }

    if tok.is_punct('[') {
        let mut items = Vec::new();
        i += 1;
        while i < tokens.len() {
            while i < tokens.len() && tokens[i].kind == PyTokKind::Newline {
                i += 1;
            }
            if i >= tokens.len() || tokens[i].is_punct(']') {
                return (PyExpr::List(items), (i + 1).min(tokens.len()));
            }
            let (item, next_i) = parse_expr(tokens, i);
            items.push(item);
            i = next_i;
            while i < tokens.len() && tokens[i].kind == PyTokKind::Newline {
                i += 1;
            }
            if !tokens.get(i).is_some_and(|t| t.is_punct(']')) {
                i += 1;
            }
        }
        return (PyExpr::List(items), i);
    }

    if tok.is_punct('{') {
        let mut entries = Vec::new();
        i += 1;
        while i < tokens.len() {
            while i < tokens.len() && tokens[i].kind == PyTokKind::Newline {
                i += 1;
            }
            if i >= tokens.len() || tokens[i].is_punct('}') {
                return (PyExpr::Dict(entries), (i + 1).min(tokens.len()));
            }
            let (k_expr, after_k) = parse_expr(tokens, i);
            i = after_k;
            while i < tokens.len() && tokens[i].kind == PyTokKind::Newline {
                i += 1;
            }
            if tokens.get(i).is_some_and(|t| t.is_punct(':')) {
                i += 1;
                let (v_expr, after_v) = parse_expr(tokens, i);
                if let Some(k_str) = k_expr.as_str() {
                    entries.push((k_str.to_string(), v_expr));
                }
                i = after_v;
            }
            while i < tokens.len() && tokens[i].kind == PyTokKind::Newline {
                i += 1;
            }
            if !tokens.get(i).is_some_and(|t| t.is_punct('}')) {
                i += 1;
            }
        }
        return (PyExpr::Dict(entries), i);
    }

    if let Some(id) = tok.ident() {
        if id == "True" {
            return (PyExpr::Bool(true), i + 1);
        }
        if id == "False" {
            return (PyExpr::Bool(false), i + 1);
        }
        // Consume dotted/call expression if not immediately followed by comma/closing delim.
        let mut parts = vec![id.to_string()];
        let mut next = i + 1;
        let mut depth = 0usize;
        while let Some(t) = tokens.get(next) {
            if depth == 0
                && (t.is_punct(',')
                    || t.is_punct(')')
                    || t.is_punct(']')
                    || t.is_punct('}')
                    || t.is_punct(':')
                    || t.kind == PyTokKind::Newline)
            {
                break;
            }
            if t.is_punct('(') || t.is_punct('[') || t.is_punct('{') {
                depth += 1;
            } else if t.is_punct(')') || t.is_punct(']') || t.is_punct('}') {
                depth = depth.saturating_sub(1);
            }
            parts.push(t.raw.clone());
            next += 1;
        }
        if parts.len() == 1 {
            return (PyExpr::Ident(id.to_string()), next);
        }
        return (PyExpr::Other(parts.join("")), next);
    }

    // Fallback: consume balanced tokens until comma or closing bracket at depth 0.
    let mut raw_parts = Vec::new();
    let mut depth = 0usize;
    while let Some(t) = tokens.get(i) {
        if depth == 0
            && (t.is_punct(',')
                || t.is_punct(')')
                || t.is_punct(']')
                || t.is_punct('}')
                || t.kind == PyTokKind::Newline)
        {
            break;
        }
        if t.is_punct('(') || t.is_punct('[') || t.is_punct('{') {
            depth += 1;
        } else if t.is_punct(')') || t.is_punct(']') || t.is_punct('}') {
            depth = depth.saturating_sub(1);
        }
        raw_parts.push(t.raw.clone());
        i += 1;
    }
    (PyExpr::Other(raw_parts.join("")), i)
}

fn tokenize_python(source: &str, file: &str, diagnostics: &mut Vec<Diagnostic>) -> Vec<PyToken> {
    let mut tokens = Vec::new();
    let bytes = source.as_bytes();
    let mut i = 0;
    let mut line = 1usize;
    let mut col = 1usize;
    let mut delim_stack: Vec<(char, usize, usize)> = Vec::new();

    while i < bytes.len() {
        let b = bytes[i];
        // Horizontal whitespace
        if b == b' ' || b == b'\t' || b == b'\r' {
            col += 1;
            i += 1;
            continue;
        }
        // Newline
        if b == b'\n' {
            tokens.push(PyToken {
                kind: PyTokKind::Newline,
                raw: "\n".to_string(),
                line,
                col,
            });
            line += 1;
            col = 1;
            i += 1;
            continue;
        }
        // Line continuation `\`
        if b == b'\\' && bytes.get(i + 1) == Some(&b'\n') {
            i += 2;
            line += 1;
            col = 1;
            continue;
        }
        // Comment
        if b == b'#' {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
                col += 1;
            }
            continue;
        }
        // String literal with optional prefix (`r`, `f`, `b`, `u`, `rf`, etc.)
        if matches!(b, b'\'' | b'"')
            || (matches!(b, b'r' | b'R' | b'f' | b'F' | b'b' | b'B' | b'u' | b'U')
                && bytes.get(i + 1).is_some_and(|n| matches!(n, b'\'' | b'"')))
            || (matches!(b, b'r' | b'R' | b'f' | b'F')
                && bytes
                    .get(i + 1)
                    .is_some_and(|n| matches!(n, b'r' | b'R' | b'f' | b'F'))
                && bytes.get(i + 2).is_some_and(|n| matches!(n, b'\'' | b'"')))
        {
            let sline = line;
            let scol = col;
            let mut is_raw = false;
            while i < bytes.len() && !matches!(bytes[i], b'\'' | b'"') {
                if bytes[i] == b'r' || bytes[i] == b'R' {
                    is_raw = true;
                }
                i += 1;
                col += 1;
            }
            let quote = bytes[i];
            let triple = bytes.get(i + 1) == Some(&quote) && bytes.get(i + 2) == Some(&quote);
            if triple {
                i += 3;
                col += 3;
            } else {
                i += 1;
                col += 1;
            }
            let mut content = String::new();
            let mut closed = false;
            while i < bytes.len() {
                let c = bytes[i];
                if !is_raw && c == b'\\' && i + 1 < bytes.len() {
                    let next_ch = source[i + 1..].chars().next().unwrap_or(' ');
                    match next_ch {
                        'n' => content.push('\n'),
                        't' => content.push('\t'),
                        '\n' => {
                            line += 1;
                            col = 1;
                            i += 1 + next_ch.len_utf8();
                            continue;
                        }
                        other => content.push(other),
                    }
                    i += 1 + next_ch.len_utf8();
                    col += 2;
                    continue;
                }
                if triple {
                    if c == quote
                        && bytes.get(i + 1) == Some(&quote)
                        && bytes.get(i + 2) == Some(&quote)
                    {
                        i += 3;
                        col += 3;
                        closed = true;
                        break;
                    }
                } else if c == quote {
                    i += 1;
                    col += 1;
                    closed = true;
                    break;
                }
                let ch = source[i..].chars().next().unwrap_or(' ');
                content.push(ch);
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
                        "Unterminated Python string literal",
                    )
                    .with_location(Location::new(file, sline, scol)),
                );
                break;
            }
            tokens.push(PyToken {
                raw: content.clone(),
                kind: PyTokKind::StringLit(content),
                line: sline,
                col: scol,
            });
            continue;
        }
        // Identifier
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            let scol = col;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
                col += 1;
            }
            tokens.push(PyToken {
                kind: PyTokKind::Ident,
                raw: source[start..i].to_string(),
                line,
                col: scol,
            });
            continue;
        }
        // Number
        if b.is_ascii_digit() {
            let start = i;
            let scol = col;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'.' || bytes[i] == b'_')
            {
                i += 1;
                col += 1;
            }
            let num = source[start..i].to_string();
            tokens.push(PyToken {
                kind: PyTokKind::Number(num.clone()),
                raw: num,
                line,
                col: scol,
            });
            continue;
        }
        // Track balanced delimiters for syntax diagnostics.
        let ch = source[i..].chars().next().unwrap_or(' ');
        match ch {
            '(' | '[' | '{' => delim_stack.push((ch, line, col)),
            ')' | ']' | '}' => {
                let expected = match ch {
                    ')' => '(',
                    ']' => '[',
                    _ => '{',
                };
                if let Some((open, _, _)) = delim_stack.pop()
                    && open != expected
                {
                    diagnostics.push(
                        Diagnostic::new(
                            "LF100",
                            Severity::Error,
                            format!("Mismatched Python delimiter: expected closing for `{open}`, found `{ch}`"),
                        )
                        .with_location(Location::new(file, line, col)),
                    );
                }
            }
            _ => {}
        }
        tokens.push(PyToken {
            kind: PyTokKind::Punct(ch),
            raw: ch.to_string(),
            line,
            col,
        });
        i += ch.len_utf8();
        col += 1;
    }

    if let Some((open, oline, ocol)) = delim_stack.pop() {
        diagnostics.push(
            Diagnostic::new(
                "LF100",
                Severity::Error,
                format!("Unclosed Python delimiter `{open}`"),
            )
            .with_location(Location::new(file, oline, ocol)),
        );
    }

    tokens
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn parses_dp_and_dlt_decorators_and_auto_cdc() {
        let py = r#"
from pyspark import pipelines as dp

@dp.table(name="bronze_events", table_properties={"layer": "bronze"})
def bronze_events():
    return spark.readStream.table("catalog.raw.events")

@dp.materialized_view(name="gold_metrics", table_properties={"layer": "gold", "pii": "true"})
@dp.expect("non_null_id", "event_id IS NOT NULL")
@dp.expect_or_drop("positive_val", "value > 0")
@dp.expect_all_or_fail({"valid_status": "status IN ('OK', 'ERR')"})
def gold_metrics():
    return dp.read("bronze_events")

dp.create_streaming_table("dim_users")
dp.create_auto_cdc_flow(
    target="dim_users",
    source="bronze_events",
    keys=["user_id"],
    sequence_by="updated_at",
    stored_as_scd_type=2,
)
"#;
        let parsed = parse_python_pipeline("pipeline.py", py);
        assert!(
            parsed.diagnostics.is_empty(),
            "diags: {:?}",
            parsed.diagnostics
        );
        assert_eq!(parsed.datasets.len(), 3);
        assert_eq!(parsed.datasets[1].expectations.len(), 3);
        assert_eq!(parsed.datasets[1].refs[0].normalized_name, "bronze_events");
        assert_eq!(parsed.auto_cdc_flows.len(), 1);
        assert_eq!(parsed.auto_cdc_flows[0].keys, vec!["user_id"]);
        assert_eq!(
            parsed.auto_cdc_flows[0].stored_as_scd_type.as_deref(),
            Some("2")
        );
    }

    #[test]
    fn expands_static_for_loop_over_regions() {
        let py = r#"
from pyspark import pipelines as dp

for region in ["us", "eu"]:
    @dp.table(name=f"bronze_{region}")
    def load_region():
        return spark.readStream.table(f"catalog.raw.orders_{region}")
"#;
        let parsed = parse_python_pipeline("regions.py", py);
        assert!(
            parsed.diagnostics.is_empty(),
            "diags: {:?}",
            parsed.diagnostics
        );
        assert_eq!(parsed.datasets.len(), 2);
        assert_eq!(parsed.datasets[0].normalized_name, "bronze_us");
        assert_eq!(
            parsed.datasets[0].refs[0].normalized_name,
            "catalog.raw.orders_us"
        );
        assert_eq!(parsed.datasets[1].normalized_name, "bronze_eu");
        assert_eq!(
            parsed.datasets[1].refs[0].normalized_name,
            "catalog.raw.orders_eu"
        );
    }

    proptest! {
        #[test]
        fn python_parser_never_panics(input in ".{0,256}") {
            let _ = parse_python_pipeline("fuzz.py", &input);
        }
    }
}
