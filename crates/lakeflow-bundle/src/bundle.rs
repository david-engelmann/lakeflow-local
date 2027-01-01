//! Databricks Asset Bundles (`databricks.yml`) loader, `include` glob merger,
//! `${var.*}` / `${bundle.*}` interpolator, target override resolver, and validator.

use crate::cron_check::validate_quartz_cron;
use crate::diagnostic::{Diagnostic, Location, Severity, normalize_path};
use crate::secret::{
    redact_json_secrets, scan_secret_keys_in_json, scan_secrets_in_text, scrub_secrets,
};
use globset::Glob;
use indexmap::{IndexMap, IndexSet};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use std::sync::LazyLock;
use thiserror::Error;
use walkdir::WalkDir;

static INTERPOLATION_RE: LazyLock<Regex> =
    LazyLock::new(|| crate::secret::compile_static_regex(r"\$\{([A-Za-z0-9_.\-\[\]]+)\}"));

/// Fatal IO or usage error raised when locating or reading bundle files.
#[derive(Debug, Error)]
pub enum BundleError {
    #[error("I/O error accessing {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
}

/// Options controlling bundle discovery and target selection.
#[derive(Debug, Clone, Default)]
pub struct BundleLoadOptions {
    /// Directory containing `databricks.yml`, or direct path to the YAML file.
    pub path: PathBuf,
    /// Optional explicit target name (`--target dev|prod`).
    pub target: Option<String>,
    /// Optional variable overrides (`key=value`).
    pub var_overrides: BTreeMap<String, String>,
}

/// Resolved representation of a pipeline library entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LibrarySpec {
    pub kind: String,
    pub raw_path: String,
    pub resolved_paths: Vec<String>,
    pub declared_in: String,
}

/// Resolved Databricks Lakeflow / DLT pipeline resource.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineResource {
    pub key: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_schema: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub edition: Option<String>,
    #[serde(default)]
    pub development: bool,
    #[serde(default)]
    pub continuous: bool,
    #[serde(default)]
    pub serverless: bool,
    pub libraries: Vec<LibrarySpec>,
}

/// Resolved job task summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobTask {
    pub task_key: String,
    pub kind: String,
    pub depends_on: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline_ref: Option<String>,
}

/// Resolved Databricks Job resource.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobResource {
    pub key: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule_cron: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timezone_id: Option<String>,
    pub tasks: Vec<JobTask>,
}

/// Active resolved target metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedTarget {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_host: Option<String>,
    pub is_default: bool,
}

/// Canonical, secret-redacted plan emitted by `lakeflow-local plan`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundlePlan {
    pub bundle_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<ResolvedTarget>,
    pub included_files: Vec<String>,
    pub variables: BTreeMap<String, Value>,
    pub pipelines: Vec<PipelineResource>,
    pub jobs: Vec<JobResource>,
    pub other_resources: BTreeMap<String, Vec<String>>,
}

/// Loaded bundle state combining the canonical plan, resolved paths, and diagnostics.
#[derive(Debug, Clone)]
pub struct LoadedBundle {
    pub root_dir: PathBuf,
    pub bundle_file: Option<PathBuf>,
    pub plan: Option<BundlePlan>,
    pub diagnostics: Vec<Diagnostic>,
}

/// Discovers, merges, interpolates, and validates a Databricks Asset Bundle.
pub fn load_and_validate_bundle(opts: &BundleLoadOptions) -> Result<LoadedBundle, BundleError> {
    let (root_dir, bundle_file) = locate_bundle_file(&opts.path);
    let mut diagnostics = Vec::new();

    let Some(bundle_file) = bundle_file else {
        diagnostics.push(
            Diagnostic::new(
                "LF001",
                Severity::Error,
                format!(
                    "No databricks.yml or databricks.yaml found under {}",
                    normalize_path(&opts.path.display().to_string())
                ),
            )
            .with_location(Location::new(
                normalize_path(&opts.path.display().to_string()),
                1,
                1,
            ))
            .with_help("Run `lakeflow-local init` to scaffold a bundle or pass `--path` to a directory with databricks.yml."),
        );
        return Ok(LoadedBundle {
            root_dir,
            bundle_file: None,
            plan: None,
            diagnostics,
        });
    };

    let mut visited = IndexSet::new();
    let mut included_files = Vec::new();
    let mut file_sources: IndexMap<PathBuf, String> = IndexMap::new();
    let mut merged = Value::Object(Map::new());

    load_yaml_recursive(
        &root_dir,
        &bundle_file,
        &mut visited,
        &mut included_files,
        &mut file_sources,
        &mut merged,
        &mut diagnostics,
    );

    // Scan every loaded YAML file for hardcoded secrets and secret-named keys.
    for (file_path, raw) in &file_sources {
        let rel = rel_path(&root_dir, file_path);
        for finding in scan_secrets_in_text(raw) {
            diagnostics.push(
                Diagnostic::new(
                    "LF010",
                    Severity::Error,
                    format!(
                        "Hardcoded {} detected ({})",
                        finding.kind, finding.redacted_preview
                    ),
                )
                .with_location(Location::new(&rel, finding.line, finding.column))
                .with_help("Remove the literal credential and use a Databricks secret scope or environment variable."),
            );
        }
        if let Ok(parsed) = serde_saphyr::from_str::<Value>(raw) {
            for (key_path, finding) in scan_secret_keys_in_json(&parsed, raw) {
                diagnostics.push(
                    Diagnostic::new(
                        "LF010",
                        Severity::Error,
                        format!(
                            "Hardcoded value for sensitive key '{key_path}' detected ({})",
                            finding.redacted_preview
                        ),
                    )
                    .with_location(Location::new(&rel, finding.line, finding.column))
                    .with_help("Reference a variable interpolation (`${var.*}`) or Databricks secret (`{{secrets/scope/key}}`) instead."),
                );
            }
        }
    }

    let root_rel = rel_path(&root_dir, &bundle_file);
    let root_raw = file_sources
        .get(&bundle_file)
        .map(String::as_str)
        .unwrap_or("");

    let Some(root_obj) = merged.as_object() else {
        diagnostics.push(
            Diagnostic::new(
                "LF002",
                Severity::Error,
                "Top-level databricks.yml document must be a YAML mapping",
            )
            .with_location(Location::new(&root_rel, 1, 1)),
        );
        return Ok(LoadedBundle {
            root_dir,
            bundle_file: Some(bundle_file),
            plan: None,
            diagnostics,
        });
    };

    // Validate `bundle.name`.
    let bundle_name = root_obj
        .get("bundle")
        .and_then(|b| b.as_object())
        .and_then(|b| b.get("name"))
        .and_then(|n| n.as_str())
        .map(str::trim)
        .unwrap_or("")
        .to_string();

    if bundle_name.is_empty() {
        let (line, col) = find_key_line(root_raw, "bundle");
        diagnostics.push(
            Diagnostic::new(
                "LF003",
                Severity::Error,
                "Missing required field `bundle.name`",
            )
            .with_location(Location::new(&root_rel, line, col))
            .with_help("Add `bundle:\\n  name: <your-bundle-name>` to databricks.yml."),
        );
    }

    // Validate and select target.
    let targets_map = root_obj.get("targets").and_then(|t| t.as_object());
    let resolved_target = resolve_target(
        targets_map,
        opts.target.as_deref(),
        &root_rel,
        root_raw,
        &mut diagnostics,
    );

    // Collect variable defaults + target overrides + CLI overrides.
    let mut raw_vars = BTreeMap::new();
    if let Some(vars_obj) = root_obj.get("variables").and_then(|v| v.as_object()) {
        for (name, spec) in vars_obj {
            if let Some(spec_obj) = spec.as_object() {
                if let Some(def) = spec_obj.get("default") {
                    raw_vars.insert(name.clone(), def.clone());
                }
            } else {
                raw_vars.insert(name.clone(), spec.clone());
            }
        }
    }
    if let Some(ref target) = resolved_target
        && let Some(t_obj) = targets_map
            .and_then(|m| m.get(&target.name))
            .and_then(|v| v.as_object())
        && let Some(t_vars) = t_obj.get("variables").and_then(|v| v.as_object())
    {
        for (name, val) in t_vars {
            raw_vars.insert(name.clone(), val.clone());
        }
    }
    for (name, val) in &opts.var_overrides {
        raw_vars.insert(name.clone(), Value::String(val.clone()));
    }

    // Merge base `resources` with target `resources` overrides (and validate target resource overrides).
    let mut merged_resources = root_obj
        .get("resources")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    if let Some(ref target) = resolved_target
        && let Some(t_obj) = targets_map
            .and_then(|m| m.get(&target.name))
            .and_then(|v| v.as_object())
        && let Some(t_resources) = t_obj.get("resources")
    {
        check_target_resource_overrides(
            &merged_resources,
            t_resources,
            &target.name,
            &root_rel,
            root_raw,
            &mut diagnostics,
        );
        merge_json_values(&mut merged_resources, t_resources);
    }

    // Build interpolation context.
    let target_name = resolved_target
        .as_ref()
        .map(|t| t.name.clone())
        .unwrap_or_else(|| "default".to_string());
    let mut ctx = InterpolationCtx {
        bundle_name: bundle_name.clone(),
        target_name,
        source_path: normalize_path(&root_dir.display().to_string()),
        raw_vars,
        resolved_vars: BTreeMap::new(),
        in_progress: BTreeSet::new(),
        resources: merged_resources.clone(),
        root_rel: root_rel.clone(),
        root_raw: root_raw.to_string(),
    };

    // Resolve all variables eagerly so cycles & unresolved vars surface even if unused.
    let var_keys: Vec<String> = ctx.raw_vars.keys().cloned().collect();
    for key in var_keys {
        let _ = ctx.resolve_var(&key, &mut diagnostics);
    }

    // Interpolate merged resources using resolved variables.
    let interpolated_resources =
        ctx.interpolate_value(&merged_resources, "resources", &mut diagnostics);

    // Validate pipelines, jobs, and collect summary lists.
    let mut pipelines = Vec::new();
    let mut jobs = Vec::new();
    let mut other_resources: BTreeMap<String, Vec<String>> = BTreeMap::new();

    if let Some(res_obj) = interpolated_resources.as_object() {
        for (rtype, rmap_val) in res_obj {
            match rtype.as_str() {
                "pipelines" => {
                    if let Some(rmap) = rmap_val.as_object() {
                        for (pkey, pval) in rmap {
                            pipelines.push(validate_pipeline_resource(
                                pkey,
                                pval,
                                &root_dir,
                                &root_rel,
                                root_raw,
                                resolved_target.as_ref(),
                                &mut diagnostics,
                            ));
                        }
                    } else {
                        diagnostics.push(
                            Diagnostic::new(
                                "LF002",
                                Severity::Error,
                                "`resources.pipelines` must be a YAML mapping",
                            )
                            .with_location(Location::new(&root_rel, 1, 1)),
                        );
                    }
                }
                "jobs" => {
                    if let Some(rmap) = rmap_val.as_object() {
                        for (jkey, jval) in rmap {
                            jobs.push(validate_job_resource(
                                jkey,
                                jval,
                                &root_dir,
                                &root_rel,
                                root_raw,
                                &mut diagnostics,
                            ));
                        }
                    } else {
                        diagnostics.push(
                            Diagnostic::new(
                                "LF002",
                                Severity::Error,
                                "`resources.jobs` must be a YAML mapping",
                            )
                            .with_location(Location::new(&root_rel, 1, 1)),
                        );
                    }
                }
                other => {
                    if let Some(rmap) = rmap_val.as_object() {
                        let mut keys: Vec<String> = rmap.keys().cloned().collect();
                        keys.sort();
                        other_resources.insert(other.to_string(), keys);
                    }
                }
            }
        }
    }

    pipelines.sort_by(|a, b| a.key.cmp(&b.key));
    jobs.sort_by(|a, b| a.key.cmp(&b.key));
    included_files.sort();
    included_files.dedup();

    // Redact variables and workspace host before exposing canonical BundlePlan.
    let mut safe_vars = BTreeMap::new();
    for (k, v) in &ctx.resolved_vars {
        if crate::secret::is_secret_key_name(k) {
            safe_vars.insert(k.clone(), Value::String("[REDACTED]".to_string()));
        } else {
            safe_vars.insert(k.clone(), redact_json_secrets(v));
        }
    }
    let safe_target = resolved_target.map(|mut t| {
        t.workspace_host = t.workspace_host.map(|h| scrub_secrets(&h));
        t
    });

    Ok(LoadedBundle {
        root_dir,
        bundle_file: Some(bundle_file),
        plan: Some(BundlePlan {
            bundle_name,
            target: safe_target,
            included_files,
            variables: safe_vars,
            pipelines,
            jobs,
            other_resources,
        }),
        diagnostics,
    })
}

fn locate_bundle_file(path: &Path) -> (PathBuf, Option<PathBuf>) {
    if path.is_file() {
        let root = path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        return (root, Some(path.to_path_buf()));
    }
    for candidate in ["databricks.yml", "databricks.yaml"] {
        let p = path.join(candidate);
        if p.is_file() {
            return (path.to_path_buf(), Some(p));
        }
    }
    (path.to_path_buf(), None)
}

fn load_yaml_recursive(
    root_dir: &Path,
    file_path: &Path,
    visited: &mut IndexSet<PathBuf>,
    included_files: &mut Vec<String>,
    file_sources: &mut IndexMap<PathBuf, String>,
    merged: &mut Value,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let canonical = file_path
        .canonicalize()
        .unwrap_or_else(|_| file_path.to_path_buf());
    let rel = rel_path(root_dir, file_path);

    if !visited.insert(canonical.clone()) {
        diagnostics.push(
            Diagnostic::new(
                "LF004",
                Severity::Error,
                format!("Cyclic include detected involving '{rel}'"),
            )
            .with_location(Location::new(&rel, 1, 1)),
        );
        return;
    }

    let raw = match std::fs::read_to_string(file_path) {
        Ok(content) => content,
        Err(err) => {
            diagnostics.push(
                Diagnostic::new(
                    "LF001",
                    Severity::Error,
                    format!("Failed to read '{rel}': {err}"),
                )
                .with_location(Location::new(&rel, 1, 1)),
            );
            visited.shift_remove(&canonical);
            return;
        }
    };

    included_files.push(rel.clone());
    file_sources.insert(file_path.to_path_buf(), raw.clone());

    let parsed: Value = match serde_saphyr::from_str(&raw) {
        Ok(v) => v,
        Err(err) => {
            let (line, col) = extract_yaml_error_pos(&err.to_string());
            diagnostics.push(
                Diagnostic::new(
                    "LF002",
                    Severity::Error,
                    format!("YAML parse error in '{rel}': {err}"),
                )
                .with_location(Location::new(&rel, line, col)),
            );
            visited.shift_remove(&canonical);
            return;
        }
    };

    let includes = extract_includes(&parsed);
    let mut doc_without_include = parsed;
    if let Some(obj) = doc_without_include.as_object_mut() {
        obj.remove("include");
    }

    merge_json_values(merged, &doc_without_include);

    let parent_dir = file_path.parent().unwrap_or(root_dir);
    let canonical_root = root_dir
        .canonicalize()
        .unwrap_or_else(|_| root_dir.to_path_buf());

    for pattern in includes {
        if has_parent_escape(&pattern) {
            let (line, col) = find_literal_line(&raw, &pattern);
            diagnostics.push(
                Diagnostic::new(
                    "LF004",
                    Severity::Error,
                    format!("Include pattern '{pattern}' attempts to escape the bundle root"),
                )
                .with_location(Location::new(&rel, line, col))
                .with_help("Keep all `include` patterns inside the bundle root directory."),
            );
            continue;
        }

        let matches = match expand_glob_under(parent_dir, &pattern) {
            Ok(m) => m,
            Err(err) => {
                let (line, col) = find_literal_line(&raw, &pattern);
                diagnostics.push(
                    Diagnostic::new(
                        "LF004",
                        Severity::Error,
                        format!("Invalid include glob '{pattern}': {err}"),
                    )
                    .with_location(Location::new(&rel, line, col)),
                );
                continue;
            }
        };

        if matches.is_empty() {
            let (line, col) = find_literal_line(&raw, &pattern);
            diagnostics.push(
                Diagnostic::new(
                    "LF004",
                    Severity::Error,
                    format!("Include pattern '{pattern}' matched no files"),
                )
                .with_location(Location::new(&rel, line, col))
                .with_help("Create the matching YAML file(s) or fix the glob pattern."),
            );
            continue;
        }

        for matched in matches {
            let matched_canon = matched.canonicalize().unwrap_or_else(|_| matched.clone());
            if !matched_canon.starts_with(&canonical_root) {
                diagnostics.push(
                    Diagnostic::new(
                        "LF004",
                        Severity::Error,
                        format!(
                            "Included path '{}' escapes bundle root",
                            rel_path(root_dir, &matched)
                        ),
                    )
                    .with_location(Location::new(&rel, 1, 1)),
                );
                continue;
            }
            load_yaml_recursive(
                root_dir,
                &matched,
                visited,
                included_files,
                file_sources,
                merged,
                diagnostics,
            );
        }
    }

    visited.shift_remove(&canonical);
}

fn extract_includes(value: &Value) -> Vec<String> {
    let Some(inc) = value.get("include") else {
        return Vec::new();
    };
    match inc {
        Value::String(s) => vec![s.clone()],
        Value::Array(items) => items
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
        _ => Vec::new(),
    }
}

fn has_parent_escape(pattern: &str) -> bool {
    let path = Path::new(pattern);
    if path.is_absolute() {
        return true;
    }
    path.components().any(|c| matches!(c, Component::ParentDir))
}

fn expand_glob_under(base_dir: &Path, pattern: &str) -> Result<Vec<PathBuf>, String> {
    let direct = base_dir.join(pattern);
    if direct.is_file() {
        return Ok(vec![direct]);
    }
    let cleaned = pattern.strip_prefix("./").unwrap_or(pattern);
    let glob = Glob::new(cleaned)
        .map_err(|e| e.to_string())?
        .compile_matcher();
    let mut matches = Vec::new();
    for entry in WalkDir::new(base_dir)
        .follow_links(false)
        .into_iter()
        .filter_map(Result::ok)
    {
        if !entry.file_type().is_file() {
            continue;
        }
        if let Ok(rel) = entry.path().strip_prefix(base_dir) {
            let rel_str = normalize_path(&rel.display().to_string());
            if glob.is_match(&rel_str) {
                matches.push(entry.path().to_path_buf());
            }
        }
    }
    matches.sort();
    Ok(matches)
}

/// Deep-merges `overlay` into `base` (objects merge recursively, other values replace).
pub fn merge_json_values(base: &mut Value, overlay: &Value) {
    match (base, overlay) {
        (Value::Object(base_map), Value::Object(overlay_map)) => {
            for (k, v) in overlay_map {
                match base_map.get_mut(k) {
                    Some(existing) => merge_json_values(existing, v),
                    None => {
                        base_map.insert(k.clone(), v.clone());
                    }
                }
            }
        }
        (base_slot, overlay_val) => {
            *base_slot = overlay_val.clone();
        }
    }
}

fn resolve_target(
    targets_map: Option<&Map<String, Value>>,
    requested: Option<&str>,
    root_rel: &str,
    root_raw: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Option<ResolvedTarget> {
    let Some(targets) = targets_map else {
        if let Some(req) = requested {
            diagnostics.push(
                Diagnostic::new(
                    "LF007",
                    Severity::Error,
                    format!(
                        "Requested target '{req}' not found because no `targets` section is defined"
                    ),
                )
                .with_location(Location::new(root_rel, 1, 1)),
            );
        }
        return None;
    };

    let defaults: Vec<&String> = targets
        .iter()
        .filter(|(_, v)| v.get("default").and_then(Value::as_bool).unwrap_or(false))
        .map(|(k, _)| k)
        .collect();

    if defaults.len() > 1 {
        let (line, col) = find_key_line(root_raw, "default");
        diagnostics.push(
            Diagnostic::new(
                "LF007",
                Severity::Error,
                format!(
                    "Multiple targets set `default: true`: {}",
                    defaults
                        .iter()
                        .map(|s| s.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
            )
            .with_location(Location::new(root_rel, line, col))
            .with_help("Set `default: true` on at most one target."),
        );
    }

    let selected_name = if let Some(req) = requested {
        if !targets.contains_key(req) {
            let (line, col) = find_key_line(root_raw, "targets");
            let available: Vec<&str> = targets.keys().map(String::as_str).collect();
            diagnostics.push(
                Diagnostic::new(
                    "LF007",
                    Severity::Error,
                    format!(
                        "Unknown target '{req}'. Available targets: {}",
                        available.join(", ")
                    ),
                )
                .with_location(Location::new(root_rel, line, col)),
            );
            return None;
        }
        req.to_string()
    } else if let Some(def) = defaults.first() {
        (*def).clone()
    } else {
        targets.keys().next()?.clone()
    };

    let target_val = targets.get(&selected_name)?;
    let mode = target_val
        .get("mode")
        .and_then(Value::as_str)
        .map(str::to_string);
    if let Some(ref m) = mode
        && m != "development"
        && m != "production"
    {
        let (line, col) = find_key_line(root_raw, "mode");
        diagnostics.push(
            Diagnostic::new(
                "LF007",
                Severity::Error,
                format!("Invalid target mode '{m}' on target '{selected_name}'; expected 'development' or 'production'"),
            )
            .with_location(Location::new(root_rel, line, col)),
        );
    }

    let workspace_host = target_val
        .get("workspace")
        .and_then(|w| w.get("host"))
        .and_then(Value::as_str)
        .map(str::to_string);

    let is_default = target_val
        .get("default")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    Some(ResolvedTarget {
        name: selected_name,
        mode,
        workspace_host,
        is_default,
    })
}

fn check_target_resource_overrides(
    base_resources: &Value,
    target_resources: &Value,
    target_name: &str,
    root_rel: &str,
    root_raw: &str,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let (Some(base_obj), Some(tgt_obj)) =
        (base_resources.as_object(), target_resources.as_object())
    else {
        return;
    };
    for (rtype, tgt_map_val) in tgt_obj {
        let Some(tgt_map) = tgt_map_val.as_object() else {
            continue;
        };
        let base_map = base_obj.get(rtype).and_then(Value::as_object);
        for key in tgt_map.keys() {
            if base_map.is_none_or(|m| !m.contains_key(key)) {
                let (line, col) = find_key_line(root_raw, key);
                diagnostics.push(
                    Diagnostic::new(
                        "LF013",
                        Severity::Warning,
                        format!(
                            "Target '{target_name}' defines resource `resources.{rtype}.{key}` not present in base resources"
                        ),
                    )
                    .with_location(Location::new(root_rel, line, col))
                    .with_help("Declare the resource at top-level `resources` or verify this override key name."),
                );
            }
        }
    }
}

struct InterpolationCtx {
    bundle_name: String,
    target_name: String,
    source_path: String,
    raw_vars: BTreeMap<String, Value>,
    resolved_vars: BTreeMap<String, Value>,
    in_progress: BTreeSet<String>,
    resources: Value,
    root_rel: String,
    root_raw: String,
}

impl InterpolationCtx {
    fn resolve_var(&mut self, name: &str, diagnostics: &mut Vec<Diagnostic>) -> Option<Value> {
        if let Some(val) = self.resolved_vars.get(name) {
            return Some(val.clone());
        }
        if !self.raw_vars.contains_key(name) {
            return None;
        }
        if !self.in_progress.insert(name.to_string()) {
            let (line, col) = find_key_line(&self.root_raw, name);
            diagnostics.push(
                Diagnostic::new(
                    "LF006",
                    Severity::Error,
                    format!("Cyclic variable interpolation involving '${{var.{name}}}'"),
                )
                .with_location(Location::new(&self.root_rel, line, col)),
            );
            return None;
        }
        let raw = self.raw_vars.get(name).cloned().unwrap_or(Value::Null);
        let resolved = self.interpolate_value(&raw, &format!("variables.{name}"), diagnostics);
        self.in_progress.remove(name);
        self.resolved_vars
            .insert(name.to_string(), resolved.clone());
        Some(resolved)
    }

    fn interpolate_value(
        &mut self,
        value: &Value,
        field_path: &str,
        diagnostics: &mut Vec<Diagnostic>,
    ) -> Value {
        match value {
            Value::String(s) => Value::String(self.interpolate_str(s, field_path, diagnostics)),
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .enumerate()
                    .map(|(i, v)| {
                        self.interpolate_value(v, &format!("{field_path}[{i}]"), diagnostics)
                    })
                    .collect(),
            ),
            Value::Object(map) => {
                let mut next = Map::new();
                for (k, v) in map {
                    next.insert(
                        k.clone(),
                        self.interpolate_value(v, &format!("{field_path}.{k}"), diagnostics),
                    );
                }
                Value::Object(next)
            }
            other => other.clone(),
        }
    }

    fn interpolate_str(
        &mut self,
        input: &str,
        field_path: &str,
        diagnostics: &mut Vec<Diagnostic>,
    ) -> String {
        let mut result = String::with_capacity(input.len());
        let mut last = 0;

        for caps in INTERPOLATION_RE.captures_iter(input) {
            let Some(full) = caps.get(0) else {
                continue;
            };
            let expr = caps.get(1).map(|m| m.as_str()).unwrap_or("");
            result.push_str(&input[last..full.start()]);
            last = full.end();

            if let Some(var_name) = expr.strip_prefix("var.") {
                match self.resolve_var(var_name, diagnostics) {
                    Some(Value::String(s)) => result.push_str(&s),
                    Some(Value::Number(n)) => result.push_str(&n.to_string()),
                    Some(Value::Bool(b)) => result.push_str(&b.to_string()),
                    Some(other) => result.push_str(&other.to_string()),
                    None => {
                        let (line, col) = find_literal_line(&self.root_raw, full.as_str());
                        diagnostics.push(
                            Diagnostic::new(
                                "LF005",
                                Severity::Error,
                                format!("Unresolved variable '${{{expr}}}' in `{field_path}`"),
                            )
                            .with_location(Location::new(&self.root_rel, line, col))
                            .with_help(format!("Define `variables.{var_name}.default` or set it under the active target.")),
                        );
                        result.push_str(full.as_str());
                    }
                }
            } else if expr == "bundle.name" {
                result.push_str(&self.bundle_name);
            } else if expr == "bundle.target" {
                result.push_str(&self.target_name);
            } else if expr == "bundle.sourcePath" {
                result.push_str(&self.source_path);
            } else if expr == "workspace.current_user.short_name" {
                result.push_str("local_user");
            } else if expr == "workspace.root_path" {
                result.push_str(&format!(
                    "/Workspace/Users/local_user/.bundle/{}/{}",
                    self.bundle_name, self.target_name
                ));
            } else if let Some(rest) = expr.strip_prefix("resources.") {
                if let Some(resolved) = lookup_resource_field(&self.resources, rest) {
                    result.push_str(&resolved);
                } else {
                    let (line, col) = find_literal_line(&self.root_raw, full.as_str());
                    diagnostics.push(
                        Diagnostic::new(
                            "LF005",
                            Severity::Error,
                            format!(
                                "Unresolved resource reference '${{{expr}}}' in `{field_path}`"
                            ),
                        )
                        .with_location(Location::new(
                            &self.root_rel,
                            line,
                            col,
                        )),
                    );
                    result.push_str(full.as_str());
                }
            } else {
                let (line, col) = find_literal_line(&self.root_raw, full.as_str());
                diagnostics.push(
                    Diagnostic::new(
                        "LF005",
                        Severity::Error,
                        format!("Unresolved interpolation '${{{expr}}}' in `{field_path}`"),
                    )
                    .with_location(Location::new(&self.root_rel, line, col)),
                );
                result.push_str(full.as_str());
            }
        }
        result.push_str(&input[last..]);
        result
    }
}

fn lookup_resource_field(resources: &Value, rest: &str) -> Option<String> {
    let parts: Vec<&str> = rest.split('.').collect();
    let mut cur = resources;
    for part in parts {
        cur = cur.get(part)?;
    }
    match cur {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn validate_pipeline_resource(
    key: &str,
    val: &Value,
    root_dir: &Path,
    root_rel: &str,
    root_raw: &str,
    active_target: Option<&ResolvedTarget>,
    diagnostics: &mut Vec<Diagnostic>,
) -> PipelineResource {
    let name = val
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or(key)
        .to_string();
    let catalog = val
        .get("catalog")
        .and_then(Value::as_str)
        .map(str::to_string);
    let target_schema = val
        .get("schema")
        .or_else(|| val.get("target"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let channel = val
        .get("channel")
        .and_then(Value::as_str)
        .map(str::to_string);
    let edition = val
        .get("edition")
        .and_then(Value::as_str)
        .map(str::to_string);
    let development = val
        .get("development")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let continuous = val
        .get("continuous")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let serverless = val
        .get("serverless")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let (line, col) = find_key_line(root_raw, key);
    if target_schema.is_none() {
        diagnostics.push(
            Diagnostic::new(
                "LF011",
                Severity::Warning,
                format!("Pipeline '{key}' does not specify `schema` or `target`"),
            )
            .with_location(Location::new(root_rel, line, col)),
        );
    }

    if let Some(ref ch) = channel
        && ch != "CURRENT"
        && ch != "PREVIEW"
    {
        diagnostics.push(
            Diagnostic::new(
                "LF011",
                Severity::Error,
                format!("Pipeline '{key}' has invalid channel '{ch}'; expected CURRENT or PREVIEW"),
            )
            .with_location(Location::new(root_rel, line, col)),
        );
    }

    if let Some(ref ed) = edition
        && ed != "CORE"
        && ed != "PRO"
        && ed != "ADVANCED"
    {
        diagnostics.push(
            Diagnostic::new(
                "LF011",
                Severity::Error,
                format!(
                    "Pipeline '{key}' has invalid edition '{ed}'; expected CORE, PRO, or ADVANCED"
                ),
            )
            .with_location(Location::new(root_rel, line, col)),
        );
    }

    if development
        && active_target
            .and_then(|t| t.mode.as_deref())
            .is_some_and(|m| m == "production")
    {
        diagnostics.push(
            Diagnostic::new(
                "LF011",
                Severity::Error,
                format!("Pipeline '{key}' enables `development: true` in production target"),
            )
            .with_location(Location::new(root_rel, line, col))
            .with_help("Set `development: false` under production target overrides."),
        );
    }

    let mut libraries = Vec::new();
    if let Some(libs) = val.get("libraries").and_then(Value::as_array) {
        for lib in libs {
            if let Some(nb) = lib
                .get("notebook")
                .and_then(|n| n.get("path"))
                .and_then(Value::as_str)
            {
                let resolved = check_source_path(
                    root_dir,
                    nb,
                    "notebook.path",
                    root_rel,
                    root_raw,
                    diagnostics,
                );
                libraries.push(LibrarySpec {
                    kind: "notebook".to_string(),
                    raw_path: nb.to_string(),
                    resolved_paths: resolved,
                    declared_in: root_rel.to_string(),
                });
            } else if let Some(fp) = lib
                .get("file")
                .and_then(|n| n.get("path"))
                .and_then(Value::as_str)
            {
                let resolved =
                    check_source_path(root_dir, fp, "file.path", root_rel, root_raw, diagnostics);
                libraries.push(LibrarySpec {
                    kind: "file".to_string(),
                    raw_path: fp.to_string(),
                    resolved_paths: resolved,
                    declared_in: root_rel.to_string(),
                });
            } else if let Some(gp) = lib
                .get("glob")
                .and_then(|n| n.get("include"))
                .and_then(Value::as_str)
            {
                let resolved = check_glob_library(root_dir, gp, root_rel, root_raw, diagnostics);
                libraries.push(LibrarySpec {
                    kind: "glob".to_string(),
                    raw_path: gp.to_string(),
                    resolved_paths: resolved,
                    declared_in: root_rel.to_string(),
                });
            }
        }
    } else {
        diagnostics.push(
            Diagnostic::new(
                "LF011",
                Severity::Warning,
                format!("Pipeline '{key}' has no `libraries` entries"),
            )
            .with_location(Location::new(root_rel, line, col)),
        );
    }

    PipelineResource {
        key: key.to_string(),
        name,
        catalog,
        target_schema,
        channel,
        edition,
        development,
        continuous,
        serverless,
        libraries,
    }
}

fn check_source_path(
    root_dir: &Path,
    raw_path: &str,
    field: &str,
    root_rel: &str,
    root_raw: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Vec<String> {
    if raw_path.contains("${") {
        // Already reported as unresolved variable if invalid.
        return Vec::new();
    }
    let clean = raw_path.strip_prefix("./").unwrap_or(raw_path);
    let candidate = root_dir.join(clean);
    if candidate.exists() {
        return vec![normalize_path(&candidate.display().to_string())];
    }
    // Databricks notebooks sometimes omit `.py` or `.sql` extension.
    for ext in ["py", "sql", "ipynb"] {
        let with_ext = root_dir.join(format!("{clean}.{ext}"));
        if with_ext.is_file() {
            return vec![normalize_path(&with_ext.display().to_string())];
        }
    }
    let (line, col) = find_literal_line(root_raw, raw_path);
    diagnostics.push(
        Diagnostic::new(
            "LF008",
            Severity::Error,
            format!("Missing {field} target '{raw_path}'"),
        )
        .with_location(Location::new(root_rel, line, col))
        .with_help("Verify the file exists relative to the bundle root."),
    );
    Vec::new()
}

fn check_glob_library(
    root_dir: &Path,
    pattern: &str,
    root_rel: &str,
    root_raw: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> Vec<String> {
    match expand_glob_under(root_dir, pattern) {
        Ok(matches) if !matches.is_empty() => matches
            .into_iter()
            .map(|p| normalize_path(&p.display().to_string()))
            .collect(),
        Ok(_) => {
            let (line, col) = find_literal_line(root_raw, pattern);
            diagnostics.push(
                Diagnostic::new(
                    "LF008",
                    Severity::Error,
                    format!("Pipeline library glob '{pattern}' matched no files"),
                )
                .with_location(Location::new(root_rel, line, col)),
            );
            Vec::new()
        }
        Err(err) => {
            let (line, col) = find_literal_line(root_raw, pattern);
            diagnostics.push(
                Diagnostic::new(
                    "LF008",
                    Severity::Error,
                    format!("Invalid pipeline library glob '{pattern}': {err}"),
                )
                .with_location(Location::new(root_rel, line, col)),
            );
            Vec::new()
        }
    }
}

fn validate_job_resource(
    key: &str,
    val: &Value,
    root_dir: &Path,
    root_rel: &str,
    root_raw: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> JobResource {
    let name = val
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or(key)
        .to_string();

    let schedule_cron = val
        .get("schedule")
        .and_then(|s| s.get("quartz_cron_expression"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let timezone_id = val
        .get("schedule")
        .and_then(|s| s.get("timezone_id"))
        .and_then(Value::as_str)
        .map(str::to_string);

    if let Some(ref cron_expr) = schedule_cron
        && !cron_expr.contains("${")
        && let Err(reason) = validate_quartz_cron(cron_expr)
    {
        let (line, col) = find_literal_line(root_raw, cron_expr);
        diagnostics.push(
            Diagnostic::new(
                "LF009",
                Severity::Error,
                format!("Invalid Quartz cron expression on job '{key}': {reason}"),
            )
            .with_location(Location::new(root_rel, line, col))
            .with_help("Use 6- or 7-field Quartz cron syntax (e.g. `0 0 * * * ?`)."),
        );
    }

    if let Some(periodic) = val.get("trigger").and_then(|t| t.get("periodic"))
        && let Some(interval) = periodic.get("interval").and_then(Value::as_i64)
        && interval <= 0
    {
        let (line, col) = find_key_line(root_raw, "interval");
        diagnostics.push(
            Diagnostic::new(
                "LF009",
                Severity::Error,
                format!("Job '{key}' periodic trigger interval must be positive, got {interval}"),
            )
            .with_location(Location::new(root_rel, line, col)),
        );
    }

    let mut tasks = Vec::new();
    if let Some(arr) = val.get("tasks").and_then(Value::as_array) {
        for task in arr {
            let task_key = task
                .get("task_key")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let depends_on: Vec<String> = task
                .get("depends_on")
                .and_then(Value::as_array)
                .map(|deps| {
                    deps.iter()
                        .filter_map(|d| {
                            d.get("task_key")
                                .and_then(Value::as_str)
                                .map(str::to_string)
                        })
                        .collect()
                })
                .unwrap_or_default();

            let (kind, source_path, pipeline_ref) = if let Some(nb) = task.get("notebook_task") {
                let p = nb
                    .get("notebook_path")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                if let Some(ref sp) = p {
                    let _ = check_source_path(
                        root_dir,
                        sp,
                        "notebook_path",
                        root_rel,
                        root_raw,
                        diagnostics,
                    );
                }
                ("notebook_task".to_string(), p, None)
            } else if let Some(py) = task.get("spark_python_task") {
                let p = py
                    .get("python_file")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                if let Some(ref sp) = p {
                    let _ = check_source_path(
                        root_dir,
                        sp,
                        "python_file",
                        root_rel,
                        root_raw,
                        diagnostics,
                    );
                }
                ("spark_python_task".to_string(), p, None)
            } else if let Some(pl) = task.get("pipeline_task") {
                let pref = pl
                    .get("pipeline_id")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                ("pipeline_task".to_string(), None, pref)
            } else {
                ("unknown".to_string(), None, None)
            };

            tasks.push(JobTask {
                task_key,
                kind,
                depends_on,
                source_path,
                pipeline_ref,
            });
        }
    }

    validate_job_task_dag(key, &tasks, root_rel, root_raw, diagnostics);

    JobResource {
        key: key.to_string(),
        name,
        schedule_cron,
        timezone_id,
        tasks,
    }
}

fn validate_job_task_dag(
    job_key: &str,
    tasks: &[JobTask],
    root_rel: &str,
    root_raw: &str,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let known: BTreeSet<&str> = tasks.iter().map(|t| t.task_key.as_str()).collect();
    let mut adj: BTreeMap<&str, Vec<&str>> = BTreeMap::new();

    for task in tasks {
        adj.entry(task.task_key.as_str()).or_default();
        for dep in &task.depends_on {
            if !known.contains(dep.as_str()) {
                let (line, col) = find_literal_line(root_raw, dep);
                diagnostics.push(
                    Diagnostic::new(
                        "LF012",
                        Severity::Error,
                        format!(
                            "Job '{job_key}' task '{}' depends on unknown task_key '{dep}'",
                            task.task_key
                        ),
                    )
                    .with_location(Location::new(root_rel, line, col)),
                );
            } else {
                adj.entry(dep.as_str())
                    .or_default()
                    .push(task.task_key.as_str());
            }
        }
    }

    // DFS cycle check across job tasks.
    let mut state: BTreeMap<&str, u8> = BTreeMap::new();
    for node in known {
        if state.get(node).copied().unwrap_or(0) == 0 && dfs_has_cycle(node, &adj, &mut state) {
            let (line, col) = find_key_line(root_raw, job_key);
            diagnostics.push(
                Diagnostic::new(
                    "LF012",
                    Severity::Error,
                    format!("Job '{job_key}' contains a task dependency cycle involving '{node}'"),
                )
                .with_location(Location::new(root_rel, line, col)),
            );
            break;
        }
    }
}

fn dfs_has_cycle<'a>(
    node: &'a str,
    adj: &BTreeMap<&'a str, Vec<&'a str>>,
    state: &mut BTreeMap<&'a str, u8>,
) -> bool {
    state.insert(node, 1);
    if let Some(nexts) = adj.get(node) {
        for next in nexts {
            match state.get(next).copied().unwrap_or(0) {
                1 => return true,
                0 if dfs_has_cycle(next, adj, state) => {
                    return true;
                }
                _ => {}
            }
        }
    }
    state.insert(node, 2);
    false
}

fn rel_path(root: &Path, path: &Path) -> String {
    let rel = path.strip_prefix(root).unwrap_or(path);
    normalize_path(&rel.display().to_string())
}

fn find_key_line(raw: &str, key: &str) -> (usize, usize) {
    let needle = format!("{key}:");
    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim_start();
        if trimmed.starts_with(&needle) {
            return (idx + 1, line.len().saturating_sub(trimmed.len()) + 1);
        }
    }
    (1, 1)
}

fn find_literal_line(raw: &str, literal: &str) -> (usize, usize) {
    for (idx, line) in raw.lines().enumerate() {
        if let Some(pos) = line.find(literal) {
            return (idx + 1, pos + 1);
        }
    }
    (1, 1)
}

fn extract_yaml_error_pos(err: &str) -> (usize, usize) {
    static POS_RE: LazyLock<Regex> = LazyLock::new(|| {
        crate::secret::compile_static_regex(r"line\s+(\d+)(?:,\s*column\s+(\d+))?")
    });
    if let Some(caps) = POS_RE.captures(err) {
        let line = caps
            .get(1)
            .and_then(|m| m.as_str().parse::<usize>().ok())
            .unwrap_or(1);
        let col = caps
            .get(2)
            .and_then(|m| m.as_str().parse::<usize>().ok())
            .unwrap_or(1);
        return (line, col);
    }
    (1, 1)
}

/// A single field-level difference between two resolved bundle targets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldDiff {
    pub field: String,
    pub left: Value,
    pub right: Value,
}

/// Resource-level difference summary between two resolved bundle targets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceDiff {
    pub key: String,
    /// `"added"`, `"removed"`, or `"modified"`.
    pub status: String,
    pub changes: Vec<FieldDiff>,
}

/// Diffable comparison between two canonical [`BundlePlan`] targets (`plan --compare`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanDiff {
    pub bundle_name: String,
    pub left_target: String,
    pub right_target: String,
    pub variable_changes: Vec<FieldDiff>,
    pub pipeline_changes: Vec<ResourceDiff>,
    pub job_changes: Vec<ResourceDiff>,
}

/// Computes a deterministic field-level diff between two resolved bundle plans.
pub fn diff_bundle_plans(left: &BundlePlan, right: &BundlePlan) -> PlanDiff {
    let left_target = left
        .target
        .as_ref()
        .map(|t| t.name.clone())
        .unwrap_or_else(|| "default".to_string());
    let right_target = right
        .target
        .as_ref()
        .map(|t| t.name.clone())
        .unwrap_or_else(|| "default".to_string());

    let mut variable_changes = Vec::new();
    let var_keys: BTreeSet<&str> = left
        .variables
        .keys()
        .chain(right.variables.keys())
        .map(String::as_str)
        .collect();
    for key in var_keys {
        let lv = left.variables.get(key).cloned().unwrap_or(Value::Null);
        let rv = right.variables.get(key).cloned().unwrap_or(Value::Null);
        if lv != rv {
            variable_changes.push(FieldDiff {
                field: key.to_string(),
                left: lv,
                right: rv,
            });
        }
    }

    let left_pipes: BTreeMap<&str, &PipelineResource> =
        left.pipelines.iter().map(|p| (p.key.as_str(), p)).collect();
    let right_pipes: BTreeMap<&str, &PipelineResource> = right
        .pipelines
        .iter()
        .map(|p| (p.key.as_str(), p))
        .collect();
    let pipe_keys: BTreeSet<&str> = left_pipes
        .keys()
        .chain(right_pipes.keys())
        .copied()
        .collect();
    let mut pipeline_changes = Vec::new();
    for key in pipe_keys {
        match (left_pipes.get(key), right_pipes.get(key)) {
            (Some(lp), Some(rp)) => {
                let mut changes = Vec::new();
                push_diff(
                    &mut changes,
                    "name",
                    serde_json::json!(lp.name),
                    serde_json::json!(rp.name),
                );
                push_diff(
                    &mut changes,
                    "catalog",
                    serde_json::json!(lp.catalog),
                    serde_json::json!(rp.catalog),
                );
                push_diff(
                    &mut changes,
                    "target_schema",
                    serde_json::json!(lp.target_schema),
                    serde_json::json!(rp.target_schema),
                );
                push_diff(
                    &mut changes,
                    "channel",
                    serde_json::json!(lp.channel),
                    serde_json::json!(rp.channel),
                );
                push_diff(
                    &mut changes,
                    "edition",
                    serde_json::json!(lp.edition),
                    serde_json::json!(rp.edition),
                );
                push_diff(
                    &mut changes,
                    "development",
                    serde_json::json!(lp.development),
                    serde_json::json!(rp.development),
                );
                push_diff(
                    &mut changes,
                    "continuous",
                    serde_json::json!(lp.continuous),
                    serde_json::json!(rp.continuous),
                );
                push_diff(
                    &mut changes,
                    "serverless",
                    serde_json::json!(lp.serverless),
                    serde_json::json!(rp.serverless),
                );
                push_diff(
                    &mut changes,
                    "libraries_count",
                    serde_json::json!(lp.libraries.len()),
                    serde_json::json!(rp.libraries.len()),
                );
                if !changes.is_empty() {
                    pipeline_changes.push(ResourceDiff {
                        key: key.to_string(),
                        status: "modified".to_string(),
                        changes,
                    });
                }
            }
            (Some(_), None) => pipeline_changes.push(ResourceDiff {
                key: key.to_string(),
                status: "removed".to_string(),
                changes: Vec::new(),
            }),
            (None, Some(_)) => pipeline_changes.push(ResourceDiff {
                key: key.to_string(),
                status: "added".to_string(),
                changes: Vec::new(),
            }),
            (None, None) => {}
        }
    }

    let left_jobs: BTreeMap<&str, &JobResource> =
        left.jobs.iter().map(|j| (j.key.as_str(), j)).collect();
    let right_jobs: BTreeMap<&str, &JobResource> =
        right.jobs.iter().map(|j| (j.key.as_str(), j)).collect();
    let job_keys: BTreeSet<&str> = left_jobs.keys().chain(right_jobs.keys()).copied().collect();
    let mut job_changes = Vec::new();
    for key in job_keys {
        match (left_jobs.get(key), right_jobs.get(key)) {
            (Some(lj), Some(rj)) => {
                let mut changes = Vec::new();
                push_diff(
                    &mut changes,
                    "name",
                    serde_json::json!(lj.name),
                    serde_json::json!(rj.name),
                );
                push_diff(
                    &mut changes,
                    "schedule_cron",
                    serde_json::json!(lj.schedule_cron),
                    serde_json::json!(rj.schedule_cron),
                );
                push_diff(
                    &mut changes,
                    "timezone_id",
                    serde_json::json!(lj.timezone_id),
                    serde_json::json!(rj.timezone_id),
                );
                push_diff(
                    &mut changes,
                    "tasks_count",
                    serde_json::json!(lj.tasks.len()),
                    serde_json::json!(rj.tasks.len()),
                );
                if !changes.is_empty() {
                    job_changes.push(ResourceDiff {
                        key: key.to_string(),
                        status: "modified".to_string(),
                        changes,
                    });
                }
            }
            (Some(_), None) => job_changes.push(ResourceDiff {
                key: key.to_string(),
                status: "removed".to_string(),
                changes: Vec::new(),
            }),
            (None, Some(_)) => job_changes.push(ResourceDiff {
                key: key.to_string(),
                status: "added".to_string(),
                changes: Vec::new(),
            }),
            (None, None) => {}
        }
    }

    PlanDiff {
        bundle_name: left.bundle_name.clone(),
        left_target,
        right_target,
        variable_changes,
        pipeline_changes,
        job_changes,
    }
}

fn push_diff(changes: &mut Vec<FieldDiff>, field: &str, left: Value, right: Value) {
    if left != right {
        changes.push(FieldDiff {
            field: field.to_string(),
            left,
            right,
        });
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tempfile::TempDir;

    #[test]
    fn diffs_bundle_plans_across_targets() {
        let mut left_vars = BTreeMap::new();
        left_vars.insert(
            "schema".to_string(),
            Value::String("orders_dev".to_string()),
        );
        let mut right_vars = BTreeMap::new();
        right_vars.insert(
            "schema".to_string(),
            Value::String("orders_prod".to_string()),
        );

        let left = BundlePlan {
            bundle_name: "demo".to_string(),
            target: Some(ResolvedTarget {
                name: "dev".to_string(),
                mode: Some("development".to_string()),
                workspace_host: None,
                is_default: true,
            }),
            included_files: vec![],
            variables: left_vars,
            pipelines: vec![PipelineResource {
                key: "orders".to_string(),
                name: "[dev] orders".to_string(),
                catalog: Some("main".to_string()),
                target_schema: Some("orders_dev".to_string()),
                channel: None,
                edition: None,
                development: true,
                continuous: false,
                serverless: false,
                libraries: vec![],
            }],
            jobs: vec![],
            other_resources: BTreeMap::new(),
        };
        let mut right = left.clone();
        right.target = Some(ResolvedTarget {
            name: "prod".to_string(),
            mode: Some("production".to_string()),
            workspace_host: None,
            is_default: false,
        });
        right.variables = right_vars;
        right.pipelines[0].name = "[prod] orders".to_string();
        right.pipelines[0].target_schema = Some("orders_prod".to_string());
        right.pipelines[0].development = false;

        let diff = diff_bundle_plans(&left, &right);
        assert_eq!(diff.left_target, "dev");
        assert_eq!(diff.right_target, "prod");
        assert_eq!(diff.variable_changes.len(), 1);
        assert_eq!(diff.variable_changes[0].field, "schema");
        assert_eq!(diff.pipeline_changes.len(), 1);
        assert_eq!(diff.pipeline_changes[0].status, "modified");
        assert!(
            diff.pipeline_changes[0]
                .changes
                .iter()
                .any(|c| c.field == "development")
        );
    }

    #[test]
    fn loads_valid_bundle_with_include_and_interpolation() {
        let tmp = TempDir::new().unwrap();
        std::fs::create_dir_all(tmp.path().join("resources")).unwrap();
        std::fs::create_dir_all(tmp.path().join("src")).unwrap();
        std::fs::write(
            tmp.path().join("src/bronze.sql"),
            "CREATE OR REFRESH STREAMING TABLE bronze AS SELECT 1;",
        )
        .unwrap();
        std::fs::write(
            tmp.path().join("resources/pipeline.yml"),
            r#"
resources:
  pipelines:
    orders_pipe:
      name: "[${bundle.target}] orders"
      catalog: ${var.catalog}
      schema: ${var.schema}
      edition: ADVANCED
      channel: CURRENT
      libraries:
        - file:
            path: src/bronze.sql
"#,
        )
        .unwrap();
        std::fs::write(
            tmp.path().join("databricks.yml"),
            r#"
bundle:
  name: orders_bundle
include:
  - resources/*.yml
variables:
  catalog:
    default: main
  schema:
    default: orders_dev
targets:
  dev:
    mode: development
    default: true
  prod:
    mode: production
    variables:
      schema: orders_prod
"#,
        )
        .unwrap();

        let loaded = load_and_validate_bundle(&BundleLoadOptions {
            path: tmp.path().to_path_buf(),
            target: Some("prod".to_string()),
            var_overrides: BTreeMap::new(),
        })
        .unwrap();

        assert!(
            loaded.diagnostics.is_empty(),
            "unexpected diags: {:?}",
            loaded.diagnostics
        );
        let plan = loaded.plan.unwrap();
        assert_eq!(plan.bundle_name, "orders_bundle");
        assert_eq!(plan.pipelines.len(), 1);
        assert_eq!(plan.pipelines[0].name, "[prod] orders");
        assert_eq!(
            plan.pipelines[0].target_schema.as_deref(),
            Some("orders_prod")
        );
    }

    #[test]
    fn catches_unresolved_var_bad_cron_missing_path_and_secret() {
        let tmp = TempDir::new().unwrap();
        let fake_tok = format!("dapi{}", "9f8e7d6c".repeat(4));
        std::fs::write(
            tmp.path().join("databricks.yml"),
            format!(
                r#"
bundle:
  name: bad_bundle
resources:
  pipelines:
    broken_pipe:
      name: ${{var.missing_var}}
      libraries:
        - file:
            path: src/does_not_exist.sql
      configuration:
        api_token: "{fake_tok}"
  jobs:
    bad_job:
      schedule:
        quartz_cron_expression: "0 * * * *"
      tasks:
        - task_key: a
          depends_on:
            - task_key: b
        - task_key: b
          depends_on:
            - task_key: a
"#
            ),
        )
        .unwrap();

        let loaded = load_and_validate_bundle(&BundleLoadOptions {
            path: tmp.path().to_path_buf(),
            target: None,
            var_overrides: BTreeMap::new(),
        })
        .unwrap();

        let ids: BTreeSet<&str> = loaded
            .diagnostics
            .iter()
            .map(|d| d.rule_id.as_str())
            .collect();
        assert!(ids.contains("LF005"), "expected LF005 in {ids:?}");
        assert!(ids.contains("LF008"), "expected LF008 in {ids:?}");
        assert!(ids.contains("LF009"), "expected LF009 in {ids:?}");
        assert!(ids.contains("LF010"), "expected LF010 in {ids:?}");
        assert!(ids.contains("LF012"), "expected LF012 in {ids:?}");
        for d in &loaded.diagnostics {
            assert!(
                !d.message.contains(&fake_tok),
                "secret leaked into diagnostic!"
            );
        }
    }

    proptest! {
        #[test]
        fn arbitrary_yaml_never_panics(content in ".{0,256}") {
            let tmp = TempDir::new().unwrap();
            let path = tmp.path().join("databricks.yml");
            std::fs::write(&path, content).unwrap();
            let res = load_and_validate_bundle(&BundleLoadOptions {
                path: tmp.path().to_path_buf(),
                target: None,
                var_overrides: BTreeMap::new(),
            });
            prop_assert!(res.is_ok());
        }
    }
}
