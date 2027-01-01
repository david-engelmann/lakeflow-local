//! `lakeflow-local` CLI entrypoint (`validate`, `graph`, `test`, `plan`, `init`, `lsp`).

mod init;
mod lsp;

use clap::{Parser, Subcommand, ValueEnum};
use lakeflow_bundle::diagnostic::{FailOn, has_blocking, sort_diagnostics};
use lakeflow_bundle::{
    BundleLoadOptions, InlineIgnores, PlanDiff, apply_policy, diff_bundle_plans,
    load_and_validate_bundle, load_policy,
};
use lakeflow_dag::analyze_workspace_pipelines_with_policy;
use lakeflow_exec::run_dry_run;
use lakeflow_sarif::{
    render_dot, render_graph_json, render_json, render_markdown, render_mermaid, render_sarif,
    render_test_json, render_test_text,
};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

const EXIT_OK: u8 = 0;
const EXIT_RUNTIME: u8 = 1;
const EXIT_POLICY_FAIL: u8 = 3;

#[derive(Debug, Parser)]
#[command(
    name = "lakeflow-local",
    version,
    about = "Offline Databricks Asset Bundles & Lakeflow / DLT DAG, expectation, and Auto-CDC validator with SARIF 2.1.0 output"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Validate databricks.yml, pipeline DAGs, expectations, Auto-CDC, and Pipe SQL.
    Validate {
        #[arg(long, default_value = ".")]
        path: PathBuf,
        #[arg(long)]
        target: Option<String>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long, value_enum, default_value_t = ValidateFormat::Text)]
        format: ValidateFormat,
        #[arg(long = "fail-on", value_enum, default_value_t = FailOnArg::Error)]
        fail_on: FailOnArg,
        #[arg(long = "var")]
        vars: Vec<String>,
    },
    /// Emit the resolved pipeline dependency graph.
    Graph {
        #[arg(long, default_value = ".")]
        path: PathBuf,
        #[arg(long)]
        target: Option<String>,
        #[arg(long, value_enum, default_value_t = GraphFormat::Mermaid)]
        format: GraphFormat,
    },
    /// Run offline DataFusion dry-run, Auto-CDC SCD1/2 simulation, and expectation counters.
    Test {
        #[arg(long, default_value = ".")]
        path: PathBuf,
        #[arg(long, default_value = "fixtures")]
        fixtures: PathBuf,
        #[arg(long)]
        target: Option<String>,
        #[arg(long, value_enum, default_value_t = TestFormat::Text)]
        format: TestFormat,
        #[arg(long = "fail-on", value_enum, default_value_t = FailOnArg::Error)]
        fail_on: FailOnArg,
    },
    /// Emit resolved Asset Bundle resources, canonical plan, or target-to-target diff.
    Plan {
        #[arg(long, default_value = ".")]
        path: PathBuf,
        #[arg(long)]
        target: Option<String>,
        #[arg(long)]
        compare: Option<String>,
        #[arg(long, value_enum, default_value_t = PlanFormat::Text)]
        format: PlanFormat,
        #[arg(long = "var")]
        vars: Vec<String>,
    },
    /// Scaffold a passing medallion Bronze -> Silver -> Gold Lakeflow pipeline and bundle.
    Init {
        #[arg(long, default_value = "./my-pipeline")]
        out: PathBuf,
    },
    /// Run a Language Server Protocol (LSP) diagnostics and hover server over stdio.
    Lsp,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum ValidateFormat {
    Text,
    Json,
    Sarif,
    Markdown,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum GraphFormat {
    Mermaid,
    Dot,
    Json,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum TestFormat {
    Text,
    Json,
    Sarif,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum PlanFormat {
    Text,
    Json,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum FailOnArg {
    Warning,
    Error,
}

impl From<FailOnArg> for FailOn {
    fn from(value: FailOnArg) -> Self {
        match value {
            FailOnArg::Warning => Self::Warning,
            FailOnArg::Error => Self::Error,
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .without_time()
        .init();

    let cli = Cli::parse();
    match run(cli).await {
        Ok(code) => ExitCode::from(code),
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(EXIT_RUNTIME)
        }
    }
}

async fn run(cli: Cli) -> Result<u8, Box<dyn std::error::Error>> {
    let version = env!("CARGO_PKG_VERSION");

    match cli.command {
        Command::Validate {
            path,
            target,
            config,
            format,
            fail_on,
            vars,
        } => {
            let start = Instant::now();
            let var_overrides = parse_var_overrides(&vars)?;
            let bundle = load_and_validate_bundle(&BundleLoadOptions {
                path: path.clone(),
                target,
                var_overrides,
            })?;
            let policy = load_policy(&bundle.root_dir, config.as_deref())?;
            let analysis = analyze_workspace_pipelines_with_policy(
                &bundle.root_dir,
                bundle.plan.as_ref(),
                &policy.expectations,
            );

            // Collect inline ignores from bundle YAML files as well as SQL/Python pipeline sources.
            let mut ignores = InlineIgnores::default();
            if let Some(ref plan) = bundle.plan {
                for rel in &plan.included_files {
                    let full = bundle.root_dir.join(rel);
                    if let Ok(raw) = std::fs::read_to_string(&full) {
                        ignores.parse_file_ignores(rel, &raw);
                    }
                }
            }
            ignores.extend(analysis.inline_ignores);

            let mut diagnostics = bundle.diagnostics;
            diagnostics.extend(analysis.diagnostics);
            diagnostics = apply_policy(diagnostics, &policy, &ignores);
            sort_diagnostics(&mut diagnostics);
            let elapsed_ms = start.elapsed().as_millis();

            let rendered = match format {
                ValidateFormat::Text => lakeflow_sarif::render_text(&diagnostics, elapsed_ms),
                ValidateFormat::Json => render_json(&diagnostics, elapsed_ms)?,
                ValidateFormat::Sarif => render_sarif(&diagnostics, version)?,
                ValidateFormat::Markdown => render_markdown(&diagnostics, elapsed_ms),
            };
            print!("{rendered}");
            if !rendered.ends_with('\n') {
                println!();
            }

            if has_blocking(&diagnostics, fail_on.into()) {
                Ok(EXIT_POLICY_FAIL)
            } else {
                Ok(EXIT_OK)
            }
        }
        Command::Graph {
            path,
            target,
            format,
        } => {
            let bundle = load_and_validate_bundle(&BundleLoadOptions {
                path,
                target,
                var_overrides: BTreeMap::new(),
            })?;
            let policy = load_policy(&bundle.root_dir, None)?;
            let analysis = analyze_workspace_pipelines_with_policy(
                &bundle.root_dir,
                bundle.plan.as_ref(),
                &policy.expectations,
            );
            let rendered = match format {
                GraphFormat::Mermaid => render_mermaid(&analysis.graph),
                GraphFormat::Dot => render_dot(&analysis.graph),
                GraphFormat::Json => render_graph_json(&analysis.graph)?,
            };
            print!("{rendered}");
            if !rendered.ends_with('\n') {
                println!();
            }
            Ok(EXIT_OK)
        }
        Command::Test {
            path,
            fixtures,
            target,
            format,
            fail_on,
        } => {
            let start = Instant::now();
            let bundle = load_and_validate_bundle(&BundleLoadOptions {
                path: path.clone(),
                target,
                var_overrides: BTreeMap::new(),
            })?;
            let policy = load_policy(&bundle.root_dir, None)?;
            let analysis = analyze_workspace_pipelines_with_policy(
                &bundle.root_dir,
                bundle.plan.as_ref(),
                &policy.expectations,
            );
            let fixtures_path = if fixtures.is_absolute() {
                fixtures
            } else {
                bundle.root_dir.join(fixtures)
            };
            let report = run_dry_run(&analysis, &fixtures_path).await?;
            let elapsed_ms = start.elapsed().as_millis();

            let rendered = match format {
                TestFormat::Text => render_test_text(&report, elapsed_ms),
                TestFormat::Json => render_test_json(&report)?,
                TestFormat::Sarif => render_sarif(&report.diagnostics, version)?,
            };
            print!("{rendered}");
            if !rendered.ends_with('\n') {
                println!();
            }

            if has_blocking(&report.diagnostics, fail_on.into()) {
                Ok(EXIT_POLICY_FAIL)
            } else {
                Ok(EXIT_OK)
            }
        }
        Command::Plan {
            path,
            target,
            compare,
            format,
            vars,
        } => {
            let var_overrides = parse_var_overrides(&vars)?;
            let bundle = load_and_validate_bundle(&BundleLoadOptions {
                path: path.clone(),
                target,
                var_overrides: var_overrides.clone(),
            })?;
            let Some(plan) = bundle.plan else {
                let text = lakeflow_sarif::render_text(&bundle.diagnostics, 0);
                print!("{text}");
                return Ok(EXIT_POLICY_FAIL);
            };

            if let Some(compare_target) = compare {
                let right_bundle = load_and_validate_bundle(&BundleLoadOptions {
                    path,
                    target: Some(compare_target),
                    var_overrides,
                })?;
                let Some(right_plan) = right_bundle.plan else {
                    let text = lakeflow_sarif::render_text(&right_bundle.diagnostics, 0);
                    print!("{text}");
                    return Ok(EXIT_POLICY_FAIL);
                };
                let diff = diff_bundle_plans(&plan, &right_plan);
                match format {
                    PlanFormat::Json => println!("{}", serde_json::to_string_pretty(&diff)?),
                    PlanFormat::Text => print_plan_diff_text(&diff),
                }
                if has_blocking(&bundle.diagnostics, FailOn::Error)
                    || has_blocking(&right_bundle.diagnostics, FailOn::Error)
                {
                    return Ok(EXIT_POLICY_FAIL);
                }
                return Ok(EXIT_OK);
            }

            match format {
                PlanFormat::Json => {
                    println!("{}", serde_json::to_string_pretty(&plan)?);
                }
                PlanFormat::Text => {
                    println!("Bundle: {}", plan.bundle_name);
                    if let Some(ref t) = plan.target {
                        println!(
                            "Target: {} (mode: {})",
                            t.name,
                            t.mode.as_deref().unwrap_or("unspecified")
                        );
                    }
                    println!("Included files ({}):", plan.included_files.len());
                    for f in &plan.included_files {
                        println!("  - {f}");
                    }
                    println!("Variables ({}):", plan.variables.len());
                    for (k, v) in &plan.variables {
                        println!("  - {k} = {v}");
                    }
                    println!("Pipelines ({}):", plan.pipelines.len());
                    for p in &plan.pipelines {
                        println!(
                            "  - {} [{}] (catalog={}, schema={}, libs={})",
                            p.key,
                            p.name,
                            p.catalog.as_deref().unwrap_or("-"),
                            p.target_schema.as_deref().unwrap_or("-"),
                            p.libraries.len()
                        );
                    }
                    println!("Jobs ({}):", plan.jobs.len());
                    for j in &plan.jobs {
                        println!(
                            "  - {} [{}] (tasks={}, cron={})",
                            j.key,
                            j.name,
                            j.tasks.len(),
                            j.schedule_cron.as_deref().unwrap_or("-")
                        );
                    }
                }
            }
            if has_blocking(&bundle.diagnostics, FailOn::Error) {
                Ok(EXIT_POLICY_FAIL)
            } else {
                Ok(EXIT_OK)
            }
        }
        Command::Init { out } => {
            let created = init::scaffold_pipeline(&out)?;
            println!(
                "Scaffolded lakeflow-local medallion project in {}:",
                out.display()
            );
            for rel in created {
                println!("  + {rel}");
            }
            Ok(EXIT_OK)
        }
        Command::Lsp => {
            lsp::run_lsp_stdio()?;
            Ok(EXIT_OK)
        }
    }
}

fn print_plan_diff_text(diff: &PlanDiff) {
    println!(
        "Plan Diff: {} ({} -> {})",
        diff.bundle_name, diff.left_target, diff.right_target
    );
    if diff.variable_changes.is_empty()
        && diff.pipeline_changes.is_empty()
        && diff.job_changes.is_empty()
    {
        println!("No differences.");
        return;
    }
    if !diff.variable_changes.is_empty() {
        println!("Variables:");
        for c in &diff.variable_changes {
            println!("  ~ {}: {} -> {}", c.field, c.left, c.right);
        }
    }
    if !diff.pipeline_changes.is_empty() {
        println!("Pipelines:");
        for p in &diff.pipeline_changes {
            println!("  [{}] {}", p.status, p.key);
            for c in &p.changes {
                println!("      ~ {}: {} -> {}", c.field, c.left, c.right);
            }
        }
    }
    if !diff.job_changes.is_empty() {
        println!("Jobs:");
        for j in &diff.job_changes {
            println!("  [{}] {}", j.status, j.key);
            for c in &j.changes {
                println!("      ~ {}: {} -> {}", c.field, c.left, c.right);
            }
        }
    }
}

fn parse_var_overrides(entries: &[String]) -> Result<BTreeMap<String, String>, String> {
    let mut map = BTreeMap::new();
    for entry in entries {
        let Some((k, v)) = entry.split_once('=') else {
            return Err(format!("invalid --var '{entry}'; expected KEY=VALUE"));
        };
        map.insert(k.trim().to_string(), v.to_string());
    }
    Ok(map)
}
