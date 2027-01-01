//! Offline local DataFusion and Delta Lake (`delta-rs`) dry-run executor and
//! expectation evaluator for `lakeflow-local`.

use arrow::array::{Array, Int64Array};
use datafusion::datasource::MemTable;
use datafusion::prelude::{CsvReadOptions, JsonReadOptions, ParquetReadOptions, SessionContext};
use lakeflow_bundle::{Diagnostic, Severity, normalize_path, sort_diagnostics};
use lakeflow_dag::sql_parser::normalize_for_sql_check;
use lakeflow_dag::{AnalysisResult, AutoCdcFlow, Dataset, ExpectationAction};
use pipesql_core::{CompileOptions, Dialect, PipeDialect};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use thiserror::Error;
use url::Url;
use walkdir::WalkDir;

/// Error raised during local dry-run fixture loading or DataFusion execution.
#[derive(Debug, Error)]
pub enum ExecError {
    #[error("fixtures directory does not exist: {0}")]
    MissingFixturesDir(String),

    #[error("DataFusion execution error: {0}")]
    DataFusion(#[from] datafusion::error::DataFusionError),

    #[error("Delta Lake error: {0}")]
    Delta(#[from] deltalake_core::DeltaTableError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// Expectation violation counts measured for a single dataset constraint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpectationMetric {
    pub name: String,
    pub expression: String,
    pub action: String,
    pub total_rows: u64,
    pub passed_rows: u64,
    pub failed_rows: u64,
}

/// Dry-run execution summary for one pipeline dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetDryRun {
    pub dataset: String,
    pub source: String,
    pub input_rows: u64,
    pub output_rows: u64,
    pub expectations: Vec<ExpectationMetric>,
}

/// Aggregated result of running `lakeflow-local test`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DryRunReport {
    pub loaded_fixtures: Vec<String>,
    pub datasets: Vec<DatasetDryRun>,
    pub diagnostics: Vec<Diagnostic>,
}

/// Runs an offline DataFusion + `delta-rs` dry-run over `fixtures_dir`.
pub async fn run_dry_run(
    analysis: &AnalysisResult,
    fixtures_dir: &Path,
) -> Result<DryRunReport, ExecError> {
    if !fixtures_dir.exists() {
        return Err(ExecError::MissingFixturesDir(normalize_path(
            &fixtures_dir.display().to_string(),
        )));
    }

    let ctx = SessionContext::new();
    let mut loaded_fixtures = Vec::new();
    let mut available_tables = BTreeSet::new();
    register_fixtures(
        &ctx,
        fixtures_dir,
        &mut loaded_fixtures,
        &mut available_tables,
    )
    .await?;
    loaded_fixtures.sort();

    // Register fixtures inside any 3-part Unity Catalog reference referenced by SQL queries
    // when a flat fixture matches the table leaf name (e.g. `catalog.raw.raw_orders` -> `raw_orders.csv`).
    register_uc_aliases(&ctx, analysis, &available_tables).await;

    let mut ds_by_name: BTreeMap<String, &Dataset> = BTreeMap::new();
    for ds in &analysis.datasets {
        match ds_by_name.get(&ds.normalized_name) {
            Some(existing) if !existing.is_target_shell && ds.is_target_shell => {}
            _ => {
                ds_by_name.insert(ds.normalized_name.clone(), ds);
            }
        }
    }

    let mut cdc_by_target: BTreeMap<String, &AutoCdcFlow> = BTreeMap::new();
    for flow in &analysis.auto_cdc_flows {
        cdc_by_target
            .entry(flow.normalized_target.clone())
            .or_insert(flow);
    }

    let mut diagnostics = Vec::new();
    let mut dataset_reports = Vec::new();

    for norm_name in &analysis.graph.topological_order {
        let Some(ds) = ds_by_name.get(norm_name).copied() else {
            continue;
        };

        let mut source_label = String::new();
        let mut current_batches = None;
        let mut explicit_input_rows: Option<u64> = None;

        // Simulate Auto-CDC SCD Type 1 / SCD Type 2 in DataFusion when source fixture is registered.
        if let Some(flow) = cdc_by_target.get(norm_name).copied()
            && let Some(ref src_norm) = flow.normalized_source
            && available_tables.contains(src_norm)
            && !flow.keys.is_empty()
            && let Some(ref seq_col) = flow.sequence_by
            && let Ok(src_provider) = ctx.table_provider(src_norm.as_str()).await
        {
            let cols: Vec<String> = src_provider
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .filter(|name| name != "__lf_rn")
                .collect();

            if !cols.is_empty() {
                let col_list = cols
                    .iter()
                    .map(|c| quote_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let key_list = flow
                    .keys
                    .iter()
                    .map(|k| quote_ident(k.trim()))
                    .collect::<Vec<_>>()
                    .join(", ");
                let seq_ident = quote_ident(seq_col.trim());
                let src_ident = quote_ident(src_norm);

                let scd_type = flow
                    .stored_as_scd_type
                    .as_deref()
                    .map(|s| s.trim().trim_matches(|c| c == '"' || c == '\''))
                    .unwrap_or("1");
                let (cdc_sql, label) = if scd_type == "2" {
                    (
                        format!(
                            "SELECT {col_list}, {seq_ident} AS \"__START_AT\", \
                             LEAD({seq_ident}) OVER (PARTITION BY {key_list} ORDER BY {seq_ident} ASC) AS \"__END_AT\" \
                             FROM {src_ident}"
                        ),
                        "auto_cdc_scd2".to_string(),
                    )
                } else {
                    (
                        format!(
                            "SELECT {col_list} FROM (\
                                SELECT {col_list}, \
                                ROW_NUMBER() OVER (PARTITION BY {key_list} ORDER BY {seq_ident} DESC) AS __lf_rn \
                                FROM {src_ident}\
                             ) AS __lf_cdc WHERE __lf_rn = 1"
                        ),
                        "auto_cdc_scd1".to_string(),
                    )
                };

                if let Ok(src_df) = ctx.sql(&format!("SELECT * FROM {src_ident}")).await
                    && let Ok(src_batches) = src_df.collect().await
                {
                    explicit_input_rows = Some(count_rows(&src_batches));
                }

                match ctx.sql(&cdc_sql).await {
                    Ok(df) => match df.collect().await {
                        Ok(batches) => {
                            source_label = label;
                            current_batches = Some(batches);
                        }
                        Err(err) => {
                            diagnostics.push(
                                Diagnostic::new(
                                    "LF213",
                                    Severity::Error,
                                    format!(
                                        "Auto-CDC dry-run execution failed for '{}': {err}",
                                        ds.name
                                    ),
                                )
                                .with_location(flow.location.clone()),
                            );
                        }
                    },
                    Err(err) => {
                        diagnostics.push(
                            Diagnostic::new(
                                "LF213",
                                Severity::Error,
                                format!("Auto-CDC dry-run plan failed for '{}': {err}", ds.name),
                            )
                            .with_location(flow.location.clone()),
                        );
                    }
                }
            }
        }

        // Prefer executing SQL query when all referenced tables are registered.
        if current_batches.is_none()
            && let Some(ref raw_sql) = ds.query_sql
        {
            let compiled_sql = if ds.is_pipe_sql {
                let normalized = normalize_for_sql_check(raw_sql);
                match pipesql_core::compile(
                    &normalized,
                    &CompileOptions {
                        dialect: Dialect::DataFusion,
                        source_dialect: PipeDialect::Databricks,
                        pretty: false,
                    },
                ) {
                    Ok(sql) => Some(sql),
                    Err(err) => {
                        diagnostics.push(
                            Diagnostic::new(
                                "LF213",
                                Severity::Error,
                                format!("Pipe SQL lowering failed for '{}': {err}", ds.name),
                            )
                            .with_location(ds.location.clone()),
                        );
                        None
                    }
                }
            } else {
                Some(normalize_for_sql_check(raw_sql))
            };

            if let Some(sql) = compiled_sql {
                match ctx.sql(&sql).await {
                    Ok(df) => match df.collect().await {
                        Ok(batches) => {
                            source_label = if ds.is_pipe_sql {
                                "pipe_sql".to_string()
                            } else {
                                "sql".to_string()
                            };
                            current_batches = Some(batches);
                        }
                        Err(err) => {
                            if !available_tables.contains(&ds.normalized_name) {
                                diagnostics.push(
                                    Diagnostic::new(
                                        "LF213",
                                        Severity::Error,
                                        format!(
                                            "Dry-run SQL execution failed for '{}': {err}",
                                            ds.name
                                        ),
                                    )
                                    .with_location(ds.location.clone()),
                                );
                            }
                        }
                    },
                    Err(err) => {
                        // Fall back to direct fixture named after the dataset if available.
                        if !available_tables.contains(&ds.normalized_name) {
                            let msg = err.to_string();
                            // If a referenced external table simply has no fixture yet, emit a note instead of crashing.
                            if msg.contains("not found") {
                                diagnostics.push(
                                    Diagnostic::new(
                                        "LF213",
                                        Severity::Note,
                                        format!(
                                            "Skipped dry-run for '{}' because upstream fixture is unavailable ({msg})",
                                            ds.name
                                        ),
                                    )
                                    .with_location(ds.location.clone()),
                                );
                            } else {
                                diagnostics.push(
                                    Diagnostic::new(
                                        "LF213",
                                        Severity::Error,
                                        format!("Dry-run SQL plan failed for '{}': {msg}", ds.name),
                                    )
                                    .with_location(ds.location.clone()),
                                );
                            }
                        }
                    }
                }
            }
        }

        // Fall back to fixture registered directly under this dataset's name.
        if current_batches.is_none() && available_tables.contains(&ds.normalized_name) {
            let sql = format!("SELECT * FROM {}", quote_ident(&ds.normalized_name));
            if let Ok(df) = ctx.sql(&sql).await
                && let Ok(batches) = df.collect().await
            {
                source_label = "fixture".to_string();
                current_batches = Some(batches);
            }
        }

        let Some(mut batches) = current_batches else {
            continue;
        };

        let input_rows = explicit_input_rows.unwrap_or_else(|| count_rows(&batches));
        let schema = batches
            .first()
            .map(|b| b.schema())
            .unwrap_or_else(|| Arc::new(arrow::datatypes::Schema::empty()));

        // Register batches as the dataset table so downstream stages & expectations can query it.
        let _ = ctx.deregister_table(&ds.normalized_name);
        let mem = MemTable::try_new(schema.clone(), vec![batches.clone()])?;
        ctx.register_table(&ds.normalized_name, Arc::new(mem))?;

        let mut metrics = Vec::new();
        for exp in &ds.expectations {
            let temp_name = "__lf_eval";
            let _ = ctx.deregister_table(temp_name);
            let cur_schema = batches
                .first()
                .map(|b| b.schema())
                .unwrap_or_else(|| schema.clone());
            let cur_mem = MemTable::try_new(cur_schema, vec![batches.clone()])?;
            ctx.register_table(temp_name, Arc::new(cur_mem))?;

            let eval_sql = format!(
                "SELECT \
                    CAST(COUNT(*) AS BIGINT) AS total_rows, \
                    CAST(COALESCE(SUM(CASE WHEN ({expr}) THEN 1 ELSE 0 END), 0) AS BIGINT) AS passed_rows, \
                    CAST(COALESCE(SUM(CASE WHEN NOT ({expr}) OR ({expr}) IS NULL THEN 1 ELSE 0 END), 0) AS BIGINT) AS failed_rows \
                 FROM {temp_name}",
                expr = exp.expression
            );

            let (total_rows, passed_rows, failed_rows) = match ctx.sql(&eval_sql).await {
                Ok(df) => match df.collect().await {
                    Ok(res) => extract_counts(&res),
                    Err(err) => {
                        diagnostics.push(
                            Diagnostic::new(
                                "LF213",
                                Severity::Error,
                                format!(
                                    "Failed evaluating expectation '{}' on '{}': {err}",
                                    exp.name, ds.name
                                ),
                            )
                            .with_location(exp.location.clone()),
                        );
                        continue;
                    }
                },
                Err(err) => {
                    diagnostics.push(
                        Diagnostic::new(
                            "LF213",
                            Severity::Error,
                            format!(
                                "Failed planning expectation '{}' on '{}': {err}",
                                exp.name, ds.name
                            ),
                        )
                        .with_location(exp.location.clone()),
                    );
                    continue;
                }
            };

            metrics.push(ExpectationMetric {
                name: exp.name.clone(),
                expression: exp.expression.clone(),
                action: exp.action.as_label().to_string(),
                total_rows,
                passed_rows,
                failed_rows,
            });

            if failed_rows > 0 {
                let (rule_id, severity, verb) = match exp.action {
                    ExpectationAction::Fail => ("LF210", Severity::Error, "failed update"),
                    ExpectationAction::Drop => ("LF211", Severity::Warning, "dropped"),
                    ExpectationAction::Warn => ("LF212", Severity::Note, "retained with warning"),
                };
                diagnostics.push(
                    Diagnostic::new(
                        rule_id,
                        severity,
                        format!(
                            "Expectation '{}' ({}) on '{}': {failed_rows}/{total_rows} row(s) violated `{}` ({verb})",
                            exp.name,
                            exp.action.as_label(),
                            ds.name,
                            exp.expression
                        ),
                    )
                    .with_location(exp.location.clone()),
                );
            }

            // Apply `expect_or_drop` filtering so downstream tables observe surviving rows.
            if exp.action == ExpectationAction::Drop && failed_rows > 0 {
                let filter_sql = format!("SELECT * FROM {temp_name} WHERE ({})", exp.expression);
                if let Ok(df) = ctx.sql(&filter_sql).await
                    && let Ok(filtered) = df.collect().await
                {
                    batches = filtered;
                }
            }
        }
        let _ = ctx.deregister_table("__lf_eval");

        // Update registered table with post-drop rows for downstream datasets.
        let output_rows = count_rows(&batches);
        let final_schema = batches.first().map(|b| b.schema()).unwrap_or(schema);
        let _ = ctx.deregister_table(&ds.normalized_name);
        let final_mem = MemTable::try_new(final_schema, vec![batches])?;
        ctx.register_table(&ds.normalized_name, Arc::new(final_mem))?;
        available_tables.insert(ds.normalized_name.clone());

        dataset_reports.push(DatasetDryRun {
            dataset: ds.normalized_name.clone(),
            source: source_label,
            input_rows,
            output_rows,
            expectations: metrics,
        });
    }

    sort_diagnostics(&mut diagnostics);

    Ok(DryRunReport {
        loaded_fixtures,
        datasets: dataset_reports,
        diagnostics,
    })
}

async fn register_fixtures(
    ctx: &SessionContext,
    fixtures_dir: &Path,
    loaded: &mut Vec<String>,
    available_tables: &mut BTreeSet<String>,
) -> Result<(), ExecError> {
    for entry in WalkDir::new(fixtures_dir)
        .follow_links(false)
        .into_iter()
        .filter_entry(|e| {
            let p = e.path();
            if p != fixtures_dir
                && let Some(parent) = p.parent()
                && parent.join("_delta_log").is_dir()
            {
                return false;
            }
            e.file_name() != "_delta_log"
        })
        .filter_map(Result::ok)
    {
        let path = entry.path();
        if path.is_dir() && path.join("_delta_log").is_dir() {
            let table_name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("delta_table")
                .to_ascii_lowercase();
            let abs = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
            let Ok(url) = Url::from_directory_path(&abs) else {
                continue;
            };
            let table = deltalake_core::open_table(url).await?;
            table.update_datafusion_session(&ctx.state())?;
            let provider = table.table_provider().build().await?;
            let _ = ctx.deregister_table(&table_name);
            ctx.register_table(&table_name, Arc::new(provider))?;
            available_tables.insert(table_name.clone());
            loaded.push(format!("{table_name} (delta)"));
            continue;
        }

        if !path.is_file() {
            continue;
        }
        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .map(str::to_ascii_lowercase)
            .unwrap_or_default();
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let table_name = stem.to_ascii_lowercase();
        let path_str = path.to_string_lossy().into_owned();

        match ext.as_str() {
            "parquet" => {
                ctx.register_parquet(&table_name, &path_str, ParquetReadOptions::default())
                    .await?;
                available_tables.insert(table_name.clone());
                loaded.push(format!("{table_name} (parquet)"));
            }
            "csv" => {
                ctx.register_csv(
                    &table_name,
                    &path_str,
                    CsvReadOptions::new().has_header(true),
                )
                .await?;
                available_tables.insert(table_name.clone());
                loaded.push(format!("{table_name} (csv)"));
            }
            "json" | "jsonl" | "ndjson" => {
                let file_ext = format!(".{ext}");
                ctx.register_json(
                    &table_name,
                    &path_str,
                    JsonReadOptions::default().file_extension(&file_ext),
                )
                .await?;
                available_tables.insert(table_name.clone());
                loaded.push(format!("{table_name} (json)"));
            }
            _ => {}
        }
    }

    Ok(())
}

fn count_rows(batches: &[arrow::record_batch::RecordBatch]) -> u64 {
    batches.iter().map(|b| b.num_rows() as u64).sum()
}

fn extract_counts(batches: &[arrow::record_batch::RecordBatch]) -> (u64, u64, u64) {
    let Some(batch) = batches.first() else {
        return (0, 0, 0);
    };
    if batch.num_rows() == 0 || batch.num_columns() < 3 {
        return (0, 0, 0);
    }
    let read_i64 = |col: usize| -> u64 {
        batch
            .column(col)
            .as_any()
            .downcast_ref::<Int64Array>()
            .filter(|a| !a.is_null(0))
            .map(|a| a.value(0).max(0) as u64)
            .unwrap_or(0)
    };
    (read_i64(0), read_i64(1), read_i64(2))
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

async fn register_uc_aliases(
    ctx: &SessionContext,
    analysis: &AnalysisResult,
    available_tables: &BTreeSet<String>,
) {
    use datafusion::catalog::{MemoryCatalogProvider, MemorySchemaProvider};

    for ds in &analysis.datasets {
        for r in &ds.refs {
            if !r.is_external {
                continue;
            }
            let parts: Vec<&str> = r
                .normalized_name
                .split('.')
                .filter(|p| !p.is_empty())
                .collect();
            if parts.len() != 3 {
                continue;
            }
            let (cat_name, schema_name, tbl_name) = (parts[0], parts[1], parts[2]);
            if !available_tables.contains(tbl_name) {
                continue;
            }
            let Ok(provider) = ctx.table_provider(tbl_name).await else {
                continue;
            };
            let catalog = match ctx.catalog(cat_name) {
                Some(c) => c,
                None => {
                    let mem_cat = Arc::new(MemoryCatalogProvider::new());
                    let _ = ctx.register_catalog(cat_name, mem_cat.clone());
                    mem_cat
                }
            };
            let schema = match catalog.schema(schema_name) {
                Some(s) => s,
                None => {
                    let mem_schema = Arc::new(MemorySchemaProvider::new());
                    let _ = catalog.register_schema(schema_name, mem_schema.clone());
                    mem_schema
                }
            };
            let _ = schema.register_table(tbl_name.to_string(), provider);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use arrow::array::Float64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use deltalake_core::protocol::SaveMode;
    use lakeflow_dag::{analyze_parsed_files, parse_sql_pipeline};
    use tempfile::TempDir;

    #[tokio::test]
    async fn evaluates_expectations_over_csv_and_delta_fixtures() {
        let tmp = TempDir::new().unwrap();
        let fixtures = tmp.path().join("fixtures");
        std::fs::create_dir_all(&fixtures).unwrap();

        // Write CSV fixture with one negative amount and one valid row.
        std::fs::write(
            fixtures.join("raw_orders.csv"),
            "order_id,amount,status\n1,50.0,OK\n2,-10.0,OK\n3,200.0,BAD\n",
        )
        .unwrap();

        // Write a real local Delta table fixture via deltalake-core.
        let delta_dir = fixtures.join("raw_customers");
        std::fs::create_dir_all(&delta_dir).unwrap();
        let delta_url = Url::from_directory_path(&delta_dir).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("customer_id", DataType::Int64, false),
            Field::new("score", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Float64Array::from(vec![10.0, 25.0])),
            ],
        )
        .unwrap();
        let _ = deltalake_core::DeltaTable::try_from_url(delta_url)
            .await
            .unwrap()
            .write(vec![batch])
            .with_save_mode(SaveMode::Overwrite)
            .await
            .unwrap();

        let sql = r#"
CREATE OR REFRESH STREAMING TABLE bronze_orders AS
SELECT order_id, amount, status FROM raw_orders;

CREATE OR REFRESH MATERIALIZED VIEW silver_orders (
  CONSTRAINT positive_amount EXPECT (amount > 0) ON VIOLATION DROP ROW,
  CONSTRAINT warn_status EXPECT (status = 'OK')
) AS
FROM LIVE.bronze_orders
|> SELECT order_id, amount, status;

CREATE OR REFRESH MATERIALIZED VIEW gold_customers (
  CONSTRAINT positive_score EXPECT (score > 0) ON VIOLATION FAIL UPDATE
) AS
SELECT customer_id, score FROM raw_customers;
"#;
        let parsed = parse_sql_pipeline("orders.sql", sql);
        let analysis = analyze_parsed_files(&[parsed]);
        let report = run_dry_run(&analysis, &fixtures).await.unwrap();

        assert_eq!(report.loaded_fixtures.len(), 2);
        let silver = report
            .datasets
            .iter()
            .find(|d| d.dataset == "silver_orders")
            .unwrap();
        assert_eq!(silver.input_rows, 3);
        assert_eq!(silver.output_rows, 2);
        assert_eq!(silver.expectations[0].failed_rows, 1); // dropped negative amount
        assert_eq!(silver.expectations[1].failed_rows, 1); // warned BAD status

        let gold = report
            .datasets
            .iter()
            .find(|d| d.dataset == "gold_customers")
            .unwrap();
        assert_eq!(gold.input_rows, 2);
        assert_eq!(gold.expectations[0].failed_rows, 0);

        let ids: BTreeSet<&str> = report
            .diagnostics
            .iter()
            .map(|d| d.rule_id.as_str())
            .collect();
        assert!(
            ids.contains("LF211"),
            "expected LF211 drop warning in {ids:?}"
        );
        assert!(ids.contains("LF212"), "expected LF212 warn note in {ids:?}");
        assert!(
            !ids.contains("LF210"),
            "did not expect LF210 fail error in {ids:?}"
        );
    }

    #[tokio::test]
    async fn simulates_auto_cdc_scd1_and_scd2_in_datafusion() {
        let tmp = TempDir::new().unwrap();
        let fixtures = tmp.path().join("fixtures");
        std::fs::create_dir_all(&fixtures).unwrap();

        std::fs::write(
            fixtures.join("raw_events.csv"),
            "user_id,tier,updated_at\n1,free,2026-01-01\n1,pro,2026-01-10\n2,free,2026-01-05\n",
        )
        .unwrap();

        let sql = r#"
CREATE OR REFRESH STREAMING TABLE bronze_users AS
SELECT user_id, tier, updated_at FROM raw_events;

CREATE OR REFRESH STREAMING TABLE dim_users_scd1;
APPLY CHANGES INTO LIVE.dim_users_scd1
FROM STREAM(LIVE.bronze_users)
KEYS (user_id)
SEQUENCE BY updated_at
STORED AS SCD TYPE 1;

CREATE OR REFRESH STREAMING TABLE dim_users_scd2;
APPLY CHANGES INTO LIVE.dim_users_scd2
FROM STREAM(LIVE.bronze_users)
KEYS (user_id)
SEQUENCE BY updated_at
STORED AS SCD TYPE 2;

CREATE OR REFRESH MATERIALIZED VIEW gold_active_users (
  CONSTRAINT valid_user EXPECT (user_id IS NOT NULL) ON VIOLATION FAIL UPDATE
) AS
SELECT user_id, tier FROM LIVE.dim_users_scd2 WHERE "__END_AT" IS NULL;
"#;
        let parsed = parse_sql_pipeline("cdc.sql", sql);
        let analysis = analyze_parsed_files(&[parsed]);
        let report = run_dry_run(&analysis, &fixtures).await.unwrap();

        let scd1 = report
            .datasets
            .iter()
            .find(|d| d.dataset == "dim_users_scd1")
            .unwrap();
        assert_eq!(scd1.source, "auto_cdc_scd1");
        assert_eq!(scd1.input_rows, 3);
        assert_eq!(scd1.output_rows, 2);

        let scd2 = report
            .datasets
            .iter()
            .find(|d| d.dataset == "dim_users_scd2")
            .unwrap();
        assert_eq!(scd2.source, "auto_cdc_scd2");
        assert_eq!(scd2.input_rows, 3);
        assert_eq!(scd2.output_rows, 3);

        let gold = report
            .datasets
            .iter()
            .find(|d| d.dataset == "gold_active_users")
            .unwrap();
        assert_eq!(gold.output_rows, 2);
        assert_eq!(gold.expectations[0].failed_rows, 0);
        assert!(
            report.diagnostics.is_empty(),
            "diags: {:?}",
            report.diagnostics
        );
    }
}
