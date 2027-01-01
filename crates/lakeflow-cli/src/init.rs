//! Project scaffolding for `lakeflow-local init`.

use std::path::Path;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum InitError {
    #[error("failed to create scaffold file {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
}

/// Scaffolds a realistic, passing medallion Bronze -> Silver -> Gold Lakeflow pipeline
/// with `databricks.yml`, SQL + Pipe Syntax, Python `@dp` Auto-CDC, CSV/JSON fixtures,
/// and a passing GitHub Actions CI workflow.
pub fn scaffold_pipeline(out_dir: &Path) -> Result<Vec<String>, InitError> {
    let files: &[(&str, &str)] = &[
        (
            "databricks.yml",
            r#"bundle:
  name: lakeflow_medallion_demo

variables:
  catalog:
    default: main
  schema:
    default: orders_dev

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://example.cloud.databricks.com
  prod:
    mode: production
    workspace:
      host: https://example.cloud.databricks.com
    variables:
      schema: orders_prod
    resources:
      pipelines:
        medallion_orders:
          development: false

resources:
  pipelines:
    medallion_orders:
      name: "[${bundle.target}] medallion_orders"
      catalog: ${var.catalog}
      schema: ${var.schema}
      edition: ADVANCED
      channel: CURRENT
      development: true
      libraries:
        - file:
            path: src/orders_medallion.sql
        - file:
            path: src/customers_cdc.py
  jobs:
    run_medallion_orders:
      name: "[${bundle.target}] run_medallion_orders"
      schedule:
        quartz_cron_expression: "0 0 * * * ?"
        timezone_id: UTC
      tasks:
        - task_key: refresh_pipeline
          pipeline_task:
            pipeline_id: ${resources.pipelines.medallion_orders.name}
"#,
        ),
        (
            "src/orders_medallion.sql",
            r#"-- Bronze ingestion
CREATE OR REFRESH STREAMING TABLE bronze_orders
TBLPROPERTIES ('layer' = 'bronze')
AS
SELECT order_id, customer_id, amount, status
FROM catalog.raw.raw_orders;

-- Silver cleansing using Databricks Pipe Syntax (|>)
CREATE OR REFRESH MATERIALIZED VIEW silver_orders (
  CONSTRAINT valid_order_id EXPECT (order_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT positive_amount EXPECT (amount > 0) ON VIOLATION DROP ROW
)
TBLPROPERTIES ('layer' = 'silver')
AS
FROM LIVE.bronze_orders
|> WHERE status IN ('PAID', 'SHIPPED')
|> SELECT order_id, customer_id, amount, status;

-- Gold revenue summary
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_revenue (
  CONSTRAINT non_negative_revenue EXPECT (total_revenue >= 0) ON VIOLATION FAIL UPDATE
)
TBLPROPERTIES ('layer' = 'gold')
AS
SELECT customer_id, SUM(amount) AS total_revenue
FROM LIVE.silver_orders
GROUP BY customer_id;
"#,
        ),
        (
            "src/customers_cdc.py",
            r#"from pyspark import pipelines as dp


@dp.table(name="bronze_customers", table_properties={"layer": "bronze"})
def bronze_customers():
    return spark.readStream.table("catalog.raw.customers")


dp.create_streaming_table(
    name="dim_customers",
    table_properties={"layer": "silver", "pii": "true"},
)

dp.create_auto_cdc_flow(
    target="dim_customers",
    source="bronze_customers",
    keys=["customer_id"],
    sequence_by="updated_at",
    stored_as_scd_type=2,
)
"#,
        ),
        (
            "fixtures/raw_orders.csv",
            "order_id,customer_id,amount,status\n101,1,42.50,PAID\n102,1,19.99,SHIPPED\n103,2,120.00,PAID\n",
        ),
        (
            "fixtures/bronze_customers.jsonl",
            "{\"customer_id\": 1, \"region\": \"us-east\", \"updated_at\": \"2026-01-01T00:00:00Z\"}\n{\"customer_id\": 2, \"region\": \"eu-west\", \"updated_at\": \"2026-01-02T00:00:00Z\"}\n",
        ),
        (
            ".github/workflows/lakeflow-ci.yml",
            r#"name: Lakeflow Validation

on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read
  security-events: write

jobs:
  validate:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v7
      - name: Run lakeflow-local validation (SARIF)
        uses: david-engelmann/lakeflow-local@v0.2.0
        with:
          path: .
          target: prod
          fail-on: error
          sarif-file: results.sarif
      - name: Upload SARIF to GitHub Code Scanning
        if: always()
        uses: github/codeql-action/upload-sarif@v3
        with:
          sarif_file: results.sarif
"#,
        ),
    ];

    let mut created = Vec::with_capacity(files.len());
    for (rel, content) in files {
        let full = out_dir.join(rel);
        if let Some(parent) = full.parent() {
            std::fs::create_dir_all(parent).map_err(|source| InitError::Io {
                path: parent.display().to_string(),
                source,
            })?;
        }
        std::fs::write(&full, content).map_err(|source| InitError::Io {
            path: full.display().to_string(),
            source,
        })?;
        created.push((*rel).to_string());
    }

    Ok(created)
}
