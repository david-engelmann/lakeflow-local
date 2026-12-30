# AGENTS.md — lakeflow-local

`lakeflow-local` is an offline Databricks Asset Bundles (`databricks.yml`) & Lakeflow / DLT DAG, expectation, and Auto-CDC validator with local DataFusion dry-run execution and SARIF 2.1.0 diagnostics for PR CI.

## Workspace Layout
- `crates/lakeflow-bundle`: `databricks.yml` Asset Bundle parser, `${var.*}` interpolation, `include` merging, target overrides, and schema/resource validator (catching missing paths, unresolved variables, invalid cron/triggers, insecure hardcoded secrets!).
- `crates/lakeflow-dag`: SQL (`CREATE OR REFRESH STREAMING TABLE / MATERIALIZED VIEW`, `LIVE.*`, `APPLY CHANGES INTO`) & Python (`@dlt.table`, `@dlt.view`, `@dlt.expect*`, `dlt.read*`, `create_auto_cdc_flow`, `@dp.*`) pipeline parser, DAG builder, cycle/orphan/duplicate-table/expectation-policy/Auto-CDC validator, and `pipesql-core` SQL check.
- `crates/lakeflow-exec`: Offline local DataFusion + `delta-rs` dry-run & expectation evaluator (`expect`, `expect_or_drop`, `expect_or_fail`, `expect_all`) over Parquet/CSV/JSON/Delta fixtures.
- `crates/lakeflow-sarif`: SARIF 2.1.0, JSON, Markdown, and Mermaid DAG emitters with secret-scrubbed output paths and GitHub PR annotation support.
- `crates/lakeflow-cli`: `lakeflow-local` CLI (`validate`, `graph`, `test`, `plan`, `init`).
