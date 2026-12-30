# SPEC.md — lakeflow-local

## Goal
Validate Databricks Asset Bundles (`databricks.yml`) and Lakeflow Declarative Pipelines (DLT / `@dp` Python & SQL) offline in `<200ms` in PR CI — catching DAG cycles, missing upstream tables, broken Auto-CDC configs, invalid expectations, unresolved bundle variables, and hardcoded secrets — emitting **SARIF 2.1.0** natively for GitHub Code Scanning.

## CLI Subcommands (`lakeflow-local`)
- `validate [--path .] [--target dev|prod] [--format text|json|sarif|markdown] [--fail-on warning|error]`
- `graph [--path .] [--format mermaid|dot|json]`
- `test [--path .] [--fixtures fixtures/] [--format text|json|sarif]` — runs offline DataFusion dry-run + expectation violation counters (`expect`, `expect_or_drop`, `expect_or_fail`).
- `plan [--path .] [--target prod] [--format text|json]` — shows resolved Asset Bundle resources, interpolated vars, and diffable canonical plan JSON.
- `init [--out ./my-pipeline]` — scaffold realistic medallion Bronze -> Silver -> Gold Lakeflow pipeline + `databricks.yml` + fixtures + passing CI workflow.

## Rule Categories (Stable IDs)
- `LF001`–`LF099`: Asset Bundle schema, unresolved `${var.*}`, missing source files, hardcoded secrets (`dapi*`, AWS keys, tokens), invalid target overrides.
- `LF100`–`LF199`: Pipeline DAG cycles, missing upstream `LIVE.*` / `dlt.read()`, duplicate table/view names, unused orphaned tables.
- `LF200`–`LF299`: Expectation syntax, contradictory constraints, missing `expect_or_fail` on PII/gold tables (configurable policy).
- `LF300`–`LF399`: Auto-CDC (`APPLY CHANGES INTO` / `create_auto_cdc_flow`) missing `keys`, missing `sequence_by`, invalid `stored_as_scd_type`, missing target streaming table.
- `LF400`–`LF499`: Databricks SQL / Pipe Syntax validation via `pipesql-core`.

## Exit Codes
- `0`: Clean / no blocking findings · `1`: Runtime/IO error · `2`: Invalid CLI usage · `3`: Policy/validation failure (`--fail-on`)

## Out of Scope (v0.1.0)
- Live cloud cluster deployment, full PySpark DataFrame transformation execution, or replacing `databricks bundle deploy`.
