# Examples

These two self-contained examples run 100% offline with zero cloud credentials.

## 1. Passing Medallion Pipeline (`examples/valid-medallion`)

Demonstrates a clean Asset Bundle (`databricks.yml`), SQL + Databricks Pipe Syntax (`|>`), modern Python `@dp` Auto-CDC (`SCD Type 2`), and CSV/JSONL fixtures (`test` evaluates `dim_customers (auto_cdc_scd2)` in DataFusion alongside SQL/Pipe expectations):

```bash
# Returns exit code 0
lakeflow-local validate --path examples/valid-medallion --target prod --format text --fail-on warning
lakeflow-local validate --path examples/valid-medallion --target prod --config .lakeflow.toml --format sarif --fail-on warning
lakeflow-local graph --path examples/valid-medallion --format mermaid
lakeflow-local plan --path examples/valid-medallion --target prod --format json
lakeflow-local plan --path examples/valid-medallion --target dev --compare prod --format text
lakeflow-local test --path examples/valid-medallion --fixtures fixtures --format text --fail-on error
lakeflow-local lsp
```

## 2. Broken PR Demo (`examples/broken-medallion`)

Demonstrates catching real-world PR failures in milliseconds: unresolved `${var.missing_env}` (`LF005`), invalid 5-field cron (`LF009`), hardcoded `api_token` key (`LF010`), DAG cycle (`LF101`), missing upstream (`LF102`), contradictory expectations (`LF202`), Auto-CDC errors (`LF300`–`LF303`), unsupported Pipe SQL operator (`LF401`), and a dry-run `expect_or_fail` violation (`LF210`).

Note: `api_token` uses an intentionally harmless placeholder string that triggers the key-name credential heuristic without committing any real or secret-shaped token.

```bash
# Returns exit code 3 (policy/validation failure)
lakeflow-local validate --path examples/broken-medallion --format text --fail-on error
lakeflow-local validate --path examples/broken-medallion --format sarif --fail-on error
lakeflow-local validate --path examples/broken-medallion --format markdown --fail-on error
lakeflow-local test --path examples/broken-medallion --fixtures fixtures --format text --fail-on error
```
