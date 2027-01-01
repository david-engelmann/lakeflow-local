# Changelog

All notable changes to `lakeflow-local` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2027-01-01

### Added
- **Policy engine & inline ignores (`lakeflow-bundle`):** `.lakeflow.toml` (`[rules]` `disable`, `severity_overrides`, `[expectations]` `require_fail_on_gold`, `gold_prefixes`, `gold_suffixes`, `pii_properties`), `--config <path>` flag on `validate`, and inline `-- lakeflow:ignore` / `# lakeflow:ignore` / `ignore-next-line` directives.
- **SQL projection column contract (`LF107`):** extracts explicit non-wildcard `SELECT` output columns (standard SQL and Pipe Syntax) and warns when expectations reference unknown columns.
- **Static Python loop expansion (`lakeflow-dag`):** expands module-level `for <var> in ["a", "b"]:` loops substituting `{var}` inside Python string literals (e.g., `f"bronze_{region}"`).
- **Auto-CDC dry-run simulation (`lakeflow-exec`):** executes SCD Type 1 (`ROW_NUMBER()` deduplication) and SCD Type 2 (`__START_AT` / `__END_AT` via `LEAD()`) in DataFusion during `lakeflow-local test`.
- **Target plan diffs (`plan --compare <target>`):** deterministic field-level diff across resolved variables, pipelines, and jobs (text and JSON).
- **Stdio LSP server (`lakeflow-local lsp`):** zero-dependency JSON-RPC 2.0 / LSP 3.17 server providing live `publishDiagnostics` for SQL/Python/YAML and Markdown hover documentation for `LFxxx` rule IDs.
- **Reusable GitHub Action (`action.yml`):** composite action installing release binaries (with source fallback) and emitting SARIF.
- **Community & release polish:** `examples/broken-medallion/`, `examples/README.md`, `Dockerfile`, `rust-toolchain.toml`, `cargo-binstall` metadata, `dependabot.yml`, PR/issue templates, `CODE_OF_CONDUCT.md`, `ROADMAP.md`, GitHub Pages product site + interactive playground, and `crates-io` release gating.

## [0.1.0] - 2026-12-29

### Added
- **Cargo workspace (`0.1.0`, MSRV `1.95.0`, MIT):** `lakeflow-bundle`, `lakeflow-dag`, `lakeflow-exec`, `lakeflow-sarif`, and `lakeflow-cli` (`lakeflow-local`).
- **Asset Bundle validator (`LF001`–`LF013`):** structured YAML loading via `serde-saphyr`, recursive `include` glob merging with path-traversal and cycle protection, `${var.*}` / `${bundle.*}` / `${resources.*}` interpolation with cycle detection, target override validation, Quartz cron validation, job task DAG cycle detection, and hardcoded secret scanning/redaction.
- **Lakeflow / DLT DAG, Expectation & Auto-CDC analyzer (`LF100`–`LF402`):**
  - SQL lexer & parser supporting `CREATE [OR REFRESH] [STREAMING] TABLE`, `MATERIALIZED VIEW`, `VIEW`, `FLOW`, inline `CONSTRAINT ... EXPECT ... ON VIOLATION`, `APPLY CHANGES INTO`, `AUTO CDC INTO`, `LIVE.*`, and `STREAM(...)`.
  - Pipe Syntax (`|>`) validation and DataFusion lowering via `pipesql-core` `0.2.2`.
  - Standard SQL syntax checking via `sqlparser` (`DatabricksDialect`).
  - Python tokenizer & decorator/call extractor supporting both classic `dlt` and modern `from pyspark import pipelines as dp` (`@dp.table`, `@dp.materialized_view`, `@dp.expect*`, `create_streaming_table`, `create_auto_cdc_flow`, `apply_changes`, `read`/`read_stream`).
  - Typed `petgraph` DAG with Tarjan SCC cycle detection, missing upstream checks, duplicate definitions, orphaned views, streaming semantics mismatches, expectation contradiction/tautology/gold-PII policy checks, and Auto-CDC invariants.
- **Offline DataFusion & Delta Lake dry-run executor (`lakeflow-exec`):** loads Parquet, CSV, JSON/JSONL, and local Delta tables (`deltalake-core` `1.1.5`), maps 3-part Unity Catalog refs onto local fixtures, runs SQL and lowered Pipe SQL stages, and counts `expect`, `expect_or_drop`, and `expect_or_fail` violations with real row dropping downstream.
- **Output emitters (`lakeflow-sarif`):** SARIF 2.1.0 (GitHub Code Scanning), JSON, Markdown, terminal text, Mermaid, and Graphviz DOT — all secret-scrubbed.
- **CLI subcommands:** `validate`, `graph`, `test`, `plan`, and `init` with deterministic exit codes (`0`, `1`, `2`, `3`).
- **`proptest` fuzzing** across bundle YAML parsing, SQL/Python parsers, and secret scrubbing.
