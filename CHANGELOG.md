# Changelog

All notable changes to `lakeflow-local` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
