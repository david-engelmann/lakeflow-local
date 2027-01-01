# Compatibility

> Not affiliated with or endorsed by Databricks.

## Supported Specifications (v0.2.0)

| Area | Supported | Notes / Out of Scope |
| --- | --- | --- |
| Databricks Asset Bundles (`databricks.yml`) | `bundle`, `include` globs, `variables`, `targets`, `resources.pipelines`, `resources.jobs`, `${var.*}`, `${bundle.*}`, `${resources.*}`, Quartz 6/7-field cron, `plan --compare` | Does not deploy bundles or invoke workspace APIs |
| Policy & Ignores | `.lakeflow.toml` (`--config`), `[rules]` disable/severity overrides, `[expectations]` gold/PII config, inline `--`/`# lakeflow:ignore` & `ignore-next-line` | — |
| Lakeflow / DLT SQL | `CREATE [OR REFRESH] [STREAMING] TABLE`, `MATERIALIZED VIEW`, `[TEMPORARY] VIEW`, `CREATE FLOW`, `CONSTRAINT ... EXPECT ... ON VIOLATION`, `APPLY CHANGES INTO`, `AUTO CDC INTO`, `LIVE.*`, `STREAM(...)`, explicit `SELECT` projection check (`LF107`) | Procedural SQL scripting and runtime UDF bodies are not executed |
| Databricks Pipe Syntax (`|>`) | Validated & lowered via `pipesql-core 0.2.2` (`PipeDialect::Databricks` -> `Dialect::DataFusion`) | GoogleSQL-only operators (`|> RENAME`, `|> DISTINCT`) are flagged as `LF401` |
| Lakeflow / DLT Python | `import dlt`, `from pyspark import pipelines as dp`, `@*.table`, `@*.materialized_view`, `@*.view`, `@*.temporary_view`, `@*.expect*`, `*.read`/`read_stream`, `create_streaming_table`, `create_auto_cdc_flow`, `apply_changes`, `spark.sql(...)`, static `for <var> in ["..."]:` loops | Arbitrary PySpark DataFrame transformations are not executed locally |
| Local Dry-Run Fixtures | Parquet, CSV (with header), JSON/NDJSON/JSONL, local Delta Lake tables (`deltalake-core 1.1.5`), Auto-CDC SCD1/SCD2 simulation in DataFusion | Cloud object stores (`s3://`, `abfss://`, `gs://`) are out of scope |
| Editor & CI Integration | SARIF 2.1.0, JSON, Markdown, text, Mermaid `flowchart LR`, Graphviz DOT, stdio LSP (`lakeflow-local lsp`), composite `action.yml` | — |

## Rule ID Stability

Rule IDs follow stable numeric bands:
- `LF001`–`LF099`: Asset Bundle schema, variables, includes, schedules, job DAGs, and hardcoded secrets.
- `LF100`–`LF199`: Pipeline syntax, DAG cycles, missing upstreams, duplicates, orphans, and streaming mismatches.
- `LF200`–`LF299`: Expectation syntax, contradictions, policies, and DataFusion dry-run violations (`LF210`–`LF213`).
- `LF300`–`LF399`: Auto-CDC invariants (`keys`, `sequence_by`, `stored_as_scd_type`, target streaming table, `track_history`).
- `LF400`–`LF499`: Pipe Syntax (`pipesql-core`) and standard Databricks SQL syntax checks (`sqlparser`).

## Toolchain & Platforms

- **MSRV:** Rust `1.95.0` (Edition `2024`)
- **Primary CI & Release:** `ubuntu-latest` (`x86_64-unknown-linux-gnu`)
- **Advisory macOS CI / Binaries:** `macos-latest` (`aarch64-apple-darwin`, `x86_64-apple-darwin`) via manual/scheduled workflows.
