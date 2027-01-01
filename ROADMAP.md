# lakeflow-local Product Roadmap

This roadmap tracks how `lakeflow-local` evolves from core offline Databricks Asset Bundle and Lakeflow/DLT validation (`v0.1.0`) into full local CI quality gates and IDE feedback.

> Not affiliated with or endorsed by Databricks.

---

## `v0.1.0` — Core Offline Validator, Dry-Run & SARIF 2.1.0 (Shipped)

- [x] Structured Databricks Asset Bundles (`databricks.yml`) loader (`serde-saphyr`), `include` glob merging (cycle & path-traversal protection), `${var.*}` / `${bundle.*}` / `${resources.*}` interpolation, target overrides, Quartz 6/7-field cron validation, job task DAG cycle checks, and hardcoded-secret scanner/scrubber (`LF001`–`LF013`)
- [x] Structured SQL lexer/parser (`CREATE [OR REFRESH] [STREAMING] TABLE`, `MATERIALIZED VIEW`, `VIEW`, `FLOW`, inline `CONSTRAINT ... EXPECT ... ON VIOLATION`, `APPLY CHANGES INTO`, `AUTO CDC INTO`, `LIVE.*`, `STREAM(...)`) + `pipesql-core 0.2.2` Pipe Syntax validation & `sqlparser` (`DatabricksDialect`) syntax checks
- [x] Structured Python tokenizer/AST extractor supporting classic `dlt` and modern `from pyspark import pipelines as dp` (`@*.table`, `@*.materialized_view`, `@*.view`, `@*.expect*`, `*.read` / `read_stream`, `create_streaming_table`, `create_auto_cdc_flow`, `apply_changes`, `spark.sql(...)`)
- [x] `petgraph` DAG engine with Tarjan SCC cycle detection, missing upstreams, duplicates, orphaned views, streaming mismatches, expectation contradiction/tautology/gold-PII policy checks, and Auto-CDC invariants (`LF100`–`LF402`)
- [x] Offline DataFusion `55` + `deltalake-core 1.1.5` dry-run engine (`lakeflow-exec`) over Parquet, CSV, JSON/JSONL/NDJSON, and local Delta Lake tables with 3-part Unity Catalog fixture mapping and downstream `expect_or_drop` filtering (`LF210`–`LF213`)
- [x] OASIS SARIF 2.1.0, canonical JSON, GitHub PR Markdown, text, Mermaid `flowchart LR`, and Graphviz DOT emitters with automatic secret scrubbing
- [x] CLI (`validate`, `graph`, `test`, `plan`, `init`), `proptest` fuzzing, passing & broken PR examples, Docker multi-stage build, `cargo-binstall` metadata, GitHub Pages product site & interactive browser playground

---

## `v0.2.0` — Policy Config, Auto-CDC Dry-Run, LSP & GitHub Action (Shipped)

- [x] Configurable `.lakeflow.toml` policy file (toggle rules, promote warnings to errors, custom PII/gold naming patterns, inline ignore comments)
- [x] Static Python loop expansion (`for <var> in ["a", "b"]:`) for dynamic `dlt.table` / `@dp.table` definitions
- [x] Auto-CDC dry-run simulation (SCD Type 1 & Type 2 deduplication/history rows inside DataFusion)
- [x] Explicit SQL projection column contract check (`LF107`) for expectation predicates
- [x] Diff-aware `plan --compare <target>` output (text & canonical JSON)
- [x] Lightweight stdio Language Server Protocol (LSP) mode (`lakeflow-local lsp`) with live diagnostics & rule hover docs
- [x] Reusable composite GitHub Action (`action.yml`)
- [x] Pre-built `x86_64-unknown-linux-gnu` + advisory macOS release binaries & `cargo-binstall` metadata

---

## `v0.3.0` — Full Schema Inference & Multi-Target CI

- [ ] Transitive Unity Catalog table schema inference across upstream -> downstream SQL projections
- [ ] Homebrew tap formula (`brew install lakeflow-local`) and crates.io Trusted Publishing activation
- [ ] VS Code extension wrapper around `lakeflow-local lsp` with inline DAG preview

---

## `v1.0.0` — Stable Local Data Infrastructure

- [ ] SemVer 1.0 stability guarantees for rule IDs (`LF001`–`LF499`), CLI flags, canonical plan JSON schema, and library APIs
- [ ] Official GitHub Marketplace Action (`uses: david-engelmann/lakeflow-local-action@v1`) with automatic PR comment & SARIF upload
- [ ] Continuous cross-platform performance & rule-corpus regression benchmarks
