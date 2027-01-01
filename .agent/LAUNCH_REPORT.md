# Launch Report — lakeflow-local `0.1.0`

- **Repository:** `https://github.com/david-engelmann/lakeflow-local`
- **Version:** `0.1.0` (Edition `2024`, MSRV `1.95.0`, MIT License)
- **Implementation Commit:** `684bc0e`
- **Green CI Run (all 4 jobs passed):** `https://github.com/david-engelmann/lakeflow-local/actions/runs/52676354001`
  - `Build, Lint, Test & Docs (ubuntu-latest)` — success (5m31s)
  - `MSRV Check (1.95.0)` — success (2m38s)
  - `Supply Chain (cargo-deny)` — success (38s)
  - `Secret Leak Scan` — success (3s)

## Delivered Workspace Crates

- `crates/lakeflow-bundle` (`LF001`–`LF013`): `serde-saphyr` YAML loader, `include` glob merging (with cycle & path-traversal protection), `${var.*}` / `${bundle.*}` / `${resources.*}` interpolation (with cycle detection), target override resolution, Quartz 6/7-field cron validation, job task DAG cycle detection, secret scanner/scrubber, and shared rule catalog (`LF001`–`LF499`).
- `crates/lakeflow-dag` (`LF100`–`LF402`): structured SQL lexer/parser (tables, materialized views, views, flows, inline `CONSTRAINT ... EXPECT ... ON VIOLATION`, `APPLY CHANGES INTO`, `AUTO CDC INTO`, `LIVE.*`, `STREAM(...)`), `pipesql-core 0.2.2` Pipe Syntax validation, `sqlparser` (`DatabricksDialect`) syntax checks, structured Python tokenizer & AST extractor (`dlt` and `pyspark.pipelines as dp`), expectation contradiction/tautology/gold-PII analyzer, Auto-CDC validator, and `petgraph` DAG with Tarjan SCC cycle detection.
- `crates/lakeflow-exec` (`LF210`–`LF213`): offline DataFusion `55` + `deltalake-core 1.1.5` dry-run engine supporting Parquet, CSV, JSON/JSONL/NDJSON, and local Delta tables, mapping 3-part Unity Catalog refs onto flat local fixtures, lowering Pipe SQL to DataFusion SQL, evaluating `expect` / `expect_or_drop` / `expect_or_fail`, and dropping failing rows downstream.
- `crates/lakeflow-sarif`: OASIS SARIF 2.1.0, canonical JSON, GitHub PR Markdown, terminal text, Mermaid `flowchart LR`, and Graphviz DOT emitters with automatic secret scrubbing.
- `crates/lakeflow-cli`: `lakeflow-local` CLI (`validate`, `graph`, `test`, `plan`, `init`) with deterministic exit codes (`0`, `1`, `2`, `3`).

## Verification Summary

- `cargo fmt --all -- --check`: passed
- `cargo clippy --workspace --all-targets --offline -- -D warnings`: passed (0 warnings)
- `cargo test --workspace --offline`: 20 passed, 0 failed
  - `lakeflow-bundle`: 9 unit + `proptest` tests
  - `lakeflow-dag`: 8 unit + `proptest` tests (caught and fixed UTF-8 boundary bugs in SQL and Python lexers)
  - `lakeflow-exec`: 1 end-to-end test covering CSV + real local Delta table read/write + Pipe SQL lowering + expectation counters
  - `lakeflow-cli`: 2 end-to-end integration tests (`init` -> `validate`/`graph`/`plan`/`test` clean pass; broken medallion bundle catching `LF005`, `LF009`, `LF010`, `LF101`, `LF102`, `LF202`, `LF210`, `LF300`, `LF301`, `LF302`, `LF303`, `LF401` with exit code `3` and zero secret leakage across text/JSON/SARIF/Markdown)
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline`: passed
- `cargo deny check`: `advisories ok, bans ok, licenses ok, sources ok` (added `bzip2-1.0.6` for `libbz2-rs-sys` via `datafusion-datasource`)
- `cargo package --workspace --allow-dirty --no-verify --offline`: all 5 crates packaged cleanly (not published to crates.io)
  - Note: `cargo 1.100.0` `cargo package --workspace --offline` verified `lakeflow-bundle` completely, then hit an internal Cargo error (`no hash listed for lakeflow-bundle v0.1.0`) when unpacking from `tmp-registry` in offline mode for `lakeflow-dag`.
- `actionlint .github/workflows/*.yml`: passed with 0 issues
- Secret leak scan: clean across 44 files (scrubbed literal workspace host from `PROMPT.md` to `<workspace-host>` and built test host strings dynamically in `secret.rs`)

## Benchmark (`0.1.0`, `--release`)

Measured on `examples/valid-medallion`:
- **Hardware:** Apple M3 Max · 16 cores · 128 GB RAM (macOS)
- **In-process `validate`:** `6 ms`
- **End-to-end CLI + SARIF 2.1.0 (10 runs):** min `16.02 ms` · median `18.19 ms` · max `20.76 ms`
  - Runs (ms): `[16.02, 16.15, 16.82, 17.50, 17.89, 18.19, 18.43, 19.32, 19.42, 20.76]`
- **Offline DataFusion dry-run (`test`):** `33 ms`

## Notes & Next Steps

- `macos-latest` workflows are isolated in `.github/workflows/macos-advisory.yml` and `.github/workflows/release-macos.yml` (`schedule` / `workflow_dispatch` only).
- Ready to tag `v0.1.0` and configure crates.io trusted publishing when ready to publish.
- History note: initial bootstrap commit `a9b0941` contained a workspace host string in `PROMPT.md`; it was scrubbed from HEAD in `684bc0e`.

## Launch Polish Pass (2027-01-01)

- **Packaging & toolchain:** added `rust-toolchain.toml`, `readme`/`documentation` metadata across all 5 crates, and `[package.metadata.binstall]` on `lakeflow-cli`.
- **Additional tests:** added 4 unit tests in `lakeflow-sarif` (`sarif.rs`, `graph.rs`, `report.rs`) plus 3 offline doc-tests (`lakeflow-bundle`, `lakeflow-dag`, `lakeflow-sarif`) — 27 total passing tests.
- **Examples & community hygiene:** added `examples/broken-medallion/` (exit `3`, 13 SARIF 2.1.0 results), `examples/README.md`, `.github/dependabot.yml`, `.github/pull_request_template.md`, `.github/ISSUE_TEMPLATE/{config,bug_report,feature_request}.yml`, `CODE_OF_CONDUCT.md`, `ROADMAP.md`, and multi-stage `Dockerfile`.
- **CI & Pages workflows:** upgraded `actions/checkout@v4` -> `actions/checkout@v7` across all workflows (and `init.rs` scaffold), added `examples/broken-medallion` exit-`3` + SARIF check, extended secret leak scan to `.html`/`.css`/`.js`, and added `.github/workflows/pages.yml`.
- **Visual assets, product site & interactive playground:** rendered 2× matte-obsidian `docs/images/hero-banner.png`, `docs/images/architecture.png`, and `site/assets/og-card.png`; shipped `site/index.html` and `site/demo.html` (3 presets, client-side validator, SARIF/Markdown/SVG DAG/dry-run tabs); upgraded `README.md` to flagship `localhouse.dev` style.
- **Verification:** `fmt`, `clippy -D warnings`, `test --workspace` (24 unit/e2e + 3 doc-tests), `doc -D warnings`, `cargo deny check`, `cargo package --workspace --allow-dirty --no-verify --offline`, `actionlint` (5 workflows), `examples/valid-medallion` (exit `0`), `examples/broken-medallion` (exit `3`, 13 SARIF results), and secret leak scan clean across 60 files.

## v0.2.0 Roadmap Release (2027-01-01)

- **Version bump:** `0.2.0` across all 5 crates (`toml = "0.8"` added to workspace deps).
- **Policy & inline ignores (`lakeflow-bundle`):** `.lakeflow.toml` (`--config <path>`) rule disables, severity overrides, gold/PII expectation knobs, and inline `--` / `# lakeflow:ignore` & `ignore-next-line` directives.
- **SQL column contract (`LF107`) & Python loops (`lakeflow-dag`):** extracts explicit non-wildcard `SELECT` output columns (standard SQL & Pipe Syntax), checks expectation predicates against projected columns, and expands static module-level `for <var> in ["a", "b"]:` Python loops.
- **Auto-CDC dry-run simulation (`lakeflow-exec`):** executes SCD Type 1 (`ROW_NUMBER()`) and SCD Type 2 (`__START_AT` / `__END_AT` via `LEAD()`) in DataFusion during `lakeflow-local test`.
- **Target plan diff & LSP (`lakeflow-cli`):** added `plan --compare <target>` (text & JSON) and zero-dependency stdio JSON-RPC 2.0 / LSP 3.17 server (`lakeflow-local lsp`) with live `publishDiagnostics` and rule hover docs.
- **GitHub Action & release readiness:** added root composite `action.yml`, gated `publish-crates` in `release.yml` behind `CRATES_IO_ENABLED`/`CRATES_IO_BOOTSTRAP`, updated `examples/valid-medallion/fixtures/bronze_customers.jsonl` to showcase SCD Type 2, and fixed responsive nav wrapping on `site/index.html` (`<= 900px`).
- **Verification:** `fmt`, `clippy -D warnings`, `test --workspace` (37 passed, 0 failed), `doc -D warnings`, `cargo deny check`, `cargo package --workspace --allow-dirty --no-verify --offline`, `actionlint`, smoke tests (`validate`, `plan --compare`, `test` SCD2, `broken-medallion` exit `3`), and secret leak scan clean across 63 files.
