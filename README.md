<p align="center">
  <img src="https://raw.githubusercontent.com/david-engelmann/lakeflow-local/main/docs/images/hero-banner.png" alt="lakeflow-local — Offline Databricks Asset Bundles &amp; Lakeflow / DLT Validator" width="100%" />
</p>

<p align="center">
  <a href="https://github.com/david-engelmann/lakeflow-local/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/david-engelmann/lakeflow-local/ci.yml?branch=main&amp;style=flat-square&amp;label=CI" alt="CI" /></a>
  <a href="https://github.com/david-engelmann/lakeflow-local/releases/latest"><img src="https://img.shields.io/github/v/release/david-engelmann/lakeflow-local?style=flat-square&amp;color=f97316&amp;label=Release" alt="Latest Release" /></a>
  <img src="https://img.shields.io/badge/MSRV-1.95.0-f97316?style=flat-square" alt="MSRV 1.95.0" />
  <a href="https://david-engelmann.github.io/lakeflow-local/demo.html"><img src="https://img.shields.io/badge/Interactive%20Demo-Live-10b981?style=flat-square" alt="Interactive Browser Demo" /></a>
  <a href="https://david-engelmann.github.io/lakeflow-local/"><img src="https://img.shields.io/badge/Product%20Site-Docs-0ea5e9?style=flat-square" alt="Product Site" /></a>
  <a href="https://github.com/david-engelmann/lakeflow-local/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-3b82f6?style=flat-square" alt="License: MIT" /></a>
</p>

<p align="center">
  <a href="https://david-engelmann.github.io/lakeflow-local/"><strong>Product Site</strong></a> &middot;
  <a href="https://david-engelmann.github.io/lakeflow-local/docs.html"><strong>Docs</strong></a> &middot;
  <a href="https://david-engelmann.github.io/lakeflow-local/rules.html"><strong>Rules (39)</strong></a> &middot;
  <a href="https://david-engelmann.github.io/lakeflow-local/demo.html"><strong>Interactive Demo</strong></a> &middot;
  <a href="#60-second-quickstart">Quickstart</a> &middot;
  <a href="#architecture">Architecture</a> &middot;
  <a href="#benchmarks">Benchmarks</a> &middot;
  <a href="https://localhouse.dev"><strong>localhouse.dev</strong></a> &middot;
  <a href="docs/DEPLOYING.md">Deploying</a>
</p>

**Offline Databricks Asset Bundles (`databricks.yml`) & Lakeflow / DLT DAG, expectation, and Auto-CDC validator** — catches cycles, missing upstreams, invalid expectations, broken Auto-CDC configs, invalid Pipe SQL, and hardcoded secrets locally in PR CI in milliseconds, emitting **SARIF 2.1.0**, Markdown, JSON, and Mermaid DAGs with zero cloud credentials.

> Not affiliated with or endorsed by Databricks.

---

## Why `lakeflow-local`?

| | |
|---|---|
| **Real Structured Analyzers** | `serde-saphyr` YAML loader with `include` glob merging, tokenized SQL & Python parsers (`dlt` and `pyspark.pipelines as dp`), `petgraph` Tarjan SCC cycle detection — never fragile regex linters. |
| **Pipe Syntax (`\|>`) via `pipesql-core`** | Reuses [`pipesql-core`](https://crates.io/crates/pipesql-core) `0.2.2` to validate Databricks SQL pipe operators (`LF400`/`LF401`) and lower them to DataFusion SQL for offline dry-runs. |
| **Policy, Diff, LSP & Action (`v0.2.0`)** | `.lakeflow.toml` rule disables/overrides/gold-PII config, inline `lakeflow:ignore` comments, `plan --compare <target>`, SQL projection column contract (`LF107`), Python `for` loop expansion, stdio `lakeflow-local lsp`, and reusable `action.yml`. |
| **Offline DataFusion + Delta Lake Dry-Run** | Evaluates `expect`, `expect_or_drop` (filtering downstream rows), `expect_or_fail`, and Auto-CDC SCD1/SCD2 simulation locally over Parquet, CSV, JSON/JSONL, and native Delta Lake tables (`deltalake-core` `1.1.5`). |
| **Secret-Scrubbed SARIF 2.1.0** | Native OASIS SARIF 2.1.0 for GitHub Code Scanning, PR Markdown tables, canonical `plan` JSON, Mermaid, and Graphviz DOT — scrubbing tokens, AWS keys, JWTs, and workspace hosts automatically. |

---

## 60-Second Quickstart

```bash
# Install from GitHub (or build locally with cargo build --release)
cargo install --git https://github.com/david-engelmann/lakeflow-local lakeflow-cli

# Or run the non-root container from GHCR
docker run --rm -v "$PWD:/workspace" ghcr.io/david-engelmann/lakeflow-local:v0.2.0 validate --path . --target prod --format sarif

# Validate a clean medallion bundle (exit code 0)
lakeflow-local validate --path examples/valid-medallion --target prod --format text --fail-on warning

# Validate a broken PR bundle with cycle, bad Auto-CDC, Pipe error & planted key (exit code 3)
lakeflow-local validate --path examples/broken-medallion --format text --fail-on error

# Run offline DataFusion dry-run + expectation counters
lakeflow-local test --path examples/valid-medallion --fixtures fixtures --format text --fail-on error

# Render pipeline DAG (mermaid | dot | json)
lakeflow-local graph --path examples/valid-medallion --format mermaid

# Emit canonical, secret-redacted Asset Bundle plan
lakeflow-local plan --path examples/valid-medallion --target prod --format json

# Validate with .lakeflow.toml policy (auto-loaded or via --config)
lakeflow-local validate --path examples/valid-medallion --target prod --config .lakeflow.toml --format sarif

# Compare resolved dev vs prod Asset Bundle targets
lakeflow-local plan --path examples/valid-medallion --target dev --compare prod --format text

# Run stdio Language Server Protocol (LSP) diagnostics + rule hover docs
lakeflow-local lsp

# Scaffold a passing Bronze -> Silver -> Gold project + CI workflow
lakeflow-local init --out ./my-pipeline
```

### Exit Codes

| Code | Meaning |
| --- | --- |
| `0` | Clean / no blocking findings |
| `1` | Runtime or I/O error |
| `2` | Invalid CLI usage |
| `3` | Policy or validation failure (`--fail-on`) |

---

## Architecture

<p align="center">
  <img src="https://raw.githubusercontent.com/david-engelmann/lakeflow-local/main/docs/images/architecture.png" alt="lakeflow-local 5-crate Rust architecture diagram" width="100%" />
</p>

- `crates/lakeflow-bundle` — `databricks.yml` parser, interpolator, secret scrubber, Quartz cron check, and shared diagnostics.
- `crates/lakeflow-dag` — SQL & Python tokenizers/parsers, `pipesql-core` validation, expectation analyzer, Auto-CDC validator, and `petgraph` DAG engine.
- `crates/lakeflow-exec` — offline DataFusion `55` + `deltalake-core` `1.1.5` dry-run executor.
- `crates/lakeflow-sarif` — SARIF 2.1.0, JSON, Markdown, text, Mermaid, and Graphviz DOT emitters.
- `crates/lakeflow-cli` — `lakeflow-local` CLI (`validate`, `graph`, `test`, `plan`, `lsp`, `init`).

---

## Example DAG Output

Generated by `lakeflow-local graph --path examples/valid-medallion --format mermaid`:

```mermaid
flowchart LR
    bronze_customers[("bronze_customers (streaming_table)")]
    bronze_orders[("bronze_orders (streaming_table)")]
    catalog_raw_customers(["catalog.raw.customers (external_source)"])
    style catalog_raw_customers stroke-dasharray: 5 5
    catalog_raw_raw_orders(["catalog.raw.raw_orders (external_source)"])
    style catalog_raw_raw_orders stroke-dasharray: 5 5
    dim_customers[("dim_customers (streaming_table)")]
    gold_daily_revenue["gold_daily_revenue (materialized_view)"]
    silver_orders["silver_orders (materialized_view)"]
    bronze_customers -->|"CDC SCD2"| dim_customers
    bronze_orders --> silver_orders
    catalog_raw_customers ==>|"stream"| bronze_customers
    catalog_raw_raw_orders --> bronze_orders
    silver_orders --> gold_daily_revenue
```

---

## Rule IDs

| Range | Category |
| --- | --- |
| `LF001`–`LF013` | Asset Bundle schema, `include` globs, unresolved/cyclic `${var.*}`, targets, missing paths, Quartz cron, hardcoded secrets, job task DAGs |
| `LF100`–`LF107` | Pipeline parse errors, DAG cycles, missing upstreams, duplicates, orphaned views, streaming read mismatches, expectation unknown column |
| `LF200`–`LF204` | Expectation syntax, duplicate names, contradictory predicates, gold/PII missing `expect_or_fail`, constant predicates |
| `LF210`–`LF213` | Local DataFusion dry-run violations (`expect_or_fail`, `expect_or_drop`, `expect`) and execution errors |
| `LF300`–`LF305` | Auto-CDC invariants (`keys`, `sequence_by`, `stored_as_scd_type`, target streaming table, `source`, `track_history`) |
| `LF400`–`LF402` | Pipe Syntax (`|>`) errors via `pipesql-core` and standard Databricks SQL syntax checks via `sqlparser` |

---

## GitHub Actions (Code Scanning)

```yaml
- uses: actions/checkout@v7
- uses: david-engelmann/lakeflow-local@v0.2.0
  with:
    path: .
    target: prod
    fail-on: error
    sarif-file: results.sarif
- name: Upload SARIF
  if: always()
  uses: github/codeql-action/upload-sarif@v3
  with:
    sarif_file: results.sarif
```

---

## Benchmarks

Measured with the `--release` binary on `examples/valid-medallion` (bundle YAML + SQL/Pipe Syntax + Python `@dp` Auto-CDC + SARIF 2.1.0 output):

| Metric | Value | Hardware / Notes |
| --- | --- | --- |
| In-process `validate` | **6 ms** | Apple M3 Max · 16 cores · 128 GB RAM (macOS) |
| End-to-end CLI + SARIF 2.1.0 (10 runs) | **18.19 ms median** | min `16.02 ms` · max `20.76 ms` |
| Offline DataFusion dry-run (`test`) | **33 ms** | 2 fixtures (CSV + JSONL), 4 datasets, Pipe SQL lowering |

---

## Part of [localhouse.dev](https://localhouse.dev)

- [`zerobus-local`](https://zerobus.localhouse.dev) · [`pipesql-rs`](https://pipesql.localhouse.dev) · [`opensharing-rs`](https://opensharing.localhouse.dev) · [`icegauge`](https://icegauge.localhouse.dev) · [`lakewatch-local`](https://lakewatch.localhouse.dev)

## Documentation

- [docs/DEPLOYING.md](docs/DEPLOYING.md) · [SPEC.md](SPEC.md) · [COMPATIBILITY.md](COMPATIBILITY.md) · [ROADMAP.md](ROADMAP.md) · [CHANGELOG.md](CHANGELOG.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) · [SECURITY.md](SECURITY.md)

## License

MIT — see [LICENSE](LICENSE).
