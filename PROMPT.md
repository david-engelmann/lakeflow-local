# PROMPT.md — lakeflow-local: launch-ready 0.1.0

You own `/Users/david/personal/databricks-explorer/lakeflow-local` (`https://github.com/david-engelmann/lakeflow-local`).

## Goal
Build and ship a clean, launch-ready **`0.1.0`** of `lakeflow-local` — an offline Rust Databricks Asset Bundles (`databricks.yml`) & Lakeflow/DLT DAG, expectation, and Auto-CDC validator with local DataFusion expectation dry-runs and **SARIF 2.1.0** output in `<200ms` for PR CI.

## Environment & Ground Rules
- **Rust toolchain:** macOS — always start cargo/rustc shell commands with `export PATH="$HOME/.cargo/bin:$PATH"`.
- **GitHub CLI:** prefix `gh` commands with `export PATH="/opt/homebrew/bin:$PATH"`.
- **Live Databricks (optional tiny CLI validate probe ONLY, zero compute cost):**
  - If helpful to cross-check `databricks bundle validate` output shapes, use CLI profile `explorer` (`https://dbc-c794b2b2-01dc.cloud.databricks.com`) locally on a synthetic temp bundle (`databricks bundle validate` is metadata-only — NEVER run `bundle deploy`, NEVER create pipelines/jobs/clusters!). Scrub any workspace host/ID before saving any fixture.
- Read `AGENTS.md`, `SPEC.md`, and `.agent/rules/00-architecture.md` first.
- Do NOT publish to crates.io yet (ensure `cargo package --workspace --allow-dirty` succeeds). Commit cleanly and push to `origin main` with green GitHub Actions CI.

## Milestones (execute autonomously in order)
1. **Scaffold Cargo workspace (`0.1.0`, MSRV `1.95.0`, MIT):** `lakeflow-bundle`, `lakeflow-dag`, `lakeflow-exec`, `lakeflow-sarif`, `lakeflow-cli` + `deny.toml` + complete crates.io metadata.
2. **Bundle Engine (`lakeflow-bundle`):** Real YAML loader (`serde_yaml_ng` or `serde_yml`), `include` glob merging, `${var.*}` / `${bundle.*}` interpolation, target overrides, resource checks, and hardcoded-secret scanner (`LF001`–`LF099`).
3. **DAG, Auto-CDC & Expectation Analyzer (`lakeflow-dag`):**
   - SQL parser (`CREATE OR REFRESH [STREAMING] TABLE`, `MATERIALIZED VIEW`, `CONSTRAINT ... EXPECT ... ON VIOLATION`, `APPLY CHANGES INTO`, `LIVE.*` refs) + `pipesql-core` (`0.2.2`) Pipe Syntax validation.
   - Python parser (`@dlt.table`, `@dlt.view`, `@dlt.expect*`, `dlt.read*`, `create_auto_cdc_flow`, `@dp.*` modern Lakeflow aliases).
   - Cycle detection, orphan detection, duplicate definitions, Auto-CDC invariants (`LF100`–`LF499`).
   - `proptest` fuzzing across bundle YAML, SQL/Python parsers, and secret scrubber.
4. **Local Dry-Run (`lakeflow-exec`), SARIF (`lakeflow-sarif`) & CLI (`lakeflow-cli`):**
   - Local DataFusion + `delta-rs` expectation dry-run evaluator (`expect`, `expect_or_drop`, `expect_or_fail`) over sample Bronze/Silver/Gold fixtures.
   - Valid SARIF 2.1.0 output (verified schema fields), Markdown, JSON, and Mermaid DAG graph output.
   - End-to-end integration tests including a realistic failing medallion pipeline + bundle with cycle, missing upstream, bad Auto-CDC, expectation violation, and planted fake secret!
5. **Polish, CI & Verification:**
   - `.github/workflows/ci.yml` (Ubuntu), `macos-advisory.yml`, `release.yml`, `release-macos.yml`. Lint with `actionlint`.
   - `README.md`, `CHANGELOG.md`, `COMPATIBILITY.md`, `CONTRIBUTING.md`, `SECURITY.md` (`"Not affiliated with or endorsed by Databricks."`, `Part of localhouse.dev` links).
   - Prove clean `cargo fmt`, `clippy -D warnings`, `cargo test --workspace`, `cargo doc --no-deps`, `cargo deny check`, `cargo package --workspace --allow-dirty`.
   - Benchmark `lakeflow-local validate` wall-clock ms on the sample medallion bundle and record exact hardware/output in `README.md`.
   - Commit & push to `origin main`, verify GitHub Actions CI green, and write `.agent/LAUNCH_REPORT.md`.
