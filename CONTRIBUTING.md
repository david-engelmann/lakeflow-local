# Contributing to lakeflow-local

> Not affiliated with or endorsed by Databricks.

## Local Development

Ensure Rust `>= 1.95.0` is installed, then run the full local verification suite:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo deny check
cargo package --workspace --allow-dirty
```

## Architecture & Rules

- Keep all default tests 100% offline with zero cloud credentials required.
- Use real structured parsers, graph algorithms, and DataFusion execution — avoid regex-only shortcuts.
- Reuse `pipesql-core` for Databricks Pipe Syntax (`|>`) validation and lowering.
- Do not use `unwrap()` or `expect()` in library crates outside `#[cfg(test)]` modules; return typed errors via `thiserror`.
- **Secret safety:** never commit tokens, keys, JWTs, signed URLs, or real Databricks workspace hosts in fixtures, tests, docs, or commit messages. Build synthetic secret test inputs dynamically at runtime.
- Keep `macos-latest` workflows isolated in `.github/workflows/macos-advisory.yml` and `.github/workflows/release-macos.yml`.

## Adding a Rule

1. Register the rule metadata in `RULE_CATALOG` in `crates/lakeflow-bundle/src/diagnostic.rs` inside the appropriate `LF0xx`–`LF4xx` band.
2. Emit diagnostics via `Diagnostic::new(...)` so secret scrubbing applies automatically.
3. Add unit tests and (where applicable) an end-to-end assertion in `crates/lakeflow-cli/tests/e2e.rs`.
