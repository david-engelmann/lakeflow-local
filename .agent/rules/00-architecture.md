---
trigger: always_on
---
# Architecture Rules for lakeflow-local

- Build real structured parsers/analyzers (YAML schema, SQL & Python AST/tokenizer, graph algorithms via typed DAGs, real DataFusion local dry-run evaluation)—never flimsy regex-only linters.
- Reuse `pipesql-core` (`0.2.2` from crates.io) to validate Pipe Syntax (`|>`) inside SQL pipeline definitions.
- Avoid `unwrap()` / `expect()` in library crates outside tests. Return typed errors via `thiserror`.
- Keep all default tests 100% offline with zero cloud accounts required.
- Secret safety: never print, write, or commit tokens, secrets, JWTs, signed URLs, or workspace hosts in chat, files, fixtures, logs, or commits. Enforce a scrubber and leak check in CI.
- CI hygiene: isolate `macos-latest` CI and release builds into `.github/workflows/macos-advisory.yml` and `.github/workflows/release-macos.yml` (`schedule` + `workflow_dispatch` only) so hosted macOS runner cancellations never turn `main` red or block Linux/crates.io releases.
- Never include Databricks logos. Always include `"Not affiliated with or endorsed by Databricks."` in `README.md`.
