# Security Policy

> Not affiliated with or endorsed by Databricks.

## Reporting a Vulnerability

Please report security issues privately by opening a GitHub Security Advisory on `https://github.com/david-engelmann/lakeflow-local/security/advisories` rather than filing a public issue with sensitive details.

## Secret Handling Guarantees

- `lakeflow-local` runs **100% offline** with zero cloud credentials, network calls, or telemetry.
- All diagnostic messages, help hints, SARIF 2.1.0 outputs, Markdown reports, and canonical `plan` JSON pass through `lakeflow_bundle::scrub_secrets` / `redact_json_secrets`.
- `include` globs in `databricks.yml` reject absolute paths and `..` parent directory escapes outside the bundle root.
- Unsafe Rust is forbidden across the entire workspace (`unsafe_code = "forbid"`).
- CI enforces `cargo-deny` supply-chain checks and a repository-wide secret-pattern leak scan on every push and pull request.
