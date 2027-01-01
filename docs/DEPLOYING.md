# Deploying & Releasing `lakeflow-local`

Operational runbook for cutting releases, publishing containers and crates, attaching the custom domain, and consuming release artifacts.

> Not affiliated with or endorsed by Databricks.

---

## 1. Cut a New Release (`vX.Y.Z`)

1. **Bump versions consistently** across:
   - `Cargo.toml` (`[workspace.package].version` and internal crate dependency versions)
   - `action.yml` (`inputs.version.default` and description example)
   - `site/demo.html` (`SARIF` driver version string and header pill)
   - `site/index.html`, `site/docs.html`, `site/rules.html`, `README.md`, `COMPATIBILITY.md`, `CHANGELOG.md`
2. **Run the offline pre-release gate:**
   ```bash
   ./scripts/release-check.sh
   ```
   Verifies version parity, required `site/` assets, `cargo fmt`, `cargo clippy -D warnings`, `cargo test --workspace`, `cargo doc -D warnings`, and `cargo deny check`.
3. **Commit, tag, and push:**
   ```bash
   git commit -am "chore: release vX.Y.Z"
   git push origin main
   git tag -a vX.Y.Z -m "Release lakeflow-local vX.Y.Z"
   git push origin vX.Y.Z
   ```
4. **What runs automatically on tag push (`release.yml`):**
   - `build-linux`: builds `x86_64-unknown-linux-gnu` release binary, tarball, and `.sha256` checksum.
   - `publish-docker`: builds and pushes `ghcr.io/david-engelmann/lakeflow-local:vX.Y.Z` and `:latest` (`linux/amd64`).
   - `publish-release`: creates the GitHub Release with attached Linux artifacts and generated notes.
   - `publish-crates`: runs only when `CRATES_IO_ENABLED=true` or `CRATES_IO_BOOTSTRAP=true` (see §2).
5. **Trigger advisory macOS release binaries (`release-macos.yml`):**
   ```bash
   gh workflow run release-macos.yml -R david-engelmann/lakeflow-local -f tag=vX.Y.Z
   ```
   Builds `aarch64-apple-darwin` and `x86_64-apple-darwin` archives and attaches them to the `vX.Y.Z` GitHub Release with checksums.

---

## 2. Enable crates.io Publishing (One-Time Setup)

The `crates-io` GitHub environment is already created, and `publish-crates` in `.github/workflows/release.yml` is safely gated until you opt in.

1. **Bootstrap (first publish of all 5 crates):**
   - Create a temporary crates.io API token with publish scope.
   - Store it as environment secret `CRATES_IO_BOOTSTRAP_TOKEN` in **Settings → Environments → `crates-io`**.
   - Set repository variable `CRATES_IO_BOOTSTRAP=true`.
   - Re-run `release.yml` (or push a release tag). The job publishes `lakeflow-bundle`, `lakeflow-dag`, `lakeflow-exec`, `lakeflow-sarif`, and `lakeflow-cli` in dependency order, skipping any already published.
2. **Switch to OIDC Trusted Publishing:**
   - On crates.io, add **Trusted Publishing** for each of the 5 crates pointing to `david-engelmann/lakeflow-local`, workflow `release.yml`, environment `crates-io`.
   - Delete `CRATES_IO_BOOTSTRAP_TOKEN` and `CRATES_IO_BOOTSTRAP`.
   - Set repository variable `CRATES_IO_ENABLED=true`.
   - Future tags authenticate via short-lived OIDC tokens using `rust-lang/crates-io-auth-action@v1`.

---

## 3. Attach Custom Domain (`lakeflow.localhouse.dev`)

### Option A: GitHub Pages Custom Domain (Recommended)
1. In Cloudflare DNS for `localhouse.dev`, add a `CNAME` record:
   - Name: `lakeflow`
   - Target: `david-engelmann.github.io`
   - Proxy status: **DNS only** while GitHub provisions the TLS certificate (may switch to Proxied Full Strict afterward).
2. Configure the domain on GitHub Pages:
   ```bash
   gh api -X PUT repos/david-engelmann/lakeflow-local/pages \
     -f cname=lakeflow.localhouse.dev \
     -f https_enforced=true
   ```
3. Verify `https://lakeflow.localhouse.dev/` serves HTTPS with valid TLS and update `site/robots.txt`, `site/sitemap.xml`, and `og:url` metadata if desired.

### Option B: Cloudflare Pages Static Deploy
Deploy `./site` directly as a static Cloudflare Pages project with build command *(none)* and output directory `site`.

---

## 4. Consuming Published Artifacts

### Pull & Run Container from GHCR
```bash
docker pull ghcr.io/david-engelmann/lakeflow-local:v0.2.0
docker run --rm -v "$PWD:/workspace" ghcr.io/david-engelmann/lakeflow-local:v0.2.0 \
  validate --path . --target prod --format sarif
```

### Pin the Composite GitHub Action
```yaml
- uses: actions/checkout@v7
- uses: david-engelmann/lakeflow-local@v0.2.0
  with:
    path: .
    target: prod
    fail-on: error
    sarif-file: results.sarif
```

### Verify Release Binary Checksums
```bash
VER=v0.2.0
TARGET=x86_64-unknown-linux-gnu
BASE="https://github.com/david-engelmann/lakeflow-local/releases/download/${VER}"
curl -fsSLO "${BASE}/lakeflow-local-${VER}-${TARGET}.tar.gz"
curl -fsSLO "${BASE}/lakeflow-local-${VER}-${TARGET}.tar.gz.sha256"
shasum -a 256 -c "lakeflow-local-${VER}-${TARGET}.tar.gz.sha256"
tar -xzf "lakeflow-local-${VER}-${TARGET}.tar.gz"
```
