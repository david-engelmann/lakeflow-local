#!/usr/bin/env bash
set -euo pipefail

export PATH="${HOME}/.cargo/bin:${PATH}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${REPO_ROOT}"

echo "==> Checking version consistency"
VERSION="$(python3 - <<'PY'
import pathlib, tomllib
data = tomllib.loads(pathlib.Path("Cargo.toml").read_text(encoding="utf-8"))
print(data["workspace"]["package"]["version"])
PY
)"
echo "Workspace version: ${VERSION}"

grep -q "default: \"v${VERSION}\"" action.yml || {
  echo "ERROR: action.yml default version does not match v${VERSION}" >&2
  exit 1
}
grep -q "version: \"${VERSION}\"" site/demo.html || {
  echo "ERROR: site/demo.html SARIF version does not match ${VERSION}" >&2
  exit 1
}
grep -q "## \[${VERSION}\]" CHANGELOG.md || {
  echo "ERROR: CHANGELOG.md missing section for [${VERSION}]" >&2
  exit 1
}

echo "==> Checking required site assets"
for f in \
  site/index.html \
  site/docs.html \
  site/rules.html \
  site/demo.html \
  site/404.html \
  site/favicon.svg \
  site/robots.txt \
  site/sitemap.xml \
  site/.nojekyll \
  site/assets/hero-banner.png \
  site/assets/architecture.png \
  site/assets/og-card.png; do
  if [ ! -f "${f}" ]; then
    echo "ERROR: missing required file ${f}" >&2
    exit 1
  fi
done

echo "==> cargo fmt --all -- --check"
cargo fmt --all -- --check

echo "==> cargo clippy --workspace --all-targets --offline -- -D warnings"
cargo clippy --workspace --all-targets --offline -- -D warnings

echo "==> cargo test --workspace --offline"
cargo test --workspace --offline

echo "==> cargo doc --workspace --no-deps --offline"
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline

echo "==> cargo deny check"
cargo deny check

echo "==> All pre-release checks passed for v${VERSION}!"
