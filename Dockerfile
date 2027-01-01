# syntax=docker/dockerfile:1

FROM rust:1.95-bookworm AS builder
WORKDIR /app

COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates

RUN cargo build --release --locked --bin lakeflow-local

FROM debian:bookworm-slim
LABEL org.opencontainers.image.title="lakeflow-local" \
      org.opencontainers.image.description="Offline Databricks Asset Bundles & Lakeflow / DLT DAG, expectation, and Auto-CDC validator emitting SARIF 2.1.0" \
      org.opencontainers.image.source="https://github.com/david-engelmann/lakeflow-local" \
      org.opencontainers.image.licenses="MIT"

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --shell /usr/sbin/nologin lakeflow

COPY --from=builder /app/target/release/lakeflow-local /usr/local/bin/lakeflow-local

WORKDIR /workspace
USER lakeflow
ENTRYPOINT ["lakeflow-local"]
CMD ["--help"]
