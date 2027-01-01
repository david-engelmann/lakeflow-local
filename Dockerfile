# syntax=docker/dockerfile:1

FROM rust:1.95-bookworm AS builder
WORKDIR /app

COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates

RUN cargo build --release --locked --bin lakeflow-local

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/lakeflow-local /usr/local/bin/lakeflow-local

WORKDIR /workspace
ENTRYPOINT ["lakeflow-local"]
CMD ["--help"]
