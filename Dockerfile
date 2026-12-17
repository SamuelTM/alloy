# Worker for Linux. Mount a copy of cluster/worker on /alloy.
FROM rust:1-slim-trixie AS build
WORKDIR /src
COPY . .
RUN cargo build --release --bin alloy-worker

FROM python:3.13-slim-trixie
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/
COPY --from=build /src/target/release/alloy-worker /usr/local/bin/
CMD ["alloy-worker", "/alloy/node-config.toml"]
