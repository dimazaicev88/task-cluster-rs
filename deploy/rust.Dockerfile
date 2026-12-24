# syntax=docker/dockerfile:1

# Сборка любого Rust-бинарника workspace: передать ARG PACKAGE
# (например, server или rust-worker).
FROM rust:1-slim-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY examples ./examples
COPY migrations ./migrations
COPY tests/load ./tests/load
ARG PACKAGE
RUN cargo build --release --package "$PACKAGE"

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
ARG PACKAGE
COPY --from=build /app/target/release/$PACKAGE /usr/local/bin/app
ENTRYPOINT ["app"]
