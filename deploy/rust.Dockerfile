# syntax=docker/dockerfile:1

# Сборка любого Rust-бинарника workspace: передать ARG PACKAGE
# (например, server или rust-worker).
FROM rust:1-slim-bookworm AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY examples ./examples
ARG PACKAGE
RUN cargo build --release --package "$PACKAGE"

FROM debian:bookworm-slim
ARG PACKAGE
COPY --from=build /app/target/release/$PACKAGE /usr/local/bin/app
ENTRYPOINT ["app"]
