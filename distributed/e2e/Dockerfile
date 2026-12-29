# Image of `prometheus-distributed` with the `route` and `ingest` roles, built by the
# `prometheus-e2e` harness from the repository root as build context.
#
# cargo-chef builds the dependencies in a layer of their own, keyed by the manifests and
# `Cargo.lock` only, so that a change to the workspace sources rebuilds only its crates. The
# Cargo registry and git checkouts live in BuildKit cache mounts, so that a change to
# `Cargo.lock` downloads only what changed.

ARG RUST_VERSION=1.100.1

FROM rust:${RUST_VERSION}-slim-bookworm AS chef
# `rust-toolchain.toml` asks for clippy and rustfmt, which the image does not have and the build
# does not need; pinning the image's toolchain keeps rustup from downloading them.
ARG RUST_VERSION
# GNU ld needs more memory to link the binary than a small Docker VM has; lld needs a fraction.
ENV RUSTUP_TOOLCHAIN=${RUST_VERSION} \
    CARGO_TERM_COLOR=never \
    CARGO_PROFILE_DEV_DEBUG=0 \
    RUSTFLAGS="-C link-arg=-fuse-ld=lld"
RUN apt-get update \
 && apt-get install -y --no-install-recommends lld \
 && rm -rf /var/lib/apt/lists/* \
 && cargo install cargo-chef --locked --version 0.1.79
WORKDIR /src

FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
# `dev` compiles faster and with less memory than `release`, which matters more for tests than
# the speed of the binary.
ARG CARGO_PROFILE=dev
ARG FEATURES=router,ingester
COPY --from=planner /src/recipe.json recipe.json
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo chef cook --locked --profile "${CARGO_PROFILE}" --recipe-path recipe.json \
    -p prometheus-distributed --no-default-features --features "${FEATURES}"
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    cargo build --locked --profile "${CARGO_PROFILE}" \
    -p prometheus-distributed --no-default-features --features "${FEATURES}" \
 && install -D "target/$([ "${CARGO_PROFILE}" = dev ] && echo debug || echo "${CARGO_PROFILE}")/prometheus-distributed" \
    /out/prometheus-distributed

FROM debian:bookworm-slim
COPY --from=builder /out/prometheus-distributed /usr/local/bin/prometheus-distributed
RUN mkdir /data
ENTRYPOINT ["/usr/local/bin/prometheus-distributed"]
