# syntax=docker/dockerfile:1

# Standalone nodus-backend image: the six Nodus server binaries, published to
# GHCR by .github/workflows/docker.yml.
#
# The image is built from a multi-repo, superproject-style context root, not
# from this repository alone. Every tree is one Cargo dependency graph:
# nodus-backend reaches sdk/, server-sdk/ and recommender/ by path, so all four
# must sit next to each other under the context root:
#
#     <context>/
#       nodus-backend/   this repository (the Cargo workspace)
#       sdk/             nodus-social/nodus-sdk
#       server-sdk/      nodus-social/nodus-server-sdk
#       recommender/     nodus-social/nodus-recommender
#
# Build from the directory that holds those four trees:
#
#     docker build -f nodus-backend/Dockerfile -t nodus-backend:dev .
#
# Dockerfile.dockerignore beside this file keeps that context to the four trees
# (no target/, dist/, .git/, docs or local .env files). The workflow checks the
# three sibling repositories out beside nodus-backend and builds with the root
# directory as the context.
#
# The six binaries are built on bookworm so the runtime image (also bookworm)
# sees the same glibc. One image carries every role; the deployment picks the
# binary with `command`.

ARG RUST_VERSION=1-bookworm

FROM rust:${RUST_VERSION} AS build
WORKDIR /src
COPY . /src
# COPY stamps every file with the same mtime, and cargo's freshness check compares mtimes:
# with a warm target cache, an unchanged mtime makes cargo believe a crate is up to date,
# so a build can link an old `nodus-server-store` rlib against a new `nodus-server-api`
# (E0425 at `crates/api/src/media.rs:812` is how that surfaced) or silently ship stale
# code. Touching the sources makes every fingerprint older than the sources it describes:
# an incremental build is traded for a build that matches the context.
RUN find /src -type f \( -name '*.rs' -o -name 'Cargo.toml' -o -name 'Cargo.lock' \) \
      -exec touch {} +
WORKDIR /src/nodus-backend
# The cargo registry and the target directory are cache mounts: with a warm persistent
# builder the first build pays for the dependency graph and later builds only recompile
# what changed. CI has no such builder to reuse — its GHA cache carries layers, not cache
# mounts — so a build of a tree it has not seen compiles from scratch. The binaries are
# copied into the stage afterwards, because a cache mount itself is not part of the image.
# --locked is deliberately absent: the sibling checkouts are whatever the context carries
# (in CI, the default branches beside this commit), which may differ from the committed
# Cargo.lock. Cargo resolves inside the image layer instead, so the checkout is untouched
# and the image builds the tree it was given.
RUN --mount=type=cache,target=/usr/local/cargo/registry,id=nodus-cargo-registry \
    --mount=type=cache,target=/usr/local/cargo/git,id=nodus-cargo-git \
    --mount=type=cache,target=/src/nodus-backend/target,id=nodus-server-target \
    cargo build --release \
      --bin nodus-api --bin nodus-media --bin nodus-feed --bin nodus-scan \
      --bin nodus-prune --bin nodus-calc \
 && mkdir -p /out \
 && cp target/release/nodus-api target/release/nodus-media target/release/nodus-feed \
       target/release/nodus-scan target/release/nodus-prune target/release/nodus-calc /out/

FROM debian:bookworm-slim AS runtime
ENV DEBIAN_FRONTEND=noninteractive
# The commits of the four trees this runtime was built from, stamped by the workflow as
# `nodus-backend@<sha>,sdk@<sha>,server-sdk@<sha>,recommender@<sha>` in that order (default
# `unknown` for local builds). The label is the only evidence a running container carries
# about the code inside it.
ARG NODUS_PINS=unknown
LABEL nodus.pins=$NODUS_PINS
# ffmpeg/ffprobe are how the API renders image and video variants in-process; the media
# service itself only serves the bytes the shared volume holds.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl ffmpeg tini \
 && rm -rf /var/lib/apt/lists/*

COPY --from=build /out/ /usr/local/bin/

RUN useradd --system --uid 10001 --create-home --home-dir /var/lib/nodus nodus \
 && mkdir -p /var/lib/nodus/media/variants \
 && chown -R nodus:nodus /var/lib/nodus

USER nodus
WORKDIR /var/lib/nodus

EXPOSE 3000
ENTRYPOINT ["/usr/bin/tini", "--"]
