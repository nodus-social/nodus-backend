# syntax=docker/dockerfile:1

# nodus-backend binaries: one shared workspace build of all eight role binaries.
#
# The build runs from a multi-repo, superproject-style context root, not from
# this repository alone. Every tree is one Cargo dependency graph: nodus-backend
# reaches sdk/ and server-sdk/ by path, so all three must sit next to each other
# under the context root:
#
#     <context>/
#       nodus-backend/   this repository (the Cargo workspace)
#       sdk/             nodus-social/nodus-sdk
#       server-sdk/      nodus-social/nodus-server-sdk
#
# This file compiles the binaries and exports them; `Dockerfile.runtime` beside
# it layers each role's runtime image on top of them, so a change to a runtime
# package never recompiles Rust and the eight binaries compile once for all eight
# images. Build the binaries from the directory that holds those three trees:
#
#     docker buildx build --target binaries \
#       --output type=local,dest=dist -f nodus-backend/Dockerfile .
#
# That writes nodus-{api,media,scan,prune,docs,propagator,sync-provider,
# sync-listener} into dist/. Then build a role against that directory as the
# `binaries` build context:
#
#     docker buildx build -f nodus-backend/Dockerfile.runtime \
#       --build-context binaries=dist --target runtime-api \
#       -t nodus-backend-api:dev .
#
# The eight published images are ghcr.io/nodus-social/nodus-backend-{api,media,
# scan,prune,docs,propagator,sync-provider,sync-listener}.
#
# Dockerfile.dockerignore beside this file keeps that context to the three trees
# (no target/, dist/, .git/, docs or local .env files). The workflow checks the
# two sibling repositories out beside nodus-backend and builds this target
# from the root directory as the context.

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
      --bin nodus-api --bin nodus-media --bin nodus-scan \
      --bin nodus-prune --bin nodus-docs --bin nodus-propagator \
      --bin nodus-sync-provider --bin nodus-sync-listener \
 && mkdir -p /out \
 && cp target/release/nodus-api target/release/nodus-media \
       target/release/nodus-scan target/release/nodus-prune \
       target/release/nodus-docs target/release/nodus-propagator \
       target/release/nodus-sync-provider target/release/nodus-sync-listener /out/

# The exported artifact of this file: every role binary at the root of a scratch
# image, so `--output type=local,dest=dist` writes `dist/nodus-api` and its seven
# siblings and `--from=binaries` in Dockerfile.runtime reads them back. Runtime
# stages live in Dockerfile.runtime so the eight images can be built (and rebuilt)
# without touching the workspace compile above.
FROM scratch AS binaries
COPY --from=build /out/ /
