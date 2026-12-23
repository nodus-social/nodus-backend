# syntax=docker/dockerfile:1

# Per-role nodus-backend images, built from one shared workspace build.
#
# The images are built from a multi-repo, superproject-style context root, not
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
# Build one role from the directory that holds those four trees:
#
#     docker build -f nodus-backend/Dockerfile --target runtime-api \
#       -t nodus-backend-api:dev .
#
# The build stage compiles every binary once; each `runtime-<role>` stage then
# copies only that role's binary and installs only its runtime packages
# (ffmpeg/ffprobe are in the api and media images alone). The six published
# images are ghcr.io/nodus-social/nodus-backend-{api,media,feed,scan,prune,calc}.
#
# Dockerfile.dockerignore beside this file keeps that context to the four trees
# (no target/, dist/, .git/, docs or local .env files). The workflow checks the
# three sibling repositories out beside nodus-backend and builds each target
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
      --bin nodus-api --bin nodus-media --bin nodus-feed --bin nodus-scan \
      --bin nodus-prune --bin nodus-calc \
 && mkdir -p /out \
 && cp target/release/nodus-api target/release/nodus-media target/release/nodus-feed \
       target/release/nodus-scan target/release/nodus-prune target/release/nodus-calc /out/

# Common runtime for every role: bookworm to match the build stage's glibc, CA roots for
# outbound TLS, tini as PID 1, and the shared non-root user. Labels/ENV declared here are
# inherited by each role stage.
FROM debian:bookworm-slim AS runtime-base
ENV DEBIAN_FRONTEND=noninteractive
# The commits of the four trees this runtime was built from, stamped by the workflow as
# `nodus-backend@<sha>,sdk@<sha>,server-sdk@<sha>,recommender@<sha>` in that order (default
# `unknown` for local builds). The label is the only evidence a running container carries
# about the code inside it.
ARG NODUS_PINS=unknown
LABEL nodus.pins=$NODUS_PINS
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tini \
 && rm -rf /var/lib/apt/lists/*

# Every role that listens binds `NODUS_BIND`, default `0.0.0.0:3000` (the systemd units
# move api to 3001 and media to 3003; `scan`, `prune` and `calc` listen only when a
# telemetry socket or bind is configured).
EXPOSE 3000

RUN useradd --system --uid 10001 --create-home --home-dir /var/lib/nodus nodus \
 && mkdir -p /var/lib/nodus/media/variants \
 && chown -R nodus:nodus /var/lib/nodus

USER nodus
WORKDIR /var/lib/nodus
ENTRYPOINT ["/usr/bin/tini", "--"]

# ffmpeg and its ffprobe turn uploads into variants: ffmpeg re-encodes video and
# animated images, ffprobe reads video dimensions (`nodus_server_media::process`).
# `nodus-api` spawns both in-process while it handles an upload
# (`crates/api/src/media.rs`), so the API image needs them as much as the media image
# does. `feed`, `scan`, `prune` and `calc` never spawn them and stay on `runtime-base`.
# `runtime-base` runs as the unprivileged user, so the install takes root back for that
# layer alone.
FROM runtime-base AS runtime-with-ffmpeg
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends ffmpeg \
 && rm -rf /var/lib/apt/lists/*
USER nodus

FROM runtime-with-ffmpeg AS runtime-api
COPY --from=build /out/nodus-api /usr/local/bin/nodus-api
CMD ["nodus-api"]

FROM runtime-with-ffmpeg AS runtime-media
COPY --from=build /out/nodus-media /usr/local/bin/nodus-media
CMD ["nodus-media"]

FROM runtime-base AS runtime-feed
COPY --from=build /out/nodus-feed /usr/local/bin/nodus-feed
CMD ["nodus-feed"]

FROM runtime-base AS runtime-scan
COPY --from=build /out/nodus-scan /usr/local/bin/nodus-scan
CMD ["nodus-scan"]

FROM runtime-base AS runtime-prune
COPY --from=build /out/nodus-prune /usr/local/bin/nodus-prune
CMD ["nodus-prune"]

FROM runtime-base AS runtime-calc
COPY --from=build /out/nodus-calc /usr/local/bin/nodus-calc
CMD ["nodus-calc"]
