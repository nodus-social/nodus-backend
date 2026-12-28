# Nodus backend

A Mastodon-compatible server written in Rust: async, multi-threaded, with
Kubernetes workers. It speaks the Mastodon client API so existing apps work, and
serves its own server-rendered frontend from `nodus-web`.

Status: **shipped and deployed** (running behind Caddy with split role containers).

Nodus backend is not affiliated with, endorsed by, or sponsored by Mastodon GmbH.
"Mastodon" is a trademark of Mastodon GmbH and is used here only to describe
compatibility.

## What it is, and what it refuses to be

It is a server: accounts, posts, media, follows, timelines, moderation, and the
client API that every Mastodon app expects. Federation by ActivityPub follows in a
later milestone, deliberately behind the client API, so that the expensive part
(signatures, delivery, remote actors) lands on a surface that already works.
Authentication is Mastodon OAuth by default and can delegate account login to an
OIDC provider without changing the client flow (`docs/10-auth.md`).

It is not a proxy in front of someone else's instance, and it is not a hosting
product. One deployment serves one instance. There is no multi-tenancy, no
per-tenant schema, no admin API for provisioning instances.

| Project | Role |
| --- | --- |
| `nodus-backend` (this repo) | the instance: API, storage, workers, federation |
| `nodus-web` | the frontend; gains an SSR entrypoint that this server mounts |
| `nodus-sdk` | the wire contract and client state machine, used by the web client |
| `nodus-recommender` | the recommendation service; **independent**, see `docs/01-architecture.md` |

## Layout

```text
nodus-backend/
├── docs/                  design, architecture, auth, deployment
├── crates/
│   ├── core/              ids, visibility, sanitisation, pure logic (no I/O)
│   ├── store/             sqlx, migrations (through 0089), queries
│   ├── api/               axum router: Mastodon/Misskey/Nodus API, streaming, backfill
│   ├── auth/              OAuth 2.1, custom OIDC, invites, session IP security
│   ├── media/             media serving, processing, cluster replication
│   ├── proto/             internal gRPC service definitions
│   ├── federation/        ActivityPub: WebFinger, actors, inbox/outbox, delivery
│   └── {calc,feed,mail,prune,runtime,scan,storage,telemetry,transport}/
├── services/
│   ├── api/               API role binary (`nodus-api`)
│   ├── calc/              calculator role binary (`nodus-calc`)
│   ├── docs/              OpenAPI & API documentation service (`nodus-docs`)
│   ├── feed/              feed role binary (`nodus-feed`)
│   ├── media/             media role binary (`nodus-media`)
│   ├── nodus/             all-in-one umbrella binary (`nodus`)
│   ├── propagator/        internal gRPC update propagation service (`nodus-propagator`)
│   ├── prune/             prune role binary (`nodus-prune`)
│   └── scan/              scan role binary (`nodus-scan`)
└── Cargo.toml
```

## Running it

Requires a Postgres 15+ database with `pg_trgm`. A Redis-compatible Valkey is optional:
with `NODUS_VALKEY_URL` unset, home timelines are read from Postgres; set it to serve them
from a cache shared by every replica (`docs/15-home-timelines.md`). Live streaming events
remain local to the replica the client connected to.

```bash
export DATABASE_URL=postgres://nodus:nodus@localhost:5432/nodus
cargo run -p nodus-nodus           # monolith umbrella binary
cargo run -p nodus-api             # split API role on :3001
```

Key shipped subsystems:
- **Auth, invites, custom OIDC & session security**: `0086_invites_and_oidc.sql`, `0088_session_security.sql`, real client IP extraction via `NODUS_TRUSTED_PROXIES`, and privacy-preserving session IP anomaly checks (`docs/10-auth.md`).
- **Cached translations**: prunable Postgres translation cache (`0087_translations.sql`).
- **Remote graph backfill**: persisted cursor/completion state (`0089_account_graph_backfill.sql`) with Misskey native `POST /api/users/{followers,following}` fast path (100 full user records/page), ActivityPub `OrderedCollection` fallback, diff-stop gated on initial completion, and `x-nodus-backfill: pending` header while active.
- **Internal update propagation**: `services/propagator` and `services/docs` (OpenAPI/API docs).

Verification (CI enforces `warnings = "deny"` and `RUSTFLAGS=-D warnings`; Rust edition **2021** — no `let` chains):

```bash
cargo fmt --all -- --check
RUSTFLAGS="-D warnings" cargo clippy --workspace --lib --bins -- -D warnings
cargo test -p nodus-server-api --lib
```

## Docs

| Doc | Covers |
| --- | --- |
| `docs/00-scope.md` | what is in each milestone, what is out of scope and why |
| `docs/01-architecture.md` | crates, request path, process model, how the pieces talk |
| `docs/02-api-compat.md` | the Mastodon client API surface we promise and how it is tested |
| `docs/03-federation.md` | ActivityPub design, signatures, delivery, what "compatible" means |
| `docs/04-storage.md` | schema, id strategy, migrations, media |
| `docs/05-workers.md` | job kinds, leases, scaling on Kubernetes |
| `docs/06-ssr.md` | how `nodus-web` is mounted and where the boundary sits |
| `docs/07-decisions.md` | decisions with the reason each was made |
| `docs/08-nodus-protocol.md` | batch, event subscription and state-hash history sync |
| `docs/09-deployment.md` | monolith default, split gRPC profile, media and federation workers |
| `docs/10-auth.md` | Mastodon OAuth, optional OIDC/MAS-style identity provider |
| `docs/11-service-boundaries.md` | service crates, gRPC contracts, monolith/strict/split modes |
| `docs/15-home-timelines.md` | home-timeline Valkey fan-out, fallback, provisioning and runbook |
| `docs/media-cluster.md` | media placement and replication, range answers, the two-node proof |
| `docs/16-capabilities.md` | what `/api/v1/meta` publishes, how the SDK baselines a protocol, which doors the shell draws |
| `docs/18-sharding.md` | the store classified for sharding: which tables have one owner, which replicate whole, which are cross-shard |

Capabilities are the contract between those three vocabularies: read `docs/16-capabilities.md`
before adding a route, a `Feature` variant or a `Surface`.
