# 09 — Deployment topology

Status: design · Last revised: 2026-11-13

The default deployment is a **monolith**: one `nodus` process, one Postgres, and an
optional Redis. Federation and the Nodus extensions are capabilities of that process,
not separate services. Splitting roles out is an operational choice for scale or
isolation, never a requirement for a working instance.

## One binary, several roles

```text
nodus --roles=api,worker,federation
```

| Role | Responsibility |
| --- | --- |
| `api` | Mastodon client API, OAuth, ActivityPub inbox/outbox, Nodus extensions |
| `worker` | Postgres job loop: fan-out, delivery, ingest, media, prune |
| `federation` | federation-specific workers and scheduler |
| `web` | optional SSR mount; absent in API-only deployments |

With no `--roles`, all roles run in one process. The same code runs in every role;
the flag only decides which loops and routers start. In-process calls use the same
traits as the out-of-process transport, so a monolith is not a separate
implementation with separate bugs.

```mermaid
flowchart LR
  client[["Mastodon app / browser"]]
  remote[["remote instance"]]
  subgraph nodus["nodus (one process by default)"]
    api["api + ext"]
    workers["worker loops"]
    fed["federation loops"]
  end
  pg[("Postgres")]
  redis[("Redis (optional)")]
  obj[["object storage"]]

  client --> api
  remote --> api
  api --> pg
  api -.-> redis
  workers --> pg
  workers -.-> redis
  fed --> pg
  fed -->|"signed HTTPS"| remote
  workers --> obj
```

## Split topology, when it is justified

The split profile is one **database service** and N **logic services**, talking
gRPC:

```text
                    ┌────────────────────┐
  clients ────────▶ │ nodus-api (N)      │
                    │ stateless          │
                    └─────────┬──────────┘
                              │ gRPC (domain RPCs)
                    ┌─────────▼──────────┐
                    │ nodus-store (1)    │
                    │ schema + queries   │
                    └─────────┬──────────┘
                              │ SQL
                           Postgres

  federation workers (N) ────┘
  media workers (N) ─────────┘
```

- The gRPC boundary exposes **domain operations** (`load_home`, `create_status`,
  `claim_jobs`), never raw SQL or a generic query language. A database service that
  accepts SQL over gRPC has all the coupling of a shared database plus a network
  hop.
- `nodus-store` is the only process with database credentials in split mode. It
  owns migrations and transactions; the logic services own HTTP, rendering and
  policy.
- The API is stateless. Streaming state is in Redis, durable state is in Postgres,
  and any replica can serve any request.
- The in-process implementation and the gRPC client implement the same Rust trait.
  `--topology=single` selects the in-process one; `--topology=split` requires
  `NODUS_STORE_URL`.
- gRPC is internal: mTLS or a private network, no public listener. The public
  contract stays HTTP/ActivityPub.

### Why not microservices by default

Every extra process adds a failure mode, a deploy step and a version skew. A single
instance's traffic does not need independent scaling of reads and writes. Start with
the monolith; split the store first when database connection pressure or blast-radius
isolation demands it, then workers by queue class.

## Media

Media is **not** a single global service. It is a stateless worker pool over shared
object storage. Images and GIFs are always transcoded to WebP; videos are
transcoded with GStreamer to multi-resolution WebM. Lossless originals are kept
only on request (per upload, or an account default split between images and
videos):

- upload writes a `media_attachment` row, generates blurhash, and starts the
  processor;
- the monolith processes variants in-process; every API replica needs its own
  `ffmpeg`/`ffprobe` today (`NODUS_FFMPEG`, `NODUS_FFPROBE`), with both libvpx
  encoders present (`ffmpeg -encoders | grep libvpx` lists `libvpx` and
  `libvpx-vp9`);
- video renditions are encoded by `NODUS_MEDIA_VIDEO_CODEC`, `vp8` or `vp9`,
  **default `vp8`**; the container is WebM and the content type `video/webm`
  either way. VP8 is the default because this host has no hardware encoder: VP8
  encodes several times faster in software than VP9, and at the renditions we
  publish the quality and size difference is small. `vp9` is the opt-in for a
  host that can spend the time. Any other value fails startup with both accepted
  values and the default in the message;
- variant files live under `NODUS_MEDIA_VARIANTS_DIR` (default
  `NODUS_MEDIA_DIR/variants`), keyed by SHA-256;
- `GET /api/v1/media/{id}` reports `pending|processing|ready|failed` and progress;
- the hourly prune task removes expired compressed variants and unrequested
  originals after the 24h lossless window.

### CDN cache

Variant URLs are content-addressed (`media/{source}/{layer}/{variant}`), so they
can be served `immutable`. The API emits `Cache-Control` from
`nodus_server_media::CachePolicy`:

- preview/lossless: `public, max-age=2592000, s-maxage=2592000, immutable`
- compressed: `public, max-age=259200, s-maxage=259200` (72 hours, refreshed on demand)

A CDN may retain the short layer longer than the origin; the origin's `prune`
pass only deletes expired `compressed` rows and never touches a status's
preview layer. Purging a status or account purges all three keys.

Uploads are direct: an attachment is referenced by a live status, an account's avatar or
header, a published profile style, the owner's private client style, a library cover, or a
scheduled post. The hourly prune worker removes local uploads older than 24 hours that no
holder names (including attachments of soft-deleted statuses) and then unlinks the variant
and original digests that no remaining row references.

A single media service would be a throughput bottleneck and a single point of
failure for every image on the instance. Co-locating media workers with the
monolith is fine at small scale; scaling them out is just more replicas. A GPU
transcode pool is a separate worker class if it is ever needed.

## Mail

Transactional mail is optional. Setting `NODUS_SMTP_HOST` turns on the sender; with it
unset there is no SMTP connection, no confirmation message, and every account created
through registration is recorded as confirmed at creation. A partially configured SMTP
(a host without `NODUS_SMTP_FROM`, or a username without a password) is logged at
`warn` and treated as unset, so the instance keeps serving.

The variables are read once at API startup:

| Variable | Meaning |
| --- | --- |
| `NODUS_SMTP_HOST` | Mail server. Unset (or empty) means no sender; this is the switch that enables the rest. |
| `NODUS_SMTP_PORT` | Defaults to `587` for `starttls`, `465` for `implicit`, `25` for `none`. |
| `NODUS_SMTP_TLS` | `starttls` (default), `implicit`, or `none`. `none` is only for a relay on the same trusted network. |
| `NODUS_SMTP_USERNAME` | Optional; must be set together with `NODUS_SMTP_PASSWORD`. |
| `NODUS_SMTP_PASSWORD` | Optional; must be set together with `NODUS_SMTP_USERNAME`. |
| `NODUS_SMTP_FROM` | Required when a host is set. The envelope and header sender. |
| `NODUS_REQUIRE_EMAIL_CONFIRMATION` | `true` refuses a post or a follow from an account whose address has not been confirmed. Default `false`. |

With the switch **on**, `POST /api/v1/statuses` and `POST /api/v1/accounts/{id}/follow`
answer `403` with a message naming the confirmation until the link is followed. The
switch cannot work without a sender: an instance started with
`NODUS_REQUIRE_EMAIL_CONFIRMATION=true` and no `NODUS_SMTP_HOST` exits at startup with
an error naming both variables. Keep it off while bringing mail up, confirm the sender
works, then turn it on. Accounts registered while no sender was configured are recorded
as confirmed at creation, so enabling the switch later does not lock them out; only
accounts that received a confirmation message are held. Credentials that predate the
`confirmed_at` column are `NULL` and are treated as unconfirmed: on an existing
instance, backfill `account_credential.confirmed_at` for those accounts before turning
the switch on, or enable it only on a fresh instance.

The confirmation link is `{NODUS_BASE_URL}/auth/confirm/{token}`. It is single-use,
expires after 48 hours, and the token is stored hashed. A successful follow of the link
records `account_credential.confirmed_at`.

Delivery is transactional through `email_outbox`: in one transaction with the account
or message that caused it, never inline with the request. A worker drains the table
every five seconds. A failed send increments `attempts` and stores `last_error`; after
five attempts the row is left alone with its last error for an operator to inspect.
Mail failures never fail the request that queued the message.

## Logging and abuse alerts

Every request is logged by `tower_http::trace::TraceLayer` with method, path,
status and latency. Rejections with `401`, `403` or `429` are additionally
persisted in `admin_alert` and logged at `warn` with the remote address. An
administrator can list and acknowledge them at
`GET /api/v1/admin/alerts` and `POST /api/v1/admin/alerts/{id}/ack`; the first
bootstrap account is an administrator. Alert inserts are best-effort and never
change the response.

## Crawler and outbound abuse guards

The API bounds anonymous remote expansion in two process-local guards. Both read their
configuration once at startup and refuse a malformed or non-positive value by naming the
variable in the startup error.

### Inbound rate limiting

`crates/api/src/ratelimit` limits the public surfaces that can trigger remote expansion:
`/api/v2/search`, `/api/v1/search`, `/api/v1/accounts/lookup`, `/api/v1/accounts/{id}`
(including `statuses`, `followers` and `following`), `/api/v1/statuses/{id}` (including
`context`) and `/api/v1/pages/{profile,status}/{id}`. Other routes, including timelines,
health checks and the authenticated write API, are not classified and carry no
`RateLimit-*` headers.

- **Identity.** A valid bearer token is keyed by account id; anonymous callers are keyed
  by the observed peer address. The peer comes from the transport: a socket peer unless
  it is inside `NODUS_TRUSTED_PROXIES`, in which case the rightmost `X-Forwarded-For` hop
  appended by that trusted proxy is used. A token is verified with the same store lookup
  the auth extractor uses, so the bucket key does not bypass authentication.
- **Tiers.** Ordinary public reads use the public token bucket; `resolve=true` on either
  search path uses the stricter resolution bucket and additionally requires an
  authenticated caller (`401` without one, and `read:search` scope when authenticated).
  Ordinary non-resolve search stays public and rate-limited.
- **Internal SSR.** Peers listed in `NODUS_INTERNAL_SOURCES` use a separate internal
  bucket with a separate key prefix, so server-rendered reads do not spend a visitor's
  budget and a visitor cannot collide with the SSR lane. The default list is loopback
  (`127.0.0.1/32,::1/128`). If SSR calls the API from another address (for example
  CT 100 behind Caddy), add that address/CIDR to `NODUS_INTERNAL_SOURCES` on every API
  replica. Keep the list to the SSR source only: anything listed gets the higher budget.
  When the SSR frontend is mounted in the same process it makes no loopback HTTP call and
  needs no entry.
- **Response.** An allowed response carries `RateLimit-Limit`, `RateLimit-Remaining` and
  `RateLimit-Reset`; a refused request answers `429` with the JSON error body,
  `Retry-After` and the same `RateLimit-*` headers. Every hit is logged at `warn` through
  the existing abuse-alert layer without token material.

| Variable | Default | Meaning |
| --- | --- | --- |
| `NODUS_RATE_LIMIT_PUBLIC_RPM` | `120` | public token refill per minute |
| `NODUS_RATE_LIMIT_PUBLIC_BURST` | `30` | public burst capacity |
| `NODUS_RATE_LIMIT_RESOLVE_RPM` | `10` | `resolve=true` refill per minute |
| `NODUS_RATE_LIMIT_RESOLVE_BURST` | `5` | `resolve=true` burst capacity |
| `NODUS_RATE_LIMIT_INTERNAL_RPM` | `600` | internal SSR lane refill per minute |
| `NODUS_RATE_LIMIT_INTERNAL_BURST` | `100` | internal SSR lane burst capacity |
| `NODUS_INTERNAL_SOURCES` | `127.0.0.1/32,::1/128` | comma-separated observed peer IPs/CIDRs that receive the internal lane; empty keeps the default |

### Outbound request-triggered fetch budget

`crates/api/src/remote_budget` puts one guard in front of request-triggered outbound
fetches: profile metadata refresh and outbox revisit, actor resolution, remote status
counts, quote fetches, media hashing for content sets, thread backfill, Misskey API
reads, and collection reads linked from actor documents. The detached link-preview
refresh a local publish starts also takes a slot from this guard before fetching; link
previews keep their own background/per-host semaphores and per-task time budget as a
stricter local ceiling, while read paths still serve stored cards only and never fetch.
Inbox activity handling keeps its unguarded actor resolution and outbox delivery uses its
own client, so a crawler exhausting this budget cannot stop federation delivery or
signature checks.

The guard combines a bounded concurrency semaphore, a per-host token bucket, a
whole-process token bucket, bounded host/gate maps, and single-flight gates keyed by the
account id or resolution target so parallel views of one account collapse into one
fetch. When a fetch is refused, the attempt is treated as local truncation rather than a
peer failure: stored rows and stored counts are still served, optional
enrichment/thread/count refresh is skipped, a link-preview refresh is skipped without
recording a failed card, no peer-failure retry window is recorded, and the request does
not become a `500`, `502` or `503`. Refusals are counted and logged at `debug`
(`request-triggered outbound fetch skipped: budget exhausted`).

| Variable | Default | Meaning |
| --- | --- | --- |
| `NODUS_OUTBOUND_CONCURRENCY` | `8` | maximum concurrent request-triggered fetches |
| `NODUS_OUTBOUND_PER_HOST_RPM` | `60` | per-host token refill per minute |
| `NODUS_OUTBOUND_PER_HOST_BURST` | `10` | per-host burst capacity |
| `NODUS_OUTBOUND_GLOBAL_RPM` | `240` | whole-process token refill per minute |
| `NODUS_OUTBOUND_GLOBAL_BURST` | `40` | whole-process burst capacity |
| `NODUS_OUTBOUND_ACQUIRE_TIMEOUT_MS` | `250` | how long a fetch waits for a concurrency slot before it is skipped |

### Multi-replica and edge limits

Both guards live in the API process's memory. They reset on restart and every API
replica keeps its own buckets, so with `N` API replicas the fleet permits up to `N`
times the configured inbound and outbound rates; a deployment that needs a strict fleet
number must divide the per-process setting by `N` and/or put a global per-IP rate limit
in front of the replicas at the reverse proxy/edge. The API's `/api/v2/search?resolve=true`
and `/api/v1/search?resolve=true` paths are good candidates for a stricter edge rule.
`NODUS_TRUSTED_PROXIES` must match the ingress on every replica so the rate-limit key and
`ip_block` see the same caller, and `NODUS_INTERNAL_SOURCES` must name the SSR's observed
source on every replica. The `RateLimiter` and `RemoteBudget` types are the seams a later
shared Redis/Valkey bucket implementation would replace; today no Redis is needed for
these limits, so a Redis outage does not disable them.

## Redis: which workers need it

Postgres is the source of truth for jobs, timelines, sessions and sync logs. Redis
is a fast, lossy coordination layer and is **optional**; losing it degrades
streaming and rate limiting, not data.

| Worker / role | Uses Redis for | If Redis is down |
| --- | --- | --- |
| `stream` / event fan-out | pub/sub across API replicas, resume cursor cache | each replica serves only its own connections; clients reconnect and resync |
| `deliver` | per-host token bucket, short lease hints | fall back to Postgres lease and a local rate limiter |
| `ingest_remote` | dedupe/in-flight marker, negative cache | duplicate fetches are possible; still correct |
| `media_process` | hot digest lookup, progress marker | redo work; object store digest remains authoritative |
| `prune` / scheduler | singleton lock | Postgres advisory lock is the fallback |
| API read cache | short-lived instance/relationship cache | read Postgres |

The `stream` and `deliver` workers are the two that benefit most: the first needs
cross-replica fan-out, the second needs a rate limiter shared by every replica.
Neither may make Redis authoritative. A Redis flush must be a cache miss, not data
loss.

## Federation surface: full, limited, off

Federation is a runtime policy and a compile-time capability:

```text
NODUS_FEDERATION=off       no inbox/outbox, no remote fetch; local-only instance
NODUS_FEDERATION=limited   allowlist or outbound-only; see below
NODUS_FEDERATION=full      normal ActivityPub delivery and discovery
```

The binary can be built without federation support at all
(`--no-default-features --features api,worker`). In that build the routes are not
registered, not merely rejected.

`limited` covers the common "small instance" policies:

- **allowlist**: only listed domains may deliver or be fetched;
- **outbound-only**: local posts may be delivered to followed remote actors, but
  unsolicited inbound activities are rejected;
- **read-only public**: WebFinger and actor documents are served, inbox delivery is
  accepted only for follows already established;
- **forwarding**: an operator can forward a restricted set of endpoints to another
  host (for example, a hosted media proxy or an existing moderation service)
  instead of enabling the full local implementation.

Endpoint forwarding is explicit per route, not a generic reverse proxy. The
forwarded request keeps its signature and body; the local server still enforces
auth, rate limits and the allowlist. A forwarded endpoint that is unavailable is a
`503`, never a silent local fallback with different semantics.

## Federation workers

Federation is not one loop. Each class has its own failure behaviour and can scale
independently:

| Worker | Work | Retry / ordering |
| --- | --- | --- |
| `inbox` | verify signature/digest, dedupe activity id, apply in one transaction | fast reject; duplicate is a no-op |
| `deliver` | one signed POST per inbox, shared inbox preferred | per-host queue, Retry-After, exponential backoff, 10 attempts |
| `fetch_actor` | WebFinger + actor document, key refresh | 15 min cache, one refetch on signature failure |
| `fetch_status` | status/thread backfill by URI | 5 min cache, bounded depth |
| `sync` | hash-diff backfill from a peer | forward from known hash, resumable |
| `media_cache` | remote attachment mirroring | content-addressed, no duplicate download |
| `prune` | dead followers, expired keys, old tombstones | singleton |

All of them use the same Postgres lease queue as local workers. The `deliver`
worker is the only one that talks to arbitrary remote hosts, so it gets the per-host
concurrency limit and the Redis token bucket; a hostile instance must not delay
deliveries to everyone else.

## Smallest deployment

One LXC/VM:

```text
nodus --roles=api,worker,federation --listen 0.0.0.0:3000
postgresql (local)
redis (optional, local)
object storage (local filesystem or S3)
```

For a single-user or small instance this is the recommended shape. No Kubernetes,
no service mesh, no gRPC.

## Running the current binary

The repository now has a working monolith binary in `crates/server`:

```text
NODUS_DATABASE_URL=postgres://nodus:nodus@localhost/nodus \
NODUS_DOMAIN=social.example \
NODUS_BASE_URL=https://social.example \
NODUS_BIND=0.0.0.0:3000 \
NODUS_MEDIA_DIR=/srv/nodus/media \
NODUS_MEDIA_VARIANTS_DIR=/srv/nodus/media/variants \
cargo run -p nodus-server
```

It runs migrations on startup, then serves the ActivityPub documents, the
Mastodon-compatible client API and the auth/OAuth routes from one listener.
`--migrate-only` applies migrations and exits. Uploaded bytes are stored in
`NODUS_MEDIA_DIR` (default `./media`); in a split deployment every API process
needs the same object store, not a per-container directory.

Set these three variables once to create the first local login:

```text
NODUS_BOOTSTRAP_EMAIL=admin@social.example
NODUS_BOOTSTRAP_USERNAME=admin
NODUS_BOOTSTRAP_PASSWORD=change-me
```

Bootstrap is idempotent: it creates the local account and credential only when
they do not exist. It does not reset an existing password. For an HTTP-only local
test set `NODUS_AUTH_SECURE_COOKIES=false`.

The `--roles` flag and split topology below are the target design; the current
binary starts the monolith surface only.

## Container image

Each role has its own `linux/amd64` Debian bookworm image, built from one shared
workspace build stage and carrying only that role's binary:

| Role | Image | Binary |
| --- | --- | --- |
| API | `ghcr.io/nodus-social/nodus-backend-api` | `nodus-api` (with `ffmpeg`/`ffprobe`) |
| media | `ghcr.io/nodus-social/nodus-backend-media` | `nodus-media` (with `ffmpeg`/`ffprobe`) |
| scan | `ghcr.io/nodus-social/nodus-backend-scan` | `nodus-scan` |
| prune | `ghcr.io/nodus-social/nodus-backend-prune` | `nodus-prune` |
| docs | `ghcr.io/nodus-social/nodus-backend-docs` | `nodus-docs` |
| propagator | `ghcr.io/nodus-social/nodus-backend-propagator` | `nodus-propagator` |
| sync-provider | `ghcr.io/nodus-social/nodus-backend-sync-provider` | `nodus-sync-provider` |
| sync-listener | `ghcr.io/nodus-social/nodus-backend-sync-listener` | `nodus-sync-listener` |

The entrypoint is `tini` and each image's default command is its binary, so no command
override is needed:

```bash
docker run -d --env-file nodus.env ghcr.io/nodus-social/nodus-backend-api
```

The API and media images carry `ffmpeg`/`ffprobe`; the API spawns them in-process when
it renders uploaded image and video variants, and the `scan`, `prune`, `docs`,
`propagator`, `sync-provider` and `sync-listener` images do not carry them.

`latest` and `main` follow the main branch and `sha-<short>` pins a commit; a `v*` tag
publishes the semver tags (`1.2`, `1.2.3`) beside the literal tag on every role image.
The `nodus.pins` label names the trees the image was built from, in the order
`nodus-backend@<sha>,sdk@<sha>,server-sdk@<sha>`.

### Building the images

The compile and the runtime layer are two Dockerfiles. `Dockerfile` compiles the whole
Cargo workspace once and exports all eight binaries from its `binaries` target;
`Dockerfile.runtime` holds every runtime stage and reads its binary from a `binaries`
build context, so a runtime package change never recompiles Rust. Build one role from
the context root that holds the three trees:

```bash
docker buildx build --target binaries --output type=local,dest=dist \
  -f nodus-backend/Dockerfile .
docker buildx build --build-context binaries=dist -f nodus-backend/Dockerfile.runtime \
  --target runtime-api -t nodus-backend-api:dev .
```

CI runs those two phases as two jobs: `binaries` compiles once, exports `dist/` and
uploads it as an artifact under the `backend` GHA cache scope; one `images` job per role
then builds its runtime image in parallel from that artifact and pushes only on `main`
or a `v*` tag.

Every role reads `NODUS_DATABASE_URL`; the API also needs `NODUS_DOMAIN` and
`NODUS_BASE_URL` (see `docs/entrypoints.md`). The container runs as uid 10001 and
keeps its state under `/var/lib/nodus` (media defaults to `/var/lib/nodus/media`), so
mount a volume there whenever the container's state should outlive it. Every image
declares port 3000: `nodus-api` and `nodus-media` bind `NODUS_BIND` (default
`0.0.0.0:3000`), `nodus-docs` binds `NODUS_BIND` (`:3006`) and
`NODUS_DOCS_GRPC_BIND` (`:3007`), `nodus-propagator` binds `NODUS_BIND` (`:3008`) and
`NODUS_PROPAGATOR_GRPC_BIND` (`:3009`), `nodus-sync-provider` binds
`NODUS_SYNC_PROVIDER_BIND` (`:3010`), and `scan`, `prune` and `sync-listener` listen
only when `NODUS_TELEMETRY_SOCKET` or `NODUS_TELEMETRY_BIND` is set. `docs` and
`propagator` serve telemetry on the same variables; every API replica needs
`NODUS_TELEMETRY` naming the full active role set (the list is in
`docs/entrypoints.md`).

## Kubernetes shape

When the monolith is no longer enough:

| Workload | Replicas | Scales on |
| --- | --- | --- |
| `nodus-api` | N | CPU + request rate |
| `nodus-store` | 1 (or 2 behind a leader) | connections / write latency |
| `nodus-worker` | M | job backlog by kind |
| `nodus-federation` | F | federation backlog, per-host fairness |
| `nodus-media` | K | media backlog |
| `nodus-auth` | optional | OIDC provider for SSO; failure blocks new logins, not existing tokens |
| `nodus-web` | included in API | request rate |
| Postgres | 1 primary + replicas | storage / read replicas |
| Redis | 1 + replica | optional |

Migrations run as a one-shot `nodus migrate` job before rollout. Workers from the
previous release may still be running, so migrations stay additive within a
release, as in `docs/04-storage.md`.

## Failure rules

- **Postgres unavailable:** API returns `503`; workers stop claiming; no writes are
  accepted. This is the only hard dependency.
- **Redis unavailable:** streaming reconnects and resyncs; delivery uses the
  Postgres lease and a local limiter; reads still work.
- **Object storage unavailable:** new media jobs retry; existing timelines still
  render text and cached URLs.
- **Store service unavailable (split):** API returns `503`; it does not fall back to
  a local database connection, because that would fork the source of truth.
- **Federation peer unavailable:** delivery backs off; sync diff resumes from the
  last acknowledged hash. Local posting never waits for a remote host.
- **External IdP unavailable:** existing scoped tokens keep working; new browser
  logins fail closed. The Mastodon client flow does not depend on the IdP after a
  token is issued.

## Configuration sketch

```toml
[server]
listen = "0.0.0.0:3000"
roles = ["api", "worker", "federation"]
topology = "single"          # single | split

[store]
url = "postgres://nodus@localhost/nodus"
grpc_listen = "127.0.0.1:50051"   # split only

[redis]
url = "redis://localhost:6379"    # omitted = disabled

[federation]
mode = "full"                # off | limited | full
allowlist = []
forward = {}                 # route -> upstream, limited mode only

[extensions]
enabled = ["batch", "events", "protocol"]
```
