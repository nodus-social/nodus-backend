# Entrypoints — one binary, eight roles

Status: current · Last revised: 2026-11-23

`nodus` is one binary that can start any of the eight services, or the API, media
worker, docs and propagator together as `aio`. The deployed units are untouched:
each still starts `/usr/local/bin/nodus-<service>`, and each of those is a
two-line wrapper around a public run path in its own crate. The point of this
entrypoint is that the run path is called, not copied — `nodus api` and
`nodus-api` execute the same `nodus_server_api::run`, and every other role has
the same arrangement with its own crate.

The single binary is built and installed by `deploy/lxc/deploy.sh` alongside the
role binaries (`/usr/local/bin/nodus`), and it is verified there, but no unit
uses it yet: every `ExecStart=` still names `nodus-api` and friends.

## The roles

| Role | Calls | Listens on | Reads |
| --- | --- | --- | --- |
| `api` | `nodus_server_api::run()` | `NODUS_BIND`, default `0.0.0.0:3000` | the API's environment: `NODUS_BIND`, `NODUS_TRUSTED_PROXIES`, `NODUS_DATABASE_URL`, `NODUS_DOMAIN`, `NODUS_BASE_URL`, `NODUS_AUTH_SECURE_COOKIES`, `NODUS_REGISTRATIONS_OPEN`, `NODUS_AUTHORIZED_FETCH`, `NODUS_SMTP_HOST`, `NODUS_SMTP_PORT`, `NODUS_SMTP_USERNAME`, `NODUS_SMTP_PASSWORD`, `NODUS_SMTP_FROM`, `NODUS_SMTP_TLS`, `NODUS_REQUIRE_EMAIL_CONFIRMATION`, `NODUS_RATE_LIMIT_PUBLIC_RPM`, `NODUS_RATE_LIMIT_PUBLIC_BURST`, `NODUS_RATE_LIMIT_RESOLVE_RPM`, `NODUS_RATE_LIMIT_RESOLVE_BURST`, `NODUS_RATE_LIMIT_INTERNAL_RPM`, `NODUS_RATE_LIMIT_INTERNAL_BURST`, `NODUS_INTERNAL_SOURCES`, `NODUS_OUTBOUND_CONCURRENCY`, `NODUS_OUTBOUND_PER_HOST_RPM`, `NODUS_OUTBOUND_PER_HOST_BURST`, `NODUS_OUTBOUND_GLOBAL_RPM`, `NODUS_OUTBOUND_GLOBAL_BURST`, `NODUS_OUTBOUND_ACQUIRE_TIMEOUT_MS`, `NODUS_TELEMETRY_SOCKET` / `NODUS_TELEMETRY_BIND`, bootstrap and instance settings |
| `media-worker` | `nodus_server_media::run()` | `NODUS_BIND`, default `0.0.0.0:3000` | `NODUS_BIND`, `NODUS_DATABASE_URL`, `NODUS_MEDIA_DIR`, `NODUS_MEDIA_VARIANTS_DIR`, `NODUS_MEDIA_NODE`, `NODUS_MEDIA_ENDPOINT`, `NODUS_MEDIA_CLUSTER_TOKEN`, `NODUS_MEDIA_REPAIR`, `NODUS_MEDIA_REPAIR_SECS`, `NODUS_MEDIA_VIDEO_CODEC` (`vp8` default / `vp9`), `NODUS_TELEMETRY_SOCKET` |
| `scan` | `nodus_server_scan::run()` | nothing, unless telemetry is configured: then `NODUS_TELEMETRY_SOCKET` or `NODUS_TELEMETRY_BIND` | `NODUS_DATABASE_URL`, the scanner endpoints, the sweep interval, `NODUS_TELEMETRY_SOCKET` / `NODUS_TELEMETRY_BIND` |
| `prune` | `nodus_server_prune::run()` | nothing, unless telemetry is configured, as `scan` | `NODUS_DATABASE_URL`, `NODUS_MEDIA_DIR`, `NODUS_TELEMETRY_SOCKET` / `NODUS_TELEMETRY_BIND` |
| `docs` | `nodus_docs::run()` | `NODUS_BIND`, default `0.0.0.0:3006`; gRPC `NODUS_DOCS_GRPC_BIND`, default `0.0.0.0:3007`; telemetry on `NODUS_TELEMETRY_SOCKET` / `NODUS_TELEMETRY_BIND` | `NODUS_BIND`, `NODUS_DOCS_GRPC_BIND`, `NODUS_DOCS_ARCHIVE_DIR`, `NODUS_TELEMETRY_SOCKET` / `NODUS_TELEMETRY_BIND` |
| `propagator` | `nodus_propagator::run()` | `NODUS_BIND`, default `0.0.0.0:3008`; gRPC `NODUS_PROPAGATOR_GRPC_BIND`, default `0.0.0.0:3009`; telemetry on `NODUS_TELEMETRY_SOCKET` / `NODUS_TELEMETRY_BIND` | `NODUS_BIND`, `NODUS_PROPAGATOR_GRPC_BIND`, `NODUS_PROPAGATOR_BATCH_MS`, `NODUS_PROPAGATOR_MAX_BATCH`, `NODUS_TELEMETRY_SOCKET` / `NODUS_TELEMETRY_BIND` |
| `sync-provider` | `nodus_sync_provider::run()` | `NODUS_SYNC_PROVIDER_BIND` / `NODUS_BIND`, default `0.0.0.0:3010` | `NODUS_BIND`, `NODUS_DATABASE_URL`, `NODUS_DOMAIN`, `NODUS_BASE_URL`, `NODUS_SYNC_PROVIDER_BIND`, `NODUS_SYNC_FULL_POLICY`, `NODUS_SYNC_FULL_ALLOWLIST`, `NODUS_SYNC_INTERACTIONS_COALESCE_MS`, `NODUS_SYNC_EVENT_RETENTION_SECS`, `NODUS_SYNC_HTTP3_ALT_SVC` |
| `sync-listener` | `nodus_sync_listener::run()` | nothing, unless telemetry is configured, as `scan` | `NODUS_DATABASE_URL`, `NODUS_DOMAIN`, `NODUS_BASE_URL`, `NODUS_SYNC_PEERS`, `NODUS_SYNC_TRANSPORT`, `NODUS_SYNC_SUPPRESS_AP_PUSH`, `NODUS_FEDERATION_KEY_PATH` / `NODUS_FEDERATION_KEY`, `NODUS_TELEMETRY_SOCKET` / `NODUS_TELEMETRY_BIND` |
| `aio` | the api, media-worker, docs and propagator run paths | API on `NODUS_BIND`, media on `NODUS_MEDIA_BIND` (default `0.0.0.0:3003`), docs on `NODUS_DOCS_BIND` (default `0.0.0.0:3006`, opt-out `NODUS_AIO_DISABLE_DOCS=1`), propagator on `NODUS_PROPAGATOR_BIND` (default `0.0.0.0:3008`, opt-out `NODUS_AIO_DISABLE_PROPAGATOR=1`) | the sets above, read once per role; each role gets its own address instead of `NODUS_BIND` |

`aio` is api plus media, docs and propagator. The remaining roles are
deliberately not in it: `scan`, `prune` and `sync-listener` are long-running loops
rather than listeners, and `sync-provider` keeps its own failure domain. Folding
them in would give one process the failure domain of eight services.

## Topology telemetry

Every standalone role serves gRPC telemetry when `NODUS_TELEMETRY_SOCKET` or
`NODUS_TELEMETRY_BIND` is set, and stops that listener on graceful shutdown. The API's
admin topology view reads `NODUS_TELEMETRY` once (`name=unix:/path` or
`name=http://host:port`), keeps the first entry for a duplicated name, adds the
answering process when it is not already listed, and sorts the nodes by name. The
full active-role list is:

```text
NODUS_TELEMETRY=api=unix:/var/lib/nodus/run/api-telemetry.sock,api2=unix:/var/lib/nodus/run/api2-telemetry.sock,media=unix:/var/lib/nodus/run/media-telemetry.sock,media2=unix:/var/lib/nodus/run/media2-telemetry.sock,scan=unix:/var/lib/nodus/run/scan.sock,prune=unix:/var/lib/nodus/run/prune.sock,docs=unix:/var/lib/nodus/run/docs.sock,propagator=unix:/var/lib/nodus/run/propagator.sock
```

Drop the pair for any role this deployment does not run. The retired `feed` and
`calc` roles are not part of it.

## `NODUS_TRUSTED_PROXIES`

Comma-separated CIDRs of reverse proxies whose `X-Forwarded-For` header a TCP listener may
read. Unset or empty by default: a TCP listener publishes the accepted socket peer and
ignores the header, so a directly exposed service has no spoofing surface. Set it to the
ingress that fronts the service — the API units set `10.0.1.2/32`, CT 100's Caddy. A peer
inside the list can choose the address the service records and checks against `ip_block`,
so never include a client network or an untrusted subnet; a Unix-socket listener already
trusts its local ingress and needs no entry here. A malformed value stops the service at
startup naming the value. The transport reads the variable once per HTTP listener. The
observed caller it resolves is also the anonymous key for the API's inbound rate limiter;
see `docs/09-deployment.md` for the internal SSR source list and multi-replica limits.

`nodus` with no arguments, `nodus --help` and `nodus -h` print the roles and
exit 0. Any other first argument exits 2 and names the accepted set.

`--dry-run` — or `NODUS_ROLE_DRY_RUN=1` — makes any role print
`nodus <role> dry run: would start <run path> on <address>` and exit 0 without
binding anything, reading the role's own environment exactly as the real path
would. It exists so `services/nodus/tests/roles.rs` can prove each role reaches
its own run path without starting another server; it is not a deployment knob.

`aio` runs the two run paths as tasks on one runtime with one shutdown token: a
role that fails, or that returns before anyone asked it to stop, stops the other
and the process exits non-zero. It does not leave a process that looks healthy
while half its listeners are gone. When both are asked to stop, each gets ten
seconds to finish before the process gives up on it.

`NODUS_AIO_ANNOUNCE_SECS=<n>` makes `aio` print `nodus aio: api on <addr>` and
`nodus aio: media on <addr>`, then raise the stop signal after `<n>` seconds. It
exists so the same test can dial both ports and watch the process exit on its
own; it is not a deployment knob either.

## From a unit to a role

Nothing is switched over yet. The host runs the eight units; this table is what
each would become if it ever did.

| Deployed unit | Today | Would become |
| --- | --- | --- |
| `nodus-api` | `/usr/local/bin/nodus-api` | `nodus api` |
| `nodus-media` | `/usr/local/bin/nodus-media` | `nodus media-worker` |
| `nodus-scan` | `/usr/local/bin/nodus-scan` | `nodus scan` |
| `nodus-prune` | `/usr/local/bin/nodus-prune` | `nodus prune` |
| `nodus-docs` | `/usr/local/bin/nodus-docs` | `nodus docs` |
| `nodus-propagator` | `/usr/local/bin/nodus-propagator` | `nodus propagator` |
| `nodus-sync-provider` | `/usr/local/bin/nodus-sync-provider` | `nodus sync-provider` |
| `nodus-sync-listener` | `/usr/local/bin/nodus-sync-listener` | `nodus sync-listener` |

A unit that moved would keep its `Environment=` lines and change only `ExecStart`
to `/usr/local/bin/nodus <role>`; the addresses above are the units' own
(`nodus-api` 3001, `nodus-media` 3003), not the defaults.

## Why not `aio` in production

The production host already runs the eight units, which is the same split `aio`
creates plus the four roles it leaves out. Replacing them with one `aio`
process would trade eight independent failure domains for one, lose per-unit
`ReadWritePaths` and restart policy, and would still need `nodus-scan`,
`nodus-prune`, `nodus-sync-provider` and `nodus-sync-listener` alongside it.
`aio` is for a single-container deployment and for tests; do not run it on the
production host.
