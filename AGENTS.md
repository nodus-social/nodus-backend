# AGENTS.md — nodus-backend

Instance server backend (Rust **edition 2021**). Owns HTTP/ActivityPub API, auth/OIDC, storage & SQLx migrations, media processing, gRPC update propagation, federation, and remote backfill.

## Key Rules & Invariants

- **Rust edition 2021**: do **not** use `let` chains (`if let ... && ...`); use nested `if let`.
- **Warnings & CI**: `warnings = { level = "deny", priority = -1 }` in `Cargo.toml` and `RUSTFLAGS: -D warnings` in `.github/workflows/docker.yml`. Keep `#[cfg(test)] mod tests` at the **bottom** of source files (`clippy::items_after_test_module`).
- **Version tags only**: pin GitHub Actions and Docker base images to verified latest version tags (never commit hashes or `@sha256:` digests) with `Swatinem/rust-cache`.
- **Never run `cargo test -p nodus-server-api` without `--lib`** (integration tests require a live Postgres DB).
- **Services & images**: 8 published role images (`api`, `media`, `scan`, `prune`, `docs`, `propagator`, `sync-provider`, `sync-listener`) plus umbrella binary `services/nodus`.
- **Auth, invites, OIDC & session security**:
  - Built-in OAuth 2.1 + optional custom OIDC provider and account invitations/approvals (`0086_invites_and_oidc.sql`).
  - Extract real client IPs only through `NODUS_TRUSTED_PROXIES`.
  - Privacy-preserving session IP profile & suspicious-revocation analysis lives in `crates/auth/src/security.rs` (`0088_session_security.sql`).
- **Translations**: prunable Postgres cache (`0087_translations.sql`).
- **Remote follower/following graph backfill** (`crates/api/src/backfill/graph.rs`, `0089_account_graph_backfill.sql`):
  - Persist `(account_id, kind, next_cursor, completed_at)` in `account_graph_backfill`.
  - Prefer Misskey native `POST /api/users/{followers,following}` (100 full user records per page, `untilId` pagination); fall back to ActivityPub `OrderedCollection`.
  - **Never** diff-stop until `completed_at IS NOT NULL`.
  - Resolve local-domain users via `accounts::by_handle(pool, username, None)` instead of `upsert_remote`.
  - Emit `x-nodus-backfill: pending` header while a background graph walk is active.
  - Serialize background walks per remote host (max 1 active walk/host, `1.2s` between pages, `30` pages/burst, `2` concurrent ActivityPub actor fetches with `250ms` delay) and honor `429`/`503` + `Retry-After` host cooldowns (clamped `30s..=900s`).

## Local Checks

```bash
cargo fmt --all -- --check
RUSTFLAGS="-D warnings" cargo clippy --workspace --lib --bins -- -D warnings
cargo test -p nodus-server-api --lib
```
