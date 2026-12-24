# 04 — Storage

Status: draft · Last revised: 2026-11-07

Postgres owns everything except media blobs. Timelines are materialised in a table,
not computed at read time, because a home timeline is read far more often than it is
written and must page deterministically with `max_id`.

## Ids

26-character Crockford base32 ULIDs, lowercase, generated in-process with a
monotonic component inside the same millisecond.

- **Lexicographic order equals creation order**, so `id > $cursor ORDER BY id` is a
  correct `since_id` query without a second index.
- **No autoincrement**, so ids are mintable by any replica and by the worker.
- **Opaque to clients**; nothing outside `crates/core/src/id.rs` parses them.

Remote objects keep their own URI as the foreign key (`status.uri`, unique), because
a remote status must be addressable by the id its origin gave it. Local statuses have
`uri NULL` and are addressed by our id.

## Tables

```text
account(id, username, domain NULL, display_name, note, avatar_ref, header_ref,
        fields jsonb, emojis jsonb, roles jsonb, locked, bot, created_at,
        suspended_at, silenced_at,
        last_status_at, followers_count, following_count, statuses_count,
        remote_followers_count NULL, remote_following_count NULL,
        remote_statuses_count NULL, remote_backfill_at NULL, remote_backfill_failed,
        remote_outbox_at NULL, remote_outbox_failed, remote_outbox_next NULL,
        private_key_ref, public_key_pem, inbox_url, shared_inbox_url, uri)
follow(id, account_id, target_account_id, uri, created_at, reblogs, notify)
status(id, account_id, uri NULL, content, content_html, spoiler_text, visibility,
       sensitive, in_reply_to_id, in_reply_to_account_id, reblog_of_id NULL,
       edited_at, created_at, local, deleted_at, language,
       favourites_count, reblogs_count, replies_count)
status_mention(status_id, account_id)
status_tag(status_id, tag)
media_attachment(id, status_id NULL, account_id, digest, content_type, size,
                 width, height, blurhash, description, meta jsonb, created_at)
timeline_entry(account_id, status_id, kind, created_at, PRIMARY KEY (account_id, status_id, kind))
favourite(account_id, status_id, created_at, uri NULL, PRIMARY KEY (account_id, status_id))
bookmark(account_id, status_id, created_at, PRIMARY KEY (account_id, status_id))
notification(id, account_id, kind, from_account_id, status_id, created_at, seen_at)
oauth_app(id, client_id, client_secret_hash, redirect_uris text[], scopes, name, website)
oauth_token(id, app_id, account_id, token_hash, scopes, created_at, revoked_at, last_used_at)
session / invite / report / instance_block / account_domain_block
job(id, kind, priority, payload jsonb, subject_id, attempts, earliest_at,
    locked_by, locked_until, last_error, created_at, finished_at)
```

`timeline_entry.kind` is `home` or `list`; `public` and `tag` timelines are queries
over `status` (they are global and cannot be materialised per user), with the
`(visibility, created_at DESC)` index doing the work.

The `remote_*` columns on `account` are the lazy backfill of a remote profile: the
counts the peer publishes, when its actor document and its outbox were last read, and
where the outbox walk stopped. NULL means the peer has not told us, which is not `0` —
the DTO prefers a `remote_*` count for a remote account and falls back to the stored
column when it is absent. A row a profile load backfilled carries an id dated to when it
was published, so a paged profile stays in the account's chronological order.

`emojis` stores the custom emoji an actor published as `{shortcode, url}` entries.
`roles` stores profile roles/tags as `{name, color, icon_url, description, badge}`, with
`name` and `description` kept as plain text. Remote accounts fill both from the actor
document or Misskey's `users/show`; local accounts use `roles` for the tags their owner
sets through `update_credentials`. `purge_due` erases both columns with the rest of a
tombstone's profile.

## Fan-out: the big-account problem

Fan-out-on-write makes every post a `followers_count`-row insert. At 100 000
followers that is a 100 000-row write in a worker, and the status is invisible to
most followers for minutes.

We therefore use **two lanes**:

| Follower count | Lane | Mechanism |
| --- | --- | --- |
| < 50 000 | materialised | worker inserts `timeline_entry(home)` for each follower in batches of 5 000 |
| ≥ 50 000 | merged at read | no fan-out; `GET /timelines/home` unions the materialised slice with `status WHERE account_id IN (followed big accounts) AND id < cursor` |

The threshold is `BIG_ACCOUNT_THRESHOLD = 50_000` in `crates/core`, one constant for
producer and reader. A status that crosses the threshold keeps its already-written
entries; the reader's union dedupes by `status_id`, so a transition never shows a
post twice or drops it.

## Deletion

`DELETE /api/v1/statuses/:id` sets `deleted_at`, deletes `timeline_entry` rows for
that status in the same transaction, and enqueues `deliver(Delete)` for remote
followers. Rows are kept (tombstoned) for 30 days so a late `Announce` or reply can
be rejected instead of resurrecting content the author deleted. `prune` removes them.

## Media

Blobs are content-addressed: `sha256(digest)` is the storage key, so the same upload
twice costs one object. Storage is an object store (S3-compatible) with a local
filesystem backend for development, behind `trait BlobStore`. Variants are produced by
`media_process`, not in the request: upload answers `202` with a `media_attachment`
whose `url` is null until the worker finishes, exactly as Mastodon's async flow does.

Variants are stored in `media_variant` as three layers:

| layer | purpose | lifetime |
|---|---|---|
| `preview` | WebP preview for timelines/feed, max 1280px | semi-permanent, pruned with the status |
| `compressed` | WebP image / multi-resolution WebM video, max 4096px | 24-72 hours, recreated on demand |
| `lossless` | untouched upload for art marked by the author | semi-permanent, opt-in only |

Every image and GIF is re-encoded to WebP; every video is decoded with GStreamer
and rendered as multi-resolution WebM. The original bytes are never the default
remote cache. This bounds federation growth: a remote post that nobody opens
keeps only its preview variant.

Lossless originals are a per-upload opt-in. Accounts can also default the opt-in
separately for images and videos with `lossless_images_default` and
`lossless_videos_default`, so memes stay compressed unless the author asks for
the archive copy.

Administrators can restrict lossless uploads per account and per kind with
`lossless_images_allowed` and `lossless_videos_allowed`; a denied request for a
lossless layer is rejected rather than silently downgraded. `POST
/api/v1/admin/accounts/{id}/lossless` sets both flags.

Processing starts on upload, not on post. A `media_attachment` carries
`processing_state` (`pending|processing|ready|failed`), `processing_progress`
and `processing_error`, so the composer can show a progress wheel and the final
variant sizes before the status exists. The untouched original is kept for 24
hours after upload; if the author has not opted into lossless by then, the
`prune` worker deletes it. Marking the post lossless flips the variant to
retained.

## Migrations

`sqlx` migrations, forward-only, one directory, numbered. Every migration runs inside
a transaction and must be additive within a release (add column, backfill, then a
later release drops the old one), because the rollout runs migrations before the new
pods start and a worker from the previous release keeps running during it.
