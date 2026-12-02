# Libraries: an author's ordered shelf of their own posts

A library is an author-owned, ordered series of that author's own statuses. It is not a
new post type and not a collection of other people's work. The author names it, writes a
summary, chooses a visibility, and picks an opaque `format` string that tells a reader how
to lay the posts out. The server stores the order and serves the list; the reader decides
what `pages-rtl` or `strip` means.

The first slice is library CRUD and the reader. Translation and editorial overlays are a
separate service behind an unpublished capability (§6); nothing in the library schema,
routes, or capability names mentions a genre, a language, or a page of artwork.

The four decisions this document assumes are fixed:

1. `Library` is a core object in `nodus-backend`: author-owned, ordered, own statuses only,
   with `name`, `summary`, `visibility`, opaque `format`, and a cover.
2. `GET /users/{name}/libraries/{slug}` is an ActivityPub `OrderedCollection` whose
   `orderedItems` are status URIs. Statuses stay plain Notes. `OrderedCollection` appears
   nowhere in the backend yet; the document is hand-built JSON beside the outbox in
   `crates/api/src/activitypub.rs`, following that module's style rather than adding AP
   types.
3. Translations are not core. They live in a separate service with its own database and
   are reached through an unpublished capability. The only shape this document fixes is
   `(status uri, attachment id, page index) -> overlay`.
4. The reader is a client concern. `format` is opaque to the server; the client owns the
   registry of formats it knows.

## 1. Schema

Migration `crates/store/migrations/0072_library.sql`, continuing `0071_relay.sql`. The
migration is additive: three new tables and two unique constraints that the composite
foreign keys below need on existing tables.

```sql
-- Libraries: an author's ordered series of their own posts.
--
-- A library is a view over statuses, not a new status type. The order is the whole
-- object, so a position is stored, not derived from a timestamp. Positions are sparse
-- after a status is deleted and are compacted only when the author explicitly removes an
-- item or replaces the order; an involuntary loss leaves a hole a reader can report,
-- never a silent renumbering that moves a reader's bookmark.

ALTER TABLE status
    ADD CONSTRAINT status_id_account_unique UNIQUE (id, account_id);
ALTER TABLE media_attachment
    ADD CONSTRAINT media_attachment_id_account_unique UNIQUE (id, account_id);

CREATE TABLE library (
    id             text        PRIMARY KEY,
    account_id     text        NOT NULL REFERENCES account (id) ON DELETE CASCADE,
    slug           text        NOT NULL,
    name           text        NOT NULL,
    summary        text        NOT NULL DEFAULT '',
    visibility     text        NOT NULL DEFAULT 'private',
    format         text        NOT NULL,
    cover_media_id text,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT library_slug_shape
        CHECK (slug ~ '^[a-z0-9]([a-z0-9-]{0,62}[a-z0-9])?$'),
    CONSTRAINT library_name_present CHECK (btrim(name) <> ''),
    CONSTRAINT library_name_len CHECK (char_length(name) <= 120),
    CONSTRAINT library_summary_len CHECK (char_length(summary) <= 2000),
    -- The server never interprets this string; the shape only keeps it URL-safe and
    -- bounded so the client registry can key on it without a second normalisation.
    CONSTRAINT library_format_shape
        CHECK (format ~ '^[a-z0-9][a-z0-9._-]{0,63}$'),
    CONSTRAINT library_visibility_known
        CHECK (visibility IN ('public', 'unlisted', 'private')),
    -- Target of the item composite foreign key. `id` alone is already unique; this exists
    -- because PostgreSQL requires a unique constraint on the exact columns a composite
    -- foreign key names.
    CONSTRAINT library_id_owner_unique UNIQUE (id, account_id),
    -- The cover must be the author's own attachment. The composite target is created above;
    -- SET NULL names only the nullable column so `account_id` survives the unlink.
    CONSTRAINT library_cover_owner_fk
        FOREIGN KEY (cover_media_id, account_id)
        REFERENCES media_attachment (id, account_id)
        ON DELETE SET NULL (cover_media_id)
);

-- A slug is per author, not global: two authors may both publish `spring-2024`.
CREATE UNIQUE INDEX library_account_slug_idx ON library (account_id, slug);

-- The public profile listing: public libraries, newest first. Private and unlisted rows
-- never enter this index; unlisted is reachable by slug, not by browsing.
CREATE INDEX library_public_idx ON library (account_id, created_at DESC)
    WHERE visibility = 'public';

CREATE TABLE library_item (
    library_id  text        NOT NULL,
    account_id  text        NOT NULL,
    position    integer     NOT NULL,
    status_id   text,
    status_uri  text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    -- Deferrable so `remove` can shift every later row down in one UPDATE; an immediate
    -- unique check can collide with a row that has not moved yet.
    CONSTRAINT library_item_pkey PRIMARY KEY (library_id, position)
        DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT library_item_position_nonnegative CHECK (position >= 0),
    CONSTRAINT library_item_status_uri_present CHECK (btrim(status_uri) <> ''),
    -- The item lives only while its library does, and the owner column is carried so the
    -- status FK can prove authorship rather than trusting the handler.
    CONSTRAINT library_item_library_fk
        FOREIGN KEY (library_id, account_id)
        REFERENCES library (id, account_id) ON DELETE CASCADE,
    -- "Own statuses only" is this constraint, not a handler check. A status that is not
    -- authored by the library's owner cannot be inserted even by a buggy caller.
    CONSTRAINT library_item_status_author_fk
        FOREIGN KEY (status_id, account_id)
        REFERENCES status (id, account_id) ON DELETE SET NULL (status_id),
    -- A status appears at most once. NULL status ids are tombstones after a hard delete;
    -- many of them are allowed, and each still has its own position.
    CONSTRAINT library_item_status_once UNIQUE (library_id, status_id)
);

-- The item's URI is snapshotted at insertion. A local status has `uri = NULL`
-- (`crates/store/src/statuses.rs:1124-1129`), so the handler stores the same fallback
-- `status_url` the AP module uses (`crates/api/src/activitypub.rs:2114-2118`). The
-- snapshot is what lets a tombstone keep its identity after the status row is gone.
CREATE INDEX library_item_status_idx ON library_item (status_id)
    WHERE status_id IS NOT NULL;

CREATE TABLE library_progress (
    account_id text        NOT NULL REFERENCES account (id) ON DELETE CASCADE,
    library_id text        NOT NULL REFERENCES library (id) ON DELETE CASCADE,
    status_id  text        REFERENCES status (id) ON DELETE SET NULL,
    page_index integer     NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, library_id),
    CONSTRAINT library_progress_page_nonnegative CHECK (page_index >= 0),
    -- `MEDIA_MAX_ATTACHMENTS = 4` (`crates/core/src/limits.rs:12`); a status can never
    -- have a fourth page index. The handler additionally checks it against that status's
    -- actual attachment count.
    CONSTRAINT library_progress_page_range CHECK (page_index <= 3)
);
```

### Why tombstone gaps, not compaction

Deleting a status is a soft delete: `statuses::delete_owned` sets `deleted_at`
(`crates/store/src/statuses.rs:1005-1014`; the remote path at `:392-393` does the same). The item row stays, keeps its position, and reads as a gap. A reader who
was on page 7 sees page 7 labelled deleted rather than page 8 silently becoming page 7.

Compaction on status deletion would corrupt every saved position and every shared link
that says "page 7". Append never renumbers. Only two author actions compact: removing an
item deliberately, and `PUT /items` (which is a reorder and therefore a new order). A hard
delete of the status row (account erasure, or the unboost cleanup at
`crates/store/src/statuses.rs:1498`) sets `status_id` to NULL through the composite FK.
The item keeps `status_uri` and the gap. A library dies with its author's account, so
erasure does not leave orphan shelves.

### Why the visibility invariant is not a CHECK

"Own statuses only" is a foreign key and lives in the database. "A public library contains
only publicly visible statuses" crosses two tables, and PostgreSQL CHECK constraints
cannot read another table. It is enforced in two places with different jobs:

- **Write time** (`POST`/`PUT /items`, and `visibility` becoming `public` or `unlisted`):
  reject with `422` when an item's status is `private` or `direct`. This is a usability
  guard: an author should learn at the moment of the mistake.
- **Read time** (API and AP): filter every item through the status's current visibility
  using `statuses::can_view_for_viewer` (`crates/api/src/statuses.rs:1051`). This is the
  security boundary, because a status can be edited to `private` after it was shelved. The
  reader is shown a `restricted` gap, not a silently shorter book.

The AP collection has no viewer and therefore emits only statuses whose visibility is
`public` or `unlisted` and whose `deleted_at` is NULL. The write-time check is never the
thing that protects a private post.

## 2. Store API

New module `crates/store/src/libraries.rs`, following `crates/store/src/lists.rs` and
`crates/store/src/collections.rs`: plain `pub async fn`s taking `&PgPool`, `FromRow` row
structs, `Id::new().to_string()` for new ids, and no authorization hidden in a query that
also hydrates. The store's `Store::batch`/`RowMap` (`crates/store/src/hydrate.rs`) is for
rows, never for permission: a batch that returns a row the viewer may not see has already
leaked it.

```rust
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct LibraryRow {
    pub id: String,
    pub account_id: String,
    pub slug: String,
    pub name: String,
    pub summary: String,
    pub visibility: String,
    pub format: String,
    pub cover_media_id: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct LibraryItemRow {
    pub position: i32,
    pub status_id: Option<String>,
    pub status_uri: String,
    /// The status's soft-delete flag; `None` once the status row is gone.
    pub deleted_at: Option<DateTime<Utc>>,
}

pub async fn libraries(pool: &PgPool, account_id: &str, max_id: Option<&str>, limit: i64)
    -> Result<Vec<LibraryRow>, sqlx::Error>;
pub async fn library(pool: &PgPool, account_id: &str, id: &str)
    -> Result<Option<LibraryRow>, sqlx::Error>;
pub async fn library_by_slug(pool: &PgPool, account_id: &str, slug: &str)
    -> Result<Option<LibraryRow>, sqlx::Error>;
pub async fn public_libraries(pool: &PgPool, account_id: &str, max_id: Option<&str>, limit: i64)
    -> Result<Vec<LibraryRow>, sqlx::Error>;

pub struct NewLibrary<'a> {
    pub slug: &'a str,
    pub name: &'a str,
    pub summary: &'a str,
    pub visibility: &'a str,
    pub format: &'a str,
    pub cover_media_id: Option<&'a str>,
}

pub struct LibraryPatch<'a> {
    pub name: Option<&'a str>,
    pub summary: Option<&'a str>,
    pub visibility: Option<&'a str>,
    pub format: Option<&'a str>,
    /// `None` leaves the cover alone; `Some(None)` clears it.
    pub cover_media_id: Option<Option<&'a str>>,
}

pub enum CreateError {
    CoverNotOwned,
    CoverNotImage,
    SlugTaken,
    Database(sqlx::Error),
}

pub enum PatchError {
    NotOwned,
    CoverNotOwned,
    CoverNotImage,
    VisibilityConflict { position: i32 },
    Database(sqlx::Error),
}

pub async fn create(pool: &PgPool, account_id: &str, new: NewLibrary<'_>)
    -> Result<LibraryRow, CreateError>;
pub async fn update(pool: &PgPool, account_id: &str, id: &str, patch: LibraryPatch<'_>)
    -> Result<LibraryRow, PatchError>;
pub async fn delete(pool: &PgPool, account_id: &str, id: &str)
    -> Result<bool, sqlx::Error>;

pub async fn items(pool: &PgPool, library_id: &str, after_position: i32, limit: i64)
    -> Result<Vec<LibraryItemRow>, sqlx::Error>;
pub async fn item_count(pool: &PgPool, library_id: &str) -> Result<i64, sqlx::Error>;

pub enum ItemsError {
    NotOwned,
    StatusNotFound(String),
    StatusDeleted(String),
    StatusNotOwned(String),
    StatusNotPublic(String),   // adding a private post to a public library
    StatusIsBoost(String),
    Duplicate(String),
    TooMany,
    Database(sqlx::Error),
}

pub struct NewItem<'a> {
    pub status_id: &'a str,
    /// The status URI snapshotted at insertion (`status_url`).
    pub status_uri: &'a str,
}

pub async fn append(pool: &PgPool, account_id: &str, library_id: &str,
    items: &[NewItem<'_>]) -> Result<Vec<LibraryItemRow>, ItemsError>;
pub async fn replace(pool: &PgPool, account_id: &str, library_id: &str,
    items: &[NewItem<'_>]) -> Result<Vec<LibraryItemRow>, ItemsError>;
pub async fn remove(pool: &PgPool, account_id: &str, library_id: &str,
    position: i32) -> Result<bool, sqlx::Error>;

pub struct ProgressRow {
    pub status_id: Option<String>,
    pub page_index: i32,
    pub updated_at: DateTime<Utc>,
}
pub async fn progress(pool: &PgPool, account_id: &str, library_id: &str)
    -> Result<Option<ProgressRow>, sqlx::Error>;
pub enum ProgressError {
    NotInLibrary,
    PageOutOfRange,
    Database(sqlx::Error),
}

pub async fn save_progress(pool: &PgPool, account_id: &str, library_id: &str,
    status_id: &str, page_index: i32) -> Result<(), ProgressError>;
pub async fn clear_progress(pool: &PgPool, account_id: &str, library_id: &str)
    -> Result<(), sqlx::Error>;
```

Rules the implementation must keep:

- **Snapshot the URI in the handler, not in the store.** A `library_item` stores
  `status_uri` so a tombstone survives a hard delete. `status_url`
  (`crates/api/src/activitypub.rs:2114-2118`) needs the instance URL from `AppState`, which
  the store does not have. The handler loads the requested statuses once with
  `statuses::by_ids`, builds `NewItem { status_id, status_uri }` with `status_url`, and the
  store re-reads them under `FOR SHARE` to validate. Two reads on a write is the price of
  keeping URL construction out of `crates/store`.
- **Every item write bumps the library.** `append`, `replace`, and `remove` end with
  `UPDATE library SET updated_at = now() WHERE id = $1` in the same transaction. The AP
  collection's `updated` and the DTO's `updated_at` would otherwise lie about a reorder.
  `save_progress` does not touch the library; a page turn is not an edit.
- **One statement per page, then one batch.** `items` is one query over `library_item`
  left-joined to `status` (`LEFT JOIN status s ON s.id = li.status_id`), ordered by
  `position`, `LIMIT $3` after `after_position`. The join carries `s.deleted_at` because
  `statuses::by_ids` filters soft-deleted statuses out; without the flag, a deleted post
  whose item still holds `status_id` is indistinguishable from one the reader may not see.
  The API collects the non-NULL `status_id`s and calls `nodus_server_store::statuses::by_ids`
  once (`crates/store/src/statuses.rs:82`), exactly as `crates/api/src/collections.rs:88-99`
  does. The page size, not the row count, decides how many statements build the payload.
  Hydration is `crate::pages::hydrate_statuses` (`crates/api/src/pages.rs:257`).
- **Authorization never batches.** Visibility is checked per status with
  `statuses::can_view_for_viewer`, at most `PAGE_MAX` (40) times per page. There is no
  `WHERE visibility IN (...)` shortcut that would become an authorization predicate.
- **Every write locks the library row.** `SELECT id FROM library WHERE id = $1 AND
  account_id = $2 FOR UPDATE` first. Otherwise two concurrent appends read the same
  `MAX(position)` and collide on the primary key. The lock is per library and held only
  for the transaction.
- **`append` reads the statuses `FOR SHARE`** and validates in one pass: exists, not
  deleted, `account_id` matches, `reblog_of_id IS NULL`, and (for a public/unlisted
  library) `visibility IN ('public','unlisted')`. The composite FK is the final backstop;
  these checks turn a constraint violation into a named 422.
- **`replace` deletes and re-inserts inside one transaction**, assigning positions
  `0..n-1`. This is the only write that compacts existing gaps.
- **`remove` deletes the item and subtracts one from every later position**, in one
  transaction, with `SET CONSTRAINTS library_item_pkey DEFERRED` before the `UPDATE`.
  Deliberate removal is the author's intent and leaves no gap. A per-row immediate unique
  check would fail halfway through the shift.
- **`update` to `public`/`unlisted`** first counts items whose status is private/direct or
  deleted; a non-zero count returns a validation error naming the first position. The
  same transaction updates the row.
- **Cover ownership is checked in the store, not only the handler**: the composite FK
  `(cover_media_id, account_id)` proves the attachment belongs to the author. The
  attachment must be an image (`content_type LIKE 'image/%'`); a table CHECK cannot see
  that column's value across tables, so the store returns `422` before the insert.

## 3. HTTP contract

New module `crates/api/src/libraries.rs`, mounted by `crate::router`, with routes in the
style of `crates/api/src/lists.rs:225-231`. All owner routes require `Auth`
(`crates/api/src/auth.rs:22`); scopes are checked with `require_scope` (`:34`). Public
reads use `MaybeAuth` (`crates/api/src/statuses.rs:21`) so an anonymous reader and a
signed-in reader share one route.

There are no `read:libraries`/`write:libraries` scopes. A library is a view over the
author's posts, and this tree already grants post views with the status scopes:
`crates/api/src/markers.rs:38,65` and `crates/api/src/tags.rs:39,52` both use
`read:statuses`/`write:statuses`. New scope names would break every client that holds a
narrow `read:statuses` token, so the library endpoints reuse those grants. A read of a
library is exactly as sensitive as a read of the posts it orders.

| # | Method and path | Auth | Scope | Body | Success |
| --- | --- | --- | --- | --- | --- |
| 1 | `GET /api/v1/libraries` | required | `read:statuses` | — | `200` `LibraryDto[]` + `Link`, owner's own, newest first |
| 2 | `POST /api/v1/libraries` | required | `write:statuses` | `LibraryForm` | `200` `LibraryDto` |
| 3 | `GET /api/v1/libraries/{id}` | required | `read:statuses` | — | `200` `LibraryPageDto` |
| 4 | `PATCH /api/v1/libraries/{id}` | required | `write:statuses` | `LibraryPatchForm` | `200` `LibraryDto` |
| 5 | `DELETE /api/v1/libraries/{id}` | required | `write:statuses` | — | `204` |
| 6 | `GET /api/v1/libraries/{id}/items` | required | `read:statuses` | — | `200` `LibraryItemDto[]` + `Link` |
| 7 | `POST /api/v1/libraries/{id}/items` | required | `write:statuses` | `{"status_ids":[…]}` | `200` `LibraryItemDto[]` (the appended items) |
| 8 | `PUT /api/v1/libraries/{id}/items` | required | `write:statuses` | `{"status_ids":[…]}` | `200` `LibraryItemDto[]` (the new order) |
| 9 | `DELETE /api/v1/libraries/{id}/items/{position}` | required | `write:statuses` | — | `204` |
| 10 | `GET /api/v1/libraries/{id}/progress` | required | `read:statuses` | — | `200` `{"progress": ProgressDto\|null}` |
| 11 | `PUT /api/v1/libraries/{id}/progress` | required | `write:statuses` | `ProgressForm` | `200` `{"progress": ProgressDto}` |
| 12 | `GET /api/v1/accounts/{id}/libraries` | optional | — | — | `200` `LibraryDto[]` + `Link`, public only |
| 13 | `GET /api/v1/accounts/{id}/libraries/{slug}` | optional | — | — | `200` `LibraryPageDto` |
| 14 | `GET /api/v1/accounts/{id}/libraries/{slug}/items` | optional | — | — | `200` `LibraryItemDto[]` + `Link` |

Route ordering does not affect axum's matcher, and no route here shadows another: the
literal `/libraries` and the parameterised `/accounts/{id}/libraries` differ in their
second segment. Keep the router in one `libraries` module grouped by resource: the owner
routes form the `/api/v1/libraries` prefix, and the public routes sit under the existing
`/api/v1/accounts` prefix. `ROUTE_SOURCES` in `crates/api/tests/capabilities.rs` sees both
files' literals; §6 names the one new `SURFACE_GROUPS` row and why the public prefix needs
none.

### DTOs

`LibraryDto`:

```json
{
  "id": "01J8Z9K4V0Q7M3T2R5N6P8W1XA",
  "account_id": "01J8Y...",
  "slug": "spring-2024",
  "name": "Spring 2024",
  "summary": "Twelve pages, read right to left.",
  "visibility": "public",
  "format": "pages-rtl",
  "cover": {
    "id": "01J8Z...",
    "url": "https://social.example/media/…/compressed.webp",
    "preview_url": "https://social.example/media/…/preview.webp",
    "width": 1600,
    "height": 2400,
    "description": "Cover: a red umbrella on a wet street"
  },
  "item_count": 12,
  "created_at": "2026-12-02T10:00:00Z",
  "updated_at": "2026-12-02T10:04:00Z"
}
```

`cover` is `null` when `cover_media_id` is NULL or the attachment is gone. `item_count`
counts rows, tombstones included; it is the number of positions a reader may encounter,
not the number of readable pages. `format` is returned byte-for-byte as stored; the API
never validates it against a registry.

`LibraryPageDto`:

```json
{
  "library": { "…LibraryDto…" },
  "items": [ { "…LibraryItemDto…" } ],
  "next_after_position": 39
}
```

`items` is the first page (`limit` clamped to `PAGE_MAX = 40`,
`crates/core/src/limits.rs:38`). `next_after_position` is the last position on the page
when another page exists, `null` otherwise. This makes the reader's first paint one call
and keeps `GET /items` for paging.

`LibraryItemDto`:

```json
{
  "position": 0,
  "status": { "…StatusDto…" },
  "status_uri": "https://social.example/statuses/01J8Z...",
  "reason": null
}
```

`status` is the normal status DTO, including `media_attachments` with their
`description` (the uploader's alt text, `crates/store/migrations/0001_init.sql:100-116`).
`reason` is one of:

- `null` — the status is present and the viewer may see it.
- `"deleted"` — the status is soft-deleted by its author (its `deleted_at` flag is set and
  the item still holds `status_id`) or its row is gone (the FK nulled `status_id`: a
  tombstone). `status` is `null`; `status_uri` is the snapshot, so the reader can name the
  missing page.
- `"restricted"` — the status exists and could still be fetched, but the viewer may not
  see it (a public library whose author later made a chapter private). `status` is `null`;
  `status_uri` is omitted, because the URI would reveal a post the reader cannot open.

`restricted` is only reachable by a reader who is not the library's owner:
`statuses::can_view_for_viewer` always admits the author, and an authentication that would
refuse the owner never reaches this route. The gap is visible but unnamed. Positions never
shift to hide it.

`ProgressDto`:

```json
{
  "status_id": "01J8Z...",
  "page_index": 1,
  "updated_at": "2026-12-02T10:05:00Z"
}
```

`page_index` is zero-based within the status's attachments, `0..=3`. It is meaningful for
`pages-rtl` and always `0` for `strip`. If the status is later removed from the library,
the client resumes at the first following present item; the server does not rewrite the
saved row.

### Request bodies and validation

`LibraryForm` (`POST`):

```json
{
  "slug": "spring-2024",
  "name": "Spring 2024",
  "summary": "",
  "visibility": "private",
  "format": "pages-rtl",
  "cover_media_id": null
}
```

- `slug` required, `^[a-z0-9]([a-z0-9-]{0,62}[a-z0-9])?$`, unique per account. It is
  immutable after creation: it is the AP URL, and changing it would break every shared
  link. `PATCH` with a different `slug` is `422`.
- `name` required, non-blank, ≤120 characters.
- `summary` ≤2000 characters, default `""`.
- `visibility` defaults to `private`. Accepts `public`, `unlisted`, `private`; `direct`
  is rejected with `422` — a library is a publication, not a conversation.
- `format` required, `^[a-z0-9][a-z0-9._-]{0,63}$`. The API does not check it against a
  list; an unknown format is a client-side "unsupported format" screen, not a 422.
- `cover_media_id` optional; must name an image attachment owned by the caller.

`LibraryPatchForm` (`PATCH`) accepts any subset of `name`, `summary`, `visibility`,
`format`, `cover_media_id`. `null` for `cover_media_id` clears the cover; an absent field
is unchanged. That is the triple state `Option<Option<T>>` and serde alone collapses it,
so copy `present_option` from `crates/api/src/drive.rs:144-180` (the same problem for a
folder's parent). `slug` is not accepted.

`status_ids` for `POST` and `PUT`:

- 1 to `LIBRARY_MAX_ITEMS = 1000` ids. `PAGE_MAX` (40) bounds a page, not a book; a
  manga volume can be a thousand positions. The constant is added to
  `crates/core/src/limits.rs` beside `PAGE_MAX`.
- `POST` appends in the given order and assigns `MAX(position)+1…`; a status already
  present is `422 "status is already in the library"`, not a silent skip. The append is
  rejected with `422` when it would take the library over `LIBRARY_MAX_ITEMS = 1000`.
- `PUT` replaces the whole order and renumbers from `0`; duplicate ids in the body are
  `422`. This is the reorder endpoint as well as the bulk edit endpoint.
- Reblogs are rejected: a library orders posts the author wrote, not boosts. Replies are
  allowed; a serialized thread is a legitimate library.

`DELETE /libraries/{id}/items/{position}` removes one position, including a tombstone
whose status is gone. The position is the item's identity: a status has none after a hard
delete, and a status id in the path would make the gap unremovable. Removing shifts every
later position down by one; progress is keyed by status id, so a reader's bookmark does
not move with the renumbering. An absent position is `404`.

`ProgressForm`:

```json
{ "status_id": "01J8Z...", "page_index": 1 }
```

The progress routes are readable by the library's owner and by any viewer who may read the
library; a private library is `404` to a non-owner, exactly like the public library route.
The handler resolves the library and applies the same visibility check as the reader
route before it calls the store, so a guessed library id cannot probe whether a status is
in a private shelf.

`status_id` must be present in the library at the time of the write, or `422`; `page_index`
must be less than that status's attachment count, or `422`. A text-only status has no
attachment, but it still has one page: `page_index = 0` is accepted for it, and anything
else is rejected. The upsert
overwrites unconditionally; there is no version field because a read position is not a
conflict-sensitive object (contrast `crates/store/src/markers.rs`, whose version prevents
a late request from moving a marker backwards).

### Error cases

| Status | When |
| --- | --- |
| `401` | `Auth` missing on routes 1–11 |
| `403` | token lacks the scope (`ApiError::forbidden`, `crates/api/src/error.rs`) |
| `404` | owner route names a library not owned by the caller (`"library does not exist"`); public route names a private library, a missing slug, or a missing account; AP route likewise |
| `422` | blank or overlong name/summary; bad slug or format shape; `direct` visibility; slug taken; cover not an owned image; changing visibility to `public`/`unlisted` while a non-public item is present; status not found, not owned, deleted, a boost, or private in a public library; duplicate id; progress status not in the library; `status_ids` empty or over 1000; `PATCH` attempts to change `slug` |
| `413` | not used; item bodies are bounded by the 1000-id check, not the body limit |
| `500` | anything from `sqlx` that is not a mapped constraint (`ApiError`'s generic body, `crates/api/src/error.rs`) |

A slug collision is `422`, not `409`: the API's error vocabulary is
`unauthorized/forbidden/not_found/unprocessable` and adding a status code for one field
would be a second dialect. The message names the field.

### Paging

`GET /api/v1/libraries` and `GET /api/v1/accounts/{id}/libraries` are pages too: `limit`
defaults to 20 and is clamped to `PAGE_MAX = 40`. They do not reuse `PageQuery`: that
extractor parses `max_id` as an integer (`crates/api/src/mastodon.rs:49`) and a library id
is a ULID. A small `LibraryPageQuery { limit, max_id: Option<String> }` pages with
`WHERE id < $cursor ORDER BY id DESC`; ULIDs are time-sortable (`crates/core/src/id.rs:29`),
so the cursor needs no second timestamp column. The next page is a `Link` header, exactly
as `crates/api/src/collections.rs:60-113` does for a shelf.

`GET /api/v1/libraries/{id}/items?limit=40&after_position=39` and its public twin
`GET /api/v1/accounts/{id}/libraries/{slug}/items` return the next positions in
ascending order and a `Link: <…?limit=40&after_position=79>; rel="next"` header when
more exist, following `crates/api/src/collections.rs:100-113`. `limit` defaults to 20 and
is clamped to `PAGE_MAX = 40` by `PageSize::clamp`. `after_position` is exclusive,
defaults to `-1`, and is an integer; a malformed value is `400` from the query extractor,
not `422`. There is no `max_id` cursor: positions are stable and sparse, and a status id
would page by the wrong key.

## 4. The ActivityPub document

`GET /users/{name}/libraries/{slug}` in `crates/api/src/activitypub.rs`, mounted on the
existing AP router beside `/users/{username}/outbox` (`:100-117`). No authentication, no
`Auth` extractor. The handler resolves the local account by username, loads the library by
`(account_id, slug)`, and returns `404` for a missing or `private` library. It is
hand-built `serde_json::json!`, like the outbox at `:198-250`, not a typed AP object.

Collection header:

```json
{
  "@context": "https://www.w3.org/ns/activitystreams",
  "id": "https://social.example/users/alice/libraries/spring-2024",
  "type": "OrderedCollection",
  "name": "Spring 2024",
  "summary": "Twelve pages, read right to left.",
  "totalItems": 12,
  "first": "https://social.example/users/alice/libraries/spring-2024?page=true",
  "published": "2026-12-02T10:00:00Z",
  "updated": "2026-12-02T10:04:00Z",
  "attachment": [
    {
      "type": "Document",
      "mediaType": "application/vnd.nodus.library+json",
      "name": "format",
      "content": "pages-rtl"
    }
  ]
}
```

Page (`?page=true&after_position=0`, at most `PAGE_MAX` items):

```json
{
  "@context": "https://www.w3.org/ns/activitystreams",
  "id": "https://social.example/users/alice/libraries/spring-2024?page=true&after_position=0",
  "type": "OrderedCollectionPage",
  "partOf": "https://social.example/users/alice/libraries/spring-2024",
  "totalItems": 12,
  "orderedItems": [
    "https://social.example/statuses/01J8Z...",
    "https://social.example/statuses/01J8Z...",
    "https://social.example/statuses/01J8Z..."
  ],
  "next": "https://social.example/users/alice/libraries/spring-2024?page=true&after_position=39"
}
```

- `orderedItems` are strings: the status URIs from `library_item.status_uri`, in position
  order. A non-Nodus peer fetches each URI and gets the same `Note` it would get from the
  author's outbox. No new object type is introduced and no status is rewritten.
- `totalItems` counts the URIs the collection will emit, not positions. A soft-deleted
  status is omitted (it has no fetchable object), and a private status in a public library
  is omitted; `totalItems` therefore stays equal to the number of emitted URIs across
  pages.
- The format hint is an AS2 `Document` in `attachment` with `name: "format"` and the
  value in `content`. `attachment`, `Document`, `mediaType`, `name`, and `content` are
  all core ActivityStreams 2.0 vocabulary. A peer that does not know the media type
  ignores the attachment and still sees a valid `OrderedCollection` of statuses. The
  `@context` stays exactly `https://www.w3.org/ns/activitystreams`
  (`activity_context()` in the AP module); no `toot:` or vendor prefix is needed, so a
  strict AP validator has nothing to reject.
- The collection is `OrderedCollection` even when empty; `first` is omitted when
  `totalItems == 0`, and `orderedItems` is `[]`. `next` is omitted on the last page.
- Visibility: `public` and `unlisted` are served. `private` is `404` for everyone,
  including the owner, because AP has no authenticated viewer; the owner uses the API.
  `unlisted` is not linked from the actor document, but it is served to anyone with the
  URL — the same contract as an unlisted post.
- AP cannot express a position gap: a deleted status has no fetchable object, so it is
  absent from `orderedItems` and from `totalItems`. A Nodus reader never relies on the AP
  document for page count; it uses the API, where the gap is visible. A non-Nodus peer
  sees a shorter but valid collection. Emitting a blank or unknown URI would be a broken
  reference, which is worse than the omission.
- The actor document (`actor_document`, `crates/api/src/activitypub.rs:2008`) does not
  change in this phase. A library is shared by its URL; adding a `libraries` property to
  the actor would be a second discovery surface with no reader yet.

## 5. Read position

Read position is **not** `markers`. `crates/store/src/markers.rs` stores one
`last_read_id` per timeline for a whole account; a library needs a status **and** a page
index within that status's attachments, and it must survive a reorder. Reusing
`marker.timeline = "library:{id}"` would force the page index into an opaque id and would
change the `/api/v1/markers` map that existing clients already parse. So it is a separate
concept with its own table:

- `library_progress(account_id, library_id)` — one row per reader per library.
- `status_id` is the item's status, not its position. A reorder does not invalidate the
  bookmark; a removed status falls back to the next present item.
- `page_index` is the attachment index within that status (`0..=3`, bounded by
  `MEDIA_MAX_ATTACHMENTS = 4`, `crates/core/src/limits.rs:12`).
- Progress is local to the account. It is not federated: a remote reader keeps their own
  position in their own client, and this server has no row for them. It is not public and
  never appears in a library DTO.
- Last write wins. Two devices reading the same library will each save; the later
  `updated_at` is the position. A version would only be needed if a stale request must be
  rejected, and a page turn is not worth a conflict round-trip.

Saving happens on the client after the page settles (debounced 500 ms) and on
`visibilitychange`/`pagehide`; `PUT` is idempotent, so a repeated save is harmless.
Restoring is a `GET` of the progress plus the library page: if `status_id` is absent from
the returned items, the reader starts at the first following present item; if the library
is empty, it shows the cover.

## 6. Capabilities

Two names are published and one is deliberately not. The wire vocabulary is snake_case
only: `Feature::as_str` in `sdk/crates/nodus/src/feature/wire.rs` has no colon case, and
`crates/api/tests/capabilities.rs::the_published_vocabulary_is_the_sdk_vocabulary`
requires `meta::FEATURES` to equal `Feature::ALL` in both directions. The proposal
`library:mark` is therefore not expressible; the second name is `library_progress`.

| Name | First route | Published | Why |
| --- | --- | --- | --- |
| `libraries` | `GET /api/v1/libraries` | yes | A client decides whether to draw the Libraries door before it knows the account; the AP document is a new public surface. |
| `library_progress` | `GET /api/v1/libraries/{id}/progress` | yes | Resume is a distinct ability a client must be able to hide; a server without it must not show a bookmark control that always fails. |
| `translations` | `GET /api/v1/statuses/{id}/overlays` | **no** | The overlay service is optional and external; an absent service and a node without the capability must be indistinguishable, exactly like `email` (`docs/16-capabilities.md` §2). It stays absent from `FEATURES` until the SDK carries the variant. |

Registration is the full nine-step list in `docs/16-capabilities.md`, not just an array
append. The backend steps:

1. `crates/api/src/meta.rs:39`: `FEATURES` becomes `[&str; 76]`; append `"libraries"` and
   `"library_progress"` with comments naming `GET /api/v1/libraries` and
   `GET /api/v1/libraries/{id}/progress`. Append, never sort: clients compare the array.
2. `crates/api/tests/capabilities.rs:58`: a `CAPABILITIES` row per name with its probe
   path (`/api/v1/libraries`, `/api/v1/libraries/{id}/progress`) and owner
   `crates/api/src/libraries.rs`.
3. `crates/api/tests/capabilities.rs:1371`: one `SURFACE_GROUPS` row,
   `prefix: "/api/v1/libraries"`, `features: &["libraries", "library_progress"]`,
   `reason: ""`. The public `/api/v1/accounts/{id}/libraries[/{slug}]` routes are already
   inside the unnamed `/api/v1/accounts` group at `:1605-1608` (`features: &[]`, reason
   "core account profile, relationship and status routes every client assumes"); do not
   add a second group for that prefix. The `libraries` name still answers a route under
   `/api/v1/libraries`, which is what the both-directions test requires.
4. `ROUTE_SOURCES`: add `crates/api/src/libraries.rs`.
5. The SDK change is a prerequisite, not optional: `Feature::Libraries` and
   `Feature::LibraryProgress`, `COUNT = 76`, `ALL` in the same order as `FEATURES`,
   `feature/wire.rs` strings, `baseline/decision.rs` rows `[false, false, false]`
   (Mastodon and Misskey have no equivalent; Nodus reads its published list, not the
   baseline), and the probe rows pinned in
   `baseline.rs::the_matrix_pins_every_row_as_probed`. One name cannot be published
   before the SDK decodes it; `email` is the precedent for the failure mode.
6. The shell's `admits` table (`web/crates/ui/src/capabilities.rs:56`) gets both names
   only when the reader screen exists; the web owner does that, not this backend commit.

`translations` is registered nowhere: no `Feature` variant, no `FEATURES` entry, no
`CAPABILITIES` row. Its route, when a capable node serves it, answers; a plain node
answers `404` with the same body an absent resource gives. A client probes the seam, not
the capability list.

### The translation seam

The separate service owns its database. The core server never stores an overlay. The
capability name is `translations`; it stays unpublished in phase (c).

```
GET /api/v1/statuses/{status_id}/overlays?attachment_id={media_id}&page={n}
```

- On a node with the service: `200`
  `{"status_uri": "...", "attachment_id": "...", "page_index": 0, "lang": "ja",
  "text": "...", "provenance": "..."}`.
- On a plain node: `404` `{"error": "Record not found"}`, identical to a status that does
  not exist. There is no `501`; `501` would advertise that the node knows the concept.
- Key: `(status uri, attachment id, page index)`. The status id in the path is resolved to
  its URI, because the overlay is keyed by the federated identity of the post, not this
  instance's local id. The attachment id is the media row the page belongs to; `page` is
  the index within that status's attachments, the same index the reader already uses.
- The endpoint is a proxy: it does not read the library tables, does not write them, and
  cannot change a library item. A failure in the overlay service must not make the core
  reader fail; the client treats `404`/`5xx` as "no overlay".

## 7. Reader requirements

These are testable statements. A web implementation is correct when every line has a
test, not when the prose reads well.

**Format registry.** The client owns a map from `format` to a layout. Phase (b) ships
`pages-rtl` and `strip`. An unknown value is rendered as a metadata screen with the
library's name, summary, cover, item count, and "This reader does not know the format
`<value>`"; it does not guess a layout and does not fetch pages. The server never rejects
an unknown format.

**`pages-rtl`.**

1. The cover stands alone: full-bleed, one screen, no spread partner, no page number.
   It is not a page and is skipped when restoring a saved position.
2. After the cover, each status is a chapter; each attachment is a page, in
   `media_attachments` order.
3. A spread is two consecutive pages **within one status**. One attachment is a single
   page; two are one spread; three are a spread plus a single page; four are two spreads.
   The odd last page of a status is shown alone, and the next status starts a new spread.
   A spread never crosses a status boundary.
4. Right-to-left: page 0 is on the right of the first spread, page 1 on the left; the
   next spread is to the left. The reading order is right page then left page.
5. ArrowLeft advances, ArrowRight goes back (`pages-rtl` only); Space and Shift+Space
   page down/up; Home goes to the cover, End to the last spread; Escape leaves the reader.
6. Swipe: a horizontal drag of at least 48 CSS px or a flick advances/retreats; vertical
   drags scroll the page, not the book.
7. Tap zones: the left third advances, the right third goes back, the middle third toggles
   the chrome. The mapping follows reading direction, not screen side; a `pages-ltr`
   implementation registered later must mirror it.

**`strip`.**

8. Items are concatenated top to bottom with zero vertical gap; attachments inside one
   status follow in order. The strip is one scroll container, not a stack of cards.
9. Progressive load: the next item is fetched when the viewport is within 1.5 viewport
   heights of the current end, one page request at a time. The scroll height is reserved
   from each attachment's `width`/`height` before the image loads, so the scrollbar does
   not jump.
10. Page mode preloads the current spread ±1 (at most three spreads). Strip preloads the
    next two images beyond the viewport. Navigation cancels stale preloads.
11. A chapter heading is optional chrome between statuses; it must not insert a gap in
    the image run.

**Resume.**

12. The reader saves `{status_id, page_index}` after the page settles (500 ms debounce)
    and on `visibilitychange`/`pagehide`; it restores to the exact page, not the start of
    the status.
13. If the saved status is no longer in the library, resume at the first following
    present item; if none follows, the last present item; if the library is empty, the
    cover. The saved row is left alone, so a later re-add can restore the old place.

**Alt text and pages.**

14. Every page's accessible name is `media_attachments[i].description`, authored by the
    uploader. An empty description is announced as "page N, no description"; the reader
    never invents alt text and never copies the library summary into it.
15. A status with 1, 2, 3, or 4 attachments renders exactly as §7's spread rule; a status
    with zero attachments is a text page and is shown as its content, not skipped.
16. A deleted status — soft-deleted by its author, or reduced to a tombstone by a hard
    delete — is a visible placeholder at its position: page number, the library's name,
    "this page was deleted", and no image. A restricted status is a visible placeholder
    with "this page is not available to you". Neither is omitted from the page count.

**Images.**

17. Pick the smallest variant whose longest edge is at least the rendered CSS width times
    `devicePixelRatio`, capped at the compressed variant. Never request the lossless
    original unless the author enabled lossless and the reader is at 1:1 zoom.
18. Never upscale: if the compressed variant is smaller than the rendered box, draw it at
    its native size (letterboxed or centered), not stretched.
19. `MAX_UPLOAD = 40 MiB` (`crates/api/src/media.rs:36`) is the upload body cap; the reader
    does not need it, the author does.

**The tall strip.** The pipeline caps the longest edge at `COMPRESSED_EDGE = 4096`
(`crates/media/src/lib.rs:255`) and scales by the longest edge
(`crates/media/src/process.rs:351-353`). It does not reject a tall source; it produces a
4096-pixel-tall image whose width shrinks in proportion. A 2000×20000 strip becomes
roughly 409×4096, which is unreadable. The upload rule is therefore: **a page must be at
most 4096 px on its longest edge, and a webtoon strip longer than that is split into
consecutive pages of at most 4096 px each before upload**. Because `strip` concatenates
items with zero gap, the split is invisible to the reader. The preview variant is 1280 px
(`PREVIEW_EDGE`, `:253`), so a 4096-wide page is served by the compressed variant; the
advertised matrix limit is 4096² = 16,777,216 pixels (`crates/api/src/dto.rs:713`), which
is the same ceiling stated in pixels.

**What the reader must not do.**

- No autoplay of video. A video attachment is a poster with a play control; it never
  starts on page entry, on swipe, or on autoplay of the next spread.
- No image larger than the pipeline serves. Do not request a source URL that bypasses
  `compressed`/`preview`, and do not synthesize a larger one.
- No client-side upscaling. A small page stays small.
- No hiding a missing page. Deleted, restricted, and author-removed gaps are rendered as
  gaps with their position; the page count is never silently shortened.
- No client-side reordering that disagrees with `position`. RTL is a rendering direction,
  not a sort.
- No writing progress for a library the viewer cannot read, and no reading another
  account's progress.

## 8. Phases

**(a) Library CRUD and the AP document.** Schema, store, owner routes 1–11, public routes
12–14, and `GET /users/{name}/libraries/{slug}`. Acceptance: create a public `pages-rtl`
library, append three of the author's own statuses, fetch the AP URL unauthenticated and
see the three status URIs in order with a valid `OrderedCollection`; delete the middle
status and re-fetch: the API shows a `deleted` gap at position 1 and the AP collection has
two URIs; a second account's status is rejected with `422`; a private library is `404` on
AP. The capability test passes and `/api/v1/meta` lists `libraries` and
`library_progress`.

**(b) Reader for `pages-rtl` and `strip`.** The client registry, both layouts, preload,
keyboard/swipe/tap, resume, alt text, and the missing-page placeholders. Acceptance: a
fixture library whose statuses carry 1, 2, 3, and 4 attachments opens on the cover, shows
the expected spreads right-to-left, concatenates the same fixture in `strip` with no gaps,
restores the saved page after a reload, and renders a deleted status as a visible
placeholder.

**(c) The translation seam.** The separate overlay service and the unpublished
`translations` route. Acceptance: an overlay-capable node returns an overlay for
`(status uri, attachment id, page index)`; a plain node returns `404` with the standard
error body; no core table gains a column and no library row changes.

## 9. Open questions

These are the places where the code did not answer, with the decision this document would
defend:

- **Slug derivation.** The form requires a slug instead of deriving one from `name`.
  Deriving needs Unicode transliteration and a collision policy, and the first slice has
  no locale data; an explicit slug is one field the author can understand. If a later
  client wants to hide it, it can prefill from `name` and let the author correct it.
- **`unlisted` library listing.** `GET /api/v1/accounts/{id}/libraries` returns `public`
  only; `unlisted` is served by slug and AP but not listed. That is the post convention,
  and it means a reader must have the link. If the profile should show unlisted shelves,
  the listing changes in one query, not the schema.
- **Library deletion and AP.** `DELETE` is hard: the row and its items are gone, and the
  AP URL becomes `404`. A tombstone collection would let peers show "this library was
  deleted", but AP has no delete object for a collection and the first slice has no
  consumer for it. The URL 404 is the honest minimum.
- **Video in a library.** The schema allows any attachment; the reader must not autoplay,
  and phase (b)'s `pages-rtl` treats video as a single page with a play control. If video
  turns out to break the spread model, the fix is a client format, not a schema change.
- **Progress for anonymous readers.** There is no row without an account, so an anonymous
  reader's position lives only in the client. Cross-device resume requires signing in;
  that is a product answer the endpoint shape already allows.
