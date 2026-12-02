-- Libraries: an ordered, published reading list.
--
-- A library belongs to one account and holds an ordered run of statuses. The order is
-- the product: a reader moves through it and the server remembers where they stopped, so
-- positions are dense and contiguous while the library is maintained, and a removed item
-- leaves a gap rather than renumbering everything behind it.
--
-- Ownership is proved by the schema, not by a handler. Every reference is a composite
-- key carrying `account_id`, so a row that points at another account's status or media
-- cannot be inserted even by a buggy caller: the database refuses it. That is why the
-- two referenced tables gain a redundant-looking `(id, account_id)` unique constraint —
-- PostgreSQL can only enforce a composite foreign key against a unique key.
--
-- A post that is deleted out from under the list leaves `status_id` NULL and keeps the
-- snapshotted `status_uri`. The item stays where it was, the gap is visible, and a
-- client still has a stable identity to display. `ON DELETE SET NULL (status_id)` names
-- only that column; the row survives because `status_uri` is NOT NULL and is the
-- durable part.
--
-- Positions are a deferrable primary key so that a later phase could compact a library
-- in one `UPDATE` inside a transaction. This phase does not compact: only an explicit
-- removal shifts later items down, which is the one case where the reader asked for it.

ALTER TABLE status
    ADD CONSTRAINT status_id_account_unique UNIQUE (id, account_id);

ALTER TABLE media_attachment
    ADD CONSTRAINT media_attachment_id_account_unique UNIQUE (id, account_id);

CREATE TABLE library (
    id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES account (id) ON DELETE CASCADE,
    slug text NOT NULL,
    name text NOT NULL,
    summary text NOT NULL DEFAULT '',
    visibility text NOT NULL DEFAULT 'private',
    format text NOT NULL,
    cover_media_id text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT library_slug_shape CHECK (
        slug ~ '^[a-z0-9]([a-z0-9-]{0,62}[a-z0-9])?$'
    ),
    CONSTRAINT library_name_shape CHECK (
        btrim(name) <> '' AND char_length(name) <= 120
    ),
    CONSTRAINT library_summary_shape CHECK (char_length(summary) <= 2000),
    CONSTRAINT library_format_shape CHECK (
        format ~ '^[a-z0-9][a-z0-9._-]{0,63}$'
    ),
    CONSTRAINT library_visibility_shape CHECK (
        visibility IN ('public', 'unlisted', 'private')
    ),
    CONSTRAINT library_id_owner_unique UNIQUE (id, account_id),
    CONSTRAINT library_cover_owner_fk
        FOREIGN KEY (cover_media_id, account_id)
        REFERENCES media_attachment (id, account_id)
        ON DELETE SET NULL (cover_media_id)
);

CREATE UNIQUE INDEX library_account_slug_idx ON library (account_id, slug);

CREATE INDEX library_public_idx ON library (account_id, created_at DESC)
    WHERE visibility = 'public';

CREATE TABLE library_item (
    library_id text NOT NULL,
    account_id text NOT NULL,
    position integer NOT NULL,
    status_id text,
    status_uri text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT library_item_pkey PRIMARY KEY (library_id, position)
        DEFERRABLE INITIALLY DEFERRED,
    CONSTRAINT library_item_position_shape CHECK (position >= 0),
    CONSTRAINT library_item_uri_shape CHECK (btrim(status_uri) <> ''),
    CONSTRAINT library_item_library_fk
        FOREIGN KEY (library_id, account_id)
        REFERENCES library (id, account_id)
        ON DELETE CASCADE,
    CONSTRAINT library_item_status_author_fk
        FOREIGN KEY (status_id, account_id)
        REFERENCES status (id, account_id)
        ON DELETE SET NULL (status_id),
    CONSTRAINT library_item_status_once UNIQUE (library_id, status_id)
);

CREATE INDEX library_item_status_idx ON library_item (status_id)
    WHERE status_id IS NOT NULL;

CREATE TABLE library_progress (
    account_id text NOT NULL REFERENCES account (id) ON DELETE CASCADE,
    library_id text NOT NULL REFERENCES library (id) ON DELETE CASCADE,
    status_id text REFERENCES status (id) ON DELETE SET NULL,
    page_index integer NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT library_progress_pkey PRIMARY KEY (account_id, library_id),
    CONSTRAINT library_progress_page_shape CHECK (page_index >= 0 AND page_index <= 3)
);
