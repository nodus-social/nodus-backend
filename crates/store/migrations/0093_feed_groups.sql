-- Groups, membership roles, member-only group posts and group message channels.
--
-- A `feed_group` is an instance-local space with public or private visibility. Membership
-- carries the role that decides who may manage the group, and the owner always holds the
-- `owner` row. Statuses may name one group; visibility enforcement for a private group is
-- applied by the read predicates rather than by the status visibility column, because a
-- status keeps its normal public/private/direct audience outside the group.
CREATE TABLE feed_group (
    id          text PRIMARY KEY,
    name        text NOT NULL,
    slug        text NOT NULL UNIQUE,
    description text NOT NULL DEFAULT '',
    visibility  text NOT NULL,
    owner_id    text NOT NULL REFERENCES account (id) ON DELETE CASCADE,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT feed_group_visibility_valid CHECK (visibility IN ('public', 'private')),
    CONSTRAINT feed_group_name_not_blank CHECK (length(btrim(name)) > 0),
    CONSTRAINT feed_group_slug_not_blank CHECK (length(btrim(slug)) > 0)
);

CREATE INDEX feed_group_visibility_idx ON feed_group (visibility, created_at DESC, id DESC);

CREATE TABLE group_member (
    group_id   text NOT NULL REFERENCES feed_group (id) ON DELETE CASCADE,
    account_id text NOT NULL REFERENCES account (id) ON DELETE CASCADE,
    role       text NOT NULL DEFAULT 'member',
    joined_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (group_id, account_id),
    CONSTRAINT group_member_role_valid CHECK (role IN ('owner', 'admin', 'member'))
);

CREATE INDEX group_member_account_idx ON group_member (account_id, group_id);

ALTER TABLE status
    ADD COLUMN IF NOT EXISTS group_id text REFERENCES feed_group (id) ON DELETE SET NULL;

CREATE INDEX status_group_idx ON status (group_id, id DESC)
    WHERE group_id IS NOT NULL;

CREATE TABLE group_channel (
    id          text PRIMARY KEY,
    group_id    text NOT NULL REFERENCES feed_group (id) ON DELETE CASCADE,
    name        text NOT NULL,
    description text NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT group_channel_name_not_blank CHECK (length(btrim(name)) > 0)
);

CREATE INDEX group_channel_group_idx ON group_channel (group_id, created_at ASC, id ASC);

CREATE TABLE group_channel_message (
    id         text PRIMARY KEY,
    channel_id text NOT NULL REFERENCES group_channel (id) ON DELETE CASCADE,
    account_id text NOT NULL REFERENCES account (id) ON DELETE CASCADE,
    content    text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT group_channel_message_content_not_blank CHECK (length(btrim(content)) > 0)
);

CREATE INDEX group_channel_message_channel_idx
    ON group_channel_message (channel_id, id DESC);
