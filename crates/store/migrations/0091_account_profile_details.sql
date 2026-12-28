-- Optional profile details a remote peer publishes beside its name and bio.
--
-- Misskey's `users/show` carries `lang`, `location`, `birthday`, `avatarBlurhash` and
-- `bannerBlurhash`; an ActivityPub actor document can carry the blurhashes on its `icon`
-- and `image` objects and custom detail keys. All five stay nullable: a peer that does not
-- publish one leaves NULL, and the account document serialises that absence as `null`.
-- Existing account columns are untouched.
ALTER TABLE account
    ADD COLUMN IF NOT EXISTS language text,
    ADD COLUMN IF NOT EXISTS location text,
    ADD COLUMN IF NOT EXISTS birthday text,
    ADD COLUMN IF NOT EXISTS avatar_blurhash text,
    ADD COLUMN IF NOT EXISTS banner_blurhash text;
