-- Relay subscriptions are sent by a local account, because the delivery queue signs each
-- activity with that account's key. Remembering which account sent the `Follow` lets an
-- `Undo` be built and signed by the same actor even when another admin unsubscribes.
--
-- Nullable: rows written before this migration named no account, and an account purged after
-- subscribing leaves no key to sign with. Both fall back to the admin withdrawing the
-- subscription, which is the behaviour every row had before.
ALTER TABLE relay
    ADD COLUMN account_id text REFERENCES account (id) ON DELETE SET NULL;
