-- Whether the account's remote history walk reached the end of the source once.
--
-- A remote profile reports a total note count that can include notes the peer does not
-- return (deleted, private, replies on some instances). Once the Misskey ActivityPub outbox
-- plus its users/notes history have been walked to an empty page, the count shortfall must
-- no longer schedule recovery walks forever.
ALTER TABLE account
    ADD COLUMN IF NOT EXISTS remote_history_complete boolean NOT NULL DEFAULT false;
