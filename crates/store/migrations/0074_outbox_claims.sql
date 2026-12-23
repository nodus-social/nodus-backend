-- Background workers run in every replica, so each queue needs a lease column: a worker
-- claims a row by stamping `claimed_until = now() + lease`, and any other worker skips it
-- until either the owner clears the stamp after handling the row or the lease expires and
-- the row becomes claimable again. The lease keeps a crashed worker's row from being lost
-- without letting two live replicas send the same push, mail, activity or scheduled post.
ALTER TABLE email_outbox ADD COLUMN claimed_until timestamptz;
ALTER TABLE push_outbox ADD COLUMN claimed_until timestamptz;
ALTER TABLE federation_delivery ADD COLUMN claimed_until timestamptz;
ALTER TABLE scheduled_status ADD COLUMN claimed_until timestamptz;
