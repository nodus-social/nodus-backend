-- Remote reaction tallies for a status.
--
-- A Misskey note's `notes/show` answer carries a `reactions` map keyed by emoji or
-- custom shortcode. Those tallies live on the origin, so they are stored beside the
-- three scalar counts (0078) rather than as `status_reaction` rows: the origin's map
-- counts remote accounts this instance never stores a row for. The map is an object
-- and starts empty so a local status (or a remote note that has not been read yet)
-- needs no special case.
ALTER TABLE status
    ADD COLUMN IF NOT EXISTS remote_reactions jsonb NOT NULL DEFAULT '{}'::jsonb;
