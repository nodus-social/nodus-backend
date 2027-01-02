-- Clear the remote counts freshness marker for statuses whose stored reaction map
-- still needs a repair read from its origin.
--
-- Older Misskey ingest stored local custom reactions as `:name@.:` (and sometimes
-- dropped their `reactionEmojis` URLs), while live `notes/show` now answers canonical
-- `:name@host:` keys and the picture map. Clearing `remote_counts_at` (and the failure
-- flag) lets the next read or the bounded repair sweep refresh those rows once; a row
-- whose map already names every custom emoji token is left untouched.
UPDATE status s
   SET remote_counts_at = NULL,
       remote_counts_failed = false
 WHERE s.deleted_at IS NULL
   AND NOT s.local
   AND s.remote_reactions IS NOT NULL
   AND jsonb_typeof(s.remote_reactions) = 'object'
   AND s.remote_reactions <> '{}'::jsonb
   AND (
       EXISTS (
           SELECT 1
             FROM jsonb_object_keys(s.remote_reactions) AS k
            WHERE k LIKE ':%@.:'
       )
       OR EXISTS (
           SELECT 1
             FROM jsonb_object_keys(s.remote_reactions) AS k
            WHERE k LIKE ':%@%:%'
              AND length(k) > 4
              AND NOT jsonb_exists(
                  CASE
                      WHEN jsonb_typeof(s.remote_reaction_emojis) = 'object'
                          THEN s.remote_reaction_emojis
                      ELSE '{}'::jsonb
                  END,
                  substring(k FROM 2 FOR length(k) - 2)
              )
       )
   );
