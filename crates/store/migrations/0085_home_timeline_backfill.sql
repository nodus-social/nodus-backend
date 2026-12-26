-- Backfill home timeline entries for statuses stored before remote fan-out wrote them.
--
-- Home reads materialise ordinary authors' posts in `timeline_entry` and merge accounts
-- above the big-account threshold at read time. Remote notes ingested or backfilled used
-- to skip the materialised insert, so a followed remote account's posts never reached the
-- home timeline. Rebuild the rows for everything already stored, keeping the same
-- visibility, deletion and big-account rules the fan-out uses.
INSERT INTO timeline_entry (account_id, status_id, kind)
SELECT s.account_id, s.id, 'home'
  FROM status s
  JOIN account a ON a.id = s.account_id
 WHERE s.deleted_at IS NULL
   AND s.quarantined_at IS NULL
   AND s.visibility IN ('public', 'unlisted', 'private')
   AND a.deleted_at IS NULL
   AND a.suspended_at IS NULL
   AND a.followers_count < 50000
UNION
SELECT f.account_id, s.id, 'home'
  FROM status s
  JOIN account a ON a.id = s.account_id
  JOIN follow f ON f.target_account_id = s.account_id AND f.state = 'accepted'
 WHERE s.deleted_at IS NULL
   AND s.quarantined_at IS NULL
   AND s.visibility IN ('public', 'unlisted', 'private')
   AND a.deleted_at IS NULL
   AND a.suspended_at IS NULL
   AND a.followers_count < 50000
ON CONFLICT DO NOTHING;
