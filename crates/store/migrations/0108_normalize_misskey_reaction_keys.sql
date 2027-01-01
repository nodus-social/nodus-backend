-- Normalize legacy Misskey local custom-emoji reaction keys and reactionEmojis map keys.
--
-- Older ingest paths stored the origin's local emoji as `:name@.:` in `status.remote_reactions`
-- (and `name@.` in `remote_reaction_emojis`) instead of the canonical `:name@host:` /
-- `name@host` spelling. Rewrite those keys against the author's stored domain once so all
-- readers and the media-reference lookup agree; duplicate keys after normalization sum their
-- counts / keep the first URL.
DO $$
DECLARE
    rec record;
    normalized jsonb;
BEGIN
    FOR rec IN
        SELECT s.id, s.remote_reactions, s.remote_reaction_emojis, owner.domain::text AS domain
          FROM status s
          JOIN account owner ON owner.id = s.account_id
         WHERE owner.domain IS NOT NULL
           AND (
               (s.remote_reactions IS NOT NULL
                AND jsonb_typeof(s.remote_reactions) = 'object'
                AND EXISTS (
                    SELECT 1 FROM jsonb_object_keys(s.remote_reactions) AS k
                     WHERE k LIKE ':%@.:'
                ))
               OR
               (s.remote_reaction_emojis IS NOT NULL
                AND jsonb_typeof(s.remote_reaction_emojis) = 'object'
                AND EXISTS (
                    SELECT 1 FROM jsonb_object_keys(s.remote_reaction_emojis) AS k
                     WHERE k LIKE '%@.'
                ))
           )
    LOOP
        IF rec.remote_reactions IS NOT NULL
           AND jsonb_typeof(rec.remote_reactions) = 'object' THEN
            SELECT COALESCE(jsonb_object_agg(reaction_key, total), '{}'::jsonb)
              INTO normalized
              FROM (
                  SELECT CASE
                             WHEN e.key LIKE ':%@.:'
                                 THEN left(e.key, length(e.key) - 3) || '@' || rec.domain || ':'
                             ELSE e.key
                         END AS reaction_key,
                         to_jsonb(SUM(e.value::bigint)) AS total
                    FROM jsonb_each_text(rec.remote_reactions) AS e(key, value)
                   GROUP BY 1
              ) grouped;
            UPDATE status SET remote_reactions = normalized WHERE id = rec.id;
        END IF;

        IF rec.remote_reaction_emojis IS NOT NULL
           AND jsonb_typeof(rec.remote_reaction_emojis) = 'object' THEN
            SELECT COALESCE(jsonb_object_agg(emoji_key, to_jsonb(url)), '{}'::jsonb)
              INTO normalized
              FROM (
                  SELECT CASE
                             WHEN e.key LIKE '%@.'
                                 THEN left(e.key, length(e.key) - 1) || rec.domain
                             ELSE e.key
                         END AS emoji_key,
                         MIN(e.value) AS url
                    FROM jsonb_each_text(rec.remote_reaction_emojis) AS e(key, value)
                   GROUP BY 1
              ) grouped;
            UPDATE status SET remote_reaction_emojis = normalized WHERE id = rec.id;
        END IF;
    END LOOP;
END $$;
