//! Tags, custom emoji and mentions: one read for a page, not three per row.
//!
//! All three live in a table beside the status, so a page that fills them in asks the
//! store three times per row. One statement answers all three families for every
//! requested id: `requested` unnests the input once and three correlated aggregates fill
//! it. Keeping them in one statement makes the page's cost a property of the page, and it
//! keeps the three families in the same snapshot, so a status cannot render a tag from
//! before an edit beside a mention from after it.
//!
//! The map is keyed by the requested status id because the caller builds the page by
//! walking its rows; a key lookup cannot reorder what the client paginates by. A status
//! with nothing to decorate is absent rather than an empty entry: "absent" then means one
//! thing, and a padded row would make an empty status and a vanished one look alike.
//!
//! Decoration is not authorisation. The caller asks for the ids its page already holds,
//! after the page query decided what the viewer may see, so nothing here can make a
//! hidden status reveal itself: a hidden status never reaches this function.

use serde::Deserialize;
use sqlx::types::Json;

use super::{Batch, EssentialOp, RowMap};
use crate::statuses::{Attendance, EventAttendanceCounts, StatusEmoji};

/// What a status carries beside its own columns.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StatusDecorations {
    /// Hashtags without the leading `#`, in the order a single-status read returns them.
    pub tags: Vec<String>,
    /// Custom emoji in the order the peer sent them.
    pub emojis: Vec<StatusEmoji>,
    /// The accounts the status mentions, ordered by account id.
    pub mentions: Vec<MentionRow>,
    /// Event attendance tallies and the viewer's own answer, when the status is an event.
    pub attendance: EventAttendanceCounts,
}

/// A mentioned account, reduced to what a mention payload is built from.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct MentionRow {
    pub id: String,
    pub username: String,
    pub domain: Option<String>,
}

impl Batch<'_> {
    /// Tags, custom emoji, mentions and event attendance for these status ids. Essential: a
    /// page whose statuses lost their mentions and hashtags is not the page the client
    /// rendered.
    #[must_use]
    pub fn decorations(mut self, ids: &[String], viewer: Option<&str>) -> Self {
        self.essential.push(EssentialOp::Decorations {
            statuses: ids.to_vec(),
            viewer: viewer.map(ToOwned::to_owned),
        });
        self
    }
}

/// One statement for the decoration tables and a join: the alternative is several round
/// trips per page, or one per row, and either way the families can disagree about the same
/// instant.
pub(super) async fn fetch_decorations<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    status_ids: &[String],
    viewer: Option<&str>,
) -> Result<RowMap<StatusDecorations>, sqlx::Error> {
    let rows = sqlx::query_as::<_, DecorationsRow>(
        "WITH requested AS (SELECT unnest($1::text[]) AS status_id), \
         decorated AS ( \
             SELECT r.status_id, \
                    (SELECT array_agg(t.tag::text ORDER BY t.tag::text) \
                       FROM status_tag t WHERE t.status_id = r.status_id) AS tags, \
                    (SELECT jsonb_agg(jsonb_build_object('shortcode', e.shortcode, 'url', e.url) \
                                      ORDER BY e.position, e.shortcode) \
                       FROM status_emoji e WHERE e.status_id = r.status_id) AS emojis, \
                    (SELECT jsonb_agg(jsonb_build_object('id', a.id, 'username', a.username::text, \
                                                         'domain', a.domain::text) \
                                      ORDER BY a.id) \
                       FROM status_mention m JOIN account a ON a.id = m.account_id \
                      WHERE m.status_id = r.status_id) AS mentions, \
                    (SELECT s.remote_reaction_emojis FROM status s WHERE s.id = r.status_id) AS reaction_emojis, \
                    (SELECT owner.domain::text FROM status s JOIN account owner ON owner.id = s.account_id \
                      WHERE s.id = r.status_id) AS origin_host, \
                    tally.will_attend, tally.might_attend, tally.will_not_attend, \
                    (SELECT a.attendance FROM status_attendance a \
                      WHERE a.status_id = r.status_id AND a.account_id = $2::text) AS viewer_attendance \
               FROM requested r \
               CROSS JOIN LATERAL ( \
                   SELECT COUNT(*) FILTER (WHERE a.attendance = 'will_attend')::bigint AS will_attend, \
                          COUNT(*) FILTER (WHERE a.attendance = 'might_attend')::bigint AS might_attend, \
                          COUNT(*) FILTER (WHERE a.attendance = 'will_not_attend')::bigint AS will_not_attend \
                     FROM status_attendance a WHERE a.status_id = r.status_id \
               ) tally \
         ) \
         SELECT status_id, tags, emojis, mentions, reaction_emojis, origin_host, \
                will_attend, might_attend, will_not_attend, viewer_attendance FROM decorated \
          WHERE tags IS NOT NULL OR emojis IS NOT NULL OR mentions IS NOT NULL \
             OR (reaction_emojis IS NOT NULL AND reaction_emojis <> '{}'::jsonb) \
             OR will_attend > 0 OR might_attend > 0 OR will_not_attend > 0 \
             OR viewer_attendance IS NOT NULL",
    )
    .bind(status_ids)
    .bind(viewer)
    .fetch_all(executor)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let mut emojis: Vec<StatusEmoji> =
                row.emojis.map(|Json(emojis)| emojis).unwrap_or_default();
            let extra = crate::statuses::reaction_emojis_from(
                row.reaction_emojis.as_ref(),
                row.origin_host.as_deref(),
            );
            for emoji in extra {
                if !emojis.iter().any(|held| held.shortcode == emoji.shortcode) {
                    emojis.push(emoji);
                }
            }
            let decorations = StatusDecorations {
                tags: row.tags.unwrap_or_default(),
                emojis,
                mentions: row
                    .mentions
                    .map(|Json(mentions)| mentions)
                    .unwrap_or_default(),
                attendance: EventAttendanceCounts {
                    will_attend: row.will_attend,
                    might_attend: row.might_attend,
                    will_not_attend: row.will_not_attend,
                    viewer_attendance: row.viewer_attendance.as_deref().and_then(Attendance::parse),
                },
            };
            (row.status_id, decorations)
        })
        .collect())
}

/// A row of the decoration statement; each family is `NULL` when the status has none.
#[derive(sqlx::FromRow)]
struct DecorationsRow {
    status_id: String,
    tags: Option<Vec<String>>,
    emojis: Option<Json<Vec<StatusEmoji>>>,
    mentions: Option<Json<Vec<MentionRow>>>,
    reaction_emojis: Option<serde_json::Value>,
    origin_host: Option<String>,
    will_attend: i64,
    might_attend: i64,
    will_not_attend: i64,
    viewer_attendance: Option<String>,
}
