# 02 — Client API compatibility

Status: draft · Last revised: 2026-11-07

Compatibility means: an app written against Mastodon's client API, with no Nodus
branch in its code, works. That is a testable claim, so this document lists the
surface and the probe that covers each group.

## What we advertise

`GET /api/v2/instance` reports a Mastodon-compatible version so apps enable the
right features. We claim **`4.3.0`** (the API generation we implement), and put our
own build in `configuration.urls` and the `X-Nodus-Version` header — not in
`version`, because apps parse it [1].

```json
{
  "domain": "social.example",
  "title": "Nodus",
  "version": "4.3.0",
  "source_url": "https://github.com/nodus-social/nodus-backend",
  "configuration": {
    "statuses": { "max_characters": 500, "max_media_attachments": 4, "characters_reserved_per_url": 23 },
    "media_attachments": { "supported_mime_types": ["image/jpeg", "image/png", "image/webp", "video/mp4"], "image_size_limit": 10485760, "video_size_limit": 41943040 },
    "polls": { "max_options": 4, "max_characters_per_option": 50, "min_expiration": 300, "max_expiration": 2629746 },
    "accounts": { "max_featured_tags": 10 },
    "translation": { "enabled": false }
  }
}
```

Features we report as unavailable are exactly the ones we do not implement:
`translation.enabled: false`, no `v2` filters. An app that probes a capability and
falls back is supported; an app that assumes every endpoint exists is not.

[1] Mastodon apps compare against `4.x` semver, including the web client shipped
inside Mastodon itself.

## Conventions every endpoint shares

| Rule | Detail |
| --- | --- |
| Errors | `{"error": "…"}` with the right status; validation failures use `422` with `error` naming the field, never a bare `400` |
| Ids | opaque strings, 26-char lowercase ULIDs; `max_id`/`since_id`/`min_id` are exclusive as Mastodon defines them |
| Pagination | `limit` clamped to the endpoint's max silently; a full page returns `Link: <…?max_id=…>; rel="next"` **only when another page exists** |
| Auth | `Authorization: Bearer <token>`; unauthenticated GETs are public-timeline-scoped, unauthenticated writes are `401` |
| Scopes | `read` ⊃ public data, `write` ⊃ posting, `follow` ⊃ relationships, `push` ⊃ webpush; a missing scope is `403` with `error` naming it |
| Rate limits | `X-RateLimit-Limit/Remaining/Reset` on every authenticated response; `429` carries `Retry-After` |
| Content | `content` is sanitised HTML (see below), `plain_text`-style client rendering is not our problem |
| Timestamps | RFC 3339 with offset, always `Z` |

## HTML sanitisation

Mastodon clients render `content` as HTML. We therefore sanitise on **write** and
store the sanitised form: allow `p`, `br`, `a[href,rel,class]`, `span[class]`,
`strong`, `em`, `del`, `code`, `pre`, `blockquote`; rewrite mentions to
`<span class="h-card"><a class="u-url mention" href="…">@acct</a></span>` and
hashtags to `<a class="mention hashtag" href="…">#tag</a>`. Unknown tags are
unwrapped, not deleted, so no text is lost. Links get
`rel="nofollow noopener noreferrer"` and `target="_blank"`.

## Link preview cards

Status documents carry an optional `card` object built from stored previews; a read never
fetches a remote page while rendering. Generic web cards and fediverse account/status
cards share Mastodon's `PreviewCard` fields plus a `kind` discriminator (`link`, `account`
or `status`), with `account` or `status` present for the rich forms. Rich cards embed a
public snapshot and are withheld when the target is deleted, quarantined, suspended,
purged or no longer public; delete, quarantine, suspension and purge also purge the
stored rows that embed the target. A sensitive target omits `content`/`content_text` and
carries its spoiler text as the card description.

`GET /api/v1/trends/links` returns recent public generic link cards from stored previews
only. It applies the same public-listing moderation gate as search and trends/statuses
(hidden, quarantined, silenced or suspended authors and blocked or paused domains are
excluded) and never performs an outbound fetch.

## Account documents

Every account document — `/api/v1/accounts/:id`, `/api/v1/accounts/verify_credentials`,
the self document returned by `/api/v1/accounts/update_credentials`, and accounts
embedded in statuses — carries `roles`: an array of
`{ "name", "color", "icon_url", "description", "badge" }` entries.

- `name` and `description` are **plain text**, not HTML. Markup is stripped and entities
  are unescaped on write; a renderer must HTML-escape them before inserting them into an
  HTML document.
- `color` is a CSS hex colour (`#rgb`, `#rgba`, `#rrggbb` or `#rrggbbaa`) or `null`;
  `icon_url` is an `http`/`https` URL without credentials or `null`.
- `badge` is `true` for an entry the profile shows beside its name: a Misskey
  `badgeRoles` member, or any local account tag.
- A remote account's list comes from Misskey's `users/show` `roles` and `badgeRoles`,
  merged by id/name, ordered by `displayOrder` with unordered entries last, and capped at
  64 entries. A local account's list holds the tags its owner set through
  `update_credentials`.

`roles` is distinct from Mastodon's staff `role` (mirrored as nodus's `staff_role` on the
account's own document): `role` is the moderation role (`Admin` / `Moderator`), while
`roles` are profile badges/tags and carry no authorization meaning.

Account documents also carry five optional profile detail fields, each present as `null`
when the peer did not publish it:

- `language`: the language tag Misskey publishes as `lang` (e.g. `ja-JP`), or an actor
  document's `language` / `lang`.
- `location`: the free-form location Misskey publishes as `location`, or an actor
  document's `location`.
- `birthday`: the birthday Misskey publishes as `birthday` (e.g. `YYYY-MM-DD`), or an
  actor document's `birthday` / `vcard:bday`.
- `avatar_blurhash`: Misskey's `avatarBlurhash`, or an ActivityPub actor `icon` object's
  `blurhash`.
- `banner_blurhash`: Misskey's `bannerBlurhash`, or an ActivityPub actor `image` object's
  `blurhash`.

The three text details are stored as plain text (markup stripped, entities unescaped,
control characters removed, trimmed and capped at 255 characters); a renderer must
HTML-escape them before inserting them into an HTML document. The blurhashes are capped
at 128 characters. All five are nodus extensions: Mastodon has no equivalent top-level
fields on the public account document, and omitting them did not change any existing
field.

### Local account tags on `update_credentials`

`PATCH` / `POST /api/v1/accounts/update_credentials` accepts `tags` to replace a local
account's profile tags (stored in `account.roles`):

- JSON bodies accept an array of strings (`"tags": ["Rust", "Art"]`) or a
  comma-separated string (`"tags": "Rust, Art"`).
- `multipart/form-data` and `application/x-www-form-urlencoded` bodies accept repeated
  `tags` fields, each a comma-separated list: `tags=Rust&tags=Art` or `tags=Rust,Art`.
- Each occurrence is split on commas, stripped to plain text (markup and control
  characters removed), trimmed, deduplicated, capped at 32 characters per tag and 16
  unique tags per account, with empty entries dropped. A tag longer than 32 characters or
  more than 16 unique non-empty tags is refused with `422`.
- Omitting `tags` leaves the stored tags alone; sending `[]` or an empty value clears
  them.
- Only local accounts may set tags. A remote account's roles cannot be edited through
  this endpoint and are refused with `403`.

Each local tag is emitted as
`{ "name": tag, "color": null, "icon_url": null, "description": "", "badge": true }`.

## Surface

| Group | Endpoints | M0 |
| --- | --- | --- |
| Instance | `/api/v1/instance`, `/api/v2/instance`, `/api/v1/instance/activity` | yes |
| Apps & auth | `/api/v1/apps`, `/oauth/authorize`, `/oauth/token`, `/oauth/revoke` | yes |
| Accounts | `/api/v1/accounts/:id`, `/verify_credentials`, `/update_credentials`, `/statuses`, `/followers`, `/following`, `/follow`, `/unfollow`, `/block`, `/mute`, `/relationships`, `/search`, `/lookup` | yes |
| Statuses | `POST /api/v1/statuses`, `GET/DELETE /:id`, `/context`, `/reblog`, `/unreblog`, `/favourite`, `/unfavourite`, `/bookmark`, `/history`, `/source`, `PUT /:id` | yes |
| Timelines | `/api/v1/timelines/home`, `/public`, `/tag/:hashtag`, `/list/:id` (M2) | yes |
| Trends | `/api/v1/trends/tags`, `/statuses`, `/links` | yes |
| Notifications | `/api/v1/notifications`, `/:id`, `/clear`, `/dismiss` | yes |
| Media | `POST /api/v2/media`, `GET /api/v1/media/:id`, `PUT /api/v2/media/:id` | yes |
| Streaming | `/api/v1/streaming` (SSE + WS): `user`, `public`, `public:local`, `direct`, `list` (M2) | yes |
| Markers, lists, filters, polls, push | as Mastodon defines them | M2 |

## How it is probed

1. **Contract tests in-repo** (`crates/api/tests`): every handler asserted against
   recorded Mastodon responses — status codes, `Link` headers, error bodies, and the
   shape of one representative payload per endpoint.
2. **A live probe** (`scripts/api-probe.sh`): registers an app, does PKCE, posts,
   reblogs, favourites, pages a timeline, opens streaming, and asserts the events
   arrive in order.
3. **Real clients, by hand**: Tusky (Android) and Mona (iOS) against a dev
   deployment. This is the only test that catches "works per spec, breaks in an app",
   so it gates the milestone rather than the pull request.

## Remote backfill and pagination signal

Remote history is filled in the background rather than holding a read open:

- A profile/account-statuses read still reads profile metadata inline on the first-ever
  load, then schedules one bounded outbox walk when the outbox is due or a next page
  remains. The read returns stored rows immediately; later pages are stored
  progressively and published as SSE `event: update` frames to the viewer whose read
  scheduled the work (and to the author and home-timeline recipients).
- A remote thread/context read returns stored ancestors/replies immediately and
  schedules the bounded ancestors+replies crawl when due.
- Page endpoints carry `"backfill_pending": true|false` in JSON:
  `GET /api/v1/pages/profile/{acct}` (top level) and `GET /api/v1/pages/status/{id}`
  (top level). It flips to `false` when the due work is complete (a failure during its
  retry backoff is also `false`).
- Mastodon-shaped endpoints carry the same state as a response header:
  `X-Nodus-Backfill: pending` or `X-Nodus-Backfill: complete` on
  `GET /api/v1/accounts/{id}/statuses` and `GET /api/v1/statuses/{id}/context`.
- `GET /api/v1/statuses/{id}/context` accepts `max_id` and `limit` (plus the shared
  cursor/size validation). Descendants are paginated in the newest window below
  `max_id`, returned oldest-first within the page, with `Link: <…?max_id=…&limit=…>;
  rel="next"` only when older replies remain; ancestors are not paginated.
  `GET /api/v1/pages/status/{id}` applies the same descendant pagination and reports the
  cursor in `context.next`. Profile/account statuses keep their `max_id`/`limit` and
  `Link` cursor while background pages fill in.

## Known deviations, stated up front

- **Trends are local.** `/api/v1/trends/tags` and `/statuses` rank stored engagement,
  and `/api/v1/trends/links` ranks stored public generic link cards; it does not fetch
  the linked pages.
- **`/api/v1/statuses/:id/history`** returns the current version only until edit
  history lands; `edited_at` is still set, so apps show the edit marker.
- **Streaming health**: the endpoint accepts both `Accept: text/event-stream` and a
  WebSocket upgrade on the same path, because some clients send the request twice
  and expect the second to upgrade.
