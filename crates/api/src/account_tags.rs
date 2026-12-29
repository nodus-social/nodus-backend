//! Local account tags edited through `PATCH /api/v1/accounts/update_credentials`.
//!
//! A local tag lives in `account.roles` in the same shape a remote Misskey role uses:
//! `{name, color: null, icon_url: null, description: "", badge: true}`. `tags` arrives as
//! repeated form fields, a comma-separated string, or a JSON array; each occurrence is
//! split on commas, sanitised to plain text, trimmed, deduplicated and capped.

use std::collections::HashSet;
use std::fmt;

use serde::de::{self, Deserializer, IgnoredAny, SeqAccess, Visitor};
use serde_json::Value;

use crate::error::{ApiError, ApiResult};
use crate::roles::{self, AccountRole};

/// The most local tags one account may carry.
pub(crate) const ACCOUNT_TAGS_MAX_COUNT: usize = 16;

/// Characters one local tag may hold after trimming.
pub(crate) const ACCOUNT_TAG_MAX_CHARS: usize = 32;

/// The most tag fragments inspected before the request is refused, bounding sanitising
/// and deduplicating work while still allowing repeated copies of the maximum tag list.
const ACCOUNT_TAGS_SCAN_MAX: usize = ACCOUNT_TAGS_MAX_COUNT * 8;

/// Accepts a `tags` value as a JSON array of strings or one comma-separated string.
pub(crate) fn deserialize_tags<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    struct TagsVisitor;

    impl<'de> Visitor<'de> for TagsVisitor {
        type Value = Option<Vec<String>>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a list of tags or a comma-separated string")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(None)
        }

        fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
        where
            D: Deserializer<'de>,
        {
            deserializer.deserialize_any(self)
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(Some(vec![value.to_owned()]))
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(Some(vec![value]))
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: SeqAccess<'de>,
        {
            let mut values = Vec::new();
            while values.len() < ACCOUNT_TAGS_SCAN_MAX {
                let Some(value) = seq.next_element::<String>()? else {
                    return Ok(Some(values));
                };
                values.push(value);
            }
            if seq.next_element::<IgnoredAny>()?.is_some() {
                return Err(de::Error::invalid_length(ACCOUNT_TAGS_SCAN_MAX + 1, &self));
            }
            Ok(Some(values))
        }
    }

    deserializer.deserialize_option(TagsVisitor)
}

/// Validates the raw `tags` values and turns them into the stored `account.roles` array.
pub(crate) fn to_stored(values: &[String]) -> ApiResult<Value> {
    let mut names: Vec<String> = Vec::with_capacity(ACCOUNT_TAGS_MAX_COUNT);
    let mut seen: HashSet<String> = HashSet::with_capacity(ACCOUNT_TAGS_MAX_COUNT);
    let mut scanned = 0usize;
    for value in values {
        for part in value.split(',') {
            scanned += 1;
            if scanned > ACCOUNT_TAGS_SCAN_MAX {
                return Err(too_many_tags(scanned));
            }
            let name = roles::plain_text(part);
            if name.is_empty() {
                continue;
            }
            if name.chars().count() > ACCOUNT_TAG_MAX_CHARS {
                return Err(tag_too_long());
            }
            if seen.insert(name.clone()) {
                if seen.len() > ACCOUNT_TAGS_MAX_COUNT {
                    return Err(too_many_tags(seen.len()));
                }
                names.push(name);
            }
        }
    }
    let roles: Vec<AccountRole> = names
        .into_iter()
        .map(|name| AccountRole {
            name,
            color: None,
            icon_url: None,
            icon_blurhash: None,
            description: String::new(),
            badge: true,
        })
        .collect();
    Ok(roles::stored(&roles))
}

fn tag_too_long() -> ApiError {
    ApiError::unprocessable(format!(
        "a tag must be at most {ACCOUNT_TAG_MAX_CHARS} characters"
    ))
}

fn too_many_tags(sent: usize) -> ApiError {
    ApiError::unprocessable(format!(
        "an account may carry at most {ACCOUNT_TAGS_MAX_COUNT} tags; {sent} were sent"
    ))
}

#[cfg(test)]
mod tests;
