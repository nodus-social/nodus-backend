//! Parsing and limits of local account tags.

use serde::Deserialize;
use serde_json::json;

use super::{
    deserialize_tags, to_stored, ACCOUNT_TAGS_MAX_COUNT, ACCOUNT_TAGS_SCAN_MAX,
    ACCOUNT_TAG_MAX_CHARS,
};

#[derive(Debug, Deserialize)]
struct TagsBody {
    #[serde(default, deserialize_with = "deserialize_tags")]
    tags: Option<Vec<String>>,
}

fn tag(name: &str) -> serde_json::Value {
    json!({
        "name": name,
        "color": null,
        "icon_url": null,
        "description": "",
        "badge": true,
    })
}

#[test]
fn comma_separated_values_are_trimmed_and_deduplicated() {
    let stored = to_stored(&[
        " Rust , Art, Rust ".to_owned(),
        " , ".to_owned(),
        "Art".to_owned(),
    ])
    .expect("valid tags");
    assert_eq!(stored, json!([tag("Rust"), tag("Art")]));
}

#[test]
fn tags_are_plain_text_without_control_characters() {
    let stored = to_stored(&[" <b>Staff</b> & Friends\u{0}\t ".to_owned()]).expect("valid tags");
    assert_eq!(stored, json!([tag("Staff & Friends")]));
    assert_eq!(
        to_stored(&["\u{7}".to_owned()]).expect("empty tag"),
        json!([]),
        "a tag with only control characters is dropped"
    );
}

#[test]
fn empty_input_clears_the_tag_list() {
    assert_eq!(to_stored(&[]).expect("empty list"), json!([]));
    assert_eq!(
        to_stored(&[String::new()]).expect("empty string"),
        json!([])
    );
}

#[test]
fn an_overlong_tag_is_refused() {
    let long = "x".repeat(ACCOUNT_TAG_MAX_CHARS + 1);
    let error = to_stored(&[long]).expect_err("overlong tag");
    assert!(
        error
            .message()
            .contains(&format!("{ACCOUNT_TAG_MAX_CHARS} characters")),
        "{}",
        error.message()
    );
}

#[test]
fn more_than_the_maximum_number_of_tags_is_refused_after_deduplication() {
    let many: Vec<String> = (0..=ACCOUNT_TAGS_MAX_COUNT)
        .map(|index| format!("tag{index}"))
        .collect();
    let error = to_stored(&many).expect_err("too many tags");
    assert!(
        error
            .message()
            .contains(&format!("at most {ACCOUNT_TAGS_MAX_COUNT} tags")),
        "{}",
        error.message()
    );

    let mut within = many[..ACCOUNT_TAGS_MAX_COUNT].to_vec();
    within.push("tag0".to_owned());
    assert_eq!(
        to_stored(&within)
            .expect("duplicates are dropped before the cap")
            .as_array()
            .map(Vec::len),
        Some(ACCOUNT_TAGS_MAX_COUNT)
    );
}

#[test]
fn a_large_repeated_tag_list_is_refused_at_the_scan_bound() {
    let repeated = vec!["tag0".to_owned(); ACCOUNT_TAGS_SCAN_MAX * 100];
    let error = to_stored(&repeated).expect_err("repeated tags hit the scan limit");
    assert!(
        error
            .message()
            .contains(&format!("at most {ACCOUNT_TAGS_MAX_COUNT} tags")),
        "{}",
        error.message()
    );

    let joined = "tag0,".repeat(ACCOUNT_TAGS_SCAN_MAX * 100);
    let error = to_stored(&[joined]).expect_err("a long comma list hits the scan limit");
    assert!(
        error
            .message()
            .contains(&format!("at most {ACCOUNT_TAGS_MAX_COUNT} tags")),
        "{}",
        error.message()
    );
}

#[test]
fn a_large_unique_tag_list_is_refused_at_the_count_bound() {
    let unique: Vec<String> = (0..10_000).map(|index| format!("tag{index}")).collect();
    let error = to_stored(&unique).expect_err("too many unique tags");
    assert!(
        error
            .message()
            .contains(&format!("at most {ACCOUNT_TAGS_MAX_COUNT} tags")),
        "{}",
        error.message()
    );
}

#[test]
fn the_json_deserializer_refuses_an_array_larger_than_the_scan_bound() {
    let at_limit = format!(
        r#"{{"tags":[{}]}}"#,
        vec!["\"tag\""; ACCOUNT_TAGS_SCAN_MAX].join(",")
    );
    let parsed: TagsBody = serde_json::from_str(&at_limit).expect("array at the scan limit");
    assert_eq!(
        parsed.tags.map(|tags| tags.len()),
        Some(ACCOUNT_TAGS_SCAN_MAX)
    );

    let oversized = format!(
        r#"{{"tags":[{}]}}"#,
        vec!["\"tag\""; ACCOUNT_TAGS_SCAN_MAX * 100].join(",")
    );
    let error = serde_json::from_str::<TagsBody>(&oversized)
        .expect_err("an oversized array is refused during deserialization");
    assert!(error.to_string().contains("invalid length"), "{error}");
}

#[test]
fn the_json_deserializer_accepts_an_array_a_comma_string_and_null() {
    let array: TagsBody = serde_json::from_str(r#"{"tags":["Rust","Art"]}"#).expect("array");
    assert_eq!(array.tags, Some(vec!["Rust".to_owned(), "Art".to_owned()]));

    let text: TagsBody = serde_json::from_str(r#"{"tags":"Rust, Art"}"#).expect("string");
    assert_eq!(text.tags, Some(vec!["Rust, Art".to_owned()]));

    let null: TagsBody = serde_json::from_str(r#"{"tags":null}"#).expect("null");
    assert_eq!(null.tags, None);

    let missing: TagsBody = serde_json::from_str("{}").expect("missing");
    assert_eq!(missing.tags, None);
}
