//! Form-encoding parsing for the credentials endpoint.

use super::read_form;

#[test]
fn a_urlencoded_credentials_form_keeps_repeated_tags_and_scalar_fields() {
    let body = read_form(b"display_name=Renamed&tags=Rust&tags=Art%2C%20Rust&locked=true")
        .expect("the form parses");
    assert_eq!(body.values.display_name.as_deref(), Some("Renamed"));
    assert_eq!(
        body.values.tags,
        Some(vec!["Rust".to_owned(), "Art, Rust".to_owned()])
    );
    assert_eq!(body.values.locked, Some(true));
}

#[test]
fn a_urlencoded_credentials_form_ignores_unknown_scalar_fields() {
    let body = read_form(b"tags=Rust&unknown=ignored").expect("the form parses");
    assert_eq!(body.values.tags, Some(vec!["Rust".to_owned()]));
}

#[test]
fn a_urlencoded_credentials_form_refuses_profile_fields() {
    let error = read_form(b"fields_attributes%5B0%5D%5Bname%5D=Blog")
        .err()
        .expect("nested profile rows cannot be spelled in a form");
    assert!(
        error.message().contains("no nested keys"),
        "{}",
        error.message()
    );
}
