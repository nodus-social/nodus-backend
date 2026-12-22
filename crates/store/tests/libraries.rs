//! The library's own invariants, proved where they live: in Postgres.
//!
//! Ownership is a composite foreign key, not a check a handler remembers to make, so
//! these tests write through the store's public functions and then read the database
//! back — including the rows that a handler would never be allowed to create.

use nodus_server_core::{Id, PageSize};
use nodus_server_store::accounts::{self, NewAccount};
use nodus_server_store::libraries::{
    self, CreateError, ItemsError, NewItem, NewLibrary, ProgressError,
};
use nodus_server_store::statuses::{self, NewStatus};
use sqlx::PgPool;

async fn seed_account(pool: &PgPool, username: &str) -> String {
    accounts::insert(
        pool,
        &NewAccount {
            username,
            display_name: username,
            note: "",
            bot: false,
            locked: false,
        },
    )
    .await
    .expect("insert account")
    .id
}

async fn seed_status(pool: &PgPool, account_id: &str, visibility: &str) -> (String, String) {
    let id = Id::new().to_string();
    let uri = format!("https://social.test/statuses/{id}");
    let new = NewStatus {
        id: &id,
        account_id,
        content: "read me",
        content_html: "read me",
        content_source: Some("read me"),
        content_format: "html",
        spoiler_text: "",
        visibility,
        sensitive: false,
        in_reply_to_id: None,
        in_reply_to_account_id: None,
        reblog_of_id: None,
        language: None,
    };
    statuses::create(pool, &new, &[], &[], &[])
        .await
        .expect("create status");
    (id, uri)
}

async fn seed_media(pool: &PgPool, account_id: &str, content_type: &str) -> String {
    let id = Id::new().to_string();
    sqlx::query(
        "INSERT INTO media_attachment (id, account_id, digest, content_type, size) \
         VALUES ($1, $2, $3, $4, 1)",
    )
    .bind(&id)
    .bind(account_id)
    .bind(format!("digest-{id}"))
    .bind(content_type)
    .execute(pool)
    .await
    .expect("insert media");
    id
}

fn new_library<'a>(slug: &'a str, cover_media_id: Option<&'a str>) -> NewLibrary<'a> {
    NewLibrary {
        slug,
        name: "Reading",
        summary: "",
        visibility: "private",
        format: "epub",
        cover_media_id,
    }
}

async fn create_library(pool: &PgPool, account_id: &str) -> libraries::LibraryRow {
    libraries::create(pool, account_id, &new_library("reading", None))
        .await
        .expect("create library")
}

#[sqlx::test(migrations = "./migrations")]
async fn a_status_owned_by_another_account_is_rejected(pool: PgPool) {
    let alice = seed_account(&pool, "alice").await;
    let bob = seed_account(&pool, "bob").await;
    let library = create_library(&pool, &alice).await;
    let (bob_status, bob_uri) = seed_status(&pool, &bob, "public").await;

    let error = libraries::append(
        &pool,
        &alice,
        &library.id,
        &[NewItem {
            status_id: &bob_status,
            status_uri: &bob_uri,
        }],
    )
    .await
    .expect_err("another account's status must not enter alice's library");
    assert!(
        matches!(&error, ItemsError::StatusNotOwned(id) if *id == bob_status),
        "expected StatusNotOwned({bob_status}), got {error:?}"
    );
    assert_eq!(
        libraries::item_count(&pool, &library.id).await.unwrap(),
        0,
        "the rejected append must leave no row"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn a_cover_owned_by_another_account_is_rejected(pool: PgPool) {
    let alice = seed_account(&pool, "alice").await;
    let bob = seed_account(&pool, "bob").await;
    let bob_picture = seed_media(&pool, &bob, "image/png").await;

    let error = libraries::create(&pool, &alice, &new_library("reading", Some(&bob_picture)))
        .await
        .expect_err("bob's picture must not be alice's cover");
    assert!(
        matches!(error, CreateError::CoverNotOwned),
        "expected CoverNotOwned, got {error:?}"
    );
    assert!(
        libraries::libraries(&pool, &alice, None, 10)
            .await
            .unwrap()
            .is_empty(),
        "the rejected create must leave no library"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn a_cover_that_is_not_an_image_is_rejected(pool: PgPool) {
    let alice = seed_account(&pool, "alice").await;
    let video = seed_media(&pool, &alice, "video/mp4").await;
    let error = libraries::create(&pool, &alice, &new_library("reading", Some(&video)))
        .await
        .expect_err("a video must not be a cover");
    assert!(
        matches!(error, CreateError::CoverNotImage),
        "expected CoverNotImage, got {error:?}"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn positions_are_unique_per_library_and_progress_is_bounded(pool: PgPool) {
    let alice = seed_account(&pool, "alice").await;
    let library = create_library(&pool, &alice).await;
    let (status_id, uri) = seed_status(&pool, &alice, "public").await;
    libraries::append(
        &pool,
        &alice,
        &library.id,
        &[NewItem {
            status_id: &status_id,
            status_uri: &uri,
        }],
    )
    .await
    .expect("append");

    // The store assigns positions, so the schema's two bounds are only reachable by
    // writing the table directly — which is exactly the handler bug worth catching.
    let duplicate = sqlx::query(
        "INSERT INTO library_item (library_id, account_id, position, status_id, status_uri) \
         VALUES ($1, $2, 0, NULL, 'https://social.test/statuses/gone')",
    )
    .bind(&library.id)
    .bind(&alice)
    .execute(&pool)
    .await;
    assert!(
        duplicate.is_err(),
        "position 0 is taken; the primary key must refuse a second row there"
    );

    let negative = sqlx::query(
        "INSERT INTO library_item (library_id, account_id, position, status_id, status_uri) \
         VALUES ($1, $2, -1, NULL, 'https://social.test/statuses/gone')",
    )
    .bind(&library.id)
    .bind(&alice)
    .execute(&pool)
    .await;
    assert!(negative.is_err(), "position must not go below zero");

    let out_of_range = sqlx::query(
        "INSERT INTO library_progress (account_id, library_id, page_index) VALUES ($1, $2, 4)",
    )
    .bind(&alice)
    .bind(&library.id)
    .execute(&pool)
    .await;
    assert!(out_of_range.is_err(), "page_index 4 is outside 0..=3");

    let error = libraries::save_progress(&pool, &alice, &library.id, Some(&status_id), 4)
        .await
        .expect_err("the store refuses page_index 4 before the schema has to");
    assert!(
        matches!(error, ProgressError::PageOutOfRange),
        "expected PageOutOfRange, got {error:?}"
    );
    libraries::save_progress(&pool, &alice, &library.id, Some(&status_id), 3)
        .await
        .expect("page_index 3 is inside the bound");
}

#[sqlx::test(migrations = "./migrations")]
async fn deleting_a_status_leaves_a_gap_that_keeps_its_uri(pool: PgPool) {
    let alice = seed_account(&pool, "alice").await;
    let library = create_library(&pool, &alice).await;
    let (first, first_uri) = seed_status(&pool, &alice, "public").await;
    let (second, second_uri) = seed_status(&pool, &alice, "public").await;
    libraries::append(
        &pool,
        &alice,
        &library.id,
        &[
            NewItem {
                status_id: &first,
                status_uri: &first_uri,
            },
            NewItem {
                status_id: &second,
                status_uri: &second_uri,
            },
        ],
    )
    .await
    .expect("append");

    // A hard delete is the involuntary loss: the row is gone, the FK nulls `status_id`
    // and leaves the snapshot behind, and nobody renumbers the list.
    sqlx::query("DELETE FROM status WHERE id = $1")
        .bind(&first)
        .execute(&pool)
        .await
        .expect("delete status");

    let rows = libraries::items(&pool, &library.id, -1, 40).await.unwrap();
    assert_eq!(rows.len(), 2, "the tombstone is still an item");
    assert_eq!(rows[0].position, 0);
    assert_eq!(rows[0].status_id, None);
    assert_eq!(rows[0].status_uri, first_uri);
    assert_eq!(rows[1].position, 1);
    assert_eq!(rows[1].status_id.as_deref(), Some(second.as_str()));
    assert_eq!(
        libraries::item_count(&pool, &library.id).await.unwrap(),
        2,
        "item_count counts the gap, because a reader sees one"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn removing_an_item_closes_the_list_it_does_not_leave_a_hole(pool: PgPool) {
    let alice = seed_account(&pool, "alice").await;
    let library = create_library(&pool, &alice).await;
    let mut items = Vec::new();
    for _ in 0..3 {
        let (status_id, uri) = seed_status(&pool, &alice, "public").await;
        items.push((status_id, uri));
    }
    let new: Vec<NewItem<'_>> = items
        .iter()
        .map(|(status_id, uri)| NewItem {
            status_id,
            status_uri: uri,
        })
        .collect();
    let appended = libraries::append(&pool, &alice, &library.id, &new)
        .await
        .expect("append");
    assert_eq!(
        appended
            .iter()
            .map(|item| item.position)
            .collect::<Vec<_>>(),
        vec![0, 1, 2]
    );

    assert!(libraries::remove(&pool, &alice, &library.id, 1)
        .await
        .unwrap());
    let rows = libraries::items(&pool, &library.id, -1, 40).await.unwrap();
    assert_eq!(
        rows.iter().map(|row| row.position).collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert_eq!(rows[0].status_id.as_deref(), Some(items[0].0.as_str()));
    assert_eq!(rows[1].status_id.as_deref(), Some(items[2].0.as_str()));
    assert!(!libraries::remove(&pool, &alice, &library.id, 9)
        .await
        .unwrap());
}

#[sqlx::test(migrations = "./migrations")]
async fn a_library_page_never_exceeds_page_max(pool: PgPool) {
    let alice = seed_account(&pool, "alice").await;
    let library = create_library(&pool, &alice).await;
    let mut items = Vec::new();
    for _ in 0..45 {
        let (status_id, uri) = seed_status(&pool, &alice, "public").await;
        items.push((status_id, uri));
    }
    let new: Vec<NewItem<'_>> = items
        .iter()
        .map(|(status_id, uri)| NewItem {
            status_id,
            status_uri: uri,
        })
        .collect();
    libraries::append(&pool, &alice, &library.id, &new)
        .await
        .expect("append");

    let first = libraries::items(
        &pool,
        &library.id,
        -1,
        i64::from(PageSize::default_max(Some(100)).get()),
    )
    .await
    .unwrap();
    assert_eq!(first.len(), 40);
    let after = first.last().unwrap().position;
    let second = libraries::items(&pool, &library.id, after, 40)
        .await
        .unwrap();
    assert_eq!(second.len(), 5);
    assert_eq!(second[0].position, after + 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn publishing_refuses_a_library_that_holds_a_private_item(pool: PgPool) {
    let alice = seed_account(&pool, "alice").await;
    let library = create_library(&pool, &alice).await;
    let (public_id, public_uri) = seed_status(&pool, &alice, "public").await;
    let (private_id, private_uri) = seed_status(&pool, &alice, "private").await;
    libraries::append(
        &pool,
        &alice,
        &library.id,
        &[
            NewItem {
                status_id: &public_id,
                status_uri: &public_uri,
            },
            NewItem {
                status_id: &private_id,
                status_uri: &private_uri,
            },
        ],
    )
    .await
    .expect("append");

    let patch = libraries::LibraryPatch {
        visibility: Some("public"),
        ..Default::default()
    };
    let error = libraries::update(&pool, &alice, &library.id, &patch)
        .await
        .expect_err("a private item may not become public by association");
    assert!(
        matches!(
            error,
            libraries::PatchError::VisibilityConflict { position: 1 }
        ),
        "expected VisibilityConflict at position 1, got {error:?}"
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn updating_a_library_sets_and_replaces_its_cover(pool: PgPool) {
    let alice = seed_account(&pool, "alice").await;
    let library = create_library(&pool, &alice).await;
    let first = seed_media(&pool, &alice, "image/png").await;
    let second = seed_media(&pool, &alice, "image/jpeg").await;

    let set = libraries::update(
        &pool,
        &alice,
        &library.id,
        &libraries::LibraryPatch {
            cover_media_id: Some(Some(&first)),
            ..Default::default()
        },
    )
    .await
    .expect("setting a cover must persist it");
    assert_eq!(set.cover_media_id.as_deref(), Some(first.as_str()));

    let replaced = libraries::update(
        &pool,
        &alice,
        &library.id,
        &libraries::LibraryPatch {
            cover_media_id: Some(Some(&second)),
            ..Default::default()
        },
    )
    .await
    .expect("replacing a cover must persist it");
    assert_eq!(replaced.cover_media_id.as_deref(), Some(second.as_str()));

    let untouched = libraries::update(
        &pool,
        &alice,
        &library.id,
        &libraries::LibraryPatch {
            name: Some("Renamed"),
            ..Default::default()
        },
    )
    .await
    .expect("renaming leaves the cover alone");
    assert_eq!(untouched.cover_media_id.as_deref(), Some(second.as_str()));

    let stored = libraries::library(&pool, &alice, &library.id)
        .await
        .unwrap()
        .expect("library");
    assert_eq!(stored.cover_media_id.as_deref(), Some(second.as_str()));

    let cleared = libraries::update(
        &pool,
        &alice,
        &library.id,
        &libraries::LibraryPatch {
            cover_media_id: Some(None),
            ..Default::default()
        },
    )
    .await
    .expect("clearing the cover");
    assert_eq!(cleared.cover_media_id, None);
}

#[sqlx::test(migrations = "./migrations")]
async fn a_listed_library_refuses_a_private_status_on_append_and_replace(pool: PgPool) {
    let alice = seed_account(&pool, "alice").await;
    let (public_id, public_uri) = seed_status(&pool, &alice, "public").await;
    let (private_id, private_uri) = seed_status(&pool, &alice, "private").await;

    for visibility in ["public", "unlisted"] {
        let library = libraries::create(
            &pool,
            &alice,
            &NewLibrary {
                slug: visibility,
                name: "Reading",
                summary: "",
                visibility,
                format: "epub",
                cover_media_id: None,
            },
        )
        .await
        .expect("create library");

        let error = libraries::append(
            &pool,
            &alice,
            &library.id,
            &[NewItem {
                status_id: &private_id,
                status_uri: &private_uri,
            }],
        )
        .await
        .expect_err("a private post must not enter a listed library by append");
        assert!(
            matches!(&error, ItemsError::StatusNotPublic(id) if *id == private_id),
            "{visibility} append: expected StatusNotPublic({private_id}), got {error:?}"
        );
        assert_eq!(
            libraries::item_count(&pool, &library.id).await.unwrap(),
            0,
            "{visibility} append must leave no row"
        );

        libraries::append(
            &pool,
            &alice,
            &library.id,
            &[NewItem {
                status_id: &public_id,
                status_uri: &public_uri,
            }],
        )
        .await
        .expect("append public post");

        let error = libraries::replace(
            &pool,
            &alice,
            &library.id,
            &[NewItem {
                status_id: &private_id,
                status_uri: &private_uri,
            }],
        )
        .await
        .expect_err("a private post must not enter a listed library by replace");
        assert!(
            matches!(&error, ItemsError::StatusNotPublic(id) if *id == private_id),
            "{visibility} replace: expected StatusNotPublic({private_id}), got {error:?}"
        );
        let rows = libraries::items(&pool, &library.id, -1, 40).await.unwrap();
        assert_eq!(rows.len(), 1, "{visibility} replace must keep the old item");
        assert_eq!(rows[0].status_id.as_deref(), Some(public_id.as_str()));
    }
}
