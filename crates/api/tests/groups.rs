//! Groups: visibility, roles, group posting, private-post leak prevention and channels.

mod support;

use axum::http::StatusCode;
use serde_json::{json, Value};

use support::{create_account, create_token, expect_ok, json_of, run_db_test, send, send_anon};

fn ids(items: &Value) -> Vec<&str> {
    items
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|item| item["id"].as_str())
        .collect()
}

fn contains_id(items: &Value, id: &str) -> bool {
    ids(items).iter().any(|candidate| *candidate == id)
}

#[tokio::test]
async fn groups_creation_listing_and_validation_round_trip() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let owner = create_account(pool, "group_owner").await;
        let token = create_token(pool, &owner, &["read", "write:statuses"]).await;

        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/groups",
            Some(json!({
                "name": "Rust Fans",
                "slug": "rust-fans",
                "description": "People who like Rust",
                "visibility": "public",
                "channel": "general"
            })),
        )
        .await;
        let group = json_of(&expect_ok(status, &body, "POST /api/v1/groups"));
        let id = group["id"].as_str().expect("group id").to_owned();
        assert_eq!(group["name"], "Rust Fans");
        assert_eq!(group["slug"], "rust-fans");
        assert_eq!(group["description"], "People who like Rust");
        assert_eq!(group["visibility"], "public");
        assert_eq!(group["owner_id"], owner);
        assert_eq!(group["member_count"], 1);
        assert_eq!(group["viewer_role"], "owner");

        let (status, body) = send(&app, &token, "GET", "/api/v1/groups", None).await;
        let listed = json_of(&expect_ok(status, &body, "GET /api/v1/groups"));
        assert!(contains_id(&listed, &id));

        let (status, body) = send(
            &app,
            &token,
            "GET",
            &format!("/api/v1/groups/{id}/channels"),
            None,
        )
        .await;
        let channels = json_of(&expect_ok(status, &body, "GET channels"));
        assert_eq!(channels.as_array().expect("channel array").len(), 1);
        assert_eq!(channels[0]["name"], "general");
        assert_eq!(channels[0]["group_id"], id);

        // Name, slug and visibility are validated before any row is written.
        for (payload, expected) in [
            (json!({ "name": "   ", "visibility": "public" }), "name"),
            (
                json!({ "name": "Bad", "visibility": "secret" }),
                "visibility",
            ),
            (
                json!({ "name": "Bad", "slug": "bad slug!", "visibility": "public" }),
                "slug",
            ),
            (
                json!({
                    "name": "Duplicate",
                    "slug": "rust-fans",
                    "visibility": "public"
                }),
                "slug",
            ),
        ] {
            let (code, response) =
                send(&app, &token, "POST", "/api/v1/groups", Some(payload)).await;
            assert_eq!(
                code,
                StatusCode::UNPROCESSABLE_ENTITY,
                "response was {response}"
            );
            assert!(
                response.contains(expected),
                "expected {expected} in {response}"
            );
        }

        // An omitted slug is derived from the name.
        let (status, body) = send(
            &app,
            &token,
            "POST",
            "/api/v1/groups",
            Some(json!({ "name": "Auto Slug", "visibility": "public" })),
        )
        .await;
        let auto = json_of(&expect_ok(status, &body, "POST derived slug"));
        assert_eq!(auto["slug"], "auto-slug");

        let (code, _) = send_anon(&app, "GET", "/api/v1/groups").await;
        assert_eq!(code, StatusCode::UNAUTHORIZED);
    })
    .await;
}

#[tokio::test]
async fn private_group_membership_gates_show_members_and_group_listing() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let owner = create_account(pool, "private_owner").await;
        let member = create_account(pool, "private_member").await;
        let outsider = create_account(pool, "private_outsider").await;
        let owner_token = create_token(pool, &owner, &["read", "write:statuses"]).await;
        let member_token = create_token(pool, &member, &["read", "write:statuses"]).await;
        let outsider_token = create_token(pool, &outsider, &["read", "write:statuses"]).await;

        let (status, body) = send(
            &app,
            &owner_token,
            "POST",
            "/api/v1/groups",
            Some(json!({ "name": "Secret Club", "visibility": "private" })),
        )
        .await;
        let group = json_of(&expect_ok(status, &body, "create private group"));
        let id = group["id"].as_str().expect("group id").to_owned();

        let (status, body) = send(
            &app,
            &owner_token,
            "POST",
            &format!("/api/v1/groups/{id}/members"),
            Some(json!({ "account_id": member })),
        )
        .await;
        let added = json_of(&expect_ok(status, &body, "add member"));
        assert_eq!(added["role"], "member");
        assert_eq!(added["account"]["id"], member);

        // Visibility: private group is hidden from non-members and listed only for members.
        let (code, _) = send(
            &app,
            &outsider_token,
            "GET",
            &format!("/api/v1/groups/{id}"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND);

        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            &format!("/api/v1/groups/{id}"),
            None,
        )
        .await;
        let shown = json_of(&expect_ok(status, &body, "member show"));
        assert_eq!(shown["viewer_role"], "member");
        assert_eq!(shown["member_count"], 2);
        assert_eq!(shown["members"].as_array().expect("members").len(), 2);

        let (status, body) = send(&app, &owner_token, "GET", "/api/v1/groups", None).await;
        let owner_list = json_of(&expect_ok(status, &body, "owner list"));
        assert!(contains_id(&owner_list, &id));

        let (status, body) = send(&app, &outsider_token, "GET", "/api/v1/groups", None).await;
        let outsider_list = json_of(&expect_ok(status, &body, "outsider list"));
        assert!(!contains_id(&outsider_list, &id));

        let (code, _) = send(
            &app,
            &outsider_token,
            "GET",
            &format!("/api/v1/groups/{id}/members"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND);

        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            &format!("/api/v1/groups/{id}/members"),
            None,
        )
        .await;
        let members = json_of(&expect_ok(status, &body, "member list"));
        assert_eq!(members.as_array().expect("member array").len(), 2);
        assert_eq!(members[0]["account"]["id"], owner);
        assert_eq!(members[0]["role"], "owner");
    })
    .await;
}

#[tokio::test]
async fn member_roles_management_and_group_update_delete_permissions() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let owner = create_account(pool, "role_owner").await;
        let admin = create_account(pool, "role_admin").await;
        let member = create_account(pool, "role_member").await;
        let member2 = create_account(pool, "role_member2").await;
        let viewer = create_account(pool, "role_viewer").await;
        let outsider = create_account(pool, "role_outsider").await;
        let owner_token = create_token(pool, &owner, &["read", "write:statuses"]).await;
        let admin_token = create_token(pool, &admin, &["read", "write:statuses"]).await;
        let viewer_token = create_token(pool, &viewer, &["read", "write:statuses"]).await;
        let outsider_token = create_token(pool, &outsider, &["read", "write:statuses"]).await;

        let (status, body) = send(
            &app,
            &owner_token,
            "POST",
            "/api/v1/groups",
            Some(json!({ "name": "Team", "visibility": "public" })),
        )
        .await;
        let group = json_of(&expect_ok(status, &body, "create public group"));
        let id = group["id"].as_str().expect("group id").to_owned();

        let (status, body) = send(
            &app,
            &owner_token,
            "POST",
            &format!("/api/v1/groups/{id}/members"),
            Some(json!({ "account_id": viewer })),
        )
        .await;
        expect_ok(status, &body, "owner adds viewer");

        // Only the owner may grant admin; nobody may grant owner.
        let (status, body) = send(
            &app,
            &owner_token,
            "POST",
            &format!("/api/v1/groups/{id}/members"),
            Some(json!({ "account_id": admin, "role": "admin" })),
        )
        .await;
        let admin_row = json_of(&expect_ok(status, &body, "owner adds admin"));
        assert_eq!(admin_row["role"], "admin");

        let (code, _) = send(
            &app,
            &owner_token,
            "POST",
            &format!("/api/v1/groups/{id}/members"),
            Some(json!({ "account_id": outsider, "role": "owner" })),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        // An admin may add ordinary members but not another admin.
        let (status, body) = send(
            &app,
            &admin_token,
            "POST",
            &format!("/api/v1/groups/{id}/members"),
            Some(json!({ "account_id": member, "role": "member" })),
        )
        .await;
        expect_ok(status, &body, "admin adds member");

        let (code, _) = send(
            &app,
            &admin_token,
            "POST",
            &format!("/api/v1/groups/{id}/members"),
            Some(json!({ "account_id": member2, "role": "admin" })),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        // Owner can promote and demote; changing the owner's own role is refused.
        let (status, body) = send(
            &app,
            &owner_token,
            "PATCH",
            &format!("/api/v1/groups/{id}/members/{member}"),
            Some(json!({ "role": "admin" })),
        )
        .await;
        let promoted = json_of(&expect_ok(status, &body, "promote member"));
        assert_eq!(promoted["role"], "admin");

        let (code, _) = send(
            &app,
            &owner_token,
            "PATCH",
            &format!("/api/v1/groups/{id}/members/{owner}"),
            Some(json!({ "role": "member" })),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        let (code, _) = send(
            &app,
            &admin_token,
            "PATCH",
            &format!("/api/v1/groups/{id}/members/{member}"),
            Some(json!({ "role": "member" })),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        // Admin can remove ordinary members, but not admins and never the owner.
        let (code, _) = send(
            &app,
            &owner_token,
            "POST",
            &format!("/api/v1/groups/{id}/members"),
            Some(json!({ "account_id": member2 })),
        )
        .await;
        assert_eq!(code, StatusCode::OK);

        let (code, _) = send(
            &app,
            &admin_token,
            "DELETE",
            &format!("/api/v1/groups/{id}/members/{member2}"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::NO_CONTENT);

        let (code, _) = send(
            &app,
            &admin_token,
            "DELETE",
            &format!("/api/v1/groups/{id}/members/{member}"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        let (code, _) = send(
            &app,
            &owner_token,
            "DELETE",
            &format!("/api/v1/groups/{id}/members/{owner}"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        // Group update: owner/admin only; delete: owner only.
        let (status, body) = send(
            &app,
            &admin_token,
            "PATCH",
            &format!("/api/v1/groups/{id}"),
            Some(json!({ "description": "Updated by admin" })),
        )
        .await;
        let updated = json_of(&expect_ok(status, &body, "admin patch"));
        assert_eq!(updated["description"], "Updated by admin");

        let (code, _) = send(
            &app,
            &viewer_token,
            "PATCH",
            &format!("/api/v1/groups/{id}"),
            Some(json!({ "description": "No" })),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        let (code, _) = send(
            &app,
            &outsider_token,
            "PATCH",
            &format!("/api/v1/groups/{id}"),
            Some(json!({ "description": "No" })),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        let (code, _) = send(
            &app,
            &admin_token,
            "DELETE",
            &format!("/api/v1/groups/{id}"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        let (status, body) = send(
            &app,
            &owner_token,
            "PATCH",
            &format!("/api/v1/groups/{id}"),
            Some(json!({ "name": "Renamed Team", "visibility": "private" })),
        )
        .await;
        let renamed = json_of(&expect_ok(status, &body, "owner patch"));
        assert_eq!(renamed["name"], "Renamed Team");
        assert_eq!(renamed["visibility"], "private");

        let (code, _) = send(
            &app,
            &owner_token,
            "DELETE",
            &format!("/api/v1/groups/{id}"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::NO_CONTENT);

        let (code, _) = send(
            &app,
            &owner_token,
            "GET",
            &format!("/api/v1/groups/{id}"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND);
    })
    .await;
}

#[tokio::test]
async fn group_posts_require_membership_and_private_group_posts_stay_private() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let owner = create_account(pool, "post_owner").await;
        let member = create_account(pool, "post_member").await;
        let outsider = create_account(pool, "post_outsider").await;
        let owner_token = create_token(pool, &owner, &["read", "write:statuses"]).await;
        let member_token = create_token(pool, &member, &["read", "write:statuses"]).await;
        let outsider_token = create_token(pool, &outsider, &["read", "write:statuses"]).await;

        // Public group: only members post, everyone reads.
        let (status, body) = send(
            &app,
            &owner_token,
            "POST",
            "/api/v1/groups",
            Some(json!({ "name": "Public Group", "visibility": "public" })),
        )
        .await;
        let public_group = json_of(&expect_ok(status, &body, "create public group"));
        let public_id = public_group["id"].as_str().expect("id").to_owned();

        let (code, _) = send(
            &app,
            &outsider_token,
            "POST",
            &format!("/api/v1/groups/{public_id}/statuses"),
            Some(json!({ "status": "public group outsider" })),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        let (code, _) = send(
            &app,
            &outsider_token,
            "POST",
            "/api/v1/statuses",
            Some(json!({ "status": "public group outsider", "group_id": public_id })),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        let (code, _) = send(
            &app,
            &owner_token,
            "POST",
            &format!("/api/v1/groups/{public_id}/members"),
            Some(json!({ "account_id": member })),
        )
        .await;
        assert_eq!(code, StatusCode::OK);

        let (status, body) = send(
            &app,
            &member_token,
            "POST",
            &format!("/api/v1/groups/{public_id}/statuses"),
            Some(json!({ "status": "public group hello", "visibility": "public" })),
        )
        .await;
        let public_post = json_of(&expect_ok(status, &body, "member posts public group"));
        let public_post_id = public_post["id"].as_str().expect("id").to_owned();
        assert_eq!(public_post["group_id"], public_id);

        let (status, body) = send(
            &app,
            &outsider_token,
            "GET",
            &format!("/api/v1/statuses/{public_post_id}"),
            None,
        )
        .await;
        let read = json_of(&expect_ok(
            status,
            &body,
            "outsider reads public group post",
        ));
        assert_eq!(read["group_id"], public_id);

        // Private group: membership is required to post and to read every surface.
        let (status, body) = send(
            &app,
            &owner_token,
            "POST",
            "/api/v1/groups",
            Some(json!({ "name": "Private Group", "visibility": "private" })),
        )
        .await;
        let private_group = json_of(&expect_ok(status, &body, "create private group"));
        let private_id = private_group["id"].as_str().expect("id").to_owned();

        let (code, _) = send(
            &app,
            &owner_token,
            "POST",
            &format!("/api/v1/groups/{private_id}/members"),
            Some(json!({ "account_id": member })),
        )
        .await;
        assert_eq!(code, StatusCode::OK);

        let (code, _) = send(
            &app,
            &outsider_token,
            "POST",
            &format!("/api/v1/groups/{private_id}/statuses"),
            Some(json!({ "status": "private leakword outsider" })),
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND);

        let (status, body) = send(
            &app,
            &member_token,
            "POST",
            &format!("/api/v1/groups/{private_id}/statuses"),
            Some(json!({ "status": "private leakword secret" })),
        )
        .await;
        let private_post = json_of(&expect_ok(status, &body, "member posts private group"));
        let private_post_id = private_post["id"].as_str().expect("id").to_owned();
        assert_eq!(private_post["group_id"], private_id);

        // The standard status endpoint accepts a group_id for members and enforces the
        // same posting rule for non-members.
        let (status, body) = send(
            &app,
            &member_token,
            "POST",
            "/api/v1/statuses",
            Some(json!({
                "status": "private leakword via standard",
                "group_id": private_id
            })),
        )
        .await;
        let standard_post = json_of(&expect_ok(status, &body, "standard post with group"));
        let standard_post_id = standard_post["id"].as_str().expect("id").to_owned();
        assert_eq!(standard_post["group_id"], private_id);

        let (code, _) = send(
            &app,
            &outsider_token,
            "POST",
            "/api/v1/statuses",
            Some(json!({ "status": "no", "group_id": private_id })),
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND);

        // Direct access is hidden from non-members and visible to members.
        for path in [
            format!("/api/v1/statuses/{private_post_id}"),
            format!("/api/v1/pages/status/{private_post_id}"),
            format!("/api/v1/statuses/{private_post_id}/context"),
        ] {
            let (code, _) = send(&app, &outsider_token, "GET", &path, None).await;
            assert_eq!(code, StatusCode::NOT_FOUND, "{path} leaked to outsider");
            let (status, body) = send(&app, &member_token, "GET", &path, None).await;
            expect_ok(status, &body, &path);
        }

        for post_id in [&private_post_id, &standard_post_id] {
            let (status, body) = send(
                &app,
                &outsider_token,
                "GET",
                "/api/v1/timelines/public",
                None,
            )
            .await;
            let timeline = json_of(&expect_ok(status, &body, "outsider public timeline"));
            assert!(
                !contains_id(&timeline, post_id),
                "private group post leaked into public timeline"
            );

            let (status, body) = send(
                &app,
                &outsider_token,
                "GET",
                &format!("/api/v1/pages/profile/{member}"),
                None,
            )
            .await;
            let profile = json_of(&expect_ok(status, &body, "outsider profile page"));
            assert!(
                !contains_id(&profile["statuses"], post_id),
                "private group post leaked into profile page"
            );

            let (status, body) = send(
                &app,
                &outsider_token,
                "GET",
                &format!("/api/v1/accounts/{member}/statuses"),
                None,
            )
            .await;
            let account_statuses = json_of(&expect_ok(status, &body, "outsider account statuses"));
            assert!(
                !contains_id(&account_statuses, post_id),
                "private group post leaked into account statuses"
            );

            let (status, body) = send(
                &app,
                &outsider_token,
                "GET",
                "/api/v2/search?q=leakword&type=statuses",
                None,
            )
            .await;
            let search = json_of(&expect_ok(status, &body, "outsider search"));
            assert!(
                !contains_id(&search["statuses"], post_id),
                "private group post leaked into search"
            );

            let (status, body) = send(
                &app,
                &outsider_token,
                "GET",
                "/api/v1/trends/statuses",
                None,
            )
            .await;
            let trends = json_of(&expect_ok(status, &body, "outsider trends"));
            assert!(
                !contains_id(&trends, post_id),
                "private group post leaked into trends"
            );
        }

        // Members see the group post on the direct surfaces.
        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            &format!("/api/v1/pages/profile/{member}"),
            None,
        )
        .await;
        let member_profile = json_of(&expect_ok(status, &body, "member profile page"));
        assert!(contains_id(&member_profile["statuses"], &private_post_id));

        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            &format!("/api/v1/accounts/{member}/statuses"),
            None,
        )
        .await;
        let member_account = json_of(&expect_ok(status, &body, "member account statuses"));
        assert!(contains_id(&member_account, &private_post_id));

        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            "/api/v2/search?q=leakword&type=statuses",
            None,
        )
        .await;
        let member_search = json_of(&expect_ok(status, &body, "member search"));
        assert!(contains_id(&member_search["statuses"], &private_post_id));

        // Group feeds enforce membership and paginate.
        let (code, _) = send(
            &app,
            &outsider_token,
            "GET",
            &format!("/api/v1/groups/{private_id}/statuses"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND);

        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            &format!("/api/v1/groups/{private_id}/statuses?limit=1"),
            None,
        )
        .await;
        let feed = json_of(&expect_ok(status, &body, "private group feed"));
        assert_eq!(feed.as_array().expect("feed").len(), 1);

        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            &format!("/api/v1/groups/{private_id}/statuses"),
            None,
        )
        .await;
        let full_feed = json_of(&expect_ok(status, &body, "private group full feed"));
        assert!(contains_id(&full_feed, &private_post_id));
        assert!(contains_id(&full_feed, &standard_post_id));

        let (status, body) = send(
            &app,
            &outsider_token,
            "GET",
            &format!("/api/v1/groups/{public_id}/statuses"),
            None,
        )
        .await;
        let public_feed = json_of(&expect_ok(status, &body, "public group feed"));
        assert!(contains_id(&public_feed, &public_post_id));

        // A private-group post cannot be boosted into a public wrapper, and deleting the
        // group tombstones its posts instead of releasing them as ordinary public posts.
        let (code, _) = send(
            &app,
            &member_token,
            "POST",
            &format!("/api/v1/statuses/{private_post_id}/reblog"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);

        let (code, _) = send(
            &app,
            &owner_token,
            "DELETE",
            &format!("/api/v1/groups/{private_id}"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::NO_CONTENT);

        let (code, _) = send(
            &app,
            &member_token,
            "GET",
            &format!("/api/v1/statuses/{private_post_id}"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND);
    })
    .await;
}

#[tokio::test]
async fn group_channels_and_message_pagination_require_membership() {
    run_db_test(|store, app| async move {
        let pool = store.pool();
        let owner = create_account(pool, "chan_owner").await;
        let member = create_account(pool, "chan_member").await;
        let outsider = create_account(pool, "chan_outsider").await;
        let owner_token = create_token(pool, &owner, &["read", "write:statuses"]).await;
        let member_token = create_token(pool, &member, &["read", "write:statuses"]).await;
        let outsider_token = create_token(pool, &outsider, &["read", "write:statuses"]).await;

        let (status, body) = send(
            &app,
            &owner_token,
            "POST",
            "/api/v1/groups",
            Some(json!({
                "name": "Channel Group",
                "visibility": "private",
                "channel": "general"
            })),
        )
        .await;
        let group = json_of(&expect_ok(status, &body, "create group with channel"));
        let group_id = group["id"].as_str().expect("group id").to_owned();

        let (status, body) = send(
            &app,
            &owner_token,
            "POST",
            &format!("/api/v1/groups/{group_id}/members"),
            Some(json!({ "account_id": member })),
        )
        .await;
        expect_ok(status, &body, "add member");

        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            &format!("/api/v1/groups/{group_id}/channels"),
            None,
        )
        .await;
        let channels = json_of(&expect_ok(status, &body, "member channels"));
        let general_id = channels[0]["id"].as_str().expect("channel id").to_owned();
        assert_eq!(channels[0]["name"], "general");

        // Only owners/admins create and delete channels.
        let (code, _) = send(
            &app,
            &member_token,
            "POST",
            &format!("/api/v1/groups/{group_id}/channels"),
            Some(json!({ "name": "no" })),
        )
        .await;
        assert_eq!(code, StatusCode::FORBIDDEN);

        let (status, body) = send(
            &app,
            &owner_token,
            "POST",
            &format!("/api/v1/groups/{group_id}/channels"),
            Some(json!({ "name": "random", "description": "Off topic" })),
        )
        .await;
        let random = json_of(&expect_ok(status, &body, "owner creates channel"));
        assert_eq!(random["name"], "random");
        assert_eq!(random["description"], "Off topic");

        let (code, _) = send(
            &app,
            &outsider_token,
            "GET",
            &format!("/api/v1/groups/{group_id}/channels"),
            None,
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND);

        // Messages require membership even to read.
        let messages_path = format!("/api/v1/groups/{group_id}/channels/{general_id}/messages");
        let (code, _) = send(&app, &outsider_token, "GET", &messages_path, None).await;
        assert_eq!(code, StatusCode::NOT_FOUND);
        let (code, _) = send(
            &app,
            &outsider_token,
            "POST",
            &messages_path,
            Some(json!({ "content": "sneak in" })),
        )
        .await;
        assert_eq!(code, StatusCode::NOT_FOUND);

        let (code, _) = send(
            &app,
            &member_token,
            "POST",
            &messages_path,
            Some(json!({ "content": "   " })),
        )
        .await;
        assert_eq!(code, StatusCode::UNPROCESSABLE_ENTITY);

        let mut message_ids = Vec::new();
        for content in ["first", "second", "third"] {
            let (status, body) = send(
                &app,
                &member_token,
                "POST",
                &messages_path,
                Some(json!({ "content": content })),
            )
            .await;
            let message = json_of(&expect_ok(status, &body, "post message"));
            assert_eq!(message["content"], content);
            assert_eq!(message["account"]["id"], member);
            assert_eq!(message["channel_id"], general_id);
            message_ids.push(message["id"].as_str().expect("message id").to_owned());
        }

        // Default newest-first paging.
        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            &format!("{messages_path}?limit=2"),
            None,
        )
        .await;
        let newest = json_of(&expect_ok(status, &body, "newest messages"));
        assert_eq!(
            ids(&newest),
            vec![message_ids[2].as_str(), message_ids[1].as_str()]
        );

        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            &format!("{messages_path}?max_id={}", message_ids[1]),
            None,
        )
        .await;
        let older = json_of(&expect_ok(status, &body, "older messages"));
        assert_eq!(ids(&older), vec![message_ids[0].as_str()]);

        // Oldest-first paging, by explicit order and by min_id.
        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            &format!("{messages_path}?order=oldest&limit=2"),
            None,
        )
        .await;
        let oldest = json_of(&expect_ok(status, &body, "oldest messages"));
        assert_eq!(
            ids(&oldest),
            vec![message_ids[0].as_str(), message_ids[1].as_str()]
        );

        let (status, body) = send(
            &app,
            &member_token,
            "GET",
            &format!("{messages_path}?min_id={}", message_ids[1]),
            None,
        )
        .await;
        let newer = json_of(&expect_ok(status, &body, "newer messages"));
        assert_eq!(ids(&newer), vec![message_ids[2].as_str()]);

        // Only owners/admins delete a channel.
        let channel_path = format!("/api/v1/groups/{group_id}/channels/{general_id}");
        let (code, _) = send(&app, &member_token, "DELETE", &channel_path, None).await;
        assert_eq!(code, StatusCode::FORBIDDEN);
        let (code, _) = send(&app, &owner_token, "DELETE", &channel_path, None).await;
        assert_eq!(code, StatusCode::NO_CONTENT);
        let (code, _) = send(&app, &member_token, "GET", &messages_path, None).await;
        assert_eq!(code, StatusCode::NOT_FOUND);
    })
    .await;
}
