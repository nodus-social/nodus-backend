//! IP blocks over a real TCP listener: the accepted peer is the caller, so `no_access`
//! refuses the request and the login session records its `/24`.

use std::net::TcpListener;
use std::time::Duration;

use axum::http::StatusCode;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, COOKIE, SET_COOKIE};
use reqwest::Client;
use serde_json::json;
use sqlx::PgPool;

use nodus_auth::store::{AuthStore as _, PgAuthStore};
use nodus_server_store::ip_block;

mod support;
use support::{create_token, run_db_test};

fn free_tcp_address() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("reserve a port");
    let address = listener.local_addr().expect("reserved address");
    drop(listener);
    address.to_string()
}

async fn get_when_listening(client: &Client, url: &str) -> reqwest::Response {
    for _ in 0..100 {
        if let Ok(response) = client.get(url).send().await {
            return response;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("server did not start at {url}");
}

fn cookie(response: &reqwest::Response, name: &str) -> String {
    for value in response.headers().get_all(SET_COOKIE) {
        let raw = value.to_str().expect("set-cookie is ascii");
        let pair = raw.split(';').next().unwrap_or_default();
        if let Some((key, value)) = pair.split_once('=') {
            if key == name {
                return value.to_owned();
            }
        }
    }
    panic!("response carries no {name} cookie");
}

fn hidden(html: &str, name: &str) -> String {
    let needle = format!("name=\"{name}\"");
    let start = html
        .find(&needle)
        .unwrap_or_else(|| panic!("form has no {name} field: {html}"))
        + needle.len();
    let rest = &html[start..];
    let after_value = rest
        .find("value=")
        .unwrap_or_else(|| panic!("{name} field has no value: {html}"))
        + "value=".len();
    let rest = &rest[after_value..];
    let rest = rest.strip_prefix('"').unwrap_or(rest);
    let end = rest.find(['"', ' ']).unwrap_or(rest.len());
    rest[..end].to_owned()
}

async fn login(client: &Client, base: &str, email: &str, password: &str) -> reqwest::Response {
    let response = get_when_listening(client, &format!("{base}/auth/login")).await;
    assert_eq!(response.status(), StatusCode::OK);
    let csrf_cookie = cookie(&response, "nodus_csrf");
    let page = response.text().await.expect("login page");
    let csrf_token = hidden(&page, "csrf_token");
    let body = serde_urlencoded::to_string([
        ("csrf_token", csrf_token.as_str()),
        ("email", email),
        ("password", password),
    ])
    .expect("login form");
    client
        .post(format!("{base}/auth/login"))
        .header(COOKIE, format!("nodus_csrf={csrf_cookie}"))
        .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(body)
        .send()
        .await
        .expect("login request")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tcp_listener_enforces_no_access_and_records_the_session_network() {
    run_db_test(|store, app| async move {
        let pool: PgPool = store.pool().clone();
        let password = "correct horse battery";
        let hash = nodus_auth::hash_password(password).expect("hash password");
        let account = PgAuthStore::new(pool.clone())
            .register_local(
                "ipblocked",
                "ipblocked@example.test",
                &hash,
                true,
                None,
                None,
            )
            .await
            .expect("register account");

        let bind = free_tcp_address();
        let address = nodus_server_transport::parse(&bind).expect("listen address");
        let base = format!("http://{bind}");
        let server = tokio::spawn(async move {
            nodus_server_transport::serve_http(&address, app, std::future::pending())
                .await
                .expect("serve http");
        });

        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("http client");

        let response = login(&client, &base, "ipblocked@example.test", password).await;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        assert_eq!(status, StatusCode::SEE_OTHER, "login refused: {body}");

        let recorded: Option<String> =
            sqlx::query_scalar("SELECT ip FROM auth_session WHERE account_id = $1")
                .bind(&account.account_id)
                .fetch_one(&pool)
                .await
                .expect("session row");
        assert_eq!(
            recorded.as_deref(),
            Some("127.0.0.0/24"),
            "a TCP login records the peer's /24"
        );

        let token = create_token(&pool, &account.account_id, &["read"]).await;
        let response = client
            .get(format!("{base}/api/v1/accounts/verify_credentials"))
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .send()
            .await
            .expect("verify request");
        assert_eq!(response.status(), StatusCode::OK);

        let prefix = ip_block::normalize("127.0.0.1").expect("prefix");
        ip_block::insert(&pool, &prefix, ip_block::NO_ACCESS, "test block", None)
            .await
            .expect("insert ip block");

        let response = client
            .get(format!("{base}/api/v1/accounts/verify_credentials"))
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .send()
            .await
            .expect("verify request");
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
        assert!(body.contains("This network is not permitted"), "{body}");

        let response = client
            .get(format!(
                "{base}/api/v1/streaming?stream=user&access_token={token}"
            ))
            .send()
            .await
            .expect("streaming request");
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
        assert!(body.contains("This network is not permitted"), "{body}");

        let response = client
            .post(format!("{base}/api/i"))
            .json(&json!({ "i": token }))
            .send()
            .await
            .expect("misskey request");
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        assert_eq!(status, StatusCode::FORBIDDEN, "body: {body}");
        assert!(body.contains("This network is not permitted"), "{body}");

        server.abort();
        let _ = server.await;
    })
    .await;
}
