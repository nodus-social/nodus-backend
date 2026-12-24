//! One error type for the whole surface.
//!
//! Mastodon clients read `{"error": "…"}` and switch on the status code, so a handler
//! never returns a bare status: the body always names what went wrong, and the status
//! always matches the kind.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;

/// A client-visible failure.
#[derive(Debug, Clone)]
pub struct ApiError {
    status: StatusCode,
    message: String,
    /// This instance refused the outbound operation locally (its own budget or time
    /// budget) instead of the peer failing. Backfill callers use this to truncate and
    /// keep stored rows without recording a peer failure.
    local_refusal: bool,
}

impl ApiError {
    /// The message a client would see. Used by background work that logs a failure
    /// instead of answering a request.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Whether this error is a local refusal rather than a peer failure.
    #[must_use]
    pub(crate) fn is_local_refusal(&self) -> bool {
        self.local_refusal
    }
}

impl ApiError {
    #[must_use]
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            local_refusal: false,
        }
    }

    /// A local refusal: the request was not answered because this instance chose not to
    /// spend an outbound fetch, not because the peer failed.
    #[must_use]
    pub(crate) fn local_refusal(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            local_refusal: true,
        }
    }

    /// `401` — no token, or a token that no longer resolves.
    #[must_use]
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, message)
    }

    /// `403` — authenticated, but the token lacks the scope.
    #[must_use]
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, message)
    }

    /// `404` — includes "exists but is invisible to you", deliberately.
    #[must_use]
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    /// `422` — the request parsed but is invalid; `error` names the field.
    #[must_use]
    pub fn unprocessable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNPROCESSABLE_ENTITY, message)
    }

    #[must_use]
    pub fn status(&self) -> StatusCode {
        self.status
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.message }))).into_response()
    }
}

/// A database failure is a `500` with a generic body: the detail goes to the log, not
/// to the client, because it names tables and columns.
impl From<sqlx::Error> for ApiError {
    fn from(error: sqlx::Error) -> Self {
        tracing::error!(error = %error, "database error");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Something went wrong on our side",
        )
    }
}

/// A batched store read failed: same answer as any other database failure, with the
/// flattened SQLSTATE kept in the log.
impl From<nodus_server_store::StoreError> for ApiError {
    fn from(error: nodus_server_store::StoreError) -> Self {
        tracing::error!(error = %error, "database batch error");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Something went wrong on our side",
        )
    }
}

impl From<std::io::Error> for ApiError {
    fn from(error: std::io::Error) -> Self {
        tracing::error!(error = %error, "media storage error");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Something went wrong on our side",
        )
    }
}

/// Result alias used by handlers.
pub type ApiResult<T> = Result<T, ApiError>;

/// Answers an unknown path in the same shape as every other error.
///
/// Without this, axum's own 404 has an empty body, which a client reports as
/// `message: ""` — the reader learns that something failed but not what.
pub async fn not_found_fallback(method: axum::http::Method, uri: axum::http::Uri) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": format!("no route for {method} {uri}") })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;

    #[tokio::test]
    async fn an_error_body_names_the_failure() {
        let response = ApiError::not_found("Record not found").into_response();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = to_bytes(response.into_body(), 1024).await.expect("body");
        assert_eq!(
            String::from_utf8_lossy(&body),
            r#"{"error":"Record not found"}"#
        );
    }
}
