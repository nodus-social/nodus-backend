//! Instance registration policy (`/api/v1/admin/registration-policy`).
//!
//! One runtime policy decides whether sign-up is open, whether new accounts need
//! approval or a confirmed address, and whether invitation links may open a closed
//! instance. Saving it is an administrator action and is audited like every other
//! instance-wide change.

use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;

use nodus_server_store::registration::{self, RegistrationPolicy};

use super::{audit_write_detail, Body};
use crate::auth::Auth;
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

/// The policy as an administrator reads it.
#[derive(Debug, Serialize)]
pub struct RegistrationPolicyDto {
    pub registrations_open: bool,
    pub approval_required: bool,
    pub require_email_confirmation: bool,
    pub invites_enabled: bool,
    pub updated_at: DateTime<Utc>,
    pub updated_by: Option<String>,
}

impl From<RegistrationPolicy> for RegistrationPolicyDto {
    fn from(policy: RegistrationPolicy) -> Self {
        Self {
            registrations_open: policy.registrations_open,
            approval_required: policy.approval_required,
            require_email_confirmation: policy.require_email_confirmation,
            invites_enabled: policy.invites_enabled,
            updated_at: policy.updated_at,
            updated_by: policy.updated_by,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct RegistrationPolicyForm {
    registrations_open: bool,
    approval_required: bool,
    require_email_confirmation: bool,
    invites_enabled: bool,
}

/// `GET /api/v1/admin/registration-policy`
async fn read(State(state): State<AppState>, auth: Auth) -> ApiResult<Json<RegistrationPolicyDto>> {
    auth.require_administrator("admin:read")?;
    let policy = state.registration_policy().await?;
    Ok(Json(policy.into()))
}

/// `PUT /api/v1/admin/registration-policy`
async fn write(
    State(state): State<AppState>,
    auth: Auth,
    Body(form): Body<RegistrationPolicyForm>,
) -> ApiResult<Json<RegistrationPolicyDto>> {
    auth.require_administrator("admin:write")?;
    if form.require_email_confirmation && !state.mail_configured() {
        return Err(ApiError::unprocessable(
            "require_email_confirmation cannot be enabled without a mail sender: \
             configure NODUS_SMTP_HOST and its companion settings first",
        ));
    }
    let before = state.registration_policy().await?;
    let input = RegistrationPolicy {
        registrations_open: form.registrations_open,
        approval_required: form.approval_required,
        require_email_confirmation: form.require_email_confirmation,
        invites_enabled: form.invites_enabled,
        updated_at: Utc::now(),
        updated_by: None,
    };
    let saved = registration::save(
        state.store().pool(),
        &input,
        Some(auth.0.account.id.as_str()),
    )
    .await?;
    audit_write_detail(
        &state,
        &auth,
        "registration_policy_updated",
        "registration_policy",
        "registration_policy",
        json!({
            "registrations_open": saved.registrations_open,
            "approval_required": saved.approval_required,
            "require_email_confirmation": saved.require_email_confirmation,
            "invites_enabled": saved.invites_enabled,
            "before": {
                "registrations_open": before.registrations_open,
                "approval_required": before.approval_required,
                "require_email_confirmation": before.require_email_confirmation,
                "invites_enabled": before.invites_enabled,
            },
        }),
    )
    .await?;
    Ok(Json(saved.into()))
}

pub fn router() -> Router<AppState> {
    Router::new().route("/api/v1/admin/registration-policy", get(read).put(write))
}
