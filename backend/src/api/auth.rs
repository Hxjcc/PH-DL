//! Authentication endpoints (`/api/auth/login`, `/logout`, `/me`).

use axum::Json;
use axum::extract::State;
use axum::http::header::SET_COOKIE;
use axum::http::{HeaderMap, HeaderValue};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::json;

use crate::auth::{SESSION_COOKIE_NAME, extract_client_ip};
use crate::error::{AppError, AppResult};
use crate::state::AppState;

use super::DirectClientIp;

#[derive(Debug, Deserialize)]
pub struct LoginRequest {
    pub password: String,
}

fn cookie_header(state: &AppState, token: &str) -> String {
    let ttl = state.auth.max_age_seconds();
    let secure = if state.env.cookie_secure {
        "; Secure"
    } else {
        ""
    };
    format!("{SESSION_COOKIE_NAME}={token}; HttpOnly; SameSite=Lax; Path=/; Max-Age={ttl}{secure}")
}

fn delete_cookie_header(state: &AppState) -> String {
    let secure = if state.env.cookie_secure {
        "; Secure"
    } else {
        ""
    };
    format!(
        "{SESSION_COOKIE_NAME}=; Path=/; Max-Age=0; Expires=Thu, 01 Jan 1970 00:00:00 GMT; HttpOnly; SameSite=Lax{secure}"
    )
}

pub async fn login(
    State(state): State<AppState>,
    DirectClientIp(direct_ip): DirectClientIp,
    headers: HeaderMap,
    Json(payload): Json<LoginRequest>,
) -> AppResult<Response> {
    let trusted = state.env.parsed_trusted_proxies();
    let client_ip = extract_client_ip(&direct_ip, &headers, trusted.as_deref());
    state.auth.check_rate_limit(&client_ip)?;

    if !state.auth.verify_password(&payload.password) {
        state.auth.record_login_failure(&client_ip);
        return Err(AppError::Unauthorized("密码错误".to_owned()));
    }

    state.auth.clear_login_failures(&client_ip);
    let token = state.auth.issue_token();
    let cookie = HeaderValue::from_str(&cookie_header(&state, &token))
        .map_err(|err| anyhow::anyhow!("invalid session cookie header: {err}"))?;

    let mut response = Json(json!({"authenticated": true})).into_response();
    response.headers_mut().insert(SET_COOKIE, cookie);
    Ok(response)
}

pub async fn logout(State(state): State<AppState>, headers: HeaderMap) -> AppResult<Response> {
    let token = state.auth.extract_request_token(&headers);
    if state.auth.verify_token(token) {
        let generation = state.repo.revoke_auth_sessions().await?;
        state.auth.set_generation(generation);
    }
    let cookie = HeaderValue::from_str(&delete_cookie_header(&state))
        .map_err(|err| anyhow::anyhow!("invalid delete cookie header: {err}"))?;
    let mut response = Json(json!({"authenticated": false})).into_response();
    response.headers_mut().insert(SET_COOKIE, cookie);
    Ok(response)
}

pub async fn me(State(state): State<AppState>, headers: HeaderMap) -> Json<serde_json::Value> {
    let token = state.auth.extract_request_token(&headers);
    Json(json!({"authenticated": state.auth.verify_token(token)}))
}
