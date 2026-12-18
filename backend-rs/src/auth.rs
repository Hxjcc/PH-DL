//! Authentication, session cookie signing, origin checks, and client IP
//! extraction. Mirrors `backend/app/auth.py` and `backend/app/api/auth.py`.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use axum::http::HeaderMap;
use hmac::{Hmac, Mac};
use ipnet::IpNet;
use rand::Rng;
use sha2::Sha256;
use subtle::ConstantTimeEq;
use tokio::sync::watch;

use crate::config::EnvSettings;
use crate::error::{AppError, AppResult};

pub const SESSION_COOKIE_NAME: &str = "phdl_session";
pub const MAX_TRACKED_CLIENTS: usize = 2048;
pub const LOGIN_RATE_LIMIT_WINDOW_SECS: u64 = 300;
pub const LOGIN_RATE_LIMIT_MAX_FAILURES: usize = 10;
pub const LOGIN_RATE_LIMIT_MESSAGE: &str = "登录尝试过于频繁，请 5 分钟后再试";

type HmacSha256 = Hmac<Sha256>;

static DEFAULT_TRUSTED_PROXY_NETWORKS: LazyLock<Vec<IpNet>> = LazyLock::new(|| {
    ["127.0.0.0/8", "172.16.0.0/12", "::1/128", "fc00::/7"]
        .iter()
        .map(|value| value.parse::<IpNet>().expect("default trusted proxy CIDR"))
        .collect()
});

/// Header map abstraction so tests and handlers can pass Axum `HeaderMap` or
/// simple string maps.
pub trait HeaderSource {
    fn get_header(&self, name: &str) -> Option<String>;
}

impl HeaderSource for HeaderMap {
    fn get_header(&self, name: &str) -> Option<String> {
        self.get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    }
}

impl HeaderSource for HashMap<String, String> {
    fn get_header(&self, name: &str) -> Option<String> {
        self.iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.clone())
    }
}

impl HeaderSource for BTreeMap<String, String> {
    fn get_header(&self, name: &str) -> Option<String> {
        self.iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.clone())
    }
}

impl<T: HeaderSource + ?Sized> HeaderSource for &T {
    fn get_header(&self, name: &str) -> Option<String> {
        (**self).get_header(name)
    }
}

/// Input abstraction accepted by `verify_token` (supports `&str`, `String`,
/// `Option<&str>`, and `Option<String>`).
pub trait TokenInput {
    fn token_str(&self) -> Option<&str>;
}

impl TokenInput for &str {
    fn token_str(&self) -> Option<&str> {
        Some(*self)
    }
}

impl TokenInput for String {
    fn token_str(&self) -> Option<&str> {
        Some(self.as_str())
    }
}

impl TokenInput for &String {
    fn token_str(&self) -> Option<&str> {
        Some(self.as_str())
    }
}

impl TokenInput for Option<&str> {
    fn token_str(&self) -> Option<&str> {
        *self
    }
}

impl TokenInput for Option<&String> {
    fn token_str(&self) -> Option<&str> {
        self.map(String::as_str)
    }
}

impl TokenInput for Option<String> {
    fn token_str(&self) -> Option<&str> {
        self.as_deref()
    }
}

impl TokenInput for &Option<String> {
    fn token_str(&self) -> Option<&str> {
        self.as_deref()
    }
}

impl TokenInput for &Option<&str> {
    fn token_str(&self) -> Option<&str> {
        self.as_deref()
    }
}

pub fn default_trusted_proxy_networks() -> &'static [IpNet] {
    &DEFAULT_TRUSTED_PROXY_NETWORKS
}

/// Parse and normalize an IP address like Python's `ipaddress.ip_address`.
pub fn normalize_ip(raw: &str) -> Option<String> {
    raw.trim()
        .parse::<IpAddr>()
        .ok()
        .map(|addr| addr.to_string())
}

pub fn is_trusted_proxy_ip(host: &str, networks: &[IpNet]) -> bool {
    let Ok(addr) = host.trim().parse::<IpAddr>() else {
        return false;
    };
    networks.iter().any(|network| network.contains(&addr))
}

/// Extract the effective client IP honoring trusted reverse-proxy hops.
///
/// `trusted_proxies == None` uses the safe default networks; passing
/// `Some(&[])` disables proxy header trust.
pub fn extract_client_ip<H: HeaderSource>(
    direct_ip: &str,
    headers: H,
    trusted_proxies: Option<&[IpNet]>,
) -> String {
    let raw_direct = direct_ip.trim();
    let direct = normalize_ip(raw_direct).unwrap_or_else(|| raw_direct.to_owned());
    let networks: &[IpNet] = trusted_proxies.unwrap_or(&DEFAULT_TRUSTED_PROXY_NETWORKS);
    if !direct.is_empty() && !networks.is_empty() && is_trusted_proxy_ip(&direct, networks) {
        let xff = headers
            .get_header("x-forwarded-for")
            .unwrap_or_default()
            .trim()
            .to_owned();
        if !xff.is_empty() {
            let parts: Vec<String> = xff.split(',').filter_map(normalize_ip).collect();
            for hop in parts.iter().rev() {
                if !is_trusted_proxy_ip(hop, networks) {
                    return hop.clone();
                }
            }
            if let Some(first) = parts.first() {
                return first.clone();
            }
        }
        let real_raw = headers.get_header("x-real-ip").unwrap_or_default();
        if let Some(real_ip) = normalize_ip(&real_raw)
            && !real_ip.is_empty()
        {
            return real_ip;
        }
    }
    if direct.is_empty() {
        "unknown".to_owned()
    } else {
        direct
    }
}

/// Verify an Origin header against allowed origins or the request Host.
pub fn verify_origin<H: HeaderSource>(headers: H, allowed_origins: &[String]) -> bool {
    let raw_origin = headers.get_header("origin").unwrap_or_default();
    let origin = raw_origin.trim().trim_end_matches('/');
    if origin.is_empty() {
        return true;
    }
    let Ok(parsed) = crate::urlsplit::urlsplit(origin) else {
        return false;
    };
    let Ok(port) = parsed.port() else {
        return false;
    };
    if !matches!(parsed.scheme.as_str(), "http" | "https")
        || parsed.hostname().is_none()
        || parsed.has_userinfo()
        || !parsed.path.is_empty()
        || !parsed.query.is_empty()
        || !parsed.fragment.is_empty()
        || port == Some(0)
    {
        return false;
    }
    let origin_lower = origin.to_lowercase();
    for allowed in allowed_origins {
        if allowed.is_empty() || allowed.trim().is_empty() {
            continue;
        }
        let normalized = allowed.trim().trim_end_matches('/').to_lowercase();
        if origin_lower == normalized {
            return true;
        }
    }
    let raw_host = headers.get_header("host").unwrap_or_default();
    let host_text = raw_host.trim();
    let Ok(host) = crate::urlsplit::urlsplit(&format!("//{host_text}")) else {
        return false;
    };
    let Ok(host_port) = host.port() else {
        return false;
    };
    let default_port = if parsed.scheme == "https" { 443 } else { 80 };
    let origin_port = port.unwrap_or(default_port);
    let host_effective_port = match host_port {
        Some(value) if value != 0 => value,
        _ => default_port,
    };
    !host.has_userinfo()
        && host.path.is_empty()
        && host.query.is_empty()
        && host.fragment.is_empty()
        && parsed.hostname() == host.hostname()
        && origin_port == host_effective_port
}

#[derive(Debug, Clone, Default)]
struct RateLimitEntry {
    ip: String,
    attempts: Vec<Instant>,
}

#[derive(Debug, Default)]
struct RateLimitState {
    entries: VecDeque<RateLimitEntry>,
}

/// Stateless HMAC-signed session tokens with login rate limiting and a
/// generation-invalidation broadcast for WebSocket streams.
pub struct AuthManager {
    admin_password: String,
    secret_key: [u8; 32],
    ttl_seconds: u64,
    pub cookie_secure: bool,
    failed_attempts: Mutex<RateLimitState>,
    generation: AtomicU64,
    invalidation_tx: watch::Sender<u64>,
}

impl AuthManager {
    pub fn new(
        admin_password: impl Into<String>,
        secret_key: impl Into<String>,
        ttl_hours: u64,
        cookie_secure: bool,
    ) -> Self {
        let admin_password = admin_password.into();
        let secret_key = secret_key.into();
        let derived = derive_session_key(&secret_key, &admin_password);
        let ttl_seconds = ttl_hours.saturating_mul(3600).max(3600);
        let generation = 1 + rand::thread_rng().gen_range(0_u64..(1_u64 << 60));
        let (invalidation_tx, _) = watch::channel(generation);
        Self {
            admin_password,
            secret_key: derived,
            ttl_seconds,
            cookie_secure,
            failed_attempts: Mutex::new(RateLimitState::default()),
            generation: AtomicU64::new(generation),
            invalidation_tx,
        }
    }

    pub fn with_generation(self, generation: Option<u64>) -> Self {
        if let Some(value) = generation {
            self.generation.store(value, Ordering::SeqCst);
            self.invalidation_tx.send_replace(value);
        }
        self
    }

    pub fn from_env(env: &EnvSettings, secret_key: &str) -> Self {
        Self::new(
            env.admin_password.clone(),
            secret_key,
            u64::from(env.session_ttl_hours),
            env.cookie_secure,
        )
    }

    pub fn max_age_seconds(&self) -> u64 {
        self.ttl_seconds
    }

    pub fn ttl_seconds(&self) -> u64 {
        self.ttl_seconds
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    fn sign(&self, payload: &str) -> String {
        let mut mac =
            HmacSha256::new_from_slice(&self.secret_key).expect("HMAC accepts any key length");
        mac.update(payload.as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    pub fn verify_password(&self, candidate: &str) -> bool {
        if candidate.is_empty() {
            return false;
        }
        bool::from(candidate.as_bytes().ct_eq(self.admin_password.as_bytes()))
    }

    pub fn issue_token(&self) -> String {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .unwrap_or(0);
        let exp = now.saturating_add(self.ttl_seconds);
        let mut nonce_bytes = [0_u8; 16];
        rand::thread_rng().fill(&mut nonce_bytes);
        let nonce = hex::encode(nonce_bytes);
        let generation = self.generation.load(Ordering::SeqCst);
        let payload = format!("{exp}.{nonce}.{generation}");
        let sig = self.sign(&payload);
        format!("{payload}.{sig}")
    }

    pub fn verify_token(&self, token: impl TokenInput) -> bool {
        let Some(token) = token.token_str() else {
            return false;
        };
        if token.is_empty() {
            return false;
        }
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 4 {
            return false;
        }
        let (exp_str, nonce, generation_str, sig) = (parts[0], parts[1], parts[2], parts[3]);
        let valid_digits = |value: &str| -> bool {
            !value.is_empty() && value.len() <= 20 && value.bytes().all(|b| b.is_ascii_digit())
        };
        if !valid_digits(exp_str)
            || !valid_digits(generation_str)
            || nonce.is_empty()
            || sig.len() != 64
            || !sig.is_ascii()
        {
            return false;
        }
        let Ok(exp) = exp_str.parse::<u128>() else {
            return false;
        };
        let Ok(generation) = generation_str.parse::<u128>() else {
            return false;
        };
        let current = u128::from(self.generation.load(Ordering::SeqCst));
        if generation != current {
            return false;
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_secs() as u128)
            .unwrap_or(0);
        if exp < now {
            return false;
        }
        let expected = self.sign(&format!("{exp_str}.{nonce}.{generation_str}"));
        bool::from(sig.as_bytes().ct_eq(expected.as_bytes()))
    }

    pub fn set_generation(&self, generation: u64) {
        let mut current = self.generation.load(Ordering::SeqCst);
        while generation > current {
            match self.generation.compare_exchange(
                current,
                generation,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    self.invalidation_tx.send_replace(generation);
                    return;
                }
                Err(actual) => current = actual,
            }
        }
    }

    pub fn subscribe_invalidation(&self) -> watch::Receiver<u64> {
        self.invalidation_tx.subscribe()
    }

    pub fn invalidation_receiver(&self) -> watch::Receiver<u64> {
        self.invalidation_tx.subscribe()
    }

    pub fn session_invalidation_receiver(&self) -> watch::Receiver<u64> {
        self.invalidation_tx.subscribe()
    }

    fn prune_attempts(entry: &mut RateLimitEntry, now: Instant, window: Duration) -> usize {
        entry
            .attempts
            .retain(|timestamp| now.saturating_duration_since(*timestamp) < window);
        entry.attempts.len()
    }

    fn check_rate_limit_at(&self, client_ip: &str, now: Instant) -> AppResult<()> {
        let window = Duration::from_secs(LOGIN_RATE_LIMIT_WINDOW_SECS);
        let mut state = self
            .failed_attempts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(index) = state.entries.iter().position(|entry| entry.ip == client_ip)
            && let Some(entry) = state.entries.get_mut(index)
        {
            let recent = Self::prune_attempts(entry, now, window);
            if recent == 0 {
                state.entries.remove(index);
            } else if recent >= LOGIN_RATE_LIMIT_MAX_FAILURES {
                return Err(AppError::TooManyRequests(
                    LOGIN_RATE_LIMIT_MESSAGE.to_owned(),
                ));
            }
        }
        Ok(())
    }

    pub fn check_rate_limit(&self, client_ip: &str) -> AppResult<()> {
        self.check_rate_limit_at(client_ip, Instant::now())
    }

    fn record_login_failure_at(&self, client_ip: &str, now: Instant) {
        let mut state = self
            .failed_attempts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut attempts = Vec::new();
        if let Some(index) = state.entries.iter().position(|entry| entry.ip == client_ip) {
            attempts = state
                .entries
                .remove(index)
                .map(|entry| entry.attempts)
                .unwrap_or_default();
        }
        attempts.push(now);
        state.entries.push_back(RateLimitEntry {
            ip: client_ip.to_owned(),
            attempts,
        });
        while state.entries.len() > MAX_TRACKED_CLIENTS {
            state.entries.pop_front();
        }
    }

    pub fn record_login_failure(&self, client_ip: &str) {
        self.record_login_failure_at(client_ip, Instant::now());
    }

    pub fn clear_login_failures(&self, client_ip: &str) {
        let mut state = self
            .failed_attempts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(index) = state.entries.iter().position(|entry| entry.ip == client_ip) {
            state.entries.remove(index);
        }
    }

    pub fn extract_cookie_token<H: HeaderSource>(&self, headers: H) -> Option<String> {
        let cookie_header = headers.get_header("cookie")?;
        for part in cookie_header.split(';') {
            let Some((name, value)) = part.split_once('=') else {
                continue;
            };
            if name.trim() == SESSION_COOKIE_NAME {
                let value = value.trim();
                if !value.is_empty() {
                    return Some(value.to_owned());
                }
            }
        }
        None
    }

    pub fn extract_request_token<H: HeaderSource>(&self, headers: H) -> Option<String> {
        if let Some(token) = self.extract_cookie_token(&headers) {
            return Some(token);
        }
        let auth_header = headers.get_header("authorization").unwrap_or_default();
        if auth_header
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("bearer "))
        {
            return Some(auth_header[7..].trim().to_owned());
        }
        None
    }

    pub fn require_auth<H: HeaderSource>(&self, headers: H) -> AppResult<()> {
        let token = self.extract_request_token(headers);
        if !self.verify_token(token) {
            return Err(AppError::Unauthorized("未登录或会话已过期".to_owned()));
        }
        Ok(())
    }

    pub fn verify_websocket<H: HeaderSource>(&self, headers: H) -> bool {
        let token = self.extract_cookie_token(headers);
        self.verify_token(token)
    }

    pub fn verify_websocket_origin<H: HeaderSource>(
        headers: H,
        allowed_origins: &[String],
    ) -> bool {
        verify_origin(headers, allowed_origins)
    }
}

/// Derive the session-signing key exactly like Python:
/// `HMAC-SHA256(secret_key, b"phdl-session-key\x00" + admin_password)`.
pub fn derive_session_key(secret_key: &str, admin_password: &str) -> [u8; 32] {
    let mut mac =
        HmacSha256::new_from_slice(secret_key.as_bytes()).expect("HMAC accepts any key length");
    mac.update(b"phdl-session-key\x00");
    mac.update(admin_password.as_bytes());
    let result = mac.finalize().into_bytes();
    let mut key = [0_u8; 32];
    key.copy_from_slice(&result);
    key
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limit_window_and_tracking_cap() {
        let auth = AuthManager::new("pw", "secret", 168, false).with_generation(Some(1));
        let start = Instant::now();
        for i in 0..9 {
            auth.record_login_failure_at("1.2.3.4", start + Duration::from_secs(i));
        }
        assert!(
            auth.check_rate_limit_at("1.2.3.4", start + Duration::from_secs(10))
                .is_ok()
        );
        auth.record_login_failure_at("1.2.3.4", start + Duration::from_secs(10));
        let err = auth
            .check_rate_limit_at("1.2.3.4", start + Duration::from_secs(10))
            .expect_err("10 failures should trigger rate limit");
        assert!(matches!(err, AppError::TooManyRequests(_)));
        assert_eq!(err.to_string(), LOGIN_RATE_LIMIT_MESSAGE);
        // Window slides: after 5 minutes the old failures are gone.
        assert!(
            auth.check_rate_limit_at("1.2.3.4", start + Duration::from_secs(320))
                .is_ok()
        );
        for i in 0..(MAX_TRACKED_CLIENTS + 50) {
            auth.record_login_failure_at(&format!("10.0.{}.{}", i / 250, i % 250), start);
        }
        let state = auth.failed_attempts.lock().unwrap();
        assert_eq!(state.entries.len(), MAX_TRACKED_CLIENTS);
        assert_eq!(state.entries.front().unwrap().ip, "10.0.0.50");
    }
}
