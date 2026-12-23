//! Phase 2B tests: YesCaptcha, login operations, cookie endpoints, subscriptions,
//! and authenticated MP4/HLS playback relay.

#![allow(
    clippy::await_holding_lock,
    clippy::field_reassign_with_default,
    clippy::too_many_arguments,
    clippy::type_complexity
)]

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request as AxumRequest, State as AxumState};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use phdl_backend::auth::AuthManager;
use phdl_backend::build_router;
use phdl_backend::config::EnvSettings;
use phdl_backend::db::Database;
use phdl_backend::db::repo::{Repository, VideoUpsert};
use phdl_backend::events::EventBus;
use phdl_backend::loop_monitor::EventLoopMonitor;
use phdl_backend::parsers::client::{
    RawHttpRequest, RawHttpResponse, SiteHttpError, TaskTransportFn,
};
use phdl_backend::services::avatar_cache::AvatarCacheService;
use phdl_backend::services::captcha::{
    self, CaptchaPoster, SolveRecaptchaOptions, get_yescaptcha_balance_with, solve_recaptcha,
    solve_recaptcha_v2,
};
use phdl_backend::services::cookie_ops::{
    self, CookieOpsDeps, LoginOptions, check_cookie_valid_with_deps,
    check_xhamster_cookie_valid_with_deps, extract_login_config,
    extract_pornhub_logged_in_username, format_cookie_valid_message, format_login_success_message,
    friendly_auth_failure, is_auth_json_success, is_captcha_required, login_and_get_cookies,
    login_xhamster_and_get_cookies, prefer_cased_username,
};
use phdl_backend::services::login_ops::{LoginOperationManager, LoginRunnerOutput};
use phdl_backend::services::playback::is_playback_media_url;
use phdl_backend::state::AppState;
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

static COUNTER: AtomicU64 = AtomicU64::new(0);
const PASSWORD: &str = "correct-horse-battery-staple";

fn temp_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "phdl-phase2b-{label}-{}-{nanos}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

async fn make_state(label: &str) -> (AppState, PathBuf) {
    let dir = temp_dir(label);
    let env = EnvSettings {
        data_dir: dir.join("data"),
        admin_password: PASSWORD.to_owned(),
        secret_key: "s".repeat(48),
        host: "127.0.0.1".to_owned(),
        port: 0,
        ..EnvSettings::default()
    };
    env.ensure_dirs().expect("ensure dirs");
    let db = Database::new(env.db_path());
    db.connect().await.expect("connect database");
    let repo = Repository::with_rclone_bin(db.clone(), &env.rclone_bin);
    let _ = repo.get_settings().await.expect("warm settings");
    let generation = repo.get_auth_generation().await.expect("auth gen");
    let auth = AuthManager::from_env(&env, &env.secret_key).with_generation(Some(generation));
    let events = EventBus::new(500, {
        let repo = repo.clone();
        move |text| repo.redact_diagnostic(text)
    });
    let loop_monitor = Arc::new(EventLoopMonitor::new(events.clone()));
    let state = AppState::new(
        env,
        db,
        repo,
        auth,
        events,
        loop_monitor,
        AvatarCacheService::default(),
    );
    (state, dir)
}

struct TestServer {
    base_url: String,
    handle: JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn spawn_router(app: Router) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind router");
    let port = listener.local_addr().expect("router addr").port();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    TestServer {
        base_url: format!("http://127.0.0.1:{port}"),
        handle,
    }
}

async fn spawn_server(state: AppState) -> TestServer {
    let app = build_router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind server");
    let port = listener.local_addr().expect("server addr").port();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });
    TestServer {
        base_url: format!("http://127.0.0.1:{port}"),
        handle,
    }
}

fn http_client() -> wreq::Client {
    wreq::Client::builder()
        .no_proxy()
        .redirect(wreq::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
        .build()
        .expect("build test client")
}

struct Resp {
    status: u16,
    headers: wreq::header::HeaderMap,
    body: Vec<u8>,
}

impl Resp {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|err| {
            panic!(
                "invalid json (status {}): {err}; body={}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }

    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

async fn request(
    client: &wreq::Client,
    method: wreq::Method,
    url: &str,
    headers: &[(&str, String)],
    json_body: Option<&Value>,
) -> Resp {
    let mut builder = client.request(method, url);
    for (name, value) in headers {
        builder = builder.header(*name, value.as_str());
    }
    if let Some(body) = json_body {
        builder = builder
            .header("Content-Type", "application/json")
            .body(serde_json::to_string(body).expect("serialize json"));
    }
    let response = builder.send().await.expect("send request");
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let body = response.bytes().await.expect("read response body").to_vec();
    Resp {
        status,
        headers,
        body,
    }
}

async fn get(client: &wreq::Client, url: &str, headers: &[(&str, String)]) -> Resp {
    request(client, wreq::Method::GET, url, headers, None).await
}

async fn post_json(
    client: &wreq::Client,
    url: &str,
    headers: &[(&str, String)],
    body: &Value,
) -> Resp {
    request(client, wreq::Method::POST, url, headers, Some(body)).await
}

async fn post_empty(client: &wreq::Client, url: &str, headers: &[(&str, String)]) -> Resp {
    request(client, wreq::Method::POST, url, headers, None).await
}

fn cookie_headers(cookie: &str) -> Vec<(&'static str, String)> {
    vec![("Cookie", cookie.to_owned())]
}

fn cookie_and_origin(cookie: &str, base_url: &str) -> Vec<(&'static str, String)> {
    vec![
        ("Cookie", cookie.to_owned()),
        ("Origin", base_url.to_owned()),
    ]
}

async fn login(client: &wreq::Client, base_url: &str) -> String {
    let response = post_json(
        client,
        &format!("{base_url}/api/auth/login"),
        &[("Origin", base_url.to_owned())],
        &json!({"password": PASSWORD}),
    )
    .await;
    assert_eq!(response.status, 200, "login failed: {}", response.text());
    response
        .header("set-cookie")
        .expect("login sets session cookie")
        .split(';')
        .next()
        .expect("cookie pair")
        .trim()
        .to_owned()
}

fn raw_response(
    status: u16,
    text: impl Into<String>,
    final_url: impl Into<String>,
) -> RawHttpResponse {
    RawHttpResponse {
        status_code: status,
        text: text.into(),
        final_url: final_url.into(),
        location: None,
        set_cookies: Vec::new(),
    }
}

fn transport_from_sync<F>(handler: F) -> TaskTransportFn
where
    F: Fn(&RawHttpRequest) -> Result<RawHttpResponse, SiteHttpError> + Send + Sync + 'static,
{
    Arc::new(move |req| {
        let result = handler(&req);
        Box::pin(async move { result })
            as Pin<Box<dyn Future<Output = Result<RawHttpResponse, SiteHttpError>> + Send>>
    })
}

fn parse_form_body(body: Option<&[u8]>) -> Map<String, Value> {
    let mut map = Map::new();
    if let Some(body) = body {
        for (name, value) in url::form_urlencoded::parse(body) {
            map.insert(name.into_owned(), Value::String(value.into_owned()));
        }
    }
    map
}

// ---------------------------------------------------------------------------
// Mock YesCaptcha server
// ---------------------------------------------------------------------------

type MockCaptchaHandler = Arc<dyn Fn(&str, &Value) -> (u16, String) + Send + Sync>;

async fn captcha_mock_handler(
    AxumState(handler): AxumState<MockCaptchaHandler>,
    request: AxumRequest,
) -> Response {
    let path = request.uri().path().to_owned();
    let bytes = axum::body::to_bytes(request.into_body(), 1024 * 1024)
        .await
        .unwrap_or_default();
    let payload: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    let (status, body) = handler(&path, &payload);
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

async fn spawn_captcha_mock<F>(handler: F) -> TestServer
where
    F: Fn(&str, &Value) -> (u16, String) + Send + Sync + 'static,
{
    let handler: MockCaptchaHandler = Arc::new(handler);
    let app = Router::new()
        .fallback(captcha_mock_handler)
        .with_state(handler);
    spawn_router(app).await
}

// ---------------------------------------------------------------------------
// YesCaptcha tests (ported from backend/tests/test_captcha.py)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn captcha_balance_and_error_redaction_against_local_server() {
    let server = spawn_captcha_mock(|path, payload| {
        if path.ends_with("/getBalance") {
            if payload.get("clientKey").and_then(Value::as_str) == Some("good-key") {
                return (200, json!({"errorId": 0, "balance": 12345}).to_string());
            }
            return (
                200,
                json!({
                    "errorId": 1,
                    "errorCode": "ERROR_KEY_DOES_NOT_EXIST",
                    "errorDescription": "帐户密钥错误: 请检查 super-secret-key",
                })
                .to_string(),
            );
        }
        (404, "{}".to_owned())
    })
    .await;

    let balance = get_yescaptcha_balance_with("good-key", &server.base_url, 5.0, None)
        .await
        .expect("balance");
    assert_eq!(balance, 12345);

    let err = get_yescaptcha_balance_with("super-secret-key", &server.base_url, 5.0, None)
        .await
        .expect_err("api error");
    assert_eq!(err.code, "ERROR_KEY_DOES_NOT_EXIST");
    assert!(err.to_string().contains("ERROR_KEY_DOES_NOT_EXIST"));
    assert!(!err.to_string().contains("super-secret-key"));
    assert!(err.to_string().contains("***"));

    let empty = get_yescaptcha_balance_with("", &server.base_url, 5.0, None)
        .await
        .expect_err("missing key");
    assert_eq!(empty.code, "ERROR_NO_CLIENT_KEY");
}

#[tokio::test]
async fn captcha_solve_polls_until_ready_and_supports_v3_action_and_fallback() {
    let calls = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let calls_clone = calls.clone();
    let server = spawn_captcha_mock(move |path, payload| {
        calls_clone
            .lock()
            .unwrap()
            .push((path.to_owned(), payload.clone()));
        if path.ends_with("/createTask") {
            return (200, json!({"errorId": 0, "taskId": "task-1"}).to_string());
        }
        if path.ends_with("/getTaskResult") {
            let processing_calls = calls_clone
                .lock()
                .unwrap()
                .iter()
                .filter(|(path, _)| path.ends_with("/getTaskResult"))
                .count();
            if processing_calls == 1 {
                return (
                    200,
                    json!({"errorId": 0, "status": "processing"}).to_string(),
                );
            }
            return (
                200,
                json!({
                    "errorId": 0,
                    "status": "ready",
                    "solution": {"token": "fallback-field"},
                })
                .to_string(),
            );
        }
        (404, "{}".to_owned())
    })
    .await;

    let mut options = SolveRecaptchaOptions {
        api_base: server.base_url.clone(),
        poll_interval: 0.01,
        timeout: 5.0,
        ..SolveRecaptchaOptions::default()
    };
    let solution = solve_recaptcha_v2(
        "key",
        "https://www.pornhub.com/login",
        "site",
        options.clone(),
    )
    .await
    .expect("solve");
    assert_eq!(solution.token, "fallback-field");
    assert_eq!(solution.task_id, "task-1");
    let captured = calls.lock().unwrap();
    assert!(captured[0].0.ends_with("/createTask"));
    assert_eq!(
        captured[0].1["task"],
        json!({
            "type": captcha::DEFAULT_TASK_TYPE,
            "websiteURL": "https://www.pornhub.com/login",
            "websiteKey": "site",
        })
    );
    assert!(captured[1].0.ends_with("/getTaskResult"));
    drop(captured);

    // Enterprise v3 pageAction is forwarded.
    calls.lock().unwrap().clear();
    options.task_type = "RecaptchaV3EnterpriseTask".to_owned();
    let solution = solve_recaptcha(
        "key",
        "https://xhamster.com/login",
        "enterprise-key",
        SolveRecaptchaOptions {
            page_action: Some("authorizedUserModel".to_owned()),
            ..options.clone()
        },
    )
    .await
    .expect("v3 solve");
    assert_eq!(solution.token, "fallback-field");
    let captured = calls.lock().unwrap();
    assert_eq!(
        captured[0].1["task"],
        json!({
            "type": "RecaptchaV3EnterpriseTask",
            "websiteURL": "https://xhamster.com/login",
            "websiteKey": "enterprise-key",
            "pageAction": "authorizedUserModel",
        })
    );
    drop(captured);

    // Unsupported task types fall back to the default.
    calls.lock().unwrap().clear();
    options.task_type = "NotARealType".to_owned();
    let solution = solve_recaptcha_v2("key", "https://example.com", "site", options)
        .await
        .expect("fallback task type");
    assert_eq!(solution.token, "fallback-field");
    let captured = calls.lock().unwrap();
    assert_eq!(
        captured[0].1["task"]["type"],
        json!(captcha::DEFAULT_TASK_TYPE)
    );
}

#[tokio::test]
async fn captcha_timeout_validation_proxy_and_api_errors() {
    let mode = Arc::new(AtomicUsize::new(0));
    let mode_clone = mode.clone();
    let server = spawn_captcha_mock(move |path, _payload| {
        if path.ends_with("/createTask") {
            return (
                200,
                json!({"errorId": 0, "taskId": "slow-task"}).to_string(),
            );
        }
        if path.ends_with("/getTaskResult") {
            match mode_clone.load(Ordering::SeqCst) {
                0 => (
                    200,
                    json!({"errorId": 0, "status": "processing"}).to_string(),
                ),
                1 => (
                    200,
                    json!({
                        "errorId": 1,
                        "errorCode": "ERROR_ZERO_BALANCE",
                        "errorDescription": "帐户余额不足",
                    })
                    .to_string(),
                ),
                2 => (500, "boom".to_owned()),
                _ => (200, "not-json".to_owned()),
            }
        } else {
            (404, "{}".to_owned())
        }
    })
    .await;

    let started = std::time::Instant::now();
    let timeout_err = solve_recaptcha_v2(
        "key",
        "https://example.com",
        "site",
        SolveRecaptchaOptions {
            api_base: server.base_url.clone(),
            poll_interval: 0.05,
            timeout: 0.2,
            ..SolveRecaptchaOptions::default()
        },
    )
    .await
    .expect_err("timeout");
    assert_eq!(timeout_err.code, "ERROR_TASK_TIMEOUT");
    assert!(timeout_err.to_string().contains("超时"));
    assert!(started.elapsed() < Duration::from_secs(3));

    mode.store(1, Ordering::SeqCst);
    let api_err = solve_recaptcha_v2(
        "key",
        "https://example.com",
        "site",
        SolveRecaptchaOptions {
            api_base: server.base_url.clone(),
            poll_interval: 0.05,
            timeout: 1.0,
            ..SolveRecaptchaOptions::default()
        },
    )
    .await
    .expect_err("api error");
    assert_eq!(api_err.code, "ERROR_ZERO_BALANCE");
    assert!(api_err.to_string().contains("ERROR_ZERO_BALANCE"));

    mode.store(2, Ordering::SeqCst);
    let http_err = solve_recaptcha_v2(
        "key",
        "https://example.com",
        "site",
        SolveRecaptchaOptions {
            api_base: server.base_url.clone(),
            poll_interval: 0.05,
            timeout: 1.0,
            ..SolveRecaptchaOptions::default()
        },
    )
    .await
    .expect_err("http error");
    assert!(http_err.to_string().contains("YesCaptcha HTTP 500"));

    mode.store(3, Ordering::SeqCst);
    let json_err = solve_recaptcha_v2(
        "key",
        "https://example.com",
        "site",
        SolveRecaptchaOptions {
            api_base: server.base_url.clone(),
            poll_interval: 0.05,
            timeout: 1.0,
            ..SolveRecaptchaOptions::default()
        },
    )
    .await
    .expect_err("parse error");
    assert!(json_err.to_string().contains("无法解析"));

    assert_eq!(
        solve_recaptcha_v2(
            "",
            "https://example.com",
            "site",
            SolveRecaptchaOptions::default()
        )
        .await
        .unwrap_err()
        .code,
        "ERROR_NO_CLIENT_KEY"
    );
    assert_eq!(
        solve_recaptcha_v2("key", "", "site", SolveRecaptchaOptions::default())
            .await
            .unwrap_err()
            .code,
        "ERROR_NO_WEBSITE_URL"
    );
    assert_eq!(
        solve_recaptcha_v2(
            "key",
            "https://example.com",
            "",
            SolveRecaptchaOptions::default()
        )
        .await
        .unwrap_err()
        .code,
        "ERROR_NO_WEBSITE_KEY"
    );
    let proxy_required = solve_recaptcha_v2(
        "key",
        "https://example.com",
        "site",
        SolveRecaptchaOptions {
            task_type: "NoCaptchaTask".to_owned(),
            ..SolveRecaptchaOptions::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(proxy_required.code, "ERROR_PROXY_REQUIRED");
}

#[test]
fn captcha_normalize_base_and_proxy_fields_match_python() {
    assert_eq!(captcha::normalize_api_base(None), captcha::DEFAULT_API_BASE);
    assert_eq!(
        captcha::normalize_api_base(Some("cn.yescaptcha.com/")),
        "https://cn.yescaptcha.com"
    );
    assert_eq!(
        captcha::normalize_api_base(Some("http://localhost:8080")),
        "http://localhost:8080"
    );
    assert!(captcha::proxy_fields(Some("")).is_empty());
    assert_eq!(
        Value::Object(captcha::proxy_fields(Some(
            "http://user:pass@proxy.example.com:8080"
        ))),
        json!({
            "proxyType": "http",
            "proxyAddress": "proxy.example.com",
            "proxyPort": 8080,
            "proxyLogin": "user",
            "proxyPassword": "pass",
        })
    );
}

// ---------------------------------------------------------------------------
// LoginOperationManager tests (ported from backend/tests/test_login_ops.py)
// ---------------------------------------------------------------------------

async fn panic_login_runner() -> Value {
    panic!("boom")
}

#[tokio::test]
async fn login_operation_reports_progress_deduplicates_and_shuts_down() {
    let manager = LoginOperationManager::new();
    let release = Arc::new(tokio::sync::Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let release_clone = release.clone();
    let calls_clone = calls.clone();
    let first = manager
        .start(
            "pornhub",
            move || {
                let release = release_clone.clone();
                let calls = calls_clone.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    release.notified().await;
                    json!({"success": true, "message": "登录成功"})
                }
            },
            false,
        )
        .await;
    assert_eq!(first["started"], json!(true));
    assert_eq!(first["running"], json!(true));
    assert_eq!(first["message"], json!("已开始登录，请稍候..."));

    let second = manager
        .start("pornhub", || async { json!({"success": false}) }, false)
        .await;
    assert_eq!(second["started"], json!(false));
    assert_eq!(second["running"], json!(true));
    assert_eq!(second["message"], json!("登录已在进行中，请稍候..."));
    let running_snapshot = manager.snapshot("pornhub");
    assert_eq!(running_snapshot["running"], json!(true));
    assert_eq!(running_snapshot["has_result"], json!(false));
    assert_eq!(running_snapshot["message"], json!("登录仍在进行中..."));
    assert!(running_snapshot["elapsed_seconds"].is_number());
    assert!(manager.is_running("pornhub"));

    release.notify_one();
    let result = manager
        .start("pornhub", || async { json!({"success": false}) }, true)
        .await;
    assert_eq!(result["success"], json!(true));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let status = manager.snapshot("pornhub");
    assert_eq!(status["site"], json!("pornhub"));
    assert_eq!(status["running"], json!(false));
    assert_eq!(status["has_result"], json!(true));
    assert_eq!(status["message"], json!("登录成功"));

    // Runner panic becomes a failure result.
    let failed = manager.start("xhamster", panic_login_runner, true).await;
    assert_eq!(failed["success"], json!(false));
    assert!(failed["message"].as_str().unwrap().contains("boom"));

    // Shutdown aborts an in-flight runner and clears running state.
    let started = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let started_clone = started.clone();
    let dropped_clone = dropped.clone();
    let _ = manager
        .start(
            "xhamster",
            move || -> Pin<Box<dyn Future<Output = Value> + Send>> {
                let started = started_clone.clone();
                let dropped = dropped_clone.clone();
                Box::pin(async move {
                    started.store(true, Ordering::SeqCst);
                    let _guard = DropFlag(dropped);
                    std::future::pending::<Value>().await
                })
            },
            false,
        )
        .await;
    tokio::task::yield_now().await;
    assert!(started.load(Ordering::SeqCst));
    assert!(manager.is_running("xhamster"));
    manager.shutdown().await;
    assert!(!manager.is_running("xhamster"));
    assert!(dropped.load(Ordering::SeqCst));
    let cancelled = manager.snapshot("xhamster");
    assert_eq!(cancelled["running"], json!(false));
    assert_eq!(cancelled["has_result"], json!(false));
}

// Keep imported trait visible for generic closures returning Json maps in tests.
#[allow(dead_code)]
fn _assert_runner_output<T: LoginRunnerOutput>() {}

// ---------------------------------------------------------------------------
// Cookie helper / auto-login tests (ported from test_login_captcha.py)
// ---------------------------------------------------------------------------

const LOGIN_HTML: &str = r#"
<html><head><script>
var connectionModalData = {"configs":{
  "loginUrl":"/front/authenticate",
  "redirectFieldValue":"CFG_REDIRECT",
  "fromValue":"pc_login_modal_:login",
  "token":"CFG_TOKEN",
  "captchaKey":"6LfyQRoUAAAAAApqS-inJxUwCOtvOHwKxJuZCsuv",
  "showCaptcha":"",
  "captchaType":"checkbox"
}};
</script></head><body>
<template id="signinModal"><form class="js-loginFormModal js-loginForm">
  <input type="hidden" name="redirect" value="TEMPLATE_REDIRECT" />
  <input type="hidden" name="token" value="TEMPLATE_TOKEN" />
  <input type="hidden" name="from" value="pc_login_modal_:login" />
</form></template>
</body></html>
"#;

const PH_CHECK_HTML: &str =
    r#"<div id="topRightProfileMenu"><a href="/users/Hxiay">Hxiay</a></div>"#;

#[derive(Clone)]
struct PhLoginScript {
    responses: Arc<Mutex<VecDeque<Value>>>,
    posts: Arc<Mutex<Vec<Map<String, Value>>>>,
    post_urls: Arc<Mutex<Vec<String>>>,
    login_gets: Arc<AtomicUsize>,
    check_html: Arc<String>,
    post_delay: Arc<Mutex<Option<Duration>>>,
}

impl PhLoginScript {
    fn new(responses: Vec<Value>) -> Self {
        Self {
            responses: Arc::new(Mutex::new(responses.into())),
            posts: Arc::new(Mutex::new(Vec::new())),
            post_urls: Arc::new(Mutex::new(Vec::new())),
            login_gets: Arc::new(AtomicUsize::new(0)),
            check_html: Arc::new(PH_CHECK_HTML.to_owned()),
            post_delay: Arc::new(Mutex::new(None)),
        }
    }
}

fn ph_login_transport(script: PhLoginScript) -> TaskTransportFn {
    Arc::new(move |req: RawHttpRequest| {
        let script = script.clone();
        Box::pin(async move {
            let url = req.url.clone();
            if req.method == "GET" && url == cookie_ops::PORNHUB_LOGIN_URL {
                script.login_gets.fetch_add(1, Ordering::SeqCst);
                let mut response = raw_response(200, LOGIN_HTML, url);
                response.set_cookies =
                    vec!["sessid=abc; Path=/".to_owned(), "il=def; Path=/".to_owned()];
                return Ok(response);
            }
            if req.method == "POST" && url.starts_with("https://www.pornhub.com/front/authenticate")
            {
                let delay = *script.post_delay.lock().unwrap();
                if let Some(delay) = delay {
                    tokio::time::sleep(delay).await;
                }
                let form = parse_form_body(req.body.as_deref());
                script.posts.lock().unwrap().push(form);
                script.post_urls.lock().unwrap().push(url.clone());
                let body =
                    script.responses.lock().unwrap().pop_front().unwrap_or_else(
                        || json!({"success": "0", "message": "Invalid credentials."}),
                    );
                return Ok(raw_response(200, body.to_string(), url));
            }
            if req.method == "GET" && url == "https://www.pornhub.com/settings/security" {
                let html = script.check_html.as_str().to_owned();
                return Ok(raw_response(200, html, url));
            }
            Ok(raw_response(404, format!("unexpected {url}"), url))
        }) as Pin<Box<dyn Future<Output = Result<RawHttpResponse, SiteHttpError>> + Send>>
    })
}

fn recording_captcha_poster(
    token: &'static str,
    calls: Arc<Mutex<Vec<(String, Value)>>>,
) -> CaptchaPoster {
    Arc::new(move |url, payload, _timeout, _secret| {
        calls.lock().unwrap().push((url.clone(), payload.clone()));
        Box::pin(async move {
            if url.ends_with("/createTask") {
                Ok(json!({"errorId": 0, "taskId": "task-1"}))
            } else {
                Ok(json!({
                    "errorId": 0,
                    "status": "ready",
                    "solution": {"gRecaptchaResponse": token},
                }))
            }
        })
    })
}

#[test]
fn login_config_helpers_and_cookie_messages_match_python() {
    let config = extract_login_config(LOGIN_HTML);
    assert_eq!(config.redirect, "CFG_REDIRECT");
    assert_eq!(config.token, "CFG_TOKEN");
    assert_eq!(config.sitekey, "6LfyQRoUAAAAAApqS-inJxUwCOtvOHwKxJuZCsuv");
    assert_eq!(config.login_url, "/front/authenticate");

    let mut captcha = Map::new();
    captcha.insert("requireCaptcha".to_owned(), json!(true));
    assert!(is_captcha_required(&captcha));
    captcha.insert("requireCaptcha".to_owned(), json!("1"));
    assert!(is_captcha_required(&captcha));
    captcha.insert("requireCaptcha".to_owned(), Value::Null);
    captcha.insert("message".to_owned(), json!("Please complete the captcha"));
    assert!(is_captcha_required(&captcha));
    captcha.insert("message".to_owned(), json!("Invalid credentials."));
    assert!(!is_captcha_required(&captcha));

    let success = json!({"success": "1", "username": "u"})
        .as_object()
        .unwrap()
        .clone();
    assert!(is_auth_json_success(&success));
    let failure = json!({"success": "0", "requireCaptcha": true})
        .as_object()
        .unwrap()
        .clone();
    assert!(!is_auth_json_success(&failure));

    let blocked = friendly_auth_failure("Your account has been blocked for one hour.");
    assert!(blocked.contains("临时锁定") && blocked.contains("1 小时"));
    let invalid = friendly_auth_failure("Invalid credentials.");
    assert!(invalid.contains("账号或密码错误"));
    assert_eq!(
        friendly_auth_failure("Some other error"),
        "Some other error"
    );

    let html = r#"<div id="topRightProfileMenu"><a href="/users/hxiay">Hxiay</a></div>"#;
    assert_eq!(extract_pornhub_logged_in_username(html), "Hxiay");
    let noisy = r#"<header>
        <a href="/users/breadedtoast1097" class="usernameLink">breadedtoast1097</a>
        <div id="topRightProfileMenu"><a href="/users/hxiay">My Profile</a></div>
    </header>"#;
    assert_eq!(extract_pornhub_logged_in_username(noisy), "hxiay");
    assert_eq!(prefer_cased_username("hxiay", "Hxiay"), "Hxiay");
    assert_eq!(prefer_cased_username("Hxiay", "hxiay"), "Hxiay");
    assert_eq!(prefer_cased_username("OtherUser", "Hxiay"), "OtherUser");
    assert_eq!(
        format_cookie_valid_message("Hxiay"),
        "Cookie 有效（当前账号: Hxiay）"
    );
    assert_eq!(format_cookie_valid_message(""), "Cookie 有效");
    assert_eq!(
        format_login_success_message("PornHub", "Hxiay"),
        "PornHub 登录并更新 Cookie 成功（当前账号: Hxiay）"
    );
    assert_eq!(
        format_login_success_message("xHamster", "NativePea222"),
        "xHamster 登录并更新 Cookie 成功（当前账号: NativePea222）"
    );
}

#[tokio::test]
async fn pornhub_login_solves_captcha_and_submits_config_fields() {
    let script = PhLoginScript::new(vec![
        json!({"success": "0", "message": "Invalid credentials.", "requireCaptcha": true}),
        json!({"success": "1", "username": "Hxiay"}),
    ]);
    let transport = ph_login_transport(script.clone());
    let solver_calls = Arc::new(Mutex::new(Vec::new()));
    let poster = recording_captcha_poster("03A-solved", solver_calls.clone());
    let logs = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let logs_clone = logs.clone();
    let options = LoginOptions {
        yescaptcha_enabled: true,
        yescaptcha_client_key: "client-key".to_owned(),
        yescaptcha_api_base: "https://api.yescaptcha.com".to_owned(),
        yescaptcha_task_type: "RecaptchaV2EnterpriseTaskProxyless".to_owned(),
        yescaptcha_timeout_seconds: 180.0,
        on_log: Some(Arc::new(move |level, message| {
            logs_clone
                .lock()
                .unwrap()
                .push((level.to_owned(), message.to_owned()));
        })),
        deps: CookieOpsDeps {
            transport: Some(transport),
            captcha_poster: Some(poster),
            captcha_poll_interval: Some(0.01),
            ..CookieOpsDeps::default()
        },
        ..LoginOptions::default()
    };
    let result = login_and_get_cookies("captcha-login-user@example.com", "password", options).await;
    assert!(result.success, "message={}", result.message);
    assert_eq!(result.logged_in_username, "Hxiay");
    assert_eq!(
        result.message,
        "PornHub 登录并更新 Cookie 成功（当前账号: Hxiay）"
    );
    let calls = solver_calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0].1["task"]["type"],
        json!("RecaptchaV2EnterpriseTaskProxyless")
    );
    assert_eq!(
        calls[0].1["task"]["websiteKey"],
        json!("6LfyQRoUAAAAAApqS-inJxUwCOtvOHwKxJuZCsuv")
    );
    drop(calls);
    let posts = script.posts.lock().unwrap();
    assert_eq!(posts.len(), 2);
    assert_eq!(posts[1]["g-recaptcha-response"], json!("03A-solved"));
    assert_eq!(posts[1]["redirect"], json!("CFG_REDIRECT"));
    assert_eq!(posts[1]["token"], json!("CFG_TOKEN"));
    drop(posts);
    let logs = logs.lock().unwrap();
    assert!(!logs.is_empty());
    assert!(
        logs.iter()
            .all(|(_, message)| message.starts_with("[PornHub 登录] "))
    );
    assert!(
        logs.iter()
            .any(|(_, message)| message.contains("开始登录，正在加载登录页"))
    );
    assert!(
        logs.iter().any(
            |(_, message)| message.contains("登录页已加载") && message.contains("正在提交凭据")
        )
    );
    assert!(
        logs.iter()
            .any(|(_, message)| message.contains("触发人机验证"))
    );
    assert!(
        logs.iter()
            .any(|(_, message)| message.contains("YesCaptcha 任务已创建: task-1"))
    );
    assert!(
        logs.iter()
            .any(|(_, message)| message.contains("已获取验证码 token，正在重新提交登录"))
    );
    assert!(logs.iter().any(|(_, message)| {
        message.contains("登录成功，Cookie 校验通过（当前账号: Hxiay）")
    }));
}

#[tokio::test]
async fn pornhub_login_captcha_failure_cases_and_dedup() {
    // Captcha required but YesCaptcha disabled.
    let script = PhLoginScript::new(vec![
        json!({"success": "0", "message": "Invalid credentials.", "requireCaptcha": true}),
    ]);
    let solver_calls = Arc::new(Mutex::new(Vec::new()));
    let poster = recording_captcha_poster("03A-solved", solver_calls.clone());
    let result = login_and_get_cookies(
        "disabled-captcha-user@example.com",
        "password",
        LoginOptions {
            yescaptcha_enabled: false,
            deps: CookieOpsDeps {
                transport: Some(ph_login_transport(script.clone())),
                captcha_poster: Some(poster.clone()),
                captcha_poll_interval: Some(0.01),
                ..CookieOpsDeps::default()
            },
            ..LoginOptions::default()
        },
    )
    .await;
    assert!(!result.success);
    assert!(result.message.contains("YesCaptcha"));
    assert!(result.message.contains("ClientKey"));
    assert!(solver_calls.lock().unwrap().is_empty());
    assert_eq!(script.posts.lock().unwrap().len(), 1);

    // Invalid credentials without captcha does not call solver.
    let script = PhLoginScript::new(vec![
        json!({"success": "0", "message": "Invalid credentials."}),
    ]);
    let result = login_and_get_cookies(
        "invalid-password-user@example.com",
        "password",
        LoginOptions {
            yescaptcha_enabled: true,
            yescaptcha_client_key: "client-key".to_owned(),
            deps: CookieOpsDeps {
                transport: Some(ph_login_transport(script.clone())),
                captcha_poster: Some(poster.clone()),
                captcha_poll_interval: Some(0.01),
                ..CookieOpsDeps::default()
            },
            ..LoginOptions::default()
        },
    )
    .await;
    assert!(!result.success);
    assert!(result.message.contains("账号或密码错误"));
    assert!(solver_calls.lock().unwrap().is_empty());
    assert_eq!(script.posts.lock().unwrap().len(), 1);

    // Captcha solved but password still wrong.
    let script = PhLoginScript::new(vec![
        json!({"success": "0", "message": "Invalid credentials.", "requireCaptcha": true}),
        json!({"success": "0", "message": "Invalid credentials."}),
    ]);
    let solver_calls_solved = Arc::new(Mutex::new(Vec::new()));
    let solved_poster = recording_captcha_poster("03A-solved", solver_calls_solved.clone());
    let result = login_and_get_cookies(
        "captcha-wrong-password@example.com",
        "password",
        LoginOptions {
            yescaptcha_enabled: true,
            yescaptcha_client_key: "client-key".to_owned(),
            deps: CookieOpsDeps {
                transport: Some(ph_login_transport(script)),
                captcha_poster: Some(solved_poster),
                captcha_poll_interval: Some(0.01),
                ..CookieOpsDeps::default()
            },
            ..LoginOptions::default()
        },
    )
    .await;
    assert!(!result.success);
    assert!(result.message.contains("验证码已通过"));
    assert!(result.message.contains("账号或密码错误"));
    assert_eq!(solver_calls_solved.lock().unwrap().len(), 2);

    // Concurrent calls coalesce into a single login/solver run.
    let script = PhLoginScript::new(vec![
        json!({"success": "0", "message": "Captcha required", "requireCaptcha": true}),
        json!({"success": "1", "username": "Hxiay"}),
    ]);
    let solver_calls = Arc::new(AtomicUsize::new(0));
    let solver_calls_clone = solver_calls.clone();
    let slow_poster: CaptchaPoster = Arc::new(move |url, _payload, _timeout, _secret| {
        let calls = solver_calls_clone.clone();
        Box::pin(async move {
            if url.ends_with("/createTask") {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok(json!({"errorId": 0, "taskId": "task-1"}))
            } else {
                Ok(json!({
                    "errorId": 0,
                    "status": "ready",
                    "solution": {"gRecaptchaResponse": "03A-shared"},
                }))
            }
        })
    });
    let transport = ph_login_transport(script.clone());
    let make_options = |transport: TaskTransportFn, poster: CaptchaPoster| LoginOptions {
        yescaptcha_enabled: true,
        yescaptcha_client_key: "client-key".to_owned(),
        deps: CookieOpsDeps {
            transport: Some(transport),
            captcha_poster: Some(poster),
            captcha_poll_interval: Some(0.01),
            ..CookieOpsDeps::default()
        },
        ..LoginOptions::default()
    };
    let (r1, r2) = tokio::join!(
        login_and_get_cookies(
            "concurrent-user@example.com",
            "password",
            make_options(transport.clone(), slow_poster.clone())
        ),
        login_and_get_cookies(
            "concurrent-user@example.com",
            "password",
            make_options(transport, slow_poster)
        )
    );
    assert!(r1.success && r2.success);
    assert_eq!(r1.cookie_str, r2.cookie_str);
    assert_eq!(solver_calls.load(Ordering::SeqCst), 1);
    assert_eq!(script.posts.lock().unwrap().len(), 2);
}

#[derive(Clone)]
struct XhLoginScript {
    responses: Arc<Mutex<VecDeque<Value>>>,
    post_urls: Arc<Mutex<Vec<String>>>,
    post_bodies: Arc<Mutex<Vec<String>>>,
    login_gets: Arc<AtomicUsize>,
}

impl XhLoginScript {
    fn new(responses: Vec<Value>) -> Self {
        Self {
            responses: Arc::new(Mutex::new(responses.into())),
            post_urls: Arc::new(Mutex::new(Vec::new())),
            post_bodies: Arc::new(Mutex::new(Vec::new())),
            login_gets: Arc::new(AtomicUsize::new(0)),
        }
    }
}

const XH_LOGIN_HTML: &str = r#"<html><head><script>window.recaptchaKeyV2="6Ltestv2";</script></head><body><script>window.initials={};</script></body></html>"#;
const XH_CHECK_HTML: &str =
    r#"<script>window.initials={"userId":123,"profile":{"name":"NativePea"}};</script>"#;

fn xh_login_transport(script: XhLoginScript) -> TaskTransportFn {
    Arc::new(move |req: RawHttpRequest| {
        let script = script.clone();
        Box::pin(async move {
            let url = req.url.clone();
            if req.method == "GET" && url == cookie_ops::XHAMSTER_LOGIN_URL {
                script.login_gets.fetch_add(1, Ordering::SeqCst);
                let mut response = raw_response(200, XH_LOGIN_HTML, url);
                response.set_cookies = vec!["x_csrf_token=csrf123; Path=/".to_owned()];
                return Ok(response);
            }
            if req.method == "POST" && url.starts_with("https://xhamster.com/api/front/user/login")
            {
                script.post_urls.lock().unwrap().push(url.clone());
                script
                    .post_bodies
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(req.body.as_deref().unwrap_or(&[])).into_owned());
                let body = script
                    .responses
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| json!({"extras": {"result": "1"}}));
                let mut response = raw_response(200, body.to_string(), url);
                response.set_cookies = vec![
                    "UID=42; Path=/".to_owned(),
                    "_id=xh-secret; Path=/".to_owned(),
                ];
                return Ok(response);
            }
            if req.method == "GET" && url == "https://xhamster.com/my/favorites/videos" {
                return Ok(raw_response(200, XH_CHECK_HTML, url));
            }
            Ok(raw_response(404, format!("unexpected {url}"), url))
        }) as Pin<Box<dyn Future<Output = Result<RawHttpResponse, SiteHttpError>> + Send>>
    })
}

#[tokio::test]
async fn xhamster_login_captcha_success_and_failure_classification() {
    let script = XhLoginScript::new(vec![
        json!({"extras": {"showCaptcha": true}}),
        json!({"extras": {"result": "1"}}),
    ]);
    let solver_calls = Arc::new(Mutex::new(Vec::new()));
    let poster = recording_captcha_poster("03A-solved", solver_calls.clone());
    let options = LoginOptions {
        yescaptcha_enabled: true,
        yescaptcha_client_key: "client-key".to_owned(),
        yescaptcha_task_type: "RecaptchaV3EnterpriseTask".to_owned(),
        yescaptcha_timeout_seconds: 180.0,
        deps: CookieOpsDeps {
            transport: Some(xh_login_transport(script.clone())),
            captcha_poster: Some(poster),
            captcha_poll_interval: Some(0.01),
            ..CookieOpsDeps::default()
        },
        ..LoginOptions::default()
    };
    let result =
        login_xhamster_and_get_cookies("xh-captcha-user@example.com", "password", options).await;
    assert!(result.success, "message={}", result.message);
    assert_eq!(result.logged_in_username, "NativePea");
    assert!(result.cookie_str.contains("UID=42"));
    assert_eq!(
        result.message,
        "xHamster 登录并更新 Cookie 成功（当前账号: NativePea）"
    );
    let calls = solver_calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0].1["task"]["type"],
        json!("RecaptchaV2TaskProxyless")
    );
    assert_eq!(calls[0].1["task"]["websiteKey"], json!("6Ltestv2"));
    drop(calls);
    let post_urls = script.post_urls.lock().unwrap();
    assert_eq!(post_urls.len(), 2);
    assert!(post_urls[1].contains("g-recaptcha-response=03A-solved"));
    assert!(post_urls[1].contains("g-recaptcha-version=v2"));
    drop(post_urls);
    let bodies = script.post_bodies.lock().unwrap();
    let payload: Value = serde_json::from_str(&bodies[0]).expect("json payload");
    assert_eq!(payload["username"], json!("xh-captcha-user@example.com"));
    assert_eq!(payload["remember"], json!(1));
    assert_eq!(payload["pageType"], Value::Null);

    // Invalid password classification with no captcha solver invocation.
    let script = XhLoginScript::new(vec![json!({"extras": {"error": "Invalid password"}})]);
    let solver_calls = Arc::new(Mutex::new(Vec::new()));
    let poster = recording_captcha_poster("03A-solved", solver_calls.clone());
    let result = login_xhamster_and_get_cookies(
        "xh-failure@example.com",
        "password",
        LoginOptions {
            yescaptcha_enabled: true,
            yescaptcha_client_key: "client-key".to_owned(),
            deps: CookieOpsDeps {
                transport: Some(xh_login_transport(script)),
                captcha_poster: Some(poster),
                captcha_poll_interval: Some(0.01),
                ..CookieOpsDeps::default()
            },
            ..LoginOptions::default()
        },
    )
    .await;
    assert!(!result.success);
    assert!(result.message.contains("xHamster 账号或密码错误"));
    assert!(solver_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn check_cookie_valid_helpers_cover_invalid_and_valid_branches() {
    let empty = check_cookie_valid_with_deps("", None, 5.0, &CookieOpsDeps::default()).await;
    assert!(!empty.valid);
    assert_eq!(empty.message, "未配置 Cookie");

    let login_transport = transport_from_sync(|req| {
        if req.url == "https://www.pornhub.com/settings/security" {
            Ok(raw_response(200, PH_CHECK_HTML, req.url.clone()))
        } else {
            Ok(raw_response(302, "", "https://www.pornhub.com/login"))
        }
    });
    let valid = check_cookie_valid_with_deps(
        "sess=abc",
        None,
        5.0,
        &CookieOpsDeps {
            transport: Some(login_transport.clone()),
            ..CookieOpsDeps::default()
        },
    )
    .await;
    assert!(valid.valid);
    assert_eq!(valid.logged_in_username, "Hxiay");
    assert_eq!(valid.message, format_cookie_valid_message("Hxiay"));

    let redirect_transport = transport_from_sync(|req| {
        let mut response = raw_response(200, "<html></html>", "https://www.pornhub.com/login");
        response.status_code = 200;
        let _ = req;
        Ok(response)
    });
    let invalid = check_cookie_valid_with_deps(
        "sess=abc",
        None,
        5.0,
        &CookieOpsDeps {
            transport: Some(redirect_transport),
            ..CookieOpsDeps::default()
        },
    )
    .await;
    assert!(!invalid.valid);
    assert!(invalid.message.contains("重定向到登录页"));

    let xh_transport = transport_from_sync(|req| {
        if req.url == "https://xhamster.com/my/favorites/videos" {
            Ok(raw_response(200, XH_CHECK_HTML, req.url.clone()))
        } else {
            Ok(raw_response(404, "missing", req.url.clone()))
        }
    });
    let (valid, message, user) = check_xhamster_cookie_valid_with_deps(
        "UID=42",
        None,
        5.0,
        &CookieOpsDeps {
            transport: Some(xh_transport),
            ..CookieOpsDeps::default()
        },
    )
    .await;
    assert!(valid);
    assert_eq!(user, "NativePea");
    assert_eq!(message, format_cookie_valid_message("NativePea"));
}

// ---------------------------------------------------------------------------
// Settings cookie / refresh / YesCaptcha endpoints
// ---------------------------------------------------------------------------

async fn patch_settings(state: &AppState, patch: Value) {
    let map = patch.as_object().expect("object").clone();
    state
        .repo
        .patch_settings(&map)
        .await
        .expect("patch settings");
}

#[tokio::test]
async fn ph_cookie_test_import_prefer_cased_and_superseded_guard() {
    let (state, _dir) = make_state("ph-cookie").await;
    patch_settings(&state, json!({"ph_cookie": "sess=abc"})).await;
    state.set_parser_transport(Some(transport_from_sync(|req| {
        if req.url == "https://www.pornhub.com/settings/security" {
            Ok(raw_response(200, PH_CHECK_HTML, req.url.clone()))
        } else {
            Ok(raw_response(404, "missing", req.url.clone()))
        }
    })));
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let cookie = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let test = post_empty(
        &client,
        &format!("{base}/api/settings/cookie/test"),
        &headers,
    )
    .await;
    assert_eq!(test.status, 200, "{}", test.text());
    let body = test.json();
    assert_eq!(body["valid"], json!(true));
    assert_eq!(body["logged_in_username"], json!("Hxiay"));
    assert_eq!(body["message"], json!("Cookie 有效（当前账号: Hxiay）"));
    let settings = state.repo.get_settings().await.expect("settings");
    assert_eq!(settings.ph_logged_in_username, "Hxiay");
    let status = get(
        &client,
        &format!("{base}/api/settings"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(status.json()["cookie_status"]["valid"], json!(true));
    assert_eq!(
        status.json()["cookie_status"]["message"],
        json!("Cookie 有效（当前账号: Hxiay）")
    );

    // Existing mixed-case username is preserved when check detects lowercase.
    patch_settings(&state, json!({"ph_logged_in_username": "Hxiay"})).await;
    state.set_parser_transport(Some(transport_from_sync(|req| {
        if req.url == "https://www.pornhub.com/settings/security" {
            Ok(raw_response(
                200,
                r#"<div id="topRightProfileMenu"><a href="/users/hxiay">hxiay</a></div>"#,
                req.url.clone(),
            ))
        } else {
            Ok(raw_response(404, "missing", req.url.clone()))
        }
    })));
    let test = post_empty(
        &client,
        &format!("{base}/api/settings/cookie/test"),
        &headers,
    )
    .await;
    assert_eq!(test.json()["logged_in_username"], json!("Hxiay"));

    let empty_import = post_json(
        &client,
        &format!("{base}/api/settings/cookie/import"),
        &headers,
        &json!({"cookie": "   "}),
    )
    .await;
    assert_eq!(empty_import.status, 400);
    assert_eq!(empty_import.json()["detail"], json!("Cookie 内容不能为空"));

    state.set_parser_transport(Some(transport_from_sync(|req| {
        if req.url == "https://www.pornhub.com/settings/security" {
            Ok(raw_response(200, PH_CHECK_HTML, req.url.clone()))
        } else {
            Ok(raw_response(404, "missing", req.url.clone()))
        }
    })));
    let imported = post_json(
        &client,
        &format!("{base}/api/settings/cookie/import"),
        &headers,
        &json!({"cookie": "sess=imported"}),
    )
    .await;
    assert_eq!(imported.status, 200, "{}", imported.text());
    assert_eq!(imported.json()["saved"], json!(true));
    assert_eq!(imported.json()["valid"], json!(true));
    let settings = state.repo.get_settings().await.expect("settings");
    assert_eq!(settings.ph_cookie, "sess=imported");

    // Race: settings change during the check -> superseded result, status untouched.
    patch_settings(&state, json!({"ph_cookie": "sess=before-race"})).await;
    state.runtime.reset_cookie_status();
    let repo = state.repo.clone();
    let racing_transport: TaskTransportFn = Arc::new(move |req: RawHttpRequest| {
        let repo = repo.clone();
        let url = req.url.clone();
        Box::pin(async move {
            if url == "https://www.pornhub.com/settings/security" {
                let mut patch = Map::new();
                patch.insert(
                    "ph_cookie".to_owned(),
                    Value::String("sess=changed-during-check".to_owned()),
                );
                repo.patch_settings(&patch)
                    .await
                    .expect("patch during check");
                Ok(raw_response(200, PH_CHECK_HTML, url))
            } else {
                Ok(raw_response(404, "missing", url))
            }
        }) as Pin<Box<dyn Future<Output = Result<RawHttpResponse, SiteHttpError>> + Send>>
    });
    state.set_parser_transport(Some(racing_transport));
    let superseded = post_empty(
        &client,
        &format!("{base}/api/settings/cookie/test"),
        &headers,
    )
    .await;
    assert_eq!(superseded.status, 200);
    assert_eq!(superseded.json()["superseded"], json!(true));
    assert_eq!(superseded.json()["valid"], json!(false));
    assert_eq!(
        superseded.json()["message"],
        json!("检测结果已被更新的 Cookie 或代理设置替代，请重新检测。")
    );
    let status = state.runtime.cookie_status();
    assert_eq!(status.valid, None);
    assert_eq!(status.message, "未检测");
}

#[tokio::test]
async fn xh_cookie_test_import_and_yescaptcha_endpoint() {
    let (state, _dir) = make_state("xh-cookie").await;
    patch_settings(&state, json!({"xh_cookie": "UID=42"})).await;
    state.set_parser_transport(Some(transport_from_sync(|req| {
        if req.url == "https://xhamster.com/my/favorites/videos" {
            Ok(raw_response(200, XH_CHECK_HTML, req.url.clone()))
        } else {
            Ok(raw_response(404, "missing", req.url.clone()))
        }
    })));
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let cookie = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let test = post_empty(
        &client,
        &format!("{base}/api/settings/xh-cookie/test"),
        &headers,
    )
    .await;
    assert_eq!(test.status, 200, "{}", test.text());
    assert_eq!(test.json()["valid"], json!(true));
    assert_eq!(test.json()["logged_in_username"], json!("NativePea"));
    assert_eq!(
        test.json()["message"],
        json!("Cookie 有效（当前账号: NativePea）")
    );
    let settings = state.repo.get_settings().await.expect("settings");
    assert_eq!(settings.xh_logged_in_username, "NativePea");

    let empty_import = post_json(
        &client,
        &format!("{base}/api/settings/xh-cookie/import"),
        &headers,
        &json!({"cookie": ""}),
    )
    .await;
    assert_eq!(empty_import.status, 400);
    assert_eq!(
        empty_import.json()["detail"],
        json!("xHamster Cookie 内容不能为空")
    );

    let imported = post_json(
        &client,
        &format!("{base}/api/settings/xh-cookie/import"),
        &headers,
        &json!({"cookie": "UID=42; _id=new"}),
    )
    .await;
    assert_eq!(imported.status, 200, "{}", imported.text());
    assert_eq!(imported.json()["saved"], json!(true));
    assert_eq!(imported.json()["valid"], json!(true));
    let settings = state.repo.get_settings().await.expect("settings");
    assert_eq!(settings.xh_cookie, "UID=42; _id=new");

    // YesCaptcha balance endpoint with a local mock API server.
    let captcha_server = spawn_captcha_mock(|path, payload| {
        if path.ends_with("/getBalance") {
            let key = payload
                .get("clientKey")
                .and_then(Value::as_str)
                .unwrap_or("");
            if key == "good-key" {
                return (200, json!({"errorId": 0, "balance": 99}).to_string());
            }
            return (
                200,
                json!({
                    "errorId": 1,
                    "errorCode": "ERROR_KEY_DOES_NOT_EXIST",
                    "errorDescription": format!("bad key {key}"),
                })
                .to_string(),
            );
        }
        (404, "{}".to_owned())
    })
    .await;
    state.set_yescaptcha_api_base(Some(captcha_server.base_url.clone()));

    let missing = post_empty(
        &client,
        &format!("{base}/api/settings/yescaptcha/test"),
        &headers,
    )
    .await;
    assert_eq!(missing.status, 200);
    assert_eq!(missing.json()["ok"], json!(false));
    assert_eq!(
        missing.json()["message"],
        json!("未配置 YesCaptcha ClientKey")
    );

    patch_settings(&state, json!({"yescaptcha_client_key": "good-key"})).await;
    let ok = post_empty(
        &client,
        &format!("{base}/api/settings/yescaptcha/test"),
        &headers,
    )
    .await;
    assert_eq!(ok.status, 200);
    assert_eq!(ok.json()["ok"], json!(true));
    assert_eq!(ok.json()["balance"], json!(99));
    assert_eq!(
        ok.json()["message"],
        json!("YesCaptcha 连接成功，账户余额 99 点")
    );

    patch_settings(&state, json!({"yescaptcha_client_key": "bad-key"})).await;
    let err = post_empty(
        &client,
        &format!("{base}/api/settings/yescaptcha/test"),
        &headers,
    )
    .await;
    assert_eq!(err.status, 200);
    assert_eq!(err.json()["ok"], json!(false));
    let message = err.json()["message"].as_str().unwrap().to_owned();
    assert!(message.contains("ERROR_KEY_DOES_NOT_EXIST"));
    assert!(!message.contains("bad-key"));
    assert!(message.contains("***"));
}

#[tokio::test]
async fn ph_cookie_refresh_supports_wait_background_dedup_and_failure() {
    let (state, _dir) = make_state("ph-refresh").await;
    patch_settings(
        &state,
        json!({
            "ph_username": "refresh-user@example.com",
            "ph_password": "password",
        }),
    )
    .await;
    let script = PhLoginScript::new(vec![json!({"success": "1", "username": "Hxiay"})]);
    state.set_parser_transport(Some(ph_login_transport(script.clone())));

    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let cookie = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let waited = post_empty(
        &client,
        &format!("{base}/api/settings/cookie/refresh?wait=true"),
        &headers,
    )
    .await;
    assert_eq!(waited.status, 200, "{}", waited.text());
    assert_eq!(waited.json()["success"], json!(true));
    assert_eq!(waited.json()["logged_in_username"], json!("Hxiay"));
    assert_eq!(
        waited.json()["message"],
        json!("PornHub 登录并更新 Cookie 成功（当前账号: Hxiay）")
    );
    let settings = state.repo.get_settings().await.expect("settings");
    assert!(settings.ph_cookie.contains("sessid=abc"));
    assert_eq!(settings.ph_logged_in_username, "Hxiay");
    assert_eq!(
        state.runtime.cookie_status().message,
        "Cookie 有效（当前账号: Hxiay）"
    );
    let status = get(
        &client,
        &format!("{base}/api/settings/cookie/refresh/status"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(status.json()["running"], json!(false));
    assert_eq!(status.json()["has_result"], json!(true));
    assert_eq!(status.json()["success"], json!(true));

    // Background start and dedup of concurrent refresh requests.
    let slow_script = PhLoginScript::new(vec![json!({"success": "1", "username": "Hxiay"})]);
    *slow_script.post_delay.lock().unwrap() = Some(Duration::from_millis(150));
    state.set_parser_transport(Some(ph_login_transport(slow_script)));
    let first = post_empty(
        &client,
        &format!("{base}/api/settings/cookie/refresh"),
        &headers,
    )
    .await;
    assert_eq!(first.status, 200, "{}", first.text());
    assert_eq!(first.json()["started"], json!(true));
    assert_eq!(first.json()["running"], json!(true));
    let second = post_empty(
        &client,
        &format!("{base}/api/settings/cookie/refresh"),
        &headers,
    )
    .await;
    assert_eq!(second.json()["started"], json!(false));
    assert_eq!(second.json()["message"], json!("登录已在进行中，请稍候..."));
    let running = get(
        &client,
        &format!("{base}/api/settings/cookie/refresh/status"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(running.json()["running"], json!(true));
    assert_eq!(running.json()["message"], json!("登录仍在进行中..."));
    let mut finished = false;
    for _ in 0..100 {
        let status = get(
            &client,
            &format!("{base}/api/settings/cookie/refresh/status"),
            &cookie_headers(&cookie),
        )
        .await;
        if status.json()["has_result"] == json!(true) {
            assert_eq!(status.json()["success"], json!(true));
            finished = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(finished, "background login did not finish");

    // Missing credentials -> failure result and invalid status message.
    patch_settings(&state, json!({"ph_username": "", "ph_password": ""})).await;
    let failed = post_empty(
        &client,
        &format!("{base}/api/settings/cookie/refresh?wait=true"),
        &headers,
    )
    .await;
    assert_eq!(failed.status, 200);
    assert_eq!(failed.json()["success"], json!(false));
    assert_eq!(failed.json()["message"], json!("未配置 PornHub 账号或密码"));
    assert_eq!(
        state.runtime.cookie_status().message,
        "未配置 PornHub 账号或密码"
    );

    let invalid_wait = post_empty(
        &client,
        &format!("{base}/api/settings/cookie/refresh?wait=maybe"),
        &headers,
    )
    .await;
    assert_eq!(invalid_wait.status, 422);
}

#[tokio::test]
async fn refresh_cookie_detects_connection_changes_during_login() {
    let (state, _dir) = make_state("refresh-superseded").await;
    patch_settings(
        &state,
        json!({
            "ph_username": "superseded-user@example.com",
            "ph_password": "password",
        }),
    )
    .await;
    let repo = state.repo.clone();
    let responses = Arc::new(Mutex::new(VecDeque::from(vec![
        json!({"success": "1", "username": "Hxiay"}),
    ])));
    let transport: TaskTransportFn = Arc::new(move |req: RawHttpRequest| {
        let repo = repo.clone();
        let responses = responses.clone();
        Box::pin(async move {
            let url = req.url.clone();
            if req.method == "GET" && url == cookie_ops::PORNHUB_LOGIN_URL {
                let mut response = raw_response(200, LOGIN_HTML, url);
                response.set_cookies = vec!["sessid=abc; Path=/".to_owned()];
                return Ok(response);
            }
            if req.method == "POST" && url.starts_with("https://www.pornhub.com/front/authenticate")
            {
                let mut patch = Map::new();
                patch.insert(
                    "ph_password".to_owned(),
                    Value::String("changed-during-login".to_owned()),
                );
                repo.patch_settings(&patch).await.expect("patch password");
                let body = responses
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| json!({"success": "0"}));
                return Ok(raw_response(200, body.to_string(), url));
            }
            if req.method == "GET" && url == "https://www.pornhub.com/settings/security" {
                return Ok(raw_response(200, PH_CHECK_HTML, url));
            }
            Ok(raw_response(404, "unexpected", url))
        }) as Pin<Box<dyn Future<Output = Result<RawHttpResponse, SiteHttpError>> + Send>>
    });
    state.set_parser_transport(Some(transport));
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let cookie = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);
    let result = post_empty(
        &client,
        &format!("{base}/api/settings/cookie/refresh?wait=true"),
        &headers,
    )
    .await;
    assert_eq!(result.status, 200, "{}", result.text());
    assert_eq!(result.json()["success"], json!(false));
    assert_eq!(
        result.json()["message"],
        json!("登录期间连接配置已变更，请重试")
    );
}

#[tokio::test]
async fn xh_cookie_refresh_endpoint_and_status() {
    let (state, _dir) = make_state("xh-refresh").await;
    patch_settings(
        &state,
        json!({
            "xh_username": "xh-refresh-user@example.com",
            "xh_password": "password",
        }),
    )
    .await;
    let script = XhLoginScript::new(vec![json!({"extras": {"result": "1"}})]);
    state.set_parser_transport(Some(xh_login_transport(script)));
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let cookie = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let waited = post_empty(
        &client,
        &format!("{base}/api/settings/xh-cookie/refresh?wait=true"),
        &headers,
    )
    .await;
    assert_eq!(waited.status, 200, "{}", waited.text());
    assert_eq!(waited.json()["success"], json!(true));
    assert_eq!(waited.json()["logged_in_username"], json!("NativePea"));
    assert_eq!(
        waited.json()["message"],
        json!("xHamster 登录并更新 Cookie 成功（当前账号: NativePea）")
    );
    let settings = state.repo.get_settings().await.expect("settings");
    assert!(settings.xh_cookie.contains("UID=42"));
    assert_eq!(settings.xh_logged_in_username, "NativePea");
    assert_eq!(
        state.runtime.xh_cookie_status().message,
        "Cookie 有效（当前账号: NativePea）"
    );
    let status = get(
        &client,
        &format!("{base}/api/settings/xh-cookie/refresh/status"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(status.json()["running"], json!(false));
    assert_eq!(status.json()["has_result"], json!(true));
    assert_eq!(status.json()["success"], json!(true));
}

// ---------------------------------------------------------------------------
// Subscriptions endpoints
// ---------------------------------------------------------------------------

fn ph_subs_transport(page1_status: u16, page1_html: String, page2_status: u16) -> TaskTransportFn {
    transport_from_sync(move |req| {
        let url = req.url.clone();
        if url.contains("page=1") {
            if page1_status == 200 {
                Ok(raw_response(200, page1_html.clone(), url))
            } else {
                Ok(raw_response(200, "login", "https://www.pornhub.com/login"))
            }
        } else if page2_status == 200 {
            Ok(raw_response(200, r#"<ul id="moreData"></ul>"#, url))
        } else {
            Ok(raw_response(200, "login", "https://www.pornhub.com/login"))
        }
    })
}

const PH_SUBS_PAGE1: &str = r#"
<ul id="moreData">
  <li><div class="user-flag"><a class="userLink" href="/model/aquari"><img alt="AquaRi" data-src="//cdn.example/aquari.jpg" src="data:image/gif;base64,empty"></a></div></li>
  <li><div class="user-flag"><a class="userLink" href="/pornstar/eva-elfie"><img src="/pics/users/default/male.jpg">Eva</a></div></li>
  <li><div class="user-flag"><a class="userLink" href="/model/aquari?duplicate=1">Duplicate</a></div></li>
</ul>
"#;

#[tokio::test]
async fn subscriptions_pornhub_validation_complete_partial_and_error() {
    let (state, _dir) = make_state("ph-subs").await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let cookie = login(&client, base).await;
    let headers = cookie_headers(&cookie);
    let path = format!("{base}/api/subscriptions");

    let missing_user = get(&client, &path, &headers).await;
    assert_eq!(missing_user.status, 400);
    assert_eq!(
        missing_user.json()["detail"],
        json!("未指定源用户名，请填写用户名或在【系统设置】中配置已登录用户名")
    );

    patch_settings(&state, json!({"ph_logged_in_username": "Hxiay"})).await;
    let missing_cookie = get(&client, &path, &headers).await;
    assert_eq!(missing_cookie.status, 400);
    assert_eq!(
        missing_cookie.json()["detail"],
        json!("请先在【系统设置】中配置有效 Cookie")
    );

    patch_settings(&state, json!({"ph_cookie": "sess=x"})).await;
    let requests = Arc::new(Mutex::new(Vec::<String>::new()));
    let requests_clone = requests.clone();
    let transport = transport_from_sync(move |req| {
        requests_clone.lock().unwrap().push(req.url.clone());
        if req.url.contains("page=1") {
            Ok(raw_response(200, PH_SUBS_PAGE1, req.url.clone()))
        } else {
            Ok(raw_response(
                200,
                r#"<ul id="moreData"></ul>"#,
                req.url.clone(),
            ))
        }
    });
    state.set_parser_transport(Some(transport.clone()));
    let reply = get(&client, &format!("{path}?username=Other"), &headers).await;
    assert_eq!(reply.status, 200, "{}", reply.text());
    let body = reply.json();
    assert_eq!(body["complete"], json!(true));
    assert_eq!(body["warning"], json!(""));
    assert_eq!(body["site"], json!("pornhub"));
    assert_eq!(body["username"], json!("Other"));
    assert_eq!(
        body["subscriptions"],
        json!([
            {
                "type": "model",
                "username": "aquari",
                "display_name": "AquaRi",
                "avatar_url": "https://cdn.example/aquari.jpg",
            },
            {
                "type": "pornstar",
                "username": "eva-elfie",
                "display_name": "Eva",
                "avatar_url": "",
            },
        ])
    );
    let requested = requests.lock().unwrap();
    assert_eq!(
        requested[0],
        "https://www.pornhub.com/users/other/subscriptions?page=1"
    );
    drop(requested);

    let reply = get(&client, &path, &headers).await;
    assert_eq!(reply.status, 200);
    assert_eq!(reply.json()["username"], json!("Hxiay"));

    // Page 2 failure becomes a partial-result warning.
    state.set_parser_transport(Some(ph_subs_transport(200, PH_SUBS_PAGE1.to_owned(), 500)));
    let partial = get(&client, &path, &headers).await;
    assert_eq!(partial.status, 200);
    let body = partial.json();
    assert_eq!(body["complete"], json!(false));
    assert!(body["warning"].as_str().unwrap().contains("第 2 页"));
    assert_eq!(body["subscriptions"].as_array().unwrap().len(), 2);

    // Page 1 failure raises 502.
    state.set_parser_transport(Some(ph_subs_transport(404, String::new(), 200)));
    let failed = get(&client, &path, &headers).await;
    assert_eq!(failed.status, 502);
    assert!(
        failed.json()["detail"]
            .as_str()
            .unwrap()
            .contains("订阅第 1 页")
    );
}

fn xh_pornstars_html() -> String {
    format!(
        "<script>window.initials={};</script>",
        json!({
            "paginationProps": {"lastPageNumber": 1},
            "layoutPage": {
                "pornstars": [
                    {
                        "name": "SweetGirl69",
                        "pageURL": "https://xhamster.com/creators/sweetgirl69",
                        "imageUserAvatarUrl": "https://ic-ut-nss.xhcdn.com/a/xxx/webp/136/694/167/avatar_150.jpg",
                        "subscriptionModel": {"subscribed": true},
                    },
                    {
                        "name": "Recommended Creator",
                        "pageURL": "https://xhamster.com/creators/rec-creator",
                        "subscriptionModel": {"subscribed": false},
                    },
                ],
            },
        })
    )
}

fn xh_channels_html() -> String {
    format!(
        "<script>window.initials={};</script>",
        json!({
            "paginationProps": {"lastPageNumber": 1},
            "layoutPage": {
                "channels": [
                    {
                        "name": "Subscribed Channel",
                        "pageURL": "https://xhamster.com/channels/sub-ch",
                        "logoThumbUrl": "https://ic-nss.xhcdn.com/ch.jpg",
                        "subscriptionModel": {"subscribed": true},
                    },
                ],
            },
        })
    )
}

fn xh_users_html() -> String {
    format!(
        "<script>window.initials={};</script>",
        json!({
            "subscriptionsUsersPaging": {"maxPages": 1},
            "subscriptionsUsersCollection": [
                {
                    "id": 136694167,
                    "name": "SweetHot69",
                    "pageURL": "https://xhamster.com/users/sweethot69",
                    "thumbURL": "https://ic-ut-nss.xhcdn.com/a/yyy/webp/136/694/167/avatar_80.jpg",
                },
            ],
        })
    )
}

fn xh_subs_transport(
    pornstars_status: u16,
    channels_status: u16,
    users_status: u16,
) -> TaskTransportFn {
    let pornstars = xh_pornstars_html();
    let channels = xh_channels_html();
    let users = xh_users_html();
    transport_from_sync(move |req| {
        let url = req.url.clone();
        let (status, body) = if url == "https://xhamster.com/my/subscriptions/pornstars" {
            (pornstars_status, pornstars.clone())
        } else if url == "https://xhamster.com/my/subscriptions/channels" {
            (channels_status, channels.clone())
        } else if url == "https://xhamster.com/my/subscriptions/users" {
            (users_status, users.clone())
        } else {
            (404, "unexpected".to_owned())
        };
        if status == 200 {
            Ok(raw_response(200, body, url))
        } else {
            Ok(raw_response(200, "login", "https://xhamster.com/login"))
        }
    })
}

#[tokio::test]
async fn subscriptions_xhamster_complete_partial_and_errors() {
    let (state, _dir) = make_state("xh-subs").await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let cookie = login(&client, base).await;
    let headers = cookie_headers(&cookie);
    let path = format!("{base}/api/subscriptions?site=xhamster");

    let missing_cookie = get(&client, &path, &headers).await;
    assert_eq!(missing_cookie.status, 400);
    assert_eq!(
        missing_cookie.json()["detail"],
        json!("请前往【系统设置 → Cookie 与账号】刷新 xHamster 登录或导入有效 Cookie")
    );

    patch_settings(
        &state,
        json!({
            "xh_cookie": "sess=x",
            "xh_logged_in_username": "OwnerXH",
        }),
    )
    .await;
    state.set_parser_transport(Some(xh_subs_transport(200, 200, 200)));
    let reply = get(&client, &path, &headers).await;
    assert_eq!(reply.status, 200, "{}", reply.text());
    let body = reply.json();
    assert_eq!(body["complete"], json!(true));
    assert_eq!(body["warning"], json!(""));
    assert_eq!(body["site"], json!("xhamster"));
    assert_eq!(body["username"], json!("OwnerXH"));
    assert_eq!(
        body["subscriptions"],
        json!([
            {
                "site": "xhamster",
                "type": "creator",
                "username": "sweetgirl69",
                "display_name": "SweetGirl69",
                "avatar_url": "https://ic-ut-nss.xhcdn.com/a/xxx/webp/136/694/167/avatar_150.jpg",
                "bound_username": "sweethot69",
                "bound_display_name": "SweetHot69",
                "entities": [
                    {
                        "entity_model": "userModel",
                        "entity_id": 136694167,
                    }
                ],
            },
            {
                "site": "xhamster",
                "type": "channel",
                "username": "sub-ch",
                "display_name": "Subscribed Channel",
                "avatar_url": "https://ic-nss.xhcdn.com/ch.jpg",
                "bound_username": "",
                "bound_display_name": "",
                "entities": [],
            },
        ])
    );

    state.set_parser_transport(Some(xh_subs_transport(200, 500, 200)));
    let partial = get(&client, &path, &headers).await;
    assert_eq!(partial.status, 200);
    let body = partial.json();
    assert_eq!(body["complete"], json!(false));
    assert!(body["warning"].as_str().unwrap().contains("频道订阅"));
    assert_eq!(body["subscriptions"].as_array().unwrap().len(), 1);

    state.set_parser_transport(Some(xh_subs_transport(500, 500, 500)));
    let failed = get(&client, &path, &headers).await;
    assert_eq!(failed.status, 502);
    assert_eq!(
        failed.json()["detail"],
        json!("xHamster 订阅获取失败，请检查登录状态并重试")
    );
}

// ---------------------------------------------------------------------------
// Target auto probe hook
// ---------------------------------------------------------------------------

#[tokio::test]
async fn target_auto_probe_hook_is_wired_for_create_and_batch() {
    use phdl_backend::state::{TargetProbeFuture, TargetProbeResult};

    let (state, _dir) = make_state("target-hook").await;
    patch_settings(
        &state,
        json!({
            "ph_cookie": "ph-cookie-value",
            "xh_cookie": "xh-cookie-value",
        }),
    )
    .await;
    let calls = Arc::new(Mutex::new(
        Vec::<(String, String, Option<String>, String)>::new(),
    ));
    let calls_clone = calls.clone();
    state.set_target_probe_hook(Arc::new(move |site, username, proxy, cookie| {
        calls_clone
            .lock()
            .unwrap()
            .push((site.clone(), username.clone(), proxy, cookie));
        let future: TargetProbeFuture = Box::pin(async move {
            match (site.as_str(), username.as_str()) {
                ("pornhub", "auto-ph") => TargetProbeResult {
                    detected_type: Some("pornstar".to_owned()),
                    ..TargetProbeResult::default()
                },
                ("pornhub", "batch-ph") => TargetProbeResult {
                    detected_type: Some("pornstar".to_owned()),
                    ..TargetProbeResult::default()
                },
                ("pornhub", "chan") => TargetProbeResult {
                    detected_type: Some("channel".to_owned()),
                    ..TargetProbeResult::default()
                },
                ("xhamster", "auto-xh") => TargetProbeResult {
                    detected_type: Some("pornstar".to_owned()),
                    username: Some("resolved-xh".to_owned()),
                    display_name: "Resolved XH".to_owned(),
                    avatar_url: "https://ic-nss.xhcdn.com/x.jpg".to_owned(),
                },
                ("xhamster", "batch-xh") => TargetProbeResult {
                    detected_type: Some("creator".to_owned()),
                    username: Some("resolved-batch-xh".to_owned()),
                    display_name: "Batch XH".to_owned(),
                    avatar_url: "https://ic-nss.xhcdn.com/b.jpg".to_owned(),
                },
                _ => TargetProbeResult::default(),
            }
        });
        future
    }));
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let cookie = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let ph = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"username": "auto-ph", "target_type": "auto"}),
    )
    .await;
    assert_eq!(ph.status, 200, "{}", ph.text());
    assert_eq!(ph.json()["target"]["target_type"], json!("pornstar"));

    let xh = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"site": "xhamster", "username": "auto-xh", "target_type": "auto"}),
    )
    .await;
    assert_eq!(xh.status, 200, "{}", xh.text());
    assert_eq!(xh.json()["target"]["target_type"], json!("pornstar"));
    assert_eq!(xh.json()["target"]["username"], json!("resolved-xh"));
    assert_eq!(xh.json()["target"]["display_name"], json!("Resolved XH"));
    assert_eq!(
        xh.json()["target"]["avatar_url"],
        json!("https://ic-nss.xhcdn.com/x.jpg")
    );

    let channel = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"username": "chan", "target_type": "auto"}),
    )
    .await;
    assert_eq!(channel.status, 400);
    assert!(
        channel.json()["detail"]
            .as_str()
            .unwrap()
            .contains("是 Channel，暂不支持")
    );

    let batch = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({"items": [
            {"username": "batch-ph", "target_type": "auto"},
            {"site": "xhamster", "username": "batch-xh", "target_type": "auto"}
        ]}),
    )
    .await;
    assert_eq!(batch.status, 200, "{}", batch.text());
    let body = batch.json();
    assert_eq!(body["created_count"], json!(2));
    let targets = body["targets"].as_array().unwrap();
    let ph_target = targets
        .iter()
        .find(|item| item["username"] == json!("batch-ph"))
        .unwrap();
    assert_eq!(ph_target["target_type"], json!("pornstar"));
    let xh_target = targets
        .iter()
        .find(|item| item["username"] == json!("resolved-batch-xh"))
        .unwrap();
    assert_eq!(xh_target["target_type"], json!("creator"));
    assert_eq!(xh_target["display_name"], json!("Batch XH"));
    assert_eq!(
        xh_target["avatar_url"],
        json!("https://ic-nss.xhcdn.com/b.jpg")
    );
    let calls = calls.lock().unwrap();
    assert!(calls.iter().any(|(site, username, _, cookie)| {
        site == "pornhub" && username == "auto-ph" && cookie == "ph-cookie-value"
    }));
    assert!(calls.iter().any(|(site, username, _, cookie)| {
        site == "xhamster" && username == "auto-xh" && cookie == "xh-cookie-value"
    }));
}

// ---------------------------------------------------------------------------
// Playback upstream fixture
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ObservedMediaRequest {
    path: String,
    range: Option<String>,
    referer: Option<String>,
    cookie: Option<String>,
}

#[derive(Clone)]
struct MediaFixtureState {
    payload: Arc<Vec<u8>>,
    init_bytes: Arc<Vec<u8>>,
    key_bytes: Arc<Vec<u8>>,
    seg1_bytes: Arc<Vec<u8>>,
    seg2_bytes: Arc<Vec<u8>>,
    observed: Arc<Mutex<Vec<ObservedMediaRequest>>>,
}

fn media_response(
    status: u16,
    content_type: &str,
    body: Vec<u8>,
    extra_headers: &[(&str, String)],
) -> Response {
    let mut headers = HeaderMap::new();
    if !content_type.is_empty() {
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_str(content_type).expect("content type"),
        );
    }
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&body.len().to_string()).expect("content length"),
    );
    for (name, value) in extra_headers {
        if let Ok(header_name) = axum::http::HeaderName::from_bytes(name.as_bytes())
            && let Ok(header_value) = HeaderValue::from_str(value)
        {
            headers.insert(header_name, header_value);
        }
    }
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    *response.headers_mut() = headers;
    response
}

fn parse_mock_range(header: Option<&str>, total: usize) -> Option<(usize, usize)> {
    let raw = header?.strip_prefix("bytes=")?;
    let (start_text, end_text) = raw.split_once('-')?;
    let start = start_text.parse::<usize>().ok()?;
    if start >= total {
        return None;
    }
    let end = if end_text.is_empty() {
        total - 1
    } else {
        end_text.parse::<usize>().ok()?.min(total - 1)
    };
    if start > end {
        return None;
    }
    Some((start, end))
}

async fn media_fixture_handler(
    AxumState(state): AxumState<MediaFixtureState>,
    request: AxumRequest,
) -> Response {
    let path = request.uri().path().to_owned();
    let headers = request.headers().clone();
    let range = headers
        .get("range")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let referer = headers
        .get("referer")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let cookie = headers
        .get("cookie")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    state.observed.lock().unwrap().push(ObservedMediaRequest {
        path: path.clone(),
        range: range.clone(),
        referer,
        cookie,
    });
    match path.as_str() {
        "/redirect" => media_response(
            302,
            "",
            Vec::new(),
            &[("Location", "/sample.mp4".to_owned())],
        ),
        "/evil-redirect" => media_response(
            302,
            "",
            Vec::new(),
            &[("Location", "https://evil.example/private.mp4".to_owned())],
        ),
        "/sample.mp4" => {
            let payload = state.payload.as_ref();
            let total = payload.len();
            if let Some(range_header) = range.as_deref() {
                if let Some((start, end)) = parse_mock_range(Some(range_header), total) {
                    let body = payload[start..=end].to_vec();
                    return media_response(
                        206,
                        "video/mp4",
                        body,
                        &[
                            ("Content-Range", format!("bytes {start}-{end}/{total}")),
                            ("Accept-Ranges", "bytes".to_owned()),
                            ("Set-Cookie", "test=keep-private".to_owned()),
                        ],
                    );
                }
                return media_response(
                    416,
                    "",
                    Vec::new(),
                    &[("Content-Range", format!("bytes */{total}"))],
                );
            }
            media_response(
                200,
                "video/mp4",
                payload.clone(),
                &[
                    ("Accept-Ranges", "bytes".to_owned()),
                    ("Set-Cookie", "test=keep-private".to_owned()),
                ],
            )
        }
        "/unavailable" => media_response(403, "", Vec::new(), &[]),
        "/badrange" => media_response(
            206,
            "video/mp4",
            b"xxxx".to_vec(),
            &[("Content-Range", "bytes 0-3/300".to_owned())],
        ),
        "/badtype" => media_response(200, "text/html", b"<html>nope</html>".to_vec(), &[]),
        "/hls/2160p.m3u8" => media_response(
            200,
            "application/vnd.apple.mpegurl",
            b"#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:4\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin\"\n#EXTINF:4.000,\nseg-1.ts\n#EXTINF:4.000,\nseg-2.ts\n#EXT-X-ENDLIST\n".to_vec(),
            &[],
        ),
        "/hls/720p.m3u8" => media_response(
            200,
            "application/vnd.apple.mpegurl",
            b"#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4.000,\nseg-2.ts\n#EXT-X-ENDLIST\n".to_vec(),
            &[],
        ),
        "/hls/evil.m3u8" => media_response(
            200,
            "application/vnd.apple.mpegurl",
            b"#EXTM3U\n#EXT-X-MAP:URI=\"https://evil.example/init.mp4\"\n#EXTINF:4.000,\nseg-1.ts\n#EXT-X-ENDLIST\n".to_vec(),
            &[],
        ),
        "/hls/init.mp4" => media_response(
            200,
            "video/mp4",
            state.init_bytes.as_ref().clone(),
            &[("Set-Cookie", "secret=drop".to_owned())],
        ),
        "/hls/key.bin" => media_response(
            200,
            "application/octet-stream",
            state.key_bytes.as_ref().clone(),
            &[],
        ),
        "/hls/seg-1.ts" => {
            let payload = state.seg1_bytes.as_ref();
            let total = payload.len();
            if let Some(range_header) = range.as_deref()
                && let Some((start, end)) = parse_mock_range(Some(range_header), total)
            {
                let body = payload[start..=end].to_vec();
                return media_response(
                    206,
                    "video/MP2T",
                    body,
                    &[
                        ("Content-Range", format!("bytes {start}-{end}/{total}")),
                        ("Accept-Ranges", "bytes".to_owned()),
                    ],
                );
            }
            media_response(200, "video/MP2T", payload.clone(), &[])
        }
        "/hls/seg-2.ts" => media_response(
            200,
            "video/MP2T",
            state.seg2_bytes.as_ref().clone(),
            &[],
        ),
        _ => media_response(404, "", Vec::new(), &[]),
    }
}

async fn spawn_media_fixture() -> (TestServer, MediaFixtureState, String) {
    let state = MediaFixtureState {
        payload: Arc::new((0..300).map(|index| (index % 256) as u8).collect()),
        init_bytes: Arc::new((0..64).map(|index| (index + 1) as u8).collect()),
        key_bytes: Arc::new(b"0123456789ABCDEF".to_vec()),
        seg1_bytes: Arc::new(
            [
                b"\x47\x40\x00\x10".as_slice(),
                &b"TS-SEGMENT-ONE-".repeat(16),
            ]
            .concat(),
        ),
        seg2_bytes: Arc::new(
            [
                b"\x47\x40\x00\x11".as_slice(),
                &b"TS-SEGMENT-TWO-".repeat(16),
            ]
            .concat(),
        ),
        observed: Arc::new(Mutex::new(Vec::new())),
    };
    let app = Router::new()
        .fallback(media_fixture_handler)
        .with_state(state.clone());
    let server = spawn_router(app).await;
    let origin = server.base_url.clone();
    (server, state, origin)
}

fn ph_playback_transport(page_defs: Value, remote_defs: Option<Value>) -> TaskTransportFn {
    let page_url = "https://www.pornhub.com/view_video.php?viewkey=fixture";
    let page_html = format!(
        "<script>var flashvars_123 = {};</script>",
        json!({"video_title": "Fixture", "mediaDefinitions": page_defs})
    );
    let remote_json = remote_defs.map(|value| value.to_string());
    transport_from_sync(move |req| {
        let url = req.url.clone();
        if url == page_url {
            return Ok(raw_response(200, page_html.clone(), page_url));
        }
        if url == "https://www.pornhub.com/media.json"
            && let Some(remote) = &remote_json
        {
            return Ok(raw_response(200, remote.clone(), url));
        }
        Ok(raw_response(404, format!("unexpected {url}"), url))
    })
}

fn xh_playback_transport(
    page_url: String,
    master_url: String,
    page_html: String,
    master_m3u8: String,
) -> TaskTransportFn {
    let upgraded_master = master_url.replacen("http://", "https://", 1);
    transport_from_sync(move |req| {
        if req.url == page_url {
            Ok(raw_response(200, page_html.clone(), req.url.clone()))
        } else if req.url == master_url || req.url == upgraded_master {
            Ok(raw_response(200, master_m3u8.clone(), master_url.clone()))
        } else {
            Err(SiteHttpError::InvalidUrl(format!(
                "Unexpected fetch URL: {}",
                req.url
            )))
        }
    })
}

fn assert_no_cache_headers(response: &Resp) {
    assert_eq!(
        response.header("cache-control").as_deref(),
        Some("private, no-store")
    );
    assert_eq!(response.header("pragma").as_deref(), Some("no-cache"));
    assert_eq!(response.header("expires").as_deref(), Some("0"));
}

fn decode_relay_sources(body: &Value) -> HashMap<String, String> {
    body["sources"]
        .as_array()
        .expect("sources array")
        .iter()
        .map(|source| {
            (
                source["quality"].as_str().unwrap_or("").to_owned(),
                source["relay_url"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect()
}

#[tokio::test]
async fn playback_resolve_filters_qualities_and_keeps_auth_private() {
    let (state, _dir) = make_state("playback-resolve").await;
    let page_defs = json!([
        {"format": "mp4", "videoUrl": "//ev.phncdn.com/720.mp4", "quality": "720"},
        {"format": "hls", "videoUrl": "https://ev.phprcdn.com/master.m3u8", "quality": "2160"},
        {"format": "mp4", "videoUrl": "https://ev.phprcdn.com/blocked.m3u8", "quality": "2160"},
        {"remote": true, "videoUrl": "/media.json"},
    ]);
    let remote_defs = json!([
        {"format": "mp4", "videoUrl": "https://ev.phprcdn.com/1080.mp4", "quality": "1080p"},
        {"format": "mp4", "videoUrl": "https://ev.phprcdn.com/duplicate.mp4", "quality": "1080"},
        {"format": "mp4", "videoUrl": "https://foreign.example/private.mp4", "quality": "2160"},
    ]);
    state.set_parser_transport(Some(ph_playback_transport(page_defs, Some(remote_defs))));
    patch_settings(
        &state,
        json!({
            "ph_cookie": "sess=fixture-only",
            "schedule_enabled": false,
        }),
    )
    .await;
    state
        .repo
        .upsert_video(
            "fixture",
            &VideoUpsert::new("fixture")
                .with_title("Fixture")
                .with_video_page_url("https://foreign.example/nope"),
        )
        .await
        .expect("upsert video");
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let path = format!("{base}/api/videos/fixture/playback");
    assert_eq!(get(&client, &path, &[]).await.status, 401);
    let cookie = login(&client, base).await;
    let headers = cookie_headers(&cookie);
    let unknown = get(
        &client,
        &format!("{base}/api/videos/unknown/playback"),
        &headers,
    )
    .await;
    assert_eq!(unknown.status, 404);
    assert_eq!(unknown.json()["detail"], json!("视频记录不存在"));

    let reply = get(&client, &path, &headers).await;
    assert_eq!(reply.status, 200, "{}", reply.text());
    assert_no_cache_headers(&reply);
    let body = reply.json();
    assert_eq!(body["format"], json!("mp4"));
    let qualities: Vec<String> = body["sources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|source| source["quality"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(qualities, vec!["1080p".to_owned(), "720p".to_owned()]);
    assert!(!reply.text().contains("https://"));
    assert!(!reply.text().contains("sess=fixture-only"));
    let sources = decode_relay_sources(&body);
    let first_relay = sources.get("1080p").expect("1080p relay");
    assert!(first_relay.starts_with("/api/videos/fixture/playback/"));
    let parts: Vec<&str> = first_relay.split('/').collect();
    let ticket = parts[5];
    let index = parts[6];
    let wrong_viewkey = get(
        &client,
        &format!("{base}/api/videos/other/playback/{ticket}/{index}"),
        &headers,
    )
    .await;
    assert_eq!(wrong_viewkey.status, 410);
    let out_of_range = get(
        &client,
        &format!("{base}/api/videos/fixture/playback/{ticket}/{index}9"),
        &headers,
    )
    .await;
    assert_eq!(out_of_range.status, 404);
    assert_eq!(out_of_range.json()["detail"], json!("没有找到该画质"));

    // Only untrusted sources -> 502.
    let foreign_page = json!([
        {"format": "mp4", "videoUrl": "https://foreign.example/private.mp4", "quality": "720"},
    ]);
    state.set_parser_transport(Some(ph_playback_transport(foreign_page, None)));
    let rejected = get(&client, &path, &headers).await;
    assert_eq!(rejected.status, 502);
}

#[tokio::test]
async fn playback_mp4_relay_range_redirects_ttl_and_pooling() {
    let (state, _dir) = make_state("playback-mp4").await;
    let clock = Arc::new(Mutex::new(0.0_f64));
    let clock_clone = clock.clone();
    state
        .playback
        .set_clock(Arc::new(move || *clock_clone.lock().unwrap()));
    let (_upstream, media_state, origin) = spawn_media_fixture().await;
    let origin_prefix = format!("{origin}/");
    state.playback.set_media_url_matcher(Arc::new(move |url| {
        url.starts_with(&origin_prefix) || is_playback_media_url(url)
    }));
    let page_defs = json!([
        {"format": "mp4", "videoUrl": format!("{origin}/redirect"), "quality": "1080"},
        {"format": "mp4", "videoUrl": format!("{origin}/unavailable"), "quality": "720"},
        {"format": "mp4", "videoUrl": format!("{origin}/badrange"), "quality": "360"},
        {"format": "mp4", "videoUrl": format!("{origin}/badtype"), "quality": "240"},
        {"format": "mp4", "videoUrl": format!("{origin}/evil-redirect"), "quality": "480"},
    ]);
    state.set_parser_transport(Some(ph_playback_transport(page_defs, None)));
    patch_settings(
        &state,
        json!({
            "ph_cookie": "sess=fixture-only",
            "schedule_enabled": false,
        }),
    )
    .await;
    state
        .repo
        .upsert_video(
            "fixture",
            &VideoUpsert::new("fixture")
                .with_title("Fixture")
                .with_video_page_url("https://foreign.example/nope"),
        )
        .await
        .expect("upsert video");
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let cookie = login(&client, base).await;
    let headers = cookie_headers(&cookie);
    let reply = get(
        &client,
        &format!("{base}/api/videos/fixture/playback"),
        &headers,
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.text());
    assert_no_cache_headers(&reply);
    let body = reply.json();
    assert_eq!(body["format"], json!("mp4"));
    let sources = decode_relay_sources(&body);
    let hi = sources.get("1080p").expect("1080p").clone();
    let unavailable = sources.get("720p").expect("720p").clone();
    let bad_range = sources.get("360p").expect("360p").clone();
    let bad_type = sources.get("240p").expect("240p").clone();
    let evil = sources.get("480p").expect("480p").clone();
    let hi_url = format!("{base}{hi}");

    let invalid_range = get(
        &client,
        &hi_url,
        &[
            ("Cookie", cookie.clone()),
            ("Range", "bytes=2-0".to_owned()),
        ],
    )
    .await;
    assert_eq!(invalid_range.status, 400);
    assert_eq!(invalid_range.json()["detail"], json!("播放范围无效"));
    assert!(media_state.observed.lock().unwrap().is_empty());

    let ranged = get(
        &client,
        &hi_url,
        &[
            ("Cookie", cookie.clone()),
            ("Range", "bytes=20-39".to_owned()),
        ],
    )
    .await;
    assert_eq!(ranged.status, 206, "{}", ranged.text());
    let payload = media_state.payload.as_ref();
    assert_eq!(ranged.body, payload[20..=39]);
    assert_eq!(
        ranged.header("content-range").as_deref(),
        Some("bytes 20-39/300")
    );
    assert_eq!(ranged.header("content-type").as_deref(), Some("video/mp4"));
    assert_eq!(ranged.header("accept-ranges").as_deref(), Some("bytes"));
    assert!(ranged.header("set-cookie").is_none());
    assert_no_cache_headers(&ranged);
    {
        let observed = media_state.observed.lock().unwrap();
        assert_eq!(observed.len(), 2);
        assert_eq!(observed[0].path, "/redirect");
        assert_eq!(observed[1].path, "/sample.mp4");
        for entry in observed.iter() {
            assert_eq!(
                entry.referer.as_deref(),
                Some("https://www.pornhub.com/view_video.php?viewkey=fixture")
            );
            assert!(entry.cookie.is_none());
        }
        assert_eq!(observed[1].range.as_deref(), Some("bytes=20-39"));
    }
    assert_eq!(state.playback.pooled_client_count(), 1);
    let ranged_second = get(
        &client,
        &hi_url,
        &[
            ("Cookie", cookie.clone()),
            ("Range", "bytes=0-19".to_owned()),
        ],
    )
    .await;
    assert_eq!(ranged_second.status, 206);
    assert_eq!(ranged_second.body, payload[..=19]);
    assert_eq!(state.playback.pooled_client_count(), 1);

    let range_416 = get(
        &client,
        &hi_url,
        &[
            ("Cookie", cookie.clone()),
            ("Range", "bytes=300-".to_owned()),
        ],
    )
    .await;
    assert_eq!(range_416.status, 416);
    assert_eq!(
        range_416.header("content-range").as_deref(),
        Some("bytes */300")
    );
    assert_no_cache_headers(&range_416);

    let unavailable_resp = get(&client, &format!("{base}{unavailable}"), &headers).await;
    assert_eq!(unavailable_resp.status, 410);
    assert_eq!(
        unavailable_resp.json()["detail"],
        json!("视频源拒绝了此地址，请重新获取")
    );

    let bad_range_resp = get(
        &client,
        &format!("{base}{bad_range}"),
        &[
            ("Cookie", cookie.clone()),
            ("Range", "bytes=20-23".to_owned()),
        ],
    )
    .await;
    assert_eq!(bad_range_resp.status, 502);
    assert_eq!(
        bad_range_resp.json()["detail"],
        json!("视频源返回了无效的播放范围")
    );

    let bad_type_resp = get(&client, &format!("{base}{bad_type}"), &headers).await;
    assert_eq!(bad_type_resp.status, 502);
    assert_eq!(
        bad_type_resp.json()["detail"],
        json!("视频源没有返回可播放的媒体数据")
    );

    let evil_resp = get(&client, &format!("{base}{evil}"), &headers).await;
    assert_eq!(evil_resp.status, 502);
    assert_eq!(
        evil_resp.json()["detail"],
        json!("源站返回了不受支持的播放地址")
    );

    let unknown_ticket = get(
        &client,
        &format!("{base}/api/videos/fixture/playback/unknown/0"),
        &headers,
    )
    .await;
    assert_eq!(unknown_ticket.status, 410);
    assert_eq!(
        unknown_ticket.json()["detail"],
        json!("播放地址已失效，请重新获取")
    );

    // Idle TTL expiry after 30 minutes without access.
    *clock.lock().unwrap() = 30.0 * 60.0 + 1.0;
    let expired = get(&client, &hi_url, &headers).await;
    assert_eq!(expired.status, 410);
    assert_eq!(
        expired.json()["detail"],
        json!("播放地址已失效，请重新获取")
    );

    state.playback.close().await;
    assert_eq!(state.playback.ticket_count(), 0);
    assert_eq!(state.playback.pooled_client_count(), 0);
}

#[tokio::test]
async fn playback_ticket_store_caps_sessions_and_prunes_in_background() {
    let (state, _dir) = make_state("playback-store").await;
    let clock = Arc::new(Mutex::new(1000.0_f64));
    let clock_clone = clock.clone();
    state
        .playback
        .set_clock(Arc::new(move || *clock_clone.lock().unwrap()));
    state.set_parser_transport(Some(ph_playback_transport(
        json!([
            {"format": "mp4", "videoUrl": "https://ev.phncdn.com/720.mp4", "quality": "720"},
        ]),
        None,
    )));
    patch_settings(&state, json!({"ph_cookie": "sess=store"})).await;
    state
        .repo
        .upsert_video(
            "fixture",
            &VideoUpsert::new("fixture")
                .with_title("Fixture")
                .with_video_page_url("https://www.pornhub.com/view_video.php?viewkey=fixture"),
        )
        .await
        .expect("upsert video");
    let settings = state.repo.get_settings().await.expect("settings");
    let record = state
        .repo
        .get_video("fixture")
        .await
        .expect("get video")
        .expect("video exists");
    for _ in 0..34 {
        let resolved = state
            .playback
            .resolve(&record, &settings)
            .await
            .expect("resolve");
        assert_eq!(resolved["format"], json!("mp4"));
    }
    assert_eq!(state.playback.ticket_count(), 32);

    *clock.lock().unwrap() = 1000.0 + 30.0 * 60.0 + 1.0;
    state.playback.set_prune_interval(Duration::from_millis(10));
    state.playback.start();
    state.playback.start();
    for _ in 0..50 {
        if state.playback.ticket_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(state.playback.ticket_count(), 0);
    state.playback.close().await;
}

#[tokio::test]
async fn playback_xhamster_hls_rewrites_playlist_and_relays_segments() {
    let (state, _dir) = make_state("playback-hls").await;
    let (_upstream, media_state, origin) = spawn_media_fixture().await;
    let origin_prefix = format!("{origin}/");
    let upgraded_prefix = origin_prefix.replacen("http://", "https://", 1);
    state.playback.set_media_url_matcher(Arc::new(move |url| {
        url.starts_with(&origin_prefix)
            || url.starts_with(&upgraded_prefix)
            || is_playback_media_url(url)
    }));
    let xh_page_url = "https://xhamster.com/videos/sample-clip-xhOwQIZ";
    let master_url = format!("{origin}/hls/master.m3u8");
    let dead_mp4_url = format!("{origin}/hls/dead-720p.mp4");
    let page_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {"id": 1, "idHashSlug": "xhOwQIZ", "title": "XH HLS Fixture"},
            "xplayerSettings": {
                "sources": {
                    "hls": {"h264": {"url": master_url}},
                    "standard": {"h264": [{"quality": "720p", "url": dead_mp4_url}]},
                },
            },
        })
    );
    let master_m3u8 = "#EXTM3U\n\
        #EXT-X-STREAM-INF:BANDWIDTH=12000000,RESOLUTION=3840x2160,CODECS=\"mp4a.40.2,avc1.4d4015\"\n\
        2160p.m3u8\n\
        #EXT-X-STREAM-INF:BANDWIDTH=3000000,RESOLUTION=1280x720,CODECS=\"mp4a.40.2,avc1.4d4015\"\n\
        720p.m3u8\n\
        #EXT-X-STREAM-INF:BANDWIDTH=1000000,RESOLUTION=640x360,CODECS=\"mp4a.40.2,avc1.4d4015\"\n\
        evil.m3u8\n";
    state.set_parser_transport(Some(xh_playback_transport(
        xh_page_url.to_owned(),
        master_url,
        page_html,
        master_m3u8.to_owned(),
    )));
    patch_settings(
        &state,
        json!({
            "xh_cookie": "UID=42; _id=xh-secret",
            "schedule_enabled": false,
        }),
    )
    .await;
    state
        .repo
        .upsert_video(
            "xhOwQIZ",
            &VideoUpsert::new("xhOwQIZ")
                .with_site("xhamster")
                .with_title("XH HLS Fixture")
                .with_video_page_url(xh_page_url),
        )
        .await
        .expect("upsert video");
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let cookie = login(&client, base).await;
    let headers = cookie_headers(&cookie);
    let reply = get(
        &client,
        &format!("{base}/api/videos/xhOwQIZ/playback"),
        &headers,
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.text());
    let body = reply.json();
    assert_eq!(body["format"], json!("hls"));
    let qualities: Vec<String> = body["sources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|source| source["quality"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        qualities,
        vec!["2160p".to_owned(), "720p".to_owned(), "360p".to_owned()]
    );
    assert!(!reply.text().contains("http://"));
    assert!(!reply.text().contains("https://"));
    assert!(!reply.text().contains("xh-secret"));
    let sources = decode_relay_sources(&body);
    let playlist_url = format!("{base}{}", sources.get("2160p").expect("2160p relay"));
    assert!(playlist_url.ends_with("/0/playlist.m3u8"));

    let playlist = get(&client, &playlist_url, &headers).await;
    assert_eq!(playlist.status, 200, "{}", playlist.text());
    assert!(
        playlist
            .header("content-type")
            .unwrap_or_default()
            .contains("application/vnd.apple.mpegurl")
    );
    assert_no_cache_headers(&playlist);
    let playlist_text = playlist.text();
    assert!(!playlist_text.contains("http://"));
    assert!(!playlist_text.contains("https://"));
    assert!(playlist_text.contains("#EXT-X-MAP:URI=\"seg/0\""));
    assert!(playlist_text.contains("#EXT-X-KEY:METHOD=AES-128,URI=\"seg/1\""));
    assert!(playlist_text.contains("\nseg/2\n"));
    assert!(playlist_text.contains("\nseg/3\n"));

    let segment_base = playlist_url
        .strip_suffix("/playlist.m3u8")
        .expect("playlist suffix")
        .to_owned();
    let init_resp = get(&client, &format!("{segment_base}/seg/0"), &headers).await;
    assert_eq!(init_resp.status, 200, "{}", init_resp.text());
    assert_eq!(init_resp.body, *media_state.init_bytes);
    assert_eq!(
        init_resp.header("content-type").as_deref(),
        Some("video/mp4")
    );
    assert!(init_resp.header("set-cookie").is_none());
    assert_no_cache_headers(&init_resp);

    let key_resp = get(&client, &format!("{segment_base}/seg/1"), &headers).await;
    assert_eq!(key_resp.status, 200);
    assert_eq!(key_resp.body, *media_state.key_bytes);

    let seg1_bytes = media_state.seg1_bytes.as_ref();
    let seg1_resp = get(
        &client,
        &format!("{segment_base}/seg/2"),
        &[
            ("Cookie", cookie.clone()),
            ("Range", "bytes=0-15".to_owned()),
        ],
    )
    .await;
    assert_eq!(seg1_resp.status, 206, "{}", seg1_resp.text());
    assert_eq!(seg1_resp.body, seg1_bytes[..16]);
    assert_eq!(
        seg1_resp.header("content-type").as_deref(),
        Some("video/mp2t")
    );
    assert_eq!(
        seg1_resp.header("content-range"),
        Some(format!("bytes 0-15/{}", seg1_bytes.len()))
    );
    assert_no_cache_headers(&seg1_resp);

    let seg2_resp = get(&client, &format!("{segment_base}/seg/3"), &headers).await;
    assert_eq!(seg2_resp.status, 200);
    assert_eq!(seg2_resp.body, *media_state.seg2_bytes);
    assert_eq!(
        seg2_resp.header("content-type").as_deref(),
        Some("video/mp2t")
    );

    let missing_seg = get(&client, &format!("{segment_base}/seg/99"), &headers).await;
    assert_eq!(missing_seg.status, 404);
    assert_eq!(missing_seg.json()["detail"], json!("没有找到该播放分片"));

    let wrong_viewkey = get(
        &client,
        &playlist_url.replace("/xhOwQIZ/", "/other/"),
        &headers,
    )
    .await;
    assert_eq!(wrong_viewkey.status, 410);

    let evil_playlist_url = sources.get("360p").expect("360p relay");
    let evil_playlist = get(&client, &format!("{base}{evil_playlist_url}"), &headers).await;
    assert_eq!(evil_playlist.status, 502);
    assert_eq!(
        evil_playlist.json()["detail"],
        json!("源站返回了不受支持的播放分片地址")
    );

    // Direct stream route on HLS also returns the rewritten playlist.
    let direct_stream = get(
        &client,
        &playlist_url
            .strip_suffix("/playlist.m3u8")
            .map(|value| value.to_owned())
            .unwrap(),
        &headers,
    )
    .await;
    assert_eq!(direct_stream.status, 200);
    assert!(
        direct_stream
            .header("content-type")
            .unwrap_or_default()
            .contains("application/vnd.apple.mpegurl")
    );

    assert_eq!(get(&client, &playlist_url, &[]).await.status, 401);

    let observed = media_state.observed.lock().unwrap();
    assert!(!observed.is_empty());
    for entry in observed.iter() {
        assert_eq!(entry.referer.as_deref(), Some(xh_page_url));
        assert!(entry.cookie.is_none());
    }
}
