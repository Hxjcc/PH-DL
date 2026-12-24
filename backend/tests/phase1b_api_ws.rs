use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get as axum_get;
use futures_util::StreamExt;
use phdl_backend::auth::AuthManager;
use phdl_backend::build_router;
use phdl_backend::config::{EnvSettings, REDACTED_PLACEHOLDER};
use phdl_backend::db::Database;
use phdl_backend::db::repo::{JobItemInput, Repository, TargetUpsert, VideoUpsert, utc_now_iso};
use phdl_backend::events::EventBus;
use phdl_backend::loop_monitor::EventLoopMonitor;
use phdl_backend::services::avatar_cache::{
    AvatarCacheService, AvatarFetcher, avatar_cache_version, find_cached_target_avatar,
};
use phdl_backend::state::AppState;
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue as WsHeaderValue;

static COUNTER: AtomicU64 = AtomicU64::new(0);

const PASSWORD: &str = "correct-horse-battery-staple";

fn temp_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "phdl-phase1b-{label}-{}-{nanos}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn tiny_png() -> Vec<u8> {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD
        .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==")
        .expect("decode tiny png")
}

fn tiny_jpg() -> Vec<u8> {
    b"\xff\xd8\xff\xe0\x00\x10JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00\xff\xd9".to_vec()
}

async fn make_state(label: &str, avatars: Option<AvatarCacheService>) -> (AppState, PathBuf) {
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
        avatars.unwrap_or_default(),
    );
    (state, dir)
}

struct TestServer {
    base_url: String,
    port: u16,
    handle: JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl TestServer {
    fn ws_url(&self) -> String {
        format!("ws://127.0.0.1:{}/api/ws", self.port)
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
        port,
        handle,
    }
}

async fn spawn_router(app: Router) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind router");
    let port = listener.local_addr().expect("router addr").port();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://127.0.0.1:{port}"), handle)
}

fn http_client() -> wreq::Client {
    wreq::Client::builder()
        .no_proxy()
        .redirect(wreq::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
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

async fn put_json(
    client: &wreq::Client,
    url: &str,
    headers: &[(&str, String)],
    body: &Value,
) -> Resp {
    request(client, wreq::Method::PUT, url, headers, Some(body)).await
}

async fn patch_json(
    client: &wreq::Client,
    url: &str,
    headers: &[(&str, String)],
    body: &Value,
) -> Resp {
    request(client, wreq::Method::PATCH, url, headers, Some(body)).await
}

async fn delete(client: &wreq::Client, url: &str, headers: &[(&str, String)]) -> Resp {
    request(client, wreq::Method::DELETE, url, headers, None).await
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

async fn login(client: &wreq::Client, base_url: &str) -> (String, String) {
    let response = post_json(
        client,
        &format!("{base_url}/api/auth/login"),
        &[("Origin", base_url.to_owned())],
        &json!({"password": PASSWORD}),
    )
    .await;
    assert_eq!(response.status, 200, "login failed: {}", response.text());
    let set_cookie = response
        .header("set-cookie")
        .expect("login sets session cookie");
    let cookie_pair = set_cookie
        .split(';')
        .next()
        .expect("cookie pair")
        .trim()
        .to_owned();
    let token = cookie_pair
        .split_once('=')
        .expect("cookie key=value")
        .1
        .to_owned();
    (cookie_pair, token)
}

fn collect_events(queue: &phdl_backend::events::SubscriberQueue) -> Vec<Value> {
    let mut events = Vec::new();
    while let Some(event) = queue.try_pop() {
        events.push(event);
    }
    events
}

type WsClient = WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect_ws(
    url: &str,
    origin: Option<&str>,
    cookie: Option<&str>,
) -> Result<WsClient, tokio_tungstenite::tungstenite::Error> {
    let mut request = url.into_client_request().expect("build websocket request");
    if let Some(origin) = origin {
        request.headers_mut().insert(
            "Origin",
            WsHeaderValue::from_str(origin).expect("origin header"),
        );
    }
    if let Some(cookie) = cookie {
        request.headers_mut().insert(
            "Cookie",
            WsHeaderValue::from_str(cookie).expect("cookie header"),
        );
    }
    tokio_tungstenite::connect_async(request)
        .await
        .map(|(stream, _response)| stream)
}

#[derive(Debug)]
enum WsEvent {
    Json(Value),
    Close(Option<(u16, String)>),
    Closed,
}

async fn ws_next(ws: &mut WsClient, timeout: Duration) -> WsEvent {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let frame = tokio::time::timeout(remaining, ws.next())
            .await
            .expect("websocket read timed out");
        match frame {
            None => return WsEvent::Closed,
            Some(Err(_)) => return WsEvent::Closed,
            Some(Ok(WsMessage::Text(text))) => {
                let value: Value =
                    serde_json::from_str(text.as_str()).expect("websocket JSON message");
                return WsEvent::Json(value);
            }
            Some(Ok(WsMessage::Close(frame))) => {
                return WsEvent::Close(
                    frame.map(|frame| (u16::from(frame.code), frame.reason.to_string())),
                );
            }
            Some(Ok(WsMessage::Binary(_))) => continue,
            Some(Ok(WsMessage::Ping(_))) => continue,
            Some(Ok(WsMessage::Pong(_))) => continue,
            Some(Ok(WsMessage::Frame(_))) => continue,
        }
    }
}

async fn ws_next_json(ws: &mut WsClient, timeout: Duration) -> Value {
    match ws_next(ws, timeout).await {
        WsEvent::Json(value) => value,
        other => panic!("expected JSON websocket event, got {other:?}"),
    }
}

async fn ws_next_type(ws: &mut WsClient, event_type: &str, timeout: Duration) -> Value {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        match ws_next(ws, remaining).await {
            WsEvent::Json(value) if value["type"] == json!(event_type) => return value,
            WsEvent::Json(_) => continue,
            other => panic!("expected {event_type}, got {other:?}"),
        }
    }
}

async fn cleanup(state: AppState, dir: PathBuf) {
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn auth_flow_login_me_bearer_origin_logout_and_ws_revocation() {
    let (state, dir) = make_state("auth", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;

    let me = get(&client, &format!("{base}/api/auth/me"), &[]).await;
    assert_eq!(me.status, 200);
    assert_eq!(me.json(), json!({"authenticated": false}));

    let overview = get(&client, &format!("{base}/api/overview"), &[]).await;
    assert_eq!(overview.status, 401);
    assert_eq!(overview.json()["detail"], json!("未登录或会话已过期"));

    let wrong = post_json(
        &client,
        &format!("{base}/api/auth/login"),
        &[],
        &json!({"password": "wrong-password"}),
    )
    .await;
    assert_eq!(wrong.status, 401);
    assert_eq!(wrong.json()["detail"], json!("密码错误"));

    let bad_origin = post_json(
        &client,
        &format!("{base}/api/auth/login"),
        &[("Origin", "https://evil.example".to_owned())],
        &json!({"password": PASSWORD}),
    )
    .await;
    assert_eq!(bad_origin.status, 403);
    assert_eq!(bad_origin.json()["detail"], json!("请求来源不受信任"));
    let bad_origin_targets = post_json(
        &client,
        &format!("{base}/api/targets"),
        &[("Origin", "https://evil.example".to_owned())],
        &json!({"username": "alice"}),
    )
    .await;
    assert_eq!(bad_origin_targets.status, 403);

    let login_response = post_json(
        &client,
        &format!("{base}/api/auth/login"),
        &[("Origin", base.clone())],
        &json!({"password": PASSWORD}),
    )
    .await;
    assert_eq!(login_response.status, 200);
    assert_eq!(login_response.json(), json!({"authenticated": true}));
    let set_cookie = login_response.header("set-cookie").expect("set-cookie");
    assert!(set_cookie.contains("phdl_session="));
    assert!(set_cookie.contains("HttpOnly"));
    assert!(set_cookie.contains("SameSite=Lax"));
    assert!(set_cookie.contains("Path=/"));
    assert!(set_cookie.contains("Max-Age=604800"));
    let cookie = set_cookie.split(';').next().unwrap().trim().to_owned();
    let token = cookie.split_once('=').unwrap().1.to_owned();

    let me_cookie = get(
        &client,
        &format!("{base}/api/auth/me"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(me_cookie.json(), json!({"authenticated": true}));
    let me_bearer = get(
        &client,
        &format!("{base}/api/auth/me"),
        &[("Authorization", format!("Bearer {token}"))],
    )
    .await;
    assert_eq!(me_bearer.json(), json!({"authenticated": true}));

    let overview_cookie = get(
        &client,
        &format!("{base}/api/overview"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(overview_cookie.status, 200);

    let mut ws = connect_ws(&server.ws_url(), Some(base), Some(&cookie))
        .await
        .expect("connect authenticated websocket");
    let snapshot = ws_next_json(&mut ws, Duration::from_secs(2)).await;
    assert_eq!(snapshot["type"], json!("snapshot"));

    let logout = post_json(
        &client,
        &format!("{base}/api/auth/logout"),
        &cookie_and_origin(&cookie, base),
        &json!({}),
    )
    .await;
    assert_eq!(logout.status, 200);
    assert_eq!(logout.json(), json!({"authenticated": false}));
    let delete_cookie = logout.header("set-cookie").expect("delete cookie");
    assert!(delete_cookie.contains("phdl_session="));
    assert!(delete_cookie.contains("Max-Age=0"));

    match ws_next(&mut ws, Duration::from_secs(3)).await {
        WsEvent::Close(Some((code, reason))) => {
            assert_eq!(code, 4401);
            assert_eq!(reason, "Session invalidated");
        }
        other => panic!("expected 4401 close frame, got {other:?}"),
    }

    let me_after = get(
        &client,
        &format!("{base}/api/auth/me"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(me_after.json(), json!({"authenticated": false}));
    let overview_after = get(
        &client,
        &format!("{base}/api/overview"),
        &[("Authorization", format!("Bearer {token}"))],
    )
    .await;
    assert_eq!(overview_after.status, 401);

    // Unauthenticated logout must not revoke a valid session or bump the generation.
    let (cookie2, token2) = login(&client, base).await;
    let generation_before = state.auth.generation();
    let unauth_logout = post_json(
        &client,
        &format!("{base}/api/auth/logout"),
        &[("Origin", base.clone())],
        &json!({}),
    )
    .await;
    assert_eq!(unauth_logout.status, 200);
    assert_eq!(state.auth.generation(), generation_before);
    let still_valid = get(
        &client,
        &format!("{base}/api/auth/me"),
        &[("Authorization", format!("Bearer {token2}"))],
    )
    .await;
    assert_eq!(still_valid.json(), json!({"authenticated": true}));
    let _ = cookie2;

    cleanup(state, dir).await;
}

#[tokio::test]
async fn target_and_initial_baseline_job_are_atomic() {
    let (state, dir) = make_state("target-atomic", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    state
        .db
        .execute(
            "CREATE TRIGGER fail_baseline_job_insert BEFORE INSERT ON jobs \
             WHEN NEW.kind = 'baseline_sync' \
             BEGIN SELECT RAISE(ABORT, 'injected baseline job insert failure'); END",
            (),
        )
        .await
        .unwrap();

    let failed = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({
            "username": "atomic-target",
            "target_type": "model",
            "enabled": true,
            "init_baseline": true,
            "baseline_pages": "2",
        }),
    )
    .await;
    assert_eq!(failed.status, 500, "body: {}", failed.text());
    assert_eq!(failed.json()["detail"], json!("内部服务器错误"));
    let target_count = state
        .db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM targets WHERE username = ?",
            ("atomic-target",),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(target_count["cnt"], json!(0));
    let pending_count = state
        .db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM targets WHERE baseline_pending = 1",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending_count["cnt"], json!(0));
    let baseline_job_count = state
        .db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM jobs WHERE kind = 'baseline_sync'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(baseline_job_count["cnt"], json!(0));
    assert_eq!(state.runtime.queued_count(), 0);

    let batch_failed = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({
            "items": [
                {"username": "atomic-batch-a", "target_type": "model"},
                {"username": "atomic-batch-b", "target_type": "model"},
            ],
            "init_baseline": true,
            "baseline_pages": "1",
        }),
    )
    .await;
    assert_eq!(batch_failed.status, 500);
    let batch_target_count = state
        .db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM targets WHERE username LIKE 'atomic-batch-%'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batch_target_count["cnt"], json!(0));
    assert_eq!(state.runtime.queued_count(), 0);

    state
        .db
        .execute("DROP TRIGGER fail_baseline_job_insert", ())
        .await
        .unwrap();
    let created = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({
            "username": "atomic-target",
            "target_type": "model",
            "enabled": true,
            "init_baseline": true,
            "baseline_pages": "2",
        }),
    )
    .await;
    assert_eq!(created.status, 200, "body: {}", created.text());
    let body = created.json();
    let target_id = body["target"]["id"].as_i64().expect("target id");
    assert_eq!(body["target"]["username"], json!("atomic-target"));
    assert_eq!(body["target"]["baseline_pending"], json!(true));
    assert_eq!(body["baseline_job"]["kind"], json!("baseline_sync"));
    assert_eq!(body["baseline_job"]["status"], json!("queued"));
    assert_eq!(body["baseline_job"]["trigger"], json!("manual"));
    assert_eq!(
        body["baseline_job"]["params"]["target_id"],
        json!(target_id)
    );
    assert_eq!(body["baseline_job"]["params"]["pages"], json!("2"));
    assert_eq!(
        body["baseline_job"]["label"],
        json!("初始化基线: atomic-target (model)")
    );
    let job_id = body["baseline_job"]["id"].as_i64().expect("job id");
    let stored_job = state
        .repo
        .get_job(job_id)
        .await
        .unwrap()
        .expect("stored baseline job");
    assert_eq!(stored_job["status"], json!("queued"));
    let stored_target = state
        .repo
        .get_target(target_id)
        .await
        .unwrap()
        .expect("stored target");
    assert_eq!(stored_target["baseline_pending"], json!(true));
    assert!(state.runtime.queued_count() >= 1);

    cleanup(state, dir).await;
}

#[tokio::test]
async fn batch_create_deduplicates_canonical_identities_and_baseline_jobs() {
    let (state, dir) = make_state("batch-dedup", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let queue = state.events.subscribe();
    let batch = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({
            "items": [
                {"username": "example", "target_type": "model", "preferred_quality": "1080p", "display_name": "First Label"},
                {"username": "Example", "target_type": "pornstar", "preferred_quality": "720p", "display_name": "Second Label"},
                {"username": "EXAMPLE", "target_type": "model"},
                {"site": "xhamster", "username": "xhname", "target_type": "creator"},
                {"site": "xhamster", "username": "XHName", "target_type": "pornstar"},
                {"site": "xhamster", "username": "fav-one", "target_type": "favorites"},
                {"site": "xhamster", "username": "fav-two", "target_type": "favorites"}
            ],
            "init_baseline": true,
            "baseline_pages": "1"
        }),
    )
    .await;
    assert_eq!(batch.status, 200, "body: {}", batch.text());
    let body = batch.json();
    // Three canonical identities: example/model, xhname/creator, xHamster favorites.
    assert_eq!(body["created_count"], json!(3));
    assert_eq!(body["existing_count"], json!(0));
    assert_eq!(body["queued_baseline_count"], json!(3));
    assert_eq!(body["reused_baseline_count"], json!(0));
    assert_eq!(body["targets"].as_array().unwrap().len(), 3);
    assert_eq!(body["baseline_jobs"].as_array().unwrap().len(), 3);

    let target_count = state
        .db
        .fetch_one("SELECT COUNT(*) AS cnt FROM targets", ())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(target_count["cnt"], json!(3));
    let job_count = state
        .db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM jobs WHERE kind = 'baseline_sync'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job_count["cnt"], json!(3));
    assert_eq!(state.runtime.queued_count(), 3);

    // First occurrence wins: explicit quality/display and its type are kept.
    let example = state
        .repo
        .get_target(
            body["targets"]
                .as_array()
                .unwrap()
                .iter()
                .find(|target| target["username"] == json!("example"))
                .unwrap()["id"]
                .as_i64()
                .unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(example["target_type"], json!("model"));
    assert_eq!(example["preferred_quality"], json!("1080p"));
    assert_eq!(example["display_name"], json!("First Label"));
    assert_eq!(example["enabled"], json!(true));

    let xh = state
        .repo
        .get_target(
            body["targets"]
                .as_array()
                .unwrap()
                .iter()
                .find(|target| target["username"] == json!("xhname"))
                .unwrap()["id"]
                .as_i64()
                .unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(xh["site"], json!("xhamster"));
    assert_eq!(xh["target_type"], json!("creator"));

    let favorites = state
        .repo
        .get_target(
            body["targets"]
                .as_array()
                .unwrap()
                .iter()
                .find(|target| target["target_type"] == json!("favorites"))
                .unwrap()["id"]
                .as_i64()
                .unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(favorites["site"], json!("xhamster"));
    assert_eq!(favorites["username"], json!("_currentUser_"));

    let events = collect_events(&queue);
    assert!(
        events
            .iter()
            .any(|event| event["type"] == json!("targets_changed"))
    );
    assert!(
        events
            .iter()
            .any(|event| event["type"] == json!("overview_changed"))
    );

    cleanup(state, dir).await;
}

#[tokio::test]
async fn batch_create_import_preserves_existing_preferences_and_reuses_baseline() {
    let (state, dir) = make_state("batch-merge", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let existing = state
        .repo
        .upsert_target(
            &TargetUpsert::new("paused")
                .with_target_type("model")
                .with_enabled(false)
                .with_preferred_quality("720p")
                .with_display_name("Paused Label")
                .with_avatar_url("https://img.example/paused.jpg"),
        )
        .await
        .unwrap();
    let existing_id = existing["id"].as_i64().unwrap();

    // Importing an existing paused target without explicit fields keeps its
    // enabled state, quality and profile untouched.
    let first = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({
            "items": [{"username": "PAUSED", "target_type": "pornstar"}],
        }),
    )
    .await;
    assert_eq!(first.status, 200, "body: {}", first.text());
    let first_body = first.json();
    assert_eq!(first_body["created_count"], json!(0));
    assert_eq!(first_body["existing_count"], json!(1));
    assert_eq!(first_body["queued_baseline_count"], json!(0));
    assert_eq!(first_body["reused_baseline_count"], json!(0));
    assert_eq!(first_body["targets"], json!([]));
    assert_eq!(first_body["baseline_jobs"], json!([]));
    let row = state.repo.get_target(existing_id).await.unwrap().unwrap();
    assert_eq!(row["enabled"], json!(false));
    assert_eq!(row["preferred_quality"], json!("720p"));
    assert_eq!(row["display_name"], json!("Paused Label"));
    assert_eq!(row["avatar_url"], json!("https://img.example/paused.jpg"));
    let job_count = state
        .db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM jobs WHERE kind = 'baseline_sync'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job_count["cnt"], json!(0));

    // With init_baseline, an existing target without an active baseline job
    // queues exactly one job without enabling the target.
    let second = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({
            "items": [{"username": "paused", "target_type": "model"}],
            "init_baseline": true,
            "baseline_pages": "1"
        }),
    )
    .await;
    assert_eq!(second.status, 200, "body: {}", second.text());
    let second_body = second.json();
    assert_eq!(second_body["created_count"], json!(0));
    assert_eq!(second_body["existing_count"], json!(1));
    assert_eq!(second_body["queued_baseline_count"], json!(1));
    assert_eq!(second_body["reused_baseline_count"], json!(0));
    assert_eq!(second_body["baseline_jobs"].as_array().unwrap().len(), 1);
    let job_id = second_body["baseline_jobs"][0]["id"].as_i64().unwrap();
    assert_eq!(state.runtime.queued_count(), 1);
    let row = state.repo.get_target(existing_id).await.unwrap().unwrap();
    assert_eq!(row["enabled"], json!(false));
    assert_eq!(row["preferred_quality"], json!("720p"));

    // Repeated import with an active queued baseline job reuses it.
    let third = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({
            "items": [{"username": "paused", "target_type": "model"}],
            "init_baseline": true,
            "baseline_pages": "1"
        }),
    )
    .await;
    assert_eq!(third.status, 200, "body: {}", third.text());
    let third_body = third.json();
    assert_eq!(third_body["queued_baseline_count"], json!(0));
    assert_eq!(third_body["reused_baseline_count"], json!(1));
    assert_eq!(third_body["baseline_jobs"], json!([]));
    assert_eq!(state.runtime.queued_count(), 1);

    // A running baseline job is also reused, without re-registering it.
    state
        .db
        .execute("UPDATE jobs SET status = 'running' WHERE id = ?", (job_id,))
        .await
        .unwrap();
    let fourth = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({
            "items": [{"username": "paused", "target_type": "model"}],
            "init_baseline": true,
            "baseline_pages": "1"
        }),
    )
    .await;
    assert_eq!(fourth.status, 200, "body: {}", fourth.text());
    let fourth_body = fourth.json();
    assert_eq!(fourth_body["queued_baseline_count"], json!(0));
    assert_eq!(fourth_body["reused_baseline_count"], json!(1));
    assert_eq!(state.runtime.queued_count(), 1);

    // Explicit non-empty fields update the existing target; empty fields still
    // must not clear anything.
    let fifth = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({
            "items": [{
                "username": "paused",
                "target_type": "model",
                "preferred_quality": "1080p",
                "display_name": "Updated Label",
                "avatar_url": "https://img.example/new.jpg"
            }],
        }),
    )
    .await;
    assert_eq!(fifth.status, 200, "body: {}", fifth.text());
    let fifth_body = fifth.json();
    assert_eq!(fifth_body["created_count"], json!(0));
    assert_eq!(fifth_body["existing_count"], json!(1));
    let row = state.repo.get_target(existing_id).await.unwrap().unwrap();
    assert_eq!(row["enabled"], json!(false));
    assert_eq!(row["preferred_quality"], json!("1080p"));
    assert_eq!(row["display_name"], json!("Updated Label"));
    assert_eq!(row["avatar_url"], json!("https://img.example/new.jpg"));

    let sixth = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({
            "items": [{
                "username": "paused",
                "target_type": "model",
                "preferred_quality": "",
                "display_name": "",
                "avatar_url": ""
            }],
            "init_baseline": true,
            "baseline_pages": "1"
        }),
    )
    .await;
    assert_eq!(sixth.status, 200, "body: {}", sixth.text());
    let sixth_body = sixth.json();
    assert_eq!(sixth_body["queued_baseline_count"], json!(0));
    assert_eq!(sixth_body["reused_baseline_count"], json!(1));
    let row = state.repo.get_target(existing_id).await.unwrap().unwrap();
    assert_eq!(row["preferred_quality"], json!("1080p"));
    assert_eq!(row["display_name"], json!("Updated Label"));
    assert_eq!(row["avatar_url"], json!("https://img.example/new.jpg"));

    // Once the previous baseline job is terminal, a new import queues another.
    state
        .db
        .execute(
            "UPDATE jobs SET status = 'completed' WHERE id = ?",
            (job_id,),
        )
        .await
        .unwrap();
    let seventh = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({
            "items": [{"username": "paused", "target_type": "model"}],
            "init_baseline": true,
            "baseline_pages": "1"
        }),
    )
    .await;
    assert_eq!(seventh.status, 200, "body: {}", seventh.text());
    let seventh_body = seventh.json();
    assert_eq!(seventh_body["queued_baseline_count"], json!(1));
    assert_eq!(seventh_body["reused_baseline_count"], json!(0));
    assert_eq!(seventh_body["baseline_jobs"].as_array().unwrap().len(), 1);
    let job_count = state
        .db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM jobs WHERE kind = 'baseline_sync'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job_count["cnt"], json!(2));

    cleanup(state, dir).await;
}

#[tokio::test]
async fn video_delete_commit_failure_keeps_db_row_and_local_file() {
    let (state, dir) = make_state("video-delete-commit", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let downloads = state.env.downloads_dir();
    let clip_dir = downloads.join("guard");
    std::fs::create_dir_all(&clip_dir).unwrap();
    let clip = clip_dir.join("clip.mp4");
    std::fs::write(&clip, b"commit-guard-video").unwrap();
    state
        .repo
        .upsert_video(
            "v_commit_guard",
            &VideoUpsert::new("v_commit_guard")
                .with_site("pornhub")
                .with_title("Commit Guard")
                .with_uploader("guard")
                .with_target_type("model")
                .with_status("downloaded")
                .with_local_path(clip.to_string_lossy()),
        )
        .await
        .unwrap();

    state
        .db
        .execute(
            "CREATE TABLE fault_video_delete_guard (
                viewkey TEXT NOT NULL,
                FOREIGN KEY (viewkey) REFERENCES videos(viewkey) DEFERRABLE INITIALLY DEFERRED
            )",
            (),
        )
        .await
        .unwrap();
    state
        .db
        .execute(
            "INSERT INTO fault_video_delete_guard (viewkey) VALUES (?)",
            ("v_commit_guard",),
        )
        .await
        .unwrap();

    let failed = delete(
        &client,
        &format!("{base}/api/videos/v_commit_guard?delete_local_file=true"),
        &headers,
    )
    .await;
    assert_eq!(failed.status, 500, "body: {}", failed.text());
    assert_eq!(failed.json()["detail"], json!("内部服务器错误"));
    assert!(
        clip.exists(),
        "local file must remain intact when COMMIT fails"
    );
    assert!(
        state
            .repo
            .get_video("v_commit_guard")
            .await
            .unwrap()
            .is_some(),
        "video row must roll back when COMMIT fails"
    );

    state
        .db
        .execute("DROP TABLE fault_video_delete_guard", ())
        .await
        .unwrap();
    let deleted = delete(
        &client,
        &format!("{base}/api/videos/v_commit_guard?delete_local_file=true"),
        &headers,
    )
    .await;
    assert_eq!(deleted.status, 200, "body: {}", deleted.text());
    let deleted_json = deleted.json();
    assert_eq!(deleted_json["deleted"], json!(true));
    assert_eq!(deleted_json["deleted_local_file"], json!(true));
    assert!(deleted_json.get("file_errors").is_none());
    assert!(
        !clip.exists(),
        "local file should be removed after COMMIT succeeds"
    );
    assert!(
        !clip_dir.exists(),
        "empty download subdirectory should be cleaned"
    );
    assert!(
        state
            .repo
            .get_video("v_commit_guard")
            .await
            .unwrap()
            .is_none()
    );

    cleanup(state, dir).await;
}

#[tokio::test]
async fn auth_login_rate_limit_returns_429() {
    let (state, dir) = make_state("ratelimit", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;

    for attempt in 1..=10 {
        let response = post_json(
            &client,
            &format!("{base}/api/auth/login"),
            &[],
            &json!({"password": "wrong-password"}),
        )
        .await;
        assert_eq!(response.status, 401, "attempt {attempt}");
        assert_eq!(response.json()["detail"], json!("密码错误"));
    }
    let limited = post_json(
        &client,
        &format!("{base}/api/auth/login"),
        &[],
        &json!({"password": PASSWORD}),
    )
    .await;
    assert_eq!(limited.status, 429);
    assert_eq!(
        limited.json()["detail"],
        json!("登录尝试过于频繁，请 5 分钟后再试")
    );

    cleanup(state, dir).await;
}

#[tokio::test]
async fn settings_redaction_validation_avatar_logs_and_notify() {
    let (state, dir) = make_state("settings", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let initial = get(
        &client,
        &format!("{base}/api/settings"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(initial.status, 200);
    let initial_json = initial.json();
    assert_eq!(
        initial_json["cookie_status"],
        json!({"valid": null, "message": "未检测"})
    );
    assert_eq!(
        initial_json["xh_cookie_status"],
        json!({"valid": null, "message": "未检测"})
    );
    assert_eq!(initial_json["settings"]["has_cookie"], json!(false));

    let notify = post_json(
        &client,
        &format!("{base}/api/settings/notify/test"),
        &headers,
        &json!({}),
    )
    .await;
    assert_eq!(notify.status, 200);
    assert_eq!(
        notify.json(),
        json!({"ok": false, "message": "未配置 ServerChan SendKey"})
    );

    let valid_flags = "--buffer-size 16Mi --use-mmap false --bwlimit \"08:00,5M 20:00,off\" --drive-pacer-min-sleep=100ms";
    let put = put_json(
        &client,
        &format!("{base}/api/settings"),
        &headers,
        &json!({
            "ph_username": "tester",
            "ph_password": "real-password",
            "serverchan_send_key": "real-key",
            "serverchan_api_url": "https://sctapi.ftqq.com",
            "rclone_extra_flags": valid_flags,
            "schedule_time": "04:30",
        }),
    )
    .await;
    assert_eq!(put.status, 200, "body: {}", put.text());
    let settings = put.json()["settings"].clone();
    assert_eq!(settings["ph_password"], json!(REDACTED_PLACEHOLDER));
    assert_eq!(settings["serverchan_send_key"], json!(REDACTED_PLACEHOLDER));
    assert_eq!(settings["schedule_time"], json!("04:30"));
    assert_eq!(settings["rclone_extra_flags"], json!(valid_flags));
    let stored = state.repo.get_settings().await.unwrap();
    assert_eq!(stored.ph_password, "real-password");
    assert_eq!(stored.serverchan_send_key, "real-key");

    let bad_schedule = put_json(
        &client,
        &format!("{base}/api/settings"),
        &headers,
        &json!({"schedule_time": "25:99"}),
    )
    .await;
    assert_eq!(bad_schedule.status, 400);

    for invalid in [
        "--sftp-ssh=unsupported",
        "--unknown-option=true",
        "--buffer-size=soon",
        "--transfers 2 stray",
    ] {
        let rejected = put_json(
            &client,
            &format!("{base}/api/settings"),
            &headers,
            &json!({"rclone_extra_flags": invalid}),
        )
        .await;
        assert_eq!(rejected.status, 400, "invalid flags accepted: {invalid}");
        assert!(
            rejected.json()["detail"]
                .as_str()
                .unwrap_or("")
                .contains("rclone_extra_flags")
        );
    }
    let unchanged = get(
        &client,
        &format!("{base}/api/settings"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(
        unchanged["settings"]["rclone_extra_flags"],
        json!(valid_flags)
    );

    let preserved = put_json(
        &client,
        &format!("{base}/api/settings"),
        &headers,
        &json!({
            "ph_password": REDACTED_PLACEHOLDER,
            "serverchan_send_key": REDACTED_PLACEHOLDER,
            "proxy_url": REDACTED_PLACEHOLDER,
            "rclone_extra_flags": REDACTED_PLACEHOLDER,
            "max_concurrent_downloads": 4,
        }),
    )
    .await;
    assert_eq!(preserved.status, 200);
    let stored = state.repo.get_settings().await.unwrap();
    assert_eq!(stored.ph_password, "real-password");
    assert_eq!(stored.serverchan_send_key, "real-key");
    assert_eq!(stored.rclone_extra_flags, valid_flags);
    assert_eq!(
        preserved.json()["settings"]["max_concurrent_downloads"],
        json!(4)
    );

    // ServerChan host-change rule.
    assert_eq!(
        put_json(
            &client,
            &format!("{base}/api/settings"),
            &headers,
            &json!({"serverchan_send_key": "old-key"}),
        )
        .await
        .status,
        200
    );
    for invalid in [
        "http://sctapi.ftqq.com",
        "https://example.test",
        "https://127.0.0.1",
    ] {
        assert_eq!(
            put_json(
                &client,
                &format!("{base}/api/settings"),
                &headers,
                &json!({"serverchan_api_url": invalid}),
            )
            .await
            .status,
            400
        );
    }
    assert_eq!(
        put_json(
            &client,
            &format!("{base}/api/settings"),
            &headers,
            &json!({"serverchan_api_url": "https://team.push.ft07.com"}),
        )
        .await
        .status,
        400
    );
    assert_eq!(
        put_json(
            &client,
            &format!("{base}/api/settings"),
            &headers,
            &json!({
                "serverchan_api_url": "https://team.push.ft07.com",
                "serverchan_send_key": "confirmed-key",
            }),
        )
        .await
        .status,
        200
    );

    // Cookie status resets only when cookie/proxy changes, not when placeholders are echoed.
    assert_eq!(
        put_json(
            &client,
            &format!("{base}/api/settings"),
            &headers,
            &json!({"ph_cookie": "sess=1", "xh_cookie": "UID=1"}),
        )
        .await
        .status,
        200
    );
    state.runtime.set_cookie_status(Some(true), "Cookie 有效");
    state
        .runtime
        .set_xh_cookie_status(Some(true), "Cookie 有效");
    let placeholder_resp = put_json(
        &client,
        &format!("{base}/api/settings"),
        &headers,
        &json!({
            "ph_cookie": REDACTED_PLACEHOLDER,
            "xh_cookie": REDACTED_PLACEHOLDER,
        }),
    )
    .await;
    assert_eq!(placeholder_resp.status, 200);
    assert_eq!(
        placeholder_resp.json()["cookie_status"],
        json!({"valid": true, "message": "Cookie 有效"})
    );
    let cleared = put_json(
        &client,
        &format!("{base}/api/settings"),
        &headers,
        &json!({"ph_cookie": "", "xh_cookie": "UID=2"}),
    )
    .await;
    assert_eq!(cleared.status, 200);
    assert_eq!(
        cleared.json()["cookie_status"],
        json!({"valid": null, "message": "未检测"})
    );
    assert_eq!(
        cleared.json()["xh_cookie_status"],
        json!({"valid": null, "message": "未检测"})
    );

    // Account avatar upload / ETag 304 / replacement / delete.
    let missing_avatar = get(
        &client,
        &format!("{base}/api/settings/avatar"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(missing_avatar.status, 404);
    let bad_avatar = post_json(
        &client,
        &format!("{base}/api/settings/avatar"),
        &headers,
        &json!({"data_url": "data:text/plain;base64,bm90IGFuIGltYWdl"}),
    )
    .await;
    assert_eq!(bad_avatar.status, 400);

    for (length, expected) in [(1536 * 1024, 200), (2097152, 200), (2097153, 400)] {
        let mut gif = vec![0; length];
        gif[..6].copy_from_slice(b"GIF89a");
        let encoded = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, gif);
        let result = post_json(
            &client,
            &format!("{base}/api/settings/avatar"),
            &headers,
            &json!({"data_url": format!("data:image/gif;base64,{encoded}")}),
        )
        .await;
        assert_eq!(result.status, expected, "decoded bytes: {length}");
    }

    let png = tiny_png();
    let png_data_url = format!(
        "data:image/png;base64,{}",
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &png)
    );
    let upload = post_json(
        &client,
        &format!("{base}/api/settings/avatar"),
        &headers,
        &json!({"data_url": png_data_url}),
    )
    .await;
    assert_eq!(upload.status, 200);
    let upload_json = upload.json();
    let version = upload_json["account_avatar_version"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(version.len(), 12);
    assert!(version.chars().all(|ch| ch.is_ascii_hexdigit()));
    let avatar_url = upload_json["avatar_url"].as_str().unwrap().to_owned();
    assert_eq!(avatar_url, format!("/api/settings/avatar?v={version}"));
    assert_eq!(
        upload_json["settings"]["account_avatar_version"],
        json!(version)
    );
    assert!(
        state
            .env
            .resolved_data_dir()
            .join("account_avatar.png")
            .is_file()
    );

    let fetched = get(
        &client,
        &format!("{base}/api/settings/avatar"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(fetched.status, 200);
    assert_eq!(fetched.body, png);
    assert_eq!(fetched.header("content-type").as_deref(), Some("image/png"));
    assert_eq!(
        fetched.header("cache-control").as_deref(),
        Some("private, max-age=86400")
    );
    assert_eq!(
        fetched.header("x-content-type-options").as_deref(),
        Some("nosniff")
    );
    let etag = fetched.header("etag").expect("etag header");
    assert_eq!(etag, format!("\"{version}\""));
    let versioned = get(
        &client,
        &format!("{base}{avatar_url}"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(versioned.status, 200);
    assert_eq!(
        versioned.header("cache-control").as_deref(),
        Some("private, max-age=31536000, immutable")
    );
    let not_modified = get(
        &client,
        &format!("{base}{avatar_url}"),
        &[("Cookie", cookie.clone()), ("If-None-Match", etag)],
    )
    .await;
    assert_eq!(not_modified.status, 304);
    assert!(not_modified.body.is_empty());

    let jpg = tiny_jpg();
    let jpg_data_url = format!(
        "data:image/jpeg;base64,{}",
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &jpg)
    );
    let replaced = post_json(
        &client,
        &format!("{base}/api/settings/avatar"),
        &headers,
        &json!({"data_url": jpg_data_url}),
    )
    .await;
    assert_eq!(replaced.status, 200);
    assert!(
        !state
            .env
            .resolved_data_dir()
            .join("account_avatar.png")
            .exists()
    );
    assert!(
        state
            .env
            .resolved_data_dir()
            .join("account_avatar.jpg")
            .is_file()
    );
    let fetched_jpg = get(
        &client,
        &format!("{base}/api/settings/avatar"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(fetched_jpg.body, jpg);
    assert_eq!(
        fetched_jpg.header("content-type").as_deref(),
        Some("image/jpeg")
    );

    let deleted = delete(&client, &format!("{base}/api/settings/avatar"), &headers).await;
    assert_eq!(deleted.status, 200);
    assert_eq!(deleted.json()["avatar_url"], json!(""));
    assert_eq!(deleted.json()["account_avatar_version"], json!(""));
    assert_eq!(
        get(
            &client,
            &format!("{base}/api/settings/avatar"),
            &cookie_headers(&cookie)
        )
        .await
        .status,
        404
    );

    // Logs and WebSocket logs_cleared watermark event.
    let mut ws = connect_ws(&server.ws_url(), Some(base), Some(&cookie))
        .await
        .expect("connect ws");
    let snapshot = ws_next_json(&mut ws, Duration::from_secs(2)).await;
    assert_eq!(snapshot["type"], json!("snapshot"));

    state.events.emit_log("INFO", "before clear", None);
    let before_event = ws_next_type(&mut ws, "log", Duration::from_secs(2)).await;
    assert_eq!(before_event["data"]["message"], json!("before clear"));
    let logs = get(
        &client,
        &format!("{base}/api/settings/logs"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(logs.status, 200);
    assert!(
        logs.json()["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["message"] == json!("before clear"))
    );
    let cleared_response = delete(&client, &format!("{base}/api/settings/logs"), &headers).await;
    assert_eq!(cleared_response.status, 200);
    let watermark = cleared_response.json();
    assert_eq!(watermark["cleared"], json!(true));
    let clear_event = ws_next_type(&mut ws, "logs_cleared", Duration::from_secs(2)).await;
    assert_eq!(
        clear_event["data"],
        json!({
            "boot_id": watermark["boot_id"],
            "through_id": watermark["through_id"],
        })
    );
    let through_id = watermark["through_id"].as_i64().unwrap();
    state.events.emit_log("INFO", "after clear", None);
    let after_event = ws_next_type(&mut ws, "log", Duration::from_secs(2)).await;
    assert_eq!(after_event["data"]["message"], json!("after clear"));
    assert_eq!(after_event["data"]["id"].as_i64().unwrap(), through_id + 1);

    cleanup(state, dir).await;
}

#[tokio::test]
async fn targets_crud_batch_locked_conflicts_and_avatar_cache() {
    let jpg = tiny_jpg();
    let jpg_for_upstream = jpg.clone();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_for_upstream = hits.clone();
    let upstream_app = Router::new().route(
        "/avatar.jpg",
        axum_get(move || {
            let hits = hits_for_upstream.clone();
            let bytes = jpg_for_upstream.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, [("Content-Type", "image/jpeg")], bytes).into_response()
            }
        }),
    );
    let (upstream_url, upstream_handle) = spawn_router(upstream_app).await;
    let upstream_base = upstream_url.clone();
    let fetcher: AvatarFetcher = Arc::new(move |_url, _site, _proxy| {
        let url = format!("{upstream_base}/avatar.jpg");
        Box::pin(async move {
            let client = wreq::Client::builder().no_proxy().build().ok()?;
            let response = client.get(&url).send().await.ok()?;
            if response.status() != wreq::StatusCode::OK {
                return None;
            }
            response.bytes().await.ok().map(|bytes| bytes.to_vec())
        })
    });
    let avatars = AvatarCacheService::with_fetcher(fetcher);
    let (state, dir) = make_state("targets", Some(avatars)).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let empty = get(
        &client,
        &format!("{base}/api/targets"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(empty.status, 200);
    assert_eq!(empty.json(), json!({"items": []}));

    let bad_username = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"username": "https://www.pornhub.com/view_video.php?viewkey=abc", "target_type": "model"}),
    )
    .await;
    assert_eq!(bad_username.status, 400);
    assert!(
        bad_username.json()["detail"]
            .as_str()
            .unwrap()
            .contains("用户名格式无效")
    );
    let bad_type = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"username": "alice", "target_type": "bogus"}),
    )
    .await;
    assert_eq!(bad_type.status, 400);
    assert_eq!(bad_type.json()["detail"], json!("不支持的目标类型: bogus"));
    let empty_uname = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"username": "", "target_type": "model"}),
    )
    .await;
    assert_eq!(empty_uname.status, 400);
    assert_eq!(empty_uname.json()["detail"], json!("请输入用户名"));

    let created = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({
            "username": "alice",
            "target_type": "model",
            "enabled": true,
            "preferred_quality": "1080",
        }),
    )
    .await;
    assert_eq!(created.status, 200);
    let alice = created.json()["target"].clone();
    let alice_id = alice["id"].as_i64().unwrap();
    assert_eq!(alice["site"], json!("pornhub"));
    assert_eq!(alice["avatar_cache_url"], json!(""));
    assert_eq!(created.json()["baseline_job"], Value::Null);
    let same_creator = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"username": "ALICE", "target_type": "pornstar"}),
    )
    .await;
    assert_eq!(same_creator.status, 200);
    assert_eq!(same_creator.json()["target"]["id"], json!(alice_id));

    let auto_ph = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"username": "auto-ph", "target_type": "auto"}),
    )
    .await;
    assert_eq!(auto_ph.json()["target"]["target_type"], json!("model"));
    let auto_xh = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"site": "xhamster", "username": "auto-xh", "target_type": "auto"}),
    )
    .await;
    assert_eq!(auto_xh.json()["target"]["site"], json!("xhamster"));
    assert_eq!(auto_xh.json()["target"]["target_type"], json!("creator"));
    let xh_users = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"site": "xhamster", "username": "xhuser", "target_type": "user"}),
    )
    .await;
    assert_eq!(xh_users.json()["target"]["target_type"], json!("users"));
    let xh_fav = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"site": "xh", "username": "ignored", "target_type": "favorites"}),
    )
    .await;
    assert_eq!(xh_fav.json()["target"]["username"], json!("_currentUser_"));
    assert_eq!(
        xh_fav.json()["target"]["display_name"],
        json!("xHamster Favorites")
    );
    let liked = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"username": "ignored-like", "target_type": "liked"}),
    )
    .await;
    assert_eq!(liked.json()["target"]["username"], json!("_currentUser_"));

    let bad_pages = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({
            "username": "bob-pages",
            "target_type": "model",
            "init_baseline": true,
            "baseline_pages": "bad",
        }),
    )
    .await;
    assert_eq!(bad_pages.status, 400);
    assert_eq!(
        bad_pages.json()["detail"],
        json!("页码或序号格式无效，应为 1,3-5")
    );
    let baseline_target = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({
            "username": "bob",
            "target_type": "model",
            "init_baseline": true,
            "baseline_pages": "1",
        }),
    )
    .await;
    assert_eq!(baseline_target.status, 200);
    let baseline_job = baseline_target.json()["baseline_job"].clone();
    assert_eq!(baseline_job["kind"], json!("baseline_sync"));
    assert_eq!(baseline_job["status"], json!("queued"));
    assert_eq!(baseline_job["params"]["pages"], json!("1"));
    assert_eq!(
        baseline_job["params"]["target_id"],
        baseline_target.json()["target"]["id"]
    );
    assert!(
        baseline_job["label"]
            .as_str()
            .unwrap()
            .starts_with("初始化基线:")
    );
    assert!(state.runtime.queued_count() >= 1);

    let bad_batch = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({"items": [{"username": "channels/bad", "target_type": "model"}]}),
    )
    .await;
    assert_eq!(bad_batch.status, 400);

    let batch = post_json(
        &client,
        &format!("{base}/api/targets/batch"),
        &headers,
        &json!({
            "items": [
                {"username": "batch-a", "target_type": "model", "preferred_quality": "2160,1080", "display_name": "Batch A"},
                {"username": "batch-auto", "target_type": "auto"},
                {"site": "xhamster", "username": "batch-xh", "target_type": "user"},
                {"site": "xhamster", "username": "batch-fav", "target_type": "favorites"},
                {"site": "pornhub", "username": "chan", "target_type": "channel"},
                {"site": "pornhub", "username": "u1", "target_type": "users"},
                {"site": "pornhub", "username": "  ", "target_type": "model"},
                {"username": "batch-avatar", "target_type": "model", "avatar_url": "https://ei.phncdn.com/pics/batch.jpg"},
            ],
            "init_baseline": true,
            "baseline_pages": "1",
        }),
    )
    .await;
    assert_eq!(batch.status, 200, "body: {}", batch.text());
    let batch_json = batch.json();
    // The xHamster favorites target already exists (created above), so it is
    // reported as existing while its missing baseline job is queued.
    assert_eq!(batch_json["created_count"], json!(4));
    assert_eq!(batch_json["existing_count"], json!(1));
    assert_eq!(batch_json["queued_baseline_count"], json!(5));
    assert_eq!(batch_json["reused_baseline_count"], json!(0));
    assert_eq!(batch_json["skipped_channels"], json!(["chan"]));
    assert_eq!(batch_json["baseline_jobs"].as_array().unwrap().len(), 5);
    let batch_targets = batch_json["targets"].as_array().unwrap();
    let batch_a = batch_targets
        .iter()
        .find(|target| target["username"] == json!("batch-a"))
        .unwrap();
    assert_eq!(batch_a["preferred_quality"], json!("2160,1080"));
    assert_eq!(batch_a["display_name"], json!("Batch A"));
    assert_eq!(
        batch_targets
            .iter()
            .find(|target| target["username"] == json!("batch-auto"))
            .unwrap()["target_type"],
        json!("model")
    );
    assert_eq!(
        batch_targets
            .iter()
            .find(|target| target["username"] == json!("batch-xh"))
            .unwrap()["target_type"],
        json!("users")
    );
    let batch_avatar_target = batch_targets
        .iter()
        .find(|target| target["username"] == json!("batch-avatar"))
        .unwrap();
    let cache_url = batch_avatar_target["avatar_cache_url"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(cache_url.starts_with(&format!(
        "/api/targets/{}/avatar/",
        batch_avatar_target["id"]
    )));
    let listed = get(
        &client,
        &format!("{base}/api/targets"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert!(
        listed["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|target| target["username"] == json!("batch-avatar")
                && target["avatar_cache_url"] == json!(cache_url))
    );
    assert!(
        listed["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|target| target["site"] == json!("xhamster")
                && target["username"] == json!("_currentUser_")
                && target["target_type"] == json!("favorites"))
    );

    // PATCH events: non-history changes only emit targets_changed + overview_changed.
    let queue = state.events.subscribe();
    let patch_non_history = patch_json(
        &client,
        &format!("{base}/api/targets/{}", batch_a["id"]),
        &headers,
        &json!({"enabled": false, "preferred_quality": "720"}),
    )
    .await;
    assert_eq!(patch_non_history.status, 200);
    assert_eq!(patch_non_history.json()["target"]["enabled"], json!(false));
    assert_eq!(
        patch_non_history.json()["target"]["preferred_quality"],
        json!("720")
    );
    let events = collect_events(&queue);
    assert!(
        !events
            .iter()
            .any(|event| event["type"] == json!("history_changed"))
    );
    assert!(
        events
            .iter()
            .any(|event| event["type"] == json!("targets_changed")
                && event["data"]["affects_history"] == json!(false))
    );
    assert!(
        events
            .iter()
            .any(|event| event["type"] == json!("overview_changed"))
    );

    let queue = state.events.subscribe();
    let patch_history = patch_json(
        &client,
        &format!("{base}/api/targets/{}", batch_a["id"]),
        &headers,
        &json!({"display_name": "Renamed"}),
    )
    .await;
    assert_eq!(patch_history.status, 200);
    assert_eq!(
        patch_history.json()["target"]["display_name"],
        json!("Renamed")
    );
    let events = collect_events(&queue);
    assert!(
        events
            .iter()
            .any(|event| event["type"] == json!("history_changed"))
    );
    assert!(
        events
            .iter()
            .any(|event| event["type"] == json!("targets_changed")
                && event["data"]["affects_history"] == json!(false))
    );
    assert!(
        events
            .iter()
            .any(|event| event["type"] == json!("overview_changed"))
    );

    // Locked collections reject identifier/type changes but allow display_name.
    let liked_id = liked.json()["target"]["id"].as_i64().unwrap();
    let locked_username = patch_json(
        &client,
        &format!("{base}/api/targets/{liked_id}"),
        &headers,
        &json!({"username": "other"}),
    )
    .await;
    assert_eq!(locked_username.status, 400);
    assert_eq!(
        locked_username.json()["detail"],
        json!("内置收藏/点赞目标不支持修改标识")
    );
    let locked_type = patch_json(
        &client,
        &format!("{base}/api/targets/{liked_id}"),
        &headers,
        &json!({"target_type": "model"}),
    )
    .await;
    assert_eq!(locked_type.status, 400);
    assert_eq!(
        locked_type.json()["detail"],
        json!("内置收藏/点赞目标不支持修改类型")
    );
    let locked_display = patch_json(
        &client,
        &format!("{base}/api/targets/{liked_id}"),
        &headers,
        &json!({"display_name": "My Liked"}),
    )
    .await;
    assert_eq!(locked_display.status, 200);
    assert_eq!(
        locked_display.json()["target"]["display_name"],
        json!("My Liked")
    );

    // Duplicate identity 409 conflict.
    let dup_model = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"username": "dupuser", "target_type": "model"}),
    )
    .await
    .json();
    let dup_fav = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"username": "dupuser", "target_type": "favorites"}),
    )
    .await
    .json();
    assert_ne!(dup_model["target"]["id"], dup_fav["target"]["id"]);
    let conflict = patch_json(
        &client,
        &format!("{base}/api/targets/{}", dup_fav["target"]["id"]),
        &headers,
        &json!({"target_type": "model"}),
    )
    .await;
    assert_eq!(conflict.status, 409);
    assert_eq!(
        conflict.json()["detail"],
        json!("已存在相同用户名与类型的监控目标")
    );
    let empty_patch_name = patch_json(
        &client,
        &format!("{base}/api/targets/{}", dup_model["target"]["id"]),
        &headers,
        &json!({"username": "   "}),
    )
    .await;
    assert_eq!(empty_patch_name.status, 400);
    assert_eq!(empty_patch_name.json()["detail"], json!("请输入用户名"));

    // Target avatar cache fetch + disk hit + ETag 304 + cleanup on delete.
    let avatar_response = get(
        &client,
        &format!("{base}{cache_url}"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(avatar_response.status, 200);
    assert_eq!(avatar_response.body, jpg);
    assert_eq!(
        avatar_response.header("content-type").as_deref(),
        Some("image/jpeg")
    );
    assert!(
        avatar_response
            .header("cache-control")
            .as_deref()
            .unwrap()
            .contains("immutable")
    );
    assert_eq!(
        avatar_response.header("x-content-type-options").as_deref(),
        Some("nosniff")
    );
    let etag = avatar_response.header("etag").expect("avatar etag");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let version = cache_url.rsplit('/').next().unwrap();
    let avatar_file = state
        .env
        .resolved_data_dir()
        .join("target_avatars")
        .join(format!(
            "{}_{}{}",
            batch_avatar_target["id"], version, ".jpg"
        ));
    assert!(avatar_file.is_file());

    let second = get(
        &client,
        &format!("{base}{cache_url}"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(second.status, 200);
    assert_eq!(second.body, jpg);
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    let not_modified = get(
        &client,
        &format!("{base}{cache_url}"),
        &[("Cookie", cookie.clone()), ("If-None-Match", etag)],
    )
    .await;
    assert_eq!(not_modified.status, 304);
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    let wrong_version = get(
        &client,
        &format!(
            "{base}/api/targets/{}/avatar/000000000000",
            batch_avatar_target["id"]
        ),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(wrong_version.status, 404);
    assert_eq!(
        wrong_version.header("cache-control").as_deref(),
        Some("no-store")
    );
    let invalid_version = get(
        &client,
        &format!(
            "{base}/api/targets/{}/avatar/not-hex",
            batch_avatar_target["id"]
        ),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(invalid_version.status, 404);
    assert_eq!(
        invalid_version.header("cache-control").as_deref(),
        Some("no-store")
    );
    let invalid_id = get(
        &client,
        &format!("{base}/api/targets/0/avatar/{version}"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(invalid_id.status, 404);

    let deleted_avatar_target = delete(
        &client,
        &format!("{base}/api/targets/{}", batch_avatar_target["id"]),
        &headers,
    )
    .await;
    assert_eq!(deleted_avatar_target.status, 200);
    assert_eq!(deleted_avatar_target.json(), json!({"deleted": true}));
    assert!(!avatar_file.exists());
    let after_delete = get(
        &client,
        &format!("{base}{cache_url}"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(after_delete.status, 404);
    assert_eq!(
        after_delete.header("cache-control").as_deref(),
        Some("no-store")
    );

    let bad_avatar_target = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({
            "username": "bad-avatar",
            "target_type": "model",
            "avatar_url": "https://untrusted.example/a.jpg",
        }),
    )
    .await;
    assert_eq!(bad_avatar_target.status, 200);
    assert_eq!(
        bad_avatar_target.json()["target"]["avatar_cache_url"],
        json!("")
    );
    // PATCHing a target to delete broadcasts history_changed/targets_changed/overview_changed.
    let delete_missing = delete(&client, &format!("{base}/api/targets/999999"), &headers).await;
    assert_eq!(delete_missing.status, 404);
    let delete_ok = delete(&client, &format!("{base}/api/targets/{alice_id}"), &headers).await;
    assert_eq!(delete_ok.status, 200);

    upstream_handle.abort();
    cleanup(state, dir).await;
}

#[tokio::test]
async fn target_avatar_requests_deduplicate_inflight_fetches() {
    let jpg = tiny_jpg();
    let jpg_for_upstream = jpg.clone();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_for_upstream = hits.clone();
    let upstream_app = Router::new().route(
        "/avatar.jpg",
        axum_get(move || {
            let hits = hits_for_upstream.clone();
            let bytes = jpg_for_upstream.clone();
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(100)).await;
                (StatusCode::OK, [("Content-Type", "image/jpeg")], bytes).into_response()
            }
        }),
    );
    let (upstream_url, upstream_handle) = spawn_router(upstream_app).await;
    let upstream_base = upstream_url.clone();
    let fetcher: AvatarFetcher = Arc::new(move |_url, _site, _proxy| {
        let url = format!("{upstream_base}/avatar.jpg");
        Box::pin(async move {
            let client = wreq::Client::builder().no_proxy().build().ok()?;
            let response = client.get(&url).send().await.ok()?;
            if response.status() != wreq::StatusCode::OK {
                return None;
            }
            response.bytes().await.ok().map(|bytes| bytes.to_vec())
        })
    });
    let (state, dir) = make_state(
        "avatar-dedup",
        Some(AvatarCacheService::with_fetcher(fetcher)),
    )
    .await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let avatar_url = "https://ei.phncdn.com/pics/dedup.jpg";
    let target = state
        .repo
        .upsert_target(
            &TargetUpsert::new("dedup-model")
                .with_site("pornhub")
                .with_avatar_url(avatar_url),
        )
        .await
        .unwrap();
    let target_id = target["id"].as_i64().unwrap();
    let version = phdl_backend::services::avatar_cache::avatar_cache_version(avatar_url, "pornhub");
    let url = format!("{base}/api/targets/{target_id}/avatar/{version}");

    let client_a = http_client();
    let client_b = http_client();
    let headers_a = cookie_headers(&cookie);
    let headers_b = cookie_headers(&cookie);
    let (response_a, response_b) = tokio::join!(
        get(&client_a, &url, &headers_a),
        get(&client_b, &url, &headers_b)
    );
    assert_eq!(response_a.status, 200);
    assert_eq!(response_b.status, 200);
    assert_eq!(response_a.body, jpg);
    assert_eq!(response_b.body, jpg);
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    upstream_handle.abort();
    cleanup(state, dir).await;
}

#[tokio::test]
async fn avatar_cache_late_fetch_never_publishes_after_delete_or_version_change() {
    let jpg = tiny_jpg();
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let entered_for_fetcher = entered.clone();
    let release_for_fetcher = release.clone();
    let jpg_for_fetcher = jpg.clone();
    let fetcher: AvatarFetcher = Arc::new(move |_url, _site, _proxy| {
        let entered = entered_for_fetcher.clone();
        let release = release_for_fetcher.clone();
        let jpg = jpg_for_fetcher.clone();
        Box::pin(async move {
            entered.add_permits(1);
            if let Ok(permit) = release.acquire().await {
                permit.forget();
            }
            Some(jpg)
        })
    });
    let (state, dir) = make_state(
        "avatar-late-write",
        Some(AvatarCacheService::with_fetcher(fetcher)),
    )
    .await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);
    let data_dir = state.env.resolved_data_dir();

    // Scenario 1: the target is deleted while its avatar download is in flight.
    let avatar_url = "https://ei.phncdn.com/pics/late-delete.jpg";
    let target = state
        .repo
        .upsert_target(
            &TargetUpsert::new("late-delete-model")
                .with_site("pornhub")
                .with_avatar_url(avatar_url),
        )
        .await
        .unwrap();
    let target_id = target["id"].as_i64().unwrap();
    let version = avatar_cache_version(avatar_url, "pornhub");
    let url = format!("{base}/api/targets/{target_id}/avatar/{version}");
    let late_client = http_client();
    let late_headers = cookie_headers(&cookie);
    let late_url = url.clone();
    let late_request =
        tokio::spawn(async move { get(&late_client, &late_url, &late_headers).await });
    let entered_permit = tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .expect("avatar fetch should start")
        .expect("entered permit");
    entered_permit.forget();
    let deleted = delete(
        &client,
        &format!("{base}/api/targets/{target_id}"),
        &headers,
    )
    .await;
    assert_eq!(deleted.status, 200);
    release.add_permits(1);
    let late_response = tokio::time::timeout(Duration::from_secs(5), late_request)
        .await
        .expect("late avatar request should finish")
        .expect("late avatar join");
    assert_eq!(late_response.status, 404);
    assert!(
        find_cached_target_avatar(&data_dir, target_id, &version).is_none(),
        "deleted target's late avatar must not be cached"
    );

    // Scenario 2: the avatar URL (and therefore its cache version) changes
    // while the old version's download is still in flight.
    let old_url = "https://ei.phncdn.com/pics/late-old.jpg";
    let new_url = "https://ei.phncdn.com/pics/late-new.jpg";
    let target = state
        .repo
        .upsert_target(
            &TargetUpsert::new("late-version-model")
                .with_site("pornhub")
                .with_avatar_url(old_url),
        )
        .await
        .unwrap();
    let target_id = target["id"].as_i64().unwrap();
    let old_version = avatar_cache_version(old_url, "pornhub");
    let url = format!("{base}/api/targets/{target_id}/avatar/{old_version}");
    let late_client = http_client();
    let late_headers = cookie_headers(&cookie);
    let late_url = url.clone();
    let late_request =
        tokio::spawn(async move { get(&late_client, &late_url, &late_headers).await });
    let entered_permit = tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .expect("second avatar fetch should start")
        .expect("entered permit");
    entered_permit.forget();
    let updated = state
        .repo
        .upsert_target(
            &TargetUpsert::new("late-version-model")
                .with_site("pornhub")
                .with_avatar_url(new_url),
        )
        .await
        .unwrap();
    assert_eq!(
        updated["avatar_url"],
        json!(new_url),
        "avatar URL should be updated in the database"
    );
    release.add_permits(1);
    let late_response = tokio::time::timeout(Duration::from_secs(5), late_request)
        .await
        .expect("stale-version avatar request should finish")
        .expect("stale-version avatar join");
    assert_eq!(late_response.status, 404);
    assert!(
        find_cached_target_avatar(&data_dir, target_id, &old_version).is_none(),
        "old avatar version must not be published after the URL changed"
    );

    cleanup(state, dir).await;
}

#[tokio::test]
async fn videos_list_filters_facets_stats_page_clamping_and_delete_protection() {
    let (state, dir) = make_state("videos", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    state
        .repo
        .upsert_target(
            &TargetUpsert::new("alice")
                .with_target_type("model")
                .with_display_name("Alice Display"),
        )
        .await
        .unwrap();
    let downloads = state.env.downloads_dir();
    let alice_dir = downloads.join("alice");
    std::fs::create_dir_all(&alice_dir).unwrap();
    let inside_file = alice_dir.join("clip.mp4");
    std::fs::write(&inside_file, b"video-bytes").unwrap();
    let outside_file = dir.join("outside.mp4");
    std::fs::write(&outside_file, b"outside-bytes").unwrap();
    let active1_dir = downloads.join("active");
    std::fs::create_dir_all(&active1_dir).unwrap();
    let active1_file = active1_dir.join("active1.mp4");
    std::fs::write(&active1_file, b"active1").unwrap();
    let active2_file = downloads.join("active2.mp4");
    std::fs::write(&active2_file, b"active2").unwrap();

    let now = utc_now_iso();
    let today = chrono::Local::now()
        .date_naive()
        .format("%Y-%m-%d")
        .to_string();
    let old_date = "2020-01-01".to_owned();

    state
        .repo
        .upsert_video(
            "v_ph_dl",
            &VideoUpsert::new("v_ph_dl")
                .with_site("pornhub")
                .with_title("Alpha Video")
                .with_uploader("alice")
                .with_uploader_display_name("Stored Alice")
                .with_target_type("model")
                .with_quality("1080p")
                .with_status("downloaded")
                .with_video_page_url("https://www.pornhub.com/view_video.php?viewkey=v_ph_dl")
                .with_local_path(inside_file.to_string_lossy())
                .with_file_size(100)
                .with_downloaded_at(Some(now.clone()))
                .with_published_at(today.clone()),
        )
        .await
        .unwrap();
    state
        .repo
        .upsert_video(
            "v_ph_up",
            &VideoUpsert::new("v_ph_up")
                .with_site("pornhub")
                .with_title("Beta Clip")
                .with_uploader("bob")
                .with_target_type("model")
                .with_quality("720p")
                .with_status("uploaded")
                .with_video_page_url("https://www.pornhub.com/view_video.php?viewkey=v_ph_up")
                .with_remote_path("cloud:/beta.mp4")
                .with_file_size(200)
                .with_uploaded_at(Some(now.clone()))
                .with_published_at(old_date.clone()),
        )
        .await
        .unwrap();
    state
        .repo
        .upsert_video(
            "v_xh_base",
            &VideoUpsert::new("v_xh_base")
                .with_site("xhamster")
                .with_title("Gamma")
                .with_uploader("carol")
                .with_target_type("creator")
                .with_quality("1080p")
                .with_status("baseline")
                .with_video_page_url("https://xhamster.com/videos/gamma")
                .with_published_at(today.clone()),
        )
        .await
        .unwrap();
    state
        .repo
        .upsert_video(
            "v_liked",
            &VideoUpsert::new("v_liked")
                .with_site("pornhub")
                .with_title("Liked One")
                .with_uploader("my_liked")
                .with_target_type("liked")
                .with_status("downloaded")
                .with_downloaded_at(Some(now.clone())),
        )
        .await
        .unwrap();
    state
        .repo
        .upsert_video(
            "v_out",
            &VideoUpsert::new("v_out")
                .with_site("pornhub")
                .with_title("Outside")
                .with_uploader("alice")
                .with_target_type("model")
                .with_status("downloaded")
                .with_local_path(outside_file.to_string_lossy())
                .with_downloaded_at(Some(now.clone())),
        )
        .await
        .unwrap();
    state
        .repo
        .upsert_video(
            "v_active1",
            &VideoUpsert::new("v_active1")
                .with_site("pornhub")
                .with_title("Active 1")
                .with_uploader("alice")
                .with_target_type("model")
                .with_status("downloaded")
                .with_local_path(active1_file.to_string_lossy()),
        )
        .await
        .unwrap();
    state
        .repo
        .upsert_video(
            "v_active2",
            &VideoUpsert::new("v_active2")
                .with_site("pornhub")
                .with_title("Active 2")
                .with_uploader("alice")
                .with_target_type("model")
                .with_status("downloaded")
                .with_local_path(active2_file.to_string_lossy()),
        )
        .await
        .unwrap();
    let active_job = state
        .repo
        .create_job("manual_urls", "active job", &Map::new())
        .await
        .unwrap();
    let active_job_id = active_job["id"].as_i64().unwrap();
    state
        .repo
        .claim_queued_job(active_job_id)
        .await
        .unwrap()
        .expect("claimed active job");
    let mut active_item1 = JobItemInput::new("v_active1");
    active_item1.site = "pornhub".to_owned();
    active_item1.status = "downloading".to_owned();
    active_item1.local_path = active1_file.to_string_lossy().into_owned();
    active_item1.upload_requested = Some(true);
    state
        .repo
        .add_job_item(active_job_id, &active_item1)
        .await
        .unwrap();
    let mut active_item2 = JobItemInput::new("v_active2");
    active_item2.site = "pornhub".to_owned();
    active_item2.status = "downloaded".to_owned();
    active_item2.local_path = active2_file.to_string_lossy().into_owned();
    active_item2.upload_requested = Some(true);
    state
        .repo
        .add_job_item(active_job_id, &active_item2)
        .await
        .unwrap();

    let all = get(
        &client,
        &format!("{base}/api/videos"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(all.status, 200);
    let all_json = all.json();
    assert_eq!(all_json["total"], json!(7));
    assert_eq!(all_json["page"], json!(1));
    assert_eq!(all_json["page_size"], json!(30));
    let facets = &all_json["facets"];
    assert!(
        facets["sites"]
            .as_array()
            .unwrap()
            .contains(&json!("pornhub"))
    );
    assert!(
        facets["sites"]
            .as_array()
            .unwrap()
            .contains(&json!("xhamster"))
    );
    assert!(
        facets["uploaders"]
            .as_array()
            .unwrap()
            .contains(&json!("alice"))
    );
    assert_eq!(facets["uploader_labels"]["alice"], json!("Alice Display"));
    assert_eq!(facets["uploader_labels"]["my_liked"], json!("Liked Videos"));
    assert!(
        facets["qualities"]
            .as_array()
            .unwrap()
            .contains(&json!("1080p"))
    );
    let stats = &all_json["stats"];
    assert_eq!(stats["total"], json!(7));
    assert_eq!(stats["downloaded"], json!(5));
    assert_eq!(stats["uploaded"], json!(1));
    assert_eq!(stats["baseline"], json!(1));
    assert_eq!(stats["published_7d"], json!(2));
    assert_eq!(stats["baseline_missing_metadata"], json!(0));
    let items = all_json["items"].as_array().unwrap();
    assert!(items.iter().any(|item| item["viewkey"] == json!("v_ph_dl")
        && item["uploader_display_name"] == json!("Alice Display")));
    assert!(items.iter().any(|item| item["viewkey"] == json!("v_liked")
        && item["uploader_display_name"] == json!("Liked Videos")));

    let ph_only = get(
        &client,
        &format!("{base}/api/videos?site=pornhub"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert!(
        ph_only["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["site"] == json!("pornhub"))
    );
    assert_eq!(ph_only["total"], json!(6));

    let search = get(
        &client,
        &format!("{base}/api/videos?search=Alpha"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(search["total"], json!(1));
    assert_eq!(search["items"][0]["viewkey"], json!("v_ph_dl"));

    let uploader = get(
        &client,
        &format!("{base}/api/videos?uploader=ALICE"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(uploader["total"], json!(4));

    let baseline = get(
        &client,
        &format!("{base}/api/videos?status=baseline"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(baseline["total"], json!(1));
    assert_eq!(baseline["items"][0]["site"], json!("xhamster"));

    let quality = get(
        &client,
        &format!("{base}/api/videos?quality=720p"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(quality["total"], json!(1));

    let recent = get(
        &client,
        &format!("{base}/api/videos?time_range=published_7d"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(recent["total"], json!(2));
    let by_pub = get(
        &client,
        &format!("{base}/api/videos?sort_by=published"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(by_pub["items"][0]["published_at"], json!(today));

    let no_meta = get(
        &client,
        &format!("{base}/api/videos?include_meta=false"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(no_meta["facets"], Value::Null);
    assert_eq!(no_meta["stats"], Value::Null);
    assert_eq!(no_meta["total"], json!(7));

    let clamped = get(
        &client,
        &format!("{base}/api/videos?page=999&page_size=2"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(clamped["total"], json!(7));
    assert_eq!(clamped["page"], json!(4));
    assert_eq!(clamped["page_size"], json!(2));
    assert_eq!(clamped["items"].as_array().unwrap().len(), 1);

    assert_eq!(
        get(
            &client,
            &format!("{base}/api/videos?page=0"),
            &cookie_headers(&cookie)
        )
        .await
        .status,
        422
    );
    assert_eq!(
        get(
            &client,
            &format!("{base}/api/videos?page_size=101"),
            &cookie_headers(&cookie)
        )
        .await
        .status,
        422
    );
    assert_eq!(
        get(
            &client,
            &format!("{base}/api/videos?include_meta=maybe"),
            &cookie_headers(&cookie)
        )
        .await
        .status,
        422
    );

    let blocked_delete = delete(
        &client,
        &format!("{base}/api/videos/v_active1?delete_local_file=true"),
        &headers,
    )
    .await;
    assert_eq!(blocked_delete.status, 409);
    assert_eq!(
        blocked_delete.json()["detail"],
        json!("视频正在下载或上传，请在任务结束后删除")
    );
    assert!(active1_file.exists());
    assert!(state.repo.get_video("v_active1").await.unwrap().is_some());

    let missing = delete(&client, &format!("{base}/api/videos/missing"), &headers).await;
    assert_eq!(missing.status, 404);
    assert_eq!(missing.json()["detail"], json!("视频记录不存在"));

    let deleted_inside = delete(
        &client,
        &format!("{base}/api/videos/v_ph_dl?delete_local_file=true"),
        &headers,
    )
    .await;
    assert_eq!(deleted_inside.status, 200);
    assert_eq!(
        deleted_inside.json(),
        json!({"deleted": true, "deleted_local_file": true})
    );
    assert!(!inside_file.exists());
    assert!(!alice_dir.exists());

    let deleted_outside = delete(
        &client,
        &format!("{base}/api/videos/v_out?delete_local_file=true"),
        &headers,
    )
    .await;
    assert_eq!(deleted_outside.status, 200);
    assert_eq!(
        deleted_outside.json(),
        json!({"deleted": true, "deleted_local_file": false})
    );
    assert!(outside_file.exists());

    let idle_dir = downloads.join("bob").join("nested");
    std::fs::create_dir_all(&idle_dir).unwrap();
    let idle_file = idle_dir.join("idle.mp4");
    std::fs::write(&idle_file, b"idle").unwrap();
    let outside2 = dir.join("outside2.mp4");
    std::fs::write(&outside2, b"outside").unwrap();
    state
        .repo
        .upsert_video(
            "v_idle",
            &VideoUpsert::new("v_idle")
                .with_site("pornhub")
                .with_title("Idle")
                .with_uploader("bob")
                .with_target_type("model")
                .with_status("downloaded")
                .with_local_path(idle_file.to_string_lossy()),
        )
        .await
        .unwrap();
    state
        .repo
        .upsert_video(
            "v_out2",
            &VideoUpsert::new("v_out2")
                .with_site("pornhub")
                .with_title("Outside 2")
                .with_uploader("bob")
                .with_target_type("model")
                .with_status("downloaded")
                .with_local_path(outside2.to_string_lossy()),
        )
        .await
        .unwrap();

    let empty_batch = post_json(
        &client,
        &format!("{base}/api/videos/batch-delete"),
        &headers,
        &json!({"viewkeys": []}),
    )
    .await;
    assert_eq!(empty_batch.status, 400);
    assert_eq!(
        empty_batch.json()["detail"],
        json!("请至少选择一条视频记录")
    );

    let queue = state.events.subscribe();
    let batch = post_json(
        &client,
        &format!("{base}/api/videos/batch-delete"),
        &headers,
        &json!({
            "viewkeys": ["v_active1", "v_active2", "v_idle", "v_out2", "missing"],
            "delete_local_files": true,
        }),
    )
    .await;
    assert_eq!(batch.status, 200);
    let batch_json = batch.json();
    assert_eq!(batch_json["deleted_count"], json!(2));
    assert_eq!(batch_json["deleted_viewkeys"], json!(["v_idle", "v_out2"]));
    assert_eq!(batch_json["deleted_files_count"], json!(1));
    assert_eq!(batch_json["skipped_active_count"], json!(2));
    assert_eq!(
        batch_json["skipped_viewkeys"],
        json!(["v_active1", "v_active2"])
    );
    assert!(active1_file.exists());
    assert!(active2_file.exists());
    assert!(!idle_file.exists());
    assert!(!idle_dir.exists());
    assert!(outside2.exists());
    let events = collect_events(&queue);
    assert!(
        events
            .iter()
            .any(|event| event["type"] == json!("history_changed"))
    );
    assert!(
        events
            .iter()
            .any(|event| event["type"] == json!("overview_changed"))
    );

    cleanup(state, dir).await;
}

#[tokio::test]
async fn jobs_list_detail_pagination_live_progress_and_delete() {
    let (state, dir) = make_state("jobs", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let small_job = state
        .repo
        .create_job("manual_target", "Small Job", &Map::new())
        .await
        .unwrap();
    let small_id = small_job["id"].as_i64().unwrap();
    let mut fields = Map::new();
    fields.insert("status".to_owned(), json!("completed"));
    fields.insert("export_text".to_owned(), json!("line1\nline2"));
    state.repo.update_job(small_id, &fields).await.unwrap();

    let mut done_item = JobItemInput::new("item-done");
    done_item.site = "pornhub".to_owned();
    done_item.status = "done".to_owned();
    done_item.download_url = "https://cdn.example/video.mp4?token=secret".to_owned();
    done_item.video_format = "mp4".to_owned();
    let done_item = state.repo.add_job_item(small_id, &done_item).await.unwrap();
    let mut failed_item = JobItemInput::new("item-failed");
    failed_item.site = "pornhub".to_owned();
    failed_item.status = "failed".to_owned();
    failed_item.download_url = "https://cdn.example/v.m3u8?token=secret".to_owned();
    failed_item.error_message = "HTTP 500 at https://cdn.example/secret?token=abc".to_owned();
    failed_item.video_format = String::new();
    let failed_item = state
        .repo
        .add_job_item(small_id, &failed_item)
        .await
        .unwrap();
    let mut downloading_item = JobItemInput::new("item-downloading");
    downloading_item.site = "pornhub".to_owned();
    downloading_item.status = "downloading".to_owned();
    downloading_item.download_url = "https://cdn.example/live.m3u8?token=secret".to_owned();
    downloading_item.temp_path = "/tmp/foo.hls".to_owned();
    downloading_item.video_format = String::new();
    let downloading_item = state
        .repo
        .add_job_item(small_id, &downloading_item)
        .await
        .unwrap();
    let mut uploading_item = JobItemInput::new("item-uploading");
    uploading_item.site = "pornhub".to_owned();
    uploading_item.status = "uploading".to_owned();
    uploading_item.download_url = "https://cdn.example/upload.mp4".to_owned();
    uploading_item.video_format = "mp4".to_owned();
    let uploading_item = state
        .repo
        .add_job_item(small_id, &uploading_item)
        .await
        .unwrap();

    let urls: Vec<String> = (0..70)
        .map(|index| {
            if index % 2 == 0 {
                format!("https://www.pornhub.com/view_video.php?viewkey=ph{index}")
            } else {
                format!("https://xhamster.com/videos/xh{index}")
            }
        })
        .collect();
    let mut large_params = Map::new();
    large_params.insert("urls".to_owned(), json!(urls));
    large_params.insert("export_only".to_owned(), json!(true));
    let large_job = state
        .repo
        .create_job("manual_urls", "Large URLs", &large_params)
        .await
        .unwrap();
    let large_id = large_job["id"].as_i64().unwrap();
    let mut large_fields = Map::new();
    large_fields.insert("export_text".to_owned(), json!("exported-lines"));
    state
        .repo
        .update_job(large_id, &large_fields)
        .await
        .unwrap();

    let list = get(
        &client,
        &format!("{base}/api/jobs?limit=30"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(list.status, 200);
    let listed = list.json();
    let listed_items = listed["items"].as_array().unwrap();
    let listed_small = listed_items
        .iter()
        .find(|job| job["id"] == json!(small_id))
        .unwrap();
    assert!(listed_small.get("params_json").is_none());
    assert!(listed_small.get("export_text").is_none());
    assert_eq!(listed_small["has_export_text"], json!(true));
    let listed_large = listed_items
        .iter()
        .find(|job| job["id"] == json!(large_id))
        .unwrap();
    assert_eq!(listed_large["params"]["url_count"], json!(70));
    assert_eq!(
        listed_large["params"]["url_sites"],
        json!(["pornhub", "xhamster"])
    );
    assert!(listed_large["params"].get("urls").is_none());
    assert_eq!(listed_large["has_export_text"], json!(true));
    assert_eq!(
        get(
            &client,
            &format!("{base}/api/jobs?limit=0"),
            &cookie_headers(&cookie)
        )
        .await
        .status,
        422
    );
    assert_eq!(
        get(
            &client,
            &format!("{base}/api/jobs?limit=201"),
            &cookie_headers(&cookie)
        )
        .await
        .status,
        422
    );

    state.events.emit_item_progress(
        small_id,
        downloading_item["id"].as_i64().unwrap(),
        12345,
        50000,
        1024.5,
        "downloading",
    );
    state.events.emit_item_progress(
        small_id,
        uploading_item["id"].as_i64().unwrap(),
        777,
        1000,
        555.5,
        "uploading",
    );

    let detail = get(
        &client,
        &format!("{base}/api/jobs/{small_id}"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(detail.status, 200);
    let detail_json = detail.json();
    assert_eq!(detail_json["paginated"], json!(false));
    assert_eq!(detail_json["total"], json!(4));
    assert_eq!(detail_json["total_all"], json!(4));
    assert_eq!(detail_json["page"], json!(1));
    assert_eq!(detail_json["page_size"], json!(4));
    assert_eq!(detail_json["status"], json!("all"));
    assert_eq!(
        detail_json["status_counts"],
        json!({"done": 1, "failed": 1, "downloading": 1, "uploading": 1})
    );
    assert_eq!(detail_json["job"], listed_small.clone());
    let detail_items = detail_json["items"].as_array().unwrap();
    for item in detail_items {
        assert_eq!(item["download_url"], json!(""));
    }
    let by_id: HashMap<i64, &Value> = detail_items
        .iter()
        .map(|item| (item["id"].as_i64().unwrap(), item))
        .collect();
    assert_eq!(
        by_id[&done_item["id"].as_i64().unwrap()]["is_hls"],
        json!(false)
    );
    assert_eq!(
        by_id[&failed_item["id"].as_i64().unwrap()]["is_hls"],
        json!(true)
    );
    assert_eq!(
        by_id[&downloading_item["id"].as_i64().unwrap()]["is_hls"],
        json!(true)
    );
    assert_eq!(
        by_id[&uploading_item["id"].as_i64().unwrap()]["is_hls"],
        json!(false)
    );
    assert_eq!(
        by_id[&failed_item["id"].as_i64().unwrap()]["speed_bps"],
        json!(0.0)
    );
    assert!(
        !by_id[&failed_item["id"].as_i64().unwrap()]["error_message"]
            .as_str()
            .unwrap()
            .contains("token=abc")
    );
    let downloading_view = by_id[&downloading_item["id"].as_i64().unwrap()];
    assert_eq!(downloading_view["progress_phase"], json!("downloading"));
    assert_eq!(downloading_view["speed_bps"], json!(1024.5));
    assert_eq!(downloading_view["bytes_downloaded"], json!(12345));
    assert_eq!(downloading_view["bytes_total"], json!(50000));
    let uploading_view = by_id[&uploading_item["id"].as_i64().unwrap()];
    assert_eq!(uploading_view["progress_phase"], json!("uploading"));
    assert_eq!(uploading_view["speed_bps"], json!(555.5));
    assert_eq!(uploading_view["upload_bytes"], json!(777));
    assert_eq!(uploading_view["bytes_total"], json!(1000));
    assert!(
        detail_json["live_progress"]
            .get(downloading_item["id"].as_i64().unwrap().to_string())
            .is_some()
    );
    assert!(
        detail_json["live_progress"]
            .get(uploading_item["id"].as_i64().unwrap().to_string())
            .is_some()
    );

    state.events.emit_item_progress(
        small_id,
        done_item["id"].as_i64().unwrap(),
        999,
        1000,
        9999.0,
        "downloading",
    );
    let rechecked = get(
        &client,
        &format!("{base}/api/jobs/{small_id}"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    let rechecked_done = rechecked["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["id"] == done_item["id"])
        .unwrap();
    assert_eq!(rechecked_done["speed_bps"], json!(0.0));
    assert!(rechecked_done.get("progress_phase").is_none());
    assert!(
        rechecked["live_progress"]
            .get(done_item["id"].as_i64().unwrap().to_string())
            .is_none()
    );

    let with_export = get(
        &client,
        &format!("{base}/api/jobs/{small_id}?include_export=true"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(with_export["job"]["export_text"], json!("line1\nline2"));

    let page1 = get(
        &client,
        &format!("{base}/api/jobs/{small_id}?page=1&page_size=2"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(page1["paginated"], json!(true));
    assert_eq!(page1["total"], json!(4));
    assert_eq!(page1["total_all"], json!(4));
    assert_eq!(page1["page"], json!(1));
    assert_eq!(page1["page_size"], json!(2));
    assert_eq!(page1["items"].as_array().unwrap().len(), 2);
    assert!(
        page1["live_progress"]
            .get(downloading_item["id"].as_i64().unwrap().to_string())
            .is_some()
    );
    assert!(
        page1["live_progress"]
            .get(uploading_item["id"].as_i64().unwrap().to_string())
            .is_some()
    );

    let failed_only = get(
        &client,
        &format!("{base}/api/jobs/{small_id}?status=failed"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(failed_only["paginated"], json!(true));
    assert_eq!(failed_only["status"], json!("failed"));
    assert_eq!(failed_only["total"], json!(1));
    assert_eq!(failed_only["total_all"], json!(4));
    assert_eq!(failed_only["items"].as_array().unwrap().len(), 1);

    let clamped = get(
        &client,
        &format!("{base}/api/jobs/{small_id}?page=99&page_size=2"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(clamped["page"], json!(2));
    assert_eq!(clamped["items"].as_array().unwrap().len(), 2);

    let status_all = get(
        &client,
        &format!("{base}/api/jobs/{small_id}?status=all"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(status_all["paginated"], json!(false));

    // >500 items automatically paginates without explicit page params.
    let big_job = state
        .repo
        .create_job("manual_urls", "Big Job", &Map::new())
        .await
        .unwrap();
    let big_id = big_job["id"].as_i64().unwrap();
    let mut big_items = Vec::new();
    for index in 0..510 {
        let status = if index < 300 {
            "done"
        } else if index < 400 {
            "failed"
        } else {
            "pending"
        };
        let mut item = JobItemInput::new(format!("big-{index}"));
        item.site = "pornhub".to_owned();
        item.status = status.to_owned();
        big_items.push(item);
    }
    state
        .repo
        .add_job_items_batch(big_id, &big_items)
        .await
        .unwrap();
    let big_default = get(
        &client,
        &format!("{base}/api/jobs/{big_id}"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(big_default["paginated"], json!(true));
    assert_eq!(big_default["page"], json!(1));
    assert_eq!(big_default["page_size"], json!(50));
    assert_eq!(big_default["total"], json!(510));
    assert_eq!(big_default["total_all"], json!(510));
    assert_eq!(big_default["items"].as_array().unwrap().len(), 50);
    assert_eq!(
        big_default["status_counts"],
        json!({"done": 300, "failed": 100, "pending": 110})
    );
    let big_clamped = get(
        &client,
        &format!("{base}/api/jobs/{big_id}?page=999&page_size=50"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(big_clamped["page"], json!(11));
    assert_eq!(big_clamped["items"].as_array().unwrap().len(), 10);
    let big_done = get(
        &client,
        &format!("{base}/api/jobs/{big_id}?status=done&page=1&page_size=20"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(big_done["status"], json!("done"));
    assert_eq!(big_done["total"], json!(300));
    assert_eq!(big_done["total_all"], json!(510));
    assert_eq!(big_done["items"].as_array().unwrap().len(), 20);

    let queued_job = state
        .repo
        .create_job("manual_urls", "Queued Job", &Map::new())
        .await
        .unwrap();
    let queued_id = queued_job["id"].as_i64().unwrap();
    let delete_queued = delete(&client, &format!("{base}/api/jobs/{queued_id}"), &headers).await;
    assert_eq!(delete_queued.status, 409);
    assert_eq!(
        delete_queued.json()["detail"],
        json!("排队或运行中的任务无法删除，请先停止")
    );

    let delete_small = delete(&client, &format!("{base}/api/jobs/{small_id}"), &headers).await;
    assert_eq!(delete_small.status, 200);
    assert_eq!(
        delete_small.json(),
        json!({"deleted": true, "id": small_id})
    );
    assert_eq!(
        get(
            &client,
            &format!("{base}/api/jobs/{small_id}"),
            &cookie_headers(&cookie)
        )
        .await
        .status,
        404
    );
    let delete_missing = delete(&client, &format!("{base}/api/jobs/999999"), &headers).await;
    assert_eq!(delete_missing.status, 404);
    assert_eq!(delete_missing.json()["detail"], json!("任务不存在"));

    let running_job = state
        .repo
        .create_job("manual_urls", "Running", &Map::new())
        .await
        .unwrap();
    let running_id = running_job["id"].as_i64().unwrap();
    let mut running_fields = Map::new();
    running_fields.insert("status".to_owned(), json!("running"));
    state
        .repo
        .update_job(running_id, &running_fields)
        .await
        .unwrap();
    state.runtime.set_current_job_id(Some(running_id));
    let delete_running = delete(&client, &format!("{base}/api/jobs/{running_id}"), &headers).await;
    assert_eq!(delete_running.status, 409);
    assert_eq!(
        delete_running.json()["detail"],
        json!("运行中的任务无法删除，请先停止")
    );

    let deletable = state
        .repo
        .create_job("manual_urls", "Deletable", &Map::new())
        .await
        .unwrap();
    let deletable_id = deletable["id"].as_i64().unwrap();
    let mut deletable_fields = Map::new();
    deletable_fields.insert("status".to_owned(), json!("completed"));
    state
        .repo
        .update_job(deletable_id, &deletable_fields)
        .await
        .unwrap();

    let empty_batch = post_json(
        &client,
        &format!("{base}/api/jobs/batch-delete"),
        &headers,
        &json!({"job_ids": []}),
    )
    .await;
    assert_eq!(empty_batch.status, 400);
    assert_eq!(empty_batch.json()["detail"], json!("请至少选择一个任务"));

    let queue = state.events.subscribe();
    let batch = post_json(
        &client,
        &format!("{base}/api/jobs/batch-delete"),
        &headers,
        &json!({"job_ids": [running_id, queued_id, deletable_id, 999999]}),
    )
    .await;
    assert_eq!(batch.status, 200);
    let batch_json = batch.json();
    assert_eq!(batch_json["deleted_count"], json!(1));
    assert_eq!(batch_json["deleted_ids"], json!([deletable_id]));
    let skipped = batch_json["skipped_active_ids"].as_array().unwrap();
    assert!(skipped.contains(&json!(queued_id)));
    assert!(skipped.contains(&json!(running_id)));
    assert!(!skipped.contains(&json!(999999)));
    let events = collect_events(&queue);
    assert!(
        events
            .iter()
            .any(|event| event["type"] == json!("jobs_deleted")
                && event["data"]["job_ids"] == json!([deletable_id]))
    );
    assert!(
        events
            .iter()
            .any(|event| event["type"] == json!("overview_changed"))
    );

    state.runtime.set_current_job_id(None);
    cleanup(state, dir).await;
}

#[tokio::test]
async fn overview_shape_and_dynamic_fields() {
    let (state, dir) = make_state("overview", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let initial = get(
        &client,
        &format!("{base}/api/overview"),
        &cookie_headers(&cookie),
    )
    .await;
    assert_eq!(initial.status, 200);
    let overview = initial.json();
    let keys: BTreeSet<&str> = overview
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    let expected: BTreeSet<&str> = [
        "running",
        "current_job",
        "cancelling_job_id",
        "queued_count",
        "account",
        "cookie",
        "xh_cookie",
        "schedule",
        "uploader_enabled",
        "event_loop",
        "targets_total",
        "targets_enabled",
        "videos",
        "temp_files_count",
        "disk",
    ]
    .into_iter()
    .collect();
    assert_eq!(keys, expected);
    assert_eq!(overview["running"], json!(false));
    assert_eq!(overview["current_job"], Value::Null);
    assert_eq!(overview["cancelling_job_id"], Value::Null);
    assert_eq!(overview["queued_count"], json!(0));
    assert_eq!(
        overview["account"],
        json!({"username": "", "avatar_url": ""})
    );
    assert_eq!(
        overview["cookie"],
        json!({"valid": null, "message": "未检测", "configured": false, "username": ""})
    );
    assert_eq!(
        overview["xh_cookie"],
        json!({"valid": null, "message": "未检测", "configured": false, "username": ""})
    );
    assert_eq!(overview["schedule"]["enabled"], json!(true));
    assert_eq!(overview["schedule"]["time"], json!("04:00"));
    assert_eq!(overview["schedule"]["scan_mode"], json!("catch_up"));
    assert!(overview["schedule"]["next_run_at"].is_string());
    assert_eq!(overview["uploader_enabled"], json!(true));
    let event_loop_keys: BTreeSet<&str> = overview["event_loop"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        event_loop_keys,
        BTreeSet::from([
            "avg_ms",
            "current_ms",
            "interval_ms",
            "max_ms",
            "samples",
            "warning_count",
            "warning_threshold_ms",
        ])
    );
    assert_eq!(overview["event_loop"]["warning_threshold_ms"], json!(250.0));
    assert_eq!(overview["targets_total"], json!(0));
    assert_eq!(overview["targets_enabled"], json!(0));
    assert_eq!(
        overview["videos"],
        json!({
            "total": 0,
            "uploaded": 0,
            "downloaded": 0,
            "baseline": 0,
            "published_7d": 0,
            "baseline_missing_metadata": 0,
        })
    );
    assert_eq!(overview["temp_files_count"], json!(0));
    assert!(overview["disk"]["total_bytes"].as_u64().unwrap() > 0);
    assert!(
        overview["disk"]["free_bytes"].as_u64().unwrap()
            <= overview["disk"]["total_bytes"].as_u64().unwrap()
    );

    // Populate dynamic fields.
    let target = post_json(
        &client,
        &format!("{base}/api/targets"),
        &headers,
        &json!({"username": "overview-target", "target_type": "model"}),
    )
    .await;
    assert_eq!(target.status, 200);
    state
        .repo
        .upsert_video(
            "overview-video",
            &VideoUpsert::new("overview-video")
                .with_site("pornhub")
                .with_title("Overview Video")
                .with_uploader("alice"),
        )
        .await
        .unwrap();
    assert_eq!(
        put_json(
            &client,
            &format!("{base}/api/settings"),
            &headers,
            &json!({
                "ph_username": "owner",
                "ph_logged_in_username": "owner",
                "ph_cookie": "sess=1",
                "xh_cookie": "UID=1",
            }),
        )
        .await
        .status,
        200
    );
    let png = tiny_png();
    let upload = post_json(
        &client,
        &format!("{base}/api/settings/avatar"),
        &headers,
        &json!({
            "data_url": format!(
                "data:image/png;base64,{}",
                base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &png)
            ),
        }),
    )
    .await;
    assert_eq!(upload.status, 200);
    let avatar_url = upload.json()["avatar_url"].as_str().unwrap().to_owned();
    state.runtime.set_cookie_status(Some(true), "Cookie 有效");
    let running_job = state
        .repo
        .create_job("manual_urls", "Running overview", &Map::new())
        .await
        .unwrap();
    let running_id = running_job["id"].as_i64().unwrap();
    let mut fields = Map::new();
    fields.insert("status".to_owned(), json!("running"));
    fields.insert("export_text".to_owned(), json!("hidden export"));
    state.repo.update_job(running_id, &fields).await.unwrap();
    state.runtime.set_current_job_id(Some(running_id));
    state.runtime.set_cancelling_job_id(Some(running_id));
    state.runtime.set_queued_count(3);
    let temp_file = state.env.temp_dir().join("partial [vk1].mp4.tmp");
    std::fs::write(&temp_file, b"partial").unwrap();

    let populated = get(
        &client,
        &format!("{base}/api/overview"),
        &cookie_headers(&cookie),
    )
    .await
    .json();
    assert_eq!(populated["running"], json!(true));
    assert_eq!(populated["current_job"]["id"], json!(running_id));
    assert_eq!(populated["current_job"]["has_export_text"], json!(true));
    assert!(populated["current_job"].get("export_text").is_none());
    assert!(populated["current_job"].get("params_json").is_none());
    assert_eq!(populated["cancelling_job_id"], json!(running_id));
    assert_eq!(populated["queued_count"], json!(3));
    assert_eq!(populated["account"]["username"], json!("owner"));
    assert_eq!(populated["account"]["avatar_url"], json!(avatar_url));
    assert_eq!(populated["cookie"]["configured"], json!(true));
    assert_eq!(populated["cookie"]["username"], json!("owner"));
    assert_eq!(populated["cookie"]["valid"], json!(true));
    assert_eq!(populated["cookie"]["message"], json!("Cookie 有效"));
    assert_eq!(populated["xh_cookie"]["configured"], json!(true));
    assert_eq!(populated["xh_cookie"]["valid"], Value::Null);
    assert_eq!(populated["targets_total"], json!(1));
    assert_eq!(populated["targets_enabled"], json!(1));
    assert_eq!(populated["videos"]["total"], json!(1));
    assert_eq!(populated["temp_files_count"], json!(1));

    let healthy = get(&client, &format!("{base}/api/health"), &[]).await;
    assert_eq!(healthy.status, 200);
    assert_eq!(
        healthy.json(),
        json!({"status": "ok", "version": phdl_backend::APP_VERSION})
    );
    state.runtime.set_worker_healthy(false);
    let unhealthy = get(&client, &format!("{base}/api/health"), &[]).await;
    assert_eq!(unhealthy.status, 503);
    assert_eq!(
        unhealthy.json(),
        json!({"status": "worker_unavailable", "version": phdl_backend::APP_VERSION})
    );
    state.runtime.set_worker_healthy(true);

    cleanup(state, dir).await;
}

#[tokio::test]
async fn websocket_origin_unauth_snapshot_broadcast_resync_and_logout() {
    let (state, dir) = make_state("ws", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    // Invalid origin is rejected with HTTP 403.
    let bad_origin = connect_ws(
        &server.ws_url(),
        Some("https://evil.example"),
        Some(&cookie),
    )
    .await;
    match bad_origin {
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            assert_eq!(response.status().as_u16(), 403);
        }
        Err(other) => panic!("unexpected websocket error: {other:?}"),
        Ok(_) => panic!("invalid origin unexpectedly upgraded"),
    }

    // Unauthenticated connection upgrades then closes with 4401.
    let mut unauth = connect_ws(&server.ws_url(), Some(base), None)
        .await
        .expect("unauth websocket handshake");
    match ws_next(&mut unauth, Duration::from_secs(2)).await {
        WsEvent::Close(Some((code, reason))) => {
            assert_eq!(code, 4401);
            assert_eq!(reason, "Unauthorized");
        }
        other => panic!("expected 4401 close, got {other:?}"),
    }

    let mut ws = connect_ws(&server.ws_url(), Some(base), Some(&cookie))
        .await
        .expect("authenticated websocket");
    let snapshot = ws_next_json(&mut ws, Duration::from_secs(2)).await;
    assert_eq!(snapshot["type"], json!("snapshot"));
    let data = snapshot["data"].as_object().unwrap();
    let keys: BTreeSet<&str> = data.keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        BTreeSet::from([
            "cancelling_jobs",
            "live_progress",
            "logs",
            "scan_status",
            "scheduler_status",
        ])
    );
    assert!(data["logs"].is_array());
    assert!(data["live_progress"].is_object());
    assert!(data["scheduler_status"].is_object());
    assert!(data["scan_status"].is_object());
    assert!(data["cancelling_jobs"].is_array());

    state.events.broadcast("overview_changed", json!({}));
    let event = ws_next_type(&mut ws, "overview_changed", Duration::from_secs(2)).await;
    assert_eq!(event["data"], json!({}));
    assert!(event["ts"].is_string());

    state.events.emit_log("INFO", "hello ws", None);
    let log_event = ws_next_type(&mut ws, "log", Duration::from_secs(2)).await;
    assert_eq!(log_event["data"]["message"], json!("hello ws"));
    assert_eq!(log_event["data"]["level"], json!("INFO"));

    // Overflow the bounded subscriber queue with non-telemetry events -> resync_required.
    for _ in 0..520 {
        state.events.broadcast("history_changed", json!({}));
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut resync_count = 0usize;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        match ws_next(&mut ws, remaining).await {
            WsEvent::Json(value) if value["type"] == json!("resync_required") => {
                resync_count += 1;
                assert_eq!(value["data"], json!({}));
                break;
            }
            WsEvent::Json(_) => continue,
            other => panic!("unexpected websocket event while draining overflow: {other:?}"),
        }
    }
    assert_eq!(resync_count, 1);

    let logout = post_json(
        &client,
        &format!("{base}/api/auth/logout"),
        &headers,
        &json!({}),
    )
    .await;
    assert_eq!(logout.status, 200);
    match ws_next(&mut ws, Duration::from_secs(3)).await {
        WsEvent::Close(Some((code, reason))) => {
            assert_eq!(code, 4401);
            assert_eq!(reason, "Session invalidated");
        }
        other => panic!("expected 4401 close after logout, got {other:?}"),
    }

    cleanup(state, dir).await;
}

#[tokio::test]
async fn subscriptions_unsubscribe_and_target_delete_with_unsubscribe() {
    let (state, dir) = make_state("unsubscribe-api", None).await;
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let headers = cookie_and_origin(&cookie, base);

    let settings_patch = json!({
        "ph_cookie": "ss=ph_cookie_ok",
        "ph_logged_in_username": "hxiay",
        "xh_cookie": "UID=99; x_csrf_token=xh_csrf_1",
        "xh_logged_in_username": "NativePea222"
    });
    state
        .repo
        .patch_settings(settings_patch.as_object().unwrap())
        .await
        .unwrap();

    let unsub_calls = Arc::new(std::sync::Mutex::new(Vec::<(String, String, String)>::new()));
    let unsub_calls_c = unsub_calls.clone();
    state.set_parser_transport(Some(Arc::new(move |req| {
        let calls = unsub_calls_c.clone();
        Box::pin(async move {
            if req.method == "POST" {
                let body_text = req
                    .body
                    .as_deref()
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .unwrap_or_default();
                calls
                    .lock()
                    .unwrap()
                    .push((req.method.clone(), req.url.clone(), body_text));
                if req.url.contains("/api/front/subscribe/entity") {
                    return Ok(phdl_backend::parsers::client::RawHttpResponse {
                        status_code: 200,
                        text: json!({"message": "Unsubscribed"}).to_string(),
                        final_url: req.url,
                        ..phdl_backend::parsers::client::RawHttpResponse::default()
                    });
                }
                if req.url.contains("subscribe_remove_json") {
                    return Ok(phdl_backend::parsers::client::RawHttpResponse {
                        status_code: 200,
                        text: json!({"success": "PASS", "message": "Removed"}).to_string(),
                        final_url: req.url,
                        ..phdl_backend::parsers::client::RawHttpResponse::default()
                    });
                }
            }
            if req.url.contains("/model/ph-alice") {
                return Ok(phdl_backend::parsers::client::RawHttpResponse {
                    status_code: 200,
                    text: r#"<button class="buttonBase" data-id="555111" data-login="0"
                        data-unsubscribe-url="/user/subscribe_remove_json?id=555111&amp;token=phtok"
                        data-subscribed="1" type="button">Subscribed</button>"#
                        .to_owned(),
                    final_url: req.url,
                    ..phdl_backend::parsers::client::RawHttpResponse::default()
                });
            }
            if req.url.contains("/my/subscriptions/pornstars") {
                let init = json!({
                    "layoutPage": { "pornstars": [] },
                    "paginationProps": { "lastPageNumber": 1 }
                });
                return Ok(phdl_backend::parsers::client::RawHttpResponse {
                    status_code: 200,
                    text: format!("<script>window.initials={init};</script>"),
                    final_url: req.url,
                    ..phdl_backend::parsers::client::RawHttpResponse::default()
                });
            }
            if req.url.contains("/my/subscriptions/channels") {
                let init = json!({
                    "layoutPage": { "channels": [] },
                    "paginationProps": { "lastPageNumber": 1 }
                });
                return Ok(phdl_backend::parsers::client::RawHttpResponse {
                    status_code: 200,
                    text: format!("<script>window.initials={init};</script>"),
                    final_url: req.url,
                    ..phdl_backend::parsers::client::RawHttpResponse::default()
                });
            }
            if req.url.contains("/my/subscriptions/users") {
                let init = json!({
                    "subscriptionsUsersCollection": [{
                        "modelName": "userModel",
                        "id": 314739930,
                        "name": "scarlettxxx1",
                        "pageURL": "https://xhamster.com/users/scarlettxxx1"
                    }],
                    "subscriptionsUsersPaging": { "maxPages": 1 }
                });
                return Ok(phdl_backend::parsers::client::RawHttpResponse {
                    status_code: 200,
                    text: format!("<script>window.initials={init};</script>"),
                    final_url: req.url,
                    ..phdl_backend::parsers::client::RawHttpResponse::default()
                });
            }
            Ok(phdl_backend::parsers::client::RawHttpResponse {
                status_code: 404,
                text: String::new(),
                final_url: req.url,
                ..phdl_backend::parsers::client::RawHttpResponse::default()
            })
        })
    })));

    // The subscribed user and a same-name creator are independent targets.
    let xh_target = state
        .repo
        .upsert_target(
            &TargetUpsert::new("scarlettxxx1")
                .with_site("xhamster")
                .with_target_type("users"),
        )
        .await
        .unwrap();
    let xh_tid = xh_target["id"].as_i64().unwrap();
    let other = state
        .repo
        .upsert_target(
            &TargetUpsert::new("scarlettxxx1")
                .with_site("xhamster")
                .with_target_type("creator"),
        )
        .await
        .unwrap();
    let ph_target = state
        .repo
        .upsert_target(
            &TargetUpsert::new("ph-alice")
                .with_site("pornhub")
                .with_target_type("model"),
        )
        .await
        .unwrap();
    let ph_tid = ph_target["id"].as_i64().unwrap();

    // 1. GET /api/subscriptions?site=xhamster exposes unsubscribe entities
    let subs_resp = get(
        &client,
        &format!("{base}/api/subscriptions?site=xhamster"),
        &headers,
    )
    .await;
    assert_eq!(subs_resp.status, 200, "body={}", subs_resp.text());
    let subs_json = subs_resp.json();
    assert_eq!(
        subs_json["subscriptions"][0]["entities"],
        json!([{"entity_model": "userModel", "entity_id": 314739930}])
    );

    // 2. POST /api/subscriptions/unsubscribe with remove_target=true removes both remote sub and local target
    let stale = post_json(
        &client,
        &format!("{base}/api/subscriptions/unsubscribe"),
        &headers,
        &json!({
            "site": "xhamster", "type": "users", "username": "scarlettxxx1",
            "entities": [{"entity_model":"userModel","entity_id":314739930}],
            "remove_target": true, "remove_target_ids": [other["id"]]
        }),
    )
    .await;
    assert_eq!(stale.status, 409);
    assert!(unsub_calls.lock().unwrap().is_empty());
    assert!(state.repo.get_target(xh_tid).await.unwrap().is_some());
    let unsub_resp = post_json(
        &client,
        &format!("{base}/api/subscriptions/unsubscribe"),
        &headers,
        &json!({
            "site": "xhamster",
            "type": "users",
            "username": "scarlettxxx1",
            "entities": [{"entity_model": "userModel", "entity_id": 314739930}],
            "remove_target_ids": [xh_tid],
            "remove_target": true
        }),
    )
    .await;
    assert_eq!(unsub_resp.status, 200, "body={}", unsub_resp.text());
    let unsub_json = unsub_resp.json();
    assert_eq!(unsub_json["ok"], json!(true));
    assert_eq!(unsub_json["status"], json!("unsubscribed"));
    assert_eq!(unsub_json["removed_target_ids"], json!([xh_tid]));
    assert!(state.repo.get_target(xh_tid).await.unwrap().is_none());
    assert!(
        state
            .repo
            .get_target(other["id"].as_i64().unwrap())
            .await
            .unwrap()
            .is_some()
    );

    // 3. DELETE /api/targets/{ph_tid}?unsubscribe=true removes local target AND calls PornHub unsubscribe
    let del_resp = request(
        &client,
        wreq::Method::DELETE,
        &format!("{base}/api/targets/{ph_tid}?unsubscribe=true"),
        &headers,
        None,
    )
    .await;
    assert_eq!(del_resp.status, 200, "body={}", del_resp.text());
    let del_json = del_resp.json();
    assert_eq!(del_json["deleted"], json!(true));
    assert_eq!(del_json["unsubscribe"]["ok"], json!(true));
    assert_eq!(del_json["unsubscribe"]["status"], json!("unsubscribed"));
    assert!(state.repo.get_target(ph_tid).await.unwrap().is_none());

    // 4. Rejects unsupported collection types (liked / favorites)
    let bad_resp = post_json(
        &client,
        &format!("{base}/api/subscriptions/unsubscribe"),
        &headers,
        &json!({ "site": "pornhub", "type": "liked", "username": "_currentUser_" }),
    )
    .await;
    assert_eq!(bad_resp.status, 400);

    let calls = unsub_calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 2);
    assert!(calls[0].1.contains("/api/front/subscribe/entity"));
    assert!(calls[0].2.contains("\"state\":false"));
    assert!(
        calls[1]
            .1
            .contains("/user/subscribe_remove_json?id=555111&token=phtok")
    );

    cleanup(state, dir).await;
}

#[tokio::test]
async fn review_busy_port_must_not_cancel_active_jobs() {
    let (state, dir) = make_state("busy-port", None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    state.db.execute(
        "INSERT INTO jobs (kind, label, status, created_at) VALUES ('manual_urls', 'review', 'running', ?)",
        (utc_now_iso(),),
    ).await.unwrap();
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_phdl-server"))
            .env_clear()
            .current_dir(&dir)
            .env("PHDL_DATA_DIR", state.env.resolved_data_dir())
            .env("PHDL_HOST", "127.0.0.1")
            .env("PHDL_PORT", port.to_string())
            .env("PHDL_ADMIN_PASSWORD", PASSWORD)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    let row = state
        .db
        .fetch_one("SELECT status FROM jobs WHERE label='review'", ())
        .await
        .unwrap()
        .unwrap();
    cleanup(state, dir).await;
    assert!(!output.status.success(), "duplicate listener started");
    assert!(String::from_utf8_lossy(&output.stderr).contains("failed to bind"));
    assert_eq!(
        row["status"], "running",
        "a rejected startup changed an existing job"
    );
}

#[tokio::test]
async fn data_lock_rejects_a_second_server_on_a_different_port() {
    let (state, dir) = make_state("data-lock", None).await;
    let mut server = tokio::process::Command::new(env!("CARGO_BIN_EXE_phdl-server"));
    server
        .env_clear()
        .current_dir(&dir)
        .env("PHDL_DATA_DIR", state.env.resolved_data_dir())
        .env("PHDL_HOST", "127.0.0.1")
        .env("PHDL_PORT", "0")
        .env("PHDL_ADMIN_PASSWORD", PASSWORD)
        .kill_on_drop(true);
    let mut first = server.stdout(std::process::Stdio::null()).spawn().unwrap();
    // The secret is generated only after the server has taken the data lock.
    let key = state.env.resolved_data_dir().join(".secret_key");
    tokio::time::timeout(Duration::from_secs(8), async {
        while !key.exists() {
            assert!(first.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    state.db.execute("INSERT INTO jobs (kind, label, status, created_at) VALUES ('manual_urls', 'lock', 'running', ?)", (utc_now_iso(),)).await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(5), server.output()).await;
    first.kill().await.unwrap();
    let row = state
        .db
        .fetch_one("SELECT status FROM jobs WHERE label='lock'", ())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row["status"], "running");
    // The lock file persists, but a stopped process must release the lock.
    // Force a subsequent startup error and check it still leaves the queue alone.
    std::fs::remove_file(&key).unwrap();
    std::fs::create_dir(&key).unwrap();
    let invalid = tokio::time::timeout(Duration::from_secs(5), server.output())
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("failed to load secret key"));
    let row = state
        .db
        .fetch_one("SELECT status FROM jobs WHERE label='lock'", ())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row["status"], "running");
    cleanup(state, dir).await;
    let second = result.unwrap().unwrap();
    assert!(!second.status.success());
    assert!(String::from_utf8_lossy(&second.stderr).contains("failed to lock data directory"));
}

#[tokio::test]
async fn review_manual_baseline_rolls_back_when_enqueue_fails() {
    let (state, dir) = make_state("manual-baseline", None).await;
    let target = state
        .repo
        .upsert_target(
            &TargetUpsert::new("fixture")
                .with_site("pornhub")
                .with_target_type("model"),
        )
        .await
        .unwrap();
    let id = target["id"].as_i64().unwrap();
    let scheduled = || state.repo.list_targets_filtered(true, None, true);
    assert_eq!(scheduled().await.unwrap().len(), 1);
    state
        .db
        .execute(
            "CREATE TRIGGER fail_manual BEFORE INSERT ON jobs WHEN NEW.kind='baseline_sync'
         BEGIN SELECT RAISE(ABORT,'injected insert error'); END",
            (),
        )
        .await
        .unwrap();
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let res = post_json(
        &client,
        &format!("{base}/api/targets/{id}/sync-baseline?pages=1"),
        &cookie_and_origin(&cookie, base),
        &json!({}),
    )
    .await;
    let after = scheduled().await.unwrap();
    let jobs = state.repo.list_queued_job_ids().await.unwrap();
    state
        .db
        .execute("DROP TRIGGER fail_manual", ())
        .await
        .unwrap();
    let sync_url = format!("{base}/api/targets/{id}/sync-baseline");
    let headers = cookie_and_origin(&cookie, base);
    let first = post_json(
        &client,
        &format!("{sync_url}?pages=1"),
        &headers,
        &json!({}),
    )
    .await
    .json();
    let second = post_json(
        &client,
        &format!("{sync_url}?pages=2"),
        &headers,
        &json!({}),
    )
    .await
    .json();
    assert_eq!(first["reused"], false);
    assert_eq!(second["reused"], true);
    assert_eq!(first["job"]["id"], second["job"]["id"]);
    assert_eq!(second["job"]["params"]["pages"], "1-2");
    assert_eq!(state.tasks.queued_count(), 1);
    assert!(scheduled().await.unwrap().is_empty());
    cleanup(state, dir).await;
    assert_eq!(res.status, 500);
    assert!(jobs.is_empty());
    assert_eq!(
        after.len(),
        1,
        "the target disappeared from scheduled scans"
    );
}

async fn review_unsubscribe_case(
    label: &str,
    site: &str,
    response: &str,
) -> (Resp, bool, bool, usize) {
    use phdl_backend::parsers::client::RawHttpResponse;

    let (state, dir) = make_state(label, None).await;
    let settings = json!({
        "ph_cookie":"ss=fixture", "ph_logged_in_username":"sample",
        "xh_cookie":"UID=99; x_csrf_token=fixture",
    });
    state
        .repo
        .patch_settings(settings.as_object().unwrap())
        .await
        .unwrap();
    let is_xh = site == "xhamster";
    let kind = if is_xh { "users" } else { "model" };
    let user = TargetUpsert::new("example")
        .with_site(site)
        .with_target_type(kind);
    let target = state.repo.upsert_target(&user).await.unwrap();
    let id = target["id"].as_i64().unwrap();
    let channel = if is_xh {
        let spec = TargetUpsert::new("example")
            .with_site(site)
            .with_target_type("channel");
        let row = state.repo.upsert_target(&spec).await.unwrap();
        Some(row["id"].as_i64().unwrap())
    } else {
        None
    };
    let posts = Arc::new(AtomicUsize::new(0));
    let counter = posts.clone();
    let reply = response.to_owned();
    state.set_parser_transport(Some(Arc::new(move |req| {
        let (status_code, text) = if req.method == "POST" {
            counter.fetch_add(1, Ordering::SeqCst);
            (200, reply.clone())
        } else if req.url.ends_with("/subscriptions?page=1") {
            (200, r#"<ul id="moreData"><li><div class="user-flag"><a class="userLink" href="/model/example">Example</a></div></li></ul>"#.to_owned())
        } else {
            (404, String::new())
        };
        Box::pin(async move {
            Ok(RawHttpResponse { status_code, text, final_url:req.url, ..RawHttpResponse::default() })
        })
    })));
    let server = spawn_server(state.clone()).await;
    let client = http_client();
    let base = &server.base_url;
    let (cookie, _) = login(&client, base).await;
    let mut payload = json!({"site":site,"type":kind,"username":"example","remove_target":true});
    if is_xh {
        payload["entities"] = json!([{"entity_model":"userModel","entity_id":123}]);
    }
    let res = post_json(
        &client,
        &format!("{base}/api/subscriptions/unsubscribe"),
        &cookie_and_origin(&cookie, base),
        &payload,
    )
    .await;
    let user_kept = state.repo.get_target(id).await.unwrap().is_some();
    let channel_kept = match channel {
        Some(id) => state.repo.get_target(id).await.unwrap().is_some(),
        None => true,
    };
    cleanup(state, dir).await;
    (res, user_kept, channel_kept, posts.load(Ordering::SeqCst))
}

#[tokio::test]
async fn review_unsubscribe_preserves_unrelated_channel() {
    let (res, user, channel, posts) =
        review_unsubscribe_case("same-name", "xhamster", r#"{"message":"Unsubscribed"}"#).await;
    assert_eq!(res.status, 200, "{}", res.text());
    assert_eq!(posts, 1);
    assert!(!user);
    assert!(
        channel,
        "also removed the independent channel: {}",
        res.text()
    );
}

#[tokio::test]
async fn review_unsubscribe_xh_respects_explicit_failure() {
    let (res, user, _, posts) = review_unsubscribe_case(
        "xh-error",
        "xhamster",
        r#"{"success":false,"error":true,"message":"Operation failed"}"#,
    )
    .await;
    assert_eq!(posts, 1);
    assert!(user && res.json()["ok"] != true, "{}", res.text());
}

#[tokio::test]
async fn review_unsubscribe_ph_visible_card_is_not_absence() {
    let (res, user, _, posts) = review_unsubscribe_case("ph-card", "pornhub", "{}").await;
    assert_eq!(posts, 0);
    assert!(user && res.json()["ok"] != true, "{}", res.text());
}

#[tokio::test]
async fn unsubscribe_rejects_ambiguous_and_conflicting_replies() {
    for body in [
        r#"{}"#,
        r#"{"message":"not unsubscribed"}"#,
        r#"{"error":"server failure","message":"Unsubscribed"}"#,
        r#"[{"extras":{"result":false,"message":"Unsubscribed"}}]"#,
    ] {
        let (res, user, channel, _) = review_unsubscribe_case("ambiguous", "xhamster", body).await;
        assert!(user && channel && res.status == 502, "{}", res.text());
    }
}
