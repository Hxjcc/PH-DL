use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Redirect;
use axum::routing::get;
use phdl_backend::build_app;
use phdl_backend::config::EnvSettings;
use phdl_backend::parsers::client::{SiteHttpClient, SiteHttpClientConfig, SiteHttpError};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

struct TestServer {
    base_url: String,
    port: u16,
    handle: JoinHandle<()>,
}

impl TestServer {
    async fn start(app: Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test listener");
        let port = listener.local_addr().expect("listener addr").port();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            base_url: format!("http://127.0.0.1:{port}"),
            port,
            handle,
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn run_healthcheck(port: u16) -> std::process::Output {
    tokio::time::timeout(
        Duration::from_secs(5),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_phdl-server"))
            .arg("healthcheck")
            .env_clear()
            .env("PHDL_PORT", port.to_string())
            .output(),
    )
    .await
    .expect("healthcheck should finish within timeout")
    .expect("spawn healthcheck")
}

#[tokio::test]
async fn health_endpoint_returns_ok_and_security_headers() {
    let server = TestServer::start(build_app(&EnvSettings::default())).await;
    let client = wreq::Client::builder()
        .no_proxy()
        .build()
        .expect("build wreq client");
    let response = client
        .get(format!("{}/api/health", server.base_url))
        .send()
        .await
        .expect("GET /api/health");

    assert_eq!(response.status().as_u16(), 200);
    let headers = response.headers().clone();
    let body = response.text().await.expect("read health body");
    let payload: serde_json::Value = serde_json::from_str(&body).expect("parse health json");
    assert_eq!(
        payload,
        serde_json::json!({"status": "ok", "version": phdl_backend::APP_VERSION})
    );
    assert_eq!(
        headers
            .get("x-content-type-options")
            .and_then(|value| value.to_str().ok()),
        Some("nosniff")
    );
    assert_eq!(
        headers
            .get("x-frame-options")
            .and_then(|value| value.to_str().ok()),
        Some("DENY")
    );
    assert_eq!(
        headers
            .get("referrer-policy")
            .and_then(|value| value.to_str().ok()),
        Some("no-referrer")
    );
    assert_eq!(
        headers
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("private, no-store")
    );
}

#[tokio::test]
async fn cors_allows_configured_origin_with_credentials_without_panicking() {
    let settings = EnvSettings {
        allowed_origins: "https://panel.example.com/".to_owned(),
        ..EnvSettings::default()
    };
    let server = TestServer::start(build_app(&settings)).await;
    let client = wreq::Client::builder()
        .no_proxy()
        .build()
        .expect("build wreq client");
    let response = client
        .get(format!("{}/api/health", server.base_url))
        .header("Origin", "https://panel.example.com")
        .send()
        .await
        .expect("GET /api/health with CORS origin");

    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .and_then(|value| value.to_str().ok()),
        Some("https://panel.example.com")
    );
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-credentials")
            .and_then(|value| value.to_str().ok()),
        Some("true")
    );
}

#[tokio::test]
async fn healthcheck_subcommand_uses_health_endpoint() {
    let server = TestServer::start(build_app(&EnvSettings::default())).await;
    let output = run_healthcheck(server.port).await;
    assert!(
        output.status.success(),
        "healthcheck stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind unused port");
    let closed_port = listener.local_addr().expect("unused addr").port();
    drop(listener);
    let output = run_healthcheck(closed_port).await;
    assert!(!output.status.success());
}

#[tokio::test]
async fn site_http_client_get_text_and_bytes_return_status_and_body() {
    let app = Router::new()
        .route("/text", get(|| async { "hello wreq" }))
        .route("/bytes", get(|| async { vec![0u8, 159, 146, 150] }))
        .route(
            "/missing",
            get(|| async { (StatusCode::NOT_FOUND, "missing") }),
        );
    let server = TestServer::start(app).await;
    let client = SiteHttpClient::new(
        SiteHttpClientConfig::new("pornhub")
            .timeout(Duration::from_secs(5))
            .max_retries(0),
    )
    .expect("build SiteHttpClient");

    let text = client
        .get_text(&format!("{}/text", server.base_url))
        .await
        .expect("get_text");
    assert_eq!(text.status.as_u16(), 200);
    assert_eq!(text.final_url, format!("{}/text", server.base_url));
    assert_eq!(text.body, "hello wreq");

    let bytes = client
        .get_bytes(&format!("{}/bytes", server.base_url))
        .await
        .expect("get_bytes");
    assert_eq!(bytes.status.as_u16(), 200);
    assert_eq!(bytes.body, vec![0, 159, 146, 150]);

    let missing = client
        .get_text(&format!("{}/missing", server.base_url))
        .await
        .expect("404 should still return a clean response");
    assert_eq!(missing.status.as_u16(), 404);
    assert_eq!(missing.body, "missing");
}

#[derive(Clone)]
struct CookieState {
    log: Arc<Mutex<Vec<Option<String>>>>,
    redirect_target: Option<String>,
}

fn record_cookie(state: &CookieState, headers: &HeaderMap) {
    let cookie = headers
        .get(header::COOKIE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    state.log.lock().expect("cookie log lock").push(cookie);
}

async fn handle_record(State(state): State<CookieState>, headers: HeaderMap) -> &'static str {
    record_cookie(&state, &headers);
    "ok"
}

async fn handle_redirect(State(state): State<CookieState>, headers: HeaderMap) -> Redirect {
    record_cookie(&state, &headers);
    Redirect::temporary(
        state
            .redirect_target
            .as_deref()
            .expect("redirect target configured"),
    )
}

#[tokio::test]
async fn site_http_client_cookie_is_only_sent_to_allowed_origin_and_not_leaked_on_redirect() {
    let log_b = Arc::new(Mutex::new(Vec::new()));
    let server_b = TestServer::start(
        Router::new()
            .route("/cross", get(handle_record))
            .with_state(CookieState {
                log: log_b.clone(),
                redirect_target: None,
            }),
    )
    .await;

    let log_a = Arc::new(Mutex::new(Vec::new()));
    let server_a = TestServer::start(
        Router::new()
            .route("/allowed", get(handle_record))
            .route("/redirect", get(handle_redirect))
            .with_state(CookieState {
                log: log_a.clone(),
                redirect_target: Some(format!("{}/cross", server_b.base_url)),
            }),
    )
    .await;

    let allowed_prefix = server_a.base_url.clone();
    let cookie = "sid=top-secret; lang=en";
    let client = SiteHttpClient::new(
        SiteHttpClientConfig::new("pornhub")
            .cookie(cookie)
            .timeout(Duration::from_secs(5))
            .max_retries(0)
            .allow_cookie_url(move |url| url.starts_with(&allowed_prefix)),
    )
    .expect("build SiteHttpClient");

    let allowed = client
        .get_text(&format!("{}/allowed", server_a.base_url))
        .await
        .expect("allowed origin fetch");
    assert_eq!(allowed.status.as_u16(), 200);
    assert_eq!(allowed.body, "ok");

    let redirected = client
        .get_text(&format!("{}/redirect", server_a.base_url))
        .await
        .expect("redirect fetch");
    assert_eq!(redirected.status.as_u16(), 200);
    assert_eq!(redirected.final_url, format!("{}/cross", server_b.base_url));
    assert_eq!(redirected.body, "ok");

    let log_a_values = log_a.lock().expect("cookie log lock").clone();
    assert_eq!(
        log_a_values,
        vec![Some(cookie.to_owned()), Some(cookie.to_owned())]
    );
    let log_b_values = log_b.lock().expect("cookie log lock").clone();
    assert_eq!(
        log_b_values,
        vec![None],
        "cookie must not be sent on a cross-origin redirect hop"
    );
}

#[tokio::test]
async fn site_http_client_default_policy_does_not_send_cookies_to_localhost() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let server = TestServer::start(
        Router::new()
            .route("/allowed", get(handle_record))
            .with_state(CookieState {
                log: log.clone(),
                redirect_target: None,
            }),
    )
    .await;
    let client = SiteHttpClient::new(
        SiteHttpClientConfig::new("pornhub")
            .cookie("sid=secret")
            .timeout(Duration::from_secs(5))
            .max_retries(0),
    )
    .expect("build SiteHttpClient");

    let response = client
        .get_text(&format!("{}/allowed", server.base_url))
        .await
        .expect("localhost fetch");
    assert_eq!(response.status.as_u16(), 200);
    assert_eq!(*log.lock().expect("cookie log lock"), vec![None]);
}

#[test]
fn site_http_client_accepts_http_and_socks5_proxy_urls() {
    for proxy in [
        "http://127.0.0.1:8080",
        "socks5://127.0.0.1:1080",
        "socks5h://127.0.0.1:1080",
    ] {
        SiteHttpClient::new(SiteHttpClientConfig::new("pornhub").proxy_url(proxy))
            .unwrap_or_else(|err| panic!("proxy {proxy} should be accepted: {err}"));
    }
    let error =
        SiteHttpClient::new(SiteHttpClientConfig::new("pornhub").proxy_url("ftp://127.0.0.1:21"))
            .expect_err("ftp proxy must be rejected");
    assert!(matches!(error, SiteHttpError::InvalidProxy(_)));
}

async fn handle_slow() -> &'static str {
    tokio::time::sleep(Duration::from_millis(300)).await;
    "late"
}

#[tokio::test]
async fn site_http_client_enforces_timeout() {
    let server = TestServer::start(Router::new().route("/slow", get(handle_slow))).await;
    let client = SiteHttpClient::new(
        SiteHttpClientConfig::new("pornhub")
            .timeout(Duration::from_millis(50))
            .max_retries(0),
    )
    .expect("build SiteHttpClient");

    let error = client
        .get_text(&format!("{}/slow", server.base_url))
        .await
        .expect_err("slow response must time out");
    assert!(
        matches!(error, SiteHttpError::Timeout(_)),
        "unexpected error: {error:?}"
    );
}

#[derive(Clone)]
struct FlakyState {
    hits: Arc<AtomicUsize>,
}

async fn handle_flaky(State(state): State<FlakyState>) -> (StatusCode, &'static str) {
    let count = state.hits.fetch_add(1, Ordering::SeqCst);
    if count < 2 {
        (StatusCode::SERVICE_UNAVAILABLE, "retry")
    } else {
        (StatusCode::OK, "ok")
    }
}

#[tokio::test]
async fn site_http_client_retries_transient_failures() {
    let hits = Arc::new(AtomicUsize::new(0));
    let server = TestServer::start(
        Router::new()
            .route("/flaky", get(handle_flaky))
            .with_state(FlakyState { hits: hits.clone() }),
    )
    .await;
    let client = SiteHttpClient::new(
        SiteHttpClientConfig::new("pornhub")
            .timeout(Duration::from_secs(5))
            .max_retries(2)
            .retry_delay_base(Duration::from_millis(1))
            .retry_delay_max(Duration::from_millis(5)),
    )
    .expect("build SiteHttpClient");

    let response = client
        .get_text(&format!("{}/flaky", server.base_url))
        .await
        .expect("flaky fetch");
    assert_eq!(response.status.as_u16(), 200);
    assert_eq!(response.body, "ok");
    assert_eq!(hits.load(Ordering::SeqCst), 3);
}

fn temp_data_dir(label: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    std::env::temp_dir().join(format!(
        "phdl-phase0-{label}-{}-{nanos}",
        std::process::id()
    ))
}

#[tokio::test]
async fn healthcheck_subcommand_reads_dotenv_fallback() {
    let server = TestServer::start(build_app(&EnvSettings::default())).await;
    let dir = temp_data_dir("dotenv");
    std::fs::create_dir_all(&dir).expect("create temp dir");
    std::fs::write(dir.join(".env"), format!("PHDL_PORT={}\n", server.port)).expect("write .env");

    let output = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_phdl-server"))
            .arg("healthcheck")
            .env_clear()
            .current_dir(&dir)
            .output(),
    )
    .await
    .expect("healthcheck should finish within timeout")
    .expect("spawn healthcheck");
    let _ = std::fs::remove_dir_all(&dir);

    assert!(
        output.status.success(),
        "healthcheck stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn startup_password_guard_rejects_empty_and_default_passwords() {
    let data_dir = temp_data_dir("reject");
    for password in ["", "   ", "admin", "change-me-strong-password", " admin "] {
        let output = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::process::Command::new(env!("CARGO_BIN_EXE_phdl-server"))
                .env_clear()
                .env("PHDL_ADMIN_PASSWORD", password)
                .env("PHDL_DATA_DIR", &data_dir)
                .env("PHDL_HOST", "127.0.0.1")
                .env("PHDL_PORT", "0")
                .output(),
        )
        .await
        .expect("server should exit quickly")
        .expect("run phdl-server");
        assert!(
            !output.status.success(),
            "password {password:?} should be rejected"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("PHDL_ADMIN_PASSWORD"), "stderr: {stderr}");
    }

    let output = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_phdl-server"))
            .env_clear()
            .env("PHDL_DATA_DIR", &data_dir)
            .env("PHDL_HOST", "127.0.0.1")
            .env("PHDL_PORT", "0")
            .output(),
    )
    .await
    .expect("server should exit quickly")
    .expect("run phdl-server");
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("PHDL_ADMIN_PASSWORD"));
}

#[tokio::test]
async fn startup_password_guard_allows_default_password_when_explicitly_allowed() {
    let data_dir = temp_data_dir("allow");
    let probe = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind probe listener");
    let port = probe.local_addr().expect("probe addr").port();
    drop(probe);

    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_phdl-server"))
        .env_clear()
        .env("PHDL_ADMIN_PASSWORD", "admin")
        .env("PHDL_ALLOW_INSECURE_DEFAULT_PASSWORD", "true")
        .env("PHDL_DATA_DIR", &data_dir)
        .env("PHDL_HOST", "127.0.0.1")
        .env("PHDL_PORT", port.to_string())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn phdl-server");

    let client = wreq::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(500))
        .build()
        .expect("build wreq client");
    let url = format!("http://127.0.0.1:{port}/api/health");
    let mut healthy = false;
    for _ in 0..50 {
        if let Ok(response) = client.get(&url).send().await
            && response.status().as_u16() == 200
        {
            healthy = true;
            break;
        }
        if let Ok(Some(status)) = child.try_wait() {
            panic!("server exited early with status {status}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let _ = child.kill().await;
    let _ = child.wait().await;
    let _ = std::fs::remove_dir_all(&data_dir);
    assert!(
        healthy,
        "server should start when insecure default password is explicitly allowed"
    );
}

#[tokio::test]
async fn oversized_chunked_page_is_rejected_without_waiting_for_eof() {
    use futures_util::StreamExt;

    let app = Router::new().route(
        "/oversized",
        get(|| async {
            let chunks = futures_util::stream::iter(0..129)
                .map(|_| Ok::<_, std::io::Error>(vec![b'x'; 65536]))
                .chain(futures_util::stream::pending());
            axum::body::Body::from_stream(chunks)
        }),
    );
    let server = TestServer::start(app).await;
    let client = SiteHttpClient::new(
        SiteHttpClientConfig::new("pornhub")
            .timeout(Duration::from_secs(15))
            .max_retries(0),
    )
    .unwrap();
    let url = format!("{}/oversized", server.base_url);
    let result = tokio::time::timeout(Duration::from_secs(5), client.get_text(&url))
        .await
        .expect("receiver waited for EOF instead of stopping at the limit");
    assert!(matches!(result, Err(SiteHttpError::PageTooLarge)));
}
