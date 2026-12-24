//! Phase 4 full API parity, security matrix, frontend JSON schema, and SQLite
//! compatibility verification tests.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{HeaderValue, Method, Request, StatusCode, header};
use serde_json::{Map, Value, json};
use tower::ServiceExt;

use phdl_backend::api::build_router;
use phdl_backend::auth::{AuthManager, SESSION_COOKIE_NAME};
use phdl_backend::config::EnvSettings;
use phdl_backend::db::repo::{JobItemInput, TargetUpsert, VideoQuery, VideoUpsert};
use phdl_backend::db::schema::{SCHEMA_SQL, SCHEMA_VERSION};
use phdl_backend::db::{Database, Repository};
use phdl_backend::events::EventBus;
use phdl_backend::loop_monitor::EventLoopMonitor;
use phdl_backend::parsers::client::{RawHttpRequest, RawHttpResponse};
use phdl_backend::services::avatar_cache::AvatarCacheService;
use phdl_backend::state::AppState;

const TEST_PASSWORD: &str = "phase4-parity-password-12345";
static COUNTER: AtomicU64 = AtomicU64::new(1);

fn unique_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let dir = std::env::temp_dir().join(format!("phdl-phase4-{label}-{pid}-{n}"));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp test dir");
    dir
}

struct TempDirGuard(PathBuf);
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn make_state(label: &str) -> (AppState, TempDirGuard) {
    let dir = unique_dir(label);
    let env = EnvSettings {
        data_dir: dir.clone(),
        admin_password: TEST_PASSWORD.to_owned(),
        secret_key: "phase4-test-secret-key-at-least-32-bytes-long".to_owned(),
        ..Default::default()
    };
    env.ensure_dirs().expect("ensure dirs");
    let db = Database::new(env.db_path());
    db.connect().await.expect("connect db");
    let repo = Repository::with_rclone_bin(db.clone(), &env.rclone_bin);
    let auth = AuthManager::from_env(&env, &env.secret_key);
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
    (state, TempDirGuard(dir))
}

async fn login_cookie(app: &Router) -> String {
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/auth/login")
        .header(header::HOST, "localhost")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"password": TEST_PASSWORD}).to_string()))
        .expect("login req");
    let resp = app.clone().oneshot(req).await.expect("login resp");
    assert_eq!(resp.status(), StatusCode::OK);
    let set_cookie = resp
        .headers()
        .get(header::SET_COOKIE)
        .expect("set-cookie header")
        .to_str()
        .expect("utf8 cookie");
    set_cookie
        .split(';')
        .next()
        .expect("cookie pair")
        .to_owned()
}

async fn json_body(resp: axum::response::Response) -> Value {
    let bytes = to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .expect("read body");
    serde_json::from_slice(&bytes).expect("parse json body")
}

fn assert_security_headers(headers: &axum::http::HeaderMap, context: &str) {
    assert_eq!(
        headers
            .get("x-content-type-options")
            .and_then(|v| v.to_str().ok()),
        Some("nosniff"),
        "missing nosniff on {context}"
    );
    assert_eq!(
        headers.get("x-frame-options").and_then(|v| v.to_str().ok()),
        Some("DENY"),
        "missing DENY on {context}"
    );
    assert_eq!(
        headers.get("referrer-policy").and_then(|v| v.to_str().ok()),
        Some("no-referrer"),
        "missing no-referrer on {context}"
    );
    assert_eq!(
        headers.get("cache-control").and_then(|v| v.to_str().ok()),
        Some("private, no-store"),
        "missing private, no-store on {context}"
    );
}

#[tokio::test]
async fn all_http_routes_auth_origin_and_security_headers_matrix() {
    let (state, _guard) = make_state("route-matrix").await;
    let app = build_router(state.clone());

    let public_routes: Vec<(Method, &str)> = vec![
        (Method::GET, "/api/health"),
        (Method::POST, "/api/auth/login"),
        (Method::POST, "/api/auth/logout"),
        (Method::GET, "/api/auth/me"),
    ];

    let protected_routes: Vec<(Method, &str)> = vec![
        (Method::GET, "/api/overview"),
        (Method::GET, "/api/subscriptions"),
        (Method::POST, "/api/subscriptions/unsubscribe"),
        (Method::GET, "/api/settings"),
        (Method::PUT, "/api/settings"),
        (Method::POST, "/api/settings/cookie/test"),
        (Method::POST, "/api/settings/cookie/import"),
        (Method::POST, "/api/settings/cookie/refresh"),
        (Method::GET, "/api/settings/cookie/refresh/status"),
        (Method::POST, "/api/settings/xh-cookie/test"),
        (Method::POST, "/api/settings/xh-cookie/import"),
        (Method::POST, "/api/settings/xh-cookie/refresh"),
        (Method::GET, "/api/settings/xh-cookie/refresh/status"),
        (Method::POST, "/api/settings/yescaptcha/test"),
        (Method::GET, "/api/settings/rclone/remotes"),
        (Method::POST, "/api/settings/rclone/test"),
        (Method::GET, "/api/settings/avatar"),
        (Method::POST, "/api/settings/avatar"),
        (Method::DELETE, "/api/settings/avatar"),
        (Method::GET, "/api/settings/logs"),
        (Method::DELETE, "/api/settings/logs"),
        (Method::POST, "/api/settings/notify/test"),
        (Method::GET, "/api/targets"),
        (Method::POST, "/api/targets"),
        (Method::POST, "/api/targets/batch"),
        (Method::POST, "/api/targets/run-update"),
        (Method::POST, "/api/targets/1/sync-baseline"),
        (Method::GET, "/api/targets/1/avatar/abcdef012345"),
        (Method::PATCH, "/api/targets/1"),
        (Method::DELETE, "/api/targets/1"),
        (Method::GET, "/api/videos"),
        (Method::POST, "/api/videos/metadata/enrich"),
        (Method::POST, "/api/videos/batch-delete"),
        (Method::POST, "/api/videos/vk_demo/redownload"),
        (Method::GET, "/api/videos/vk_demo/playback"),
        (Method::GET, "/api/videos/vk_demo/playback/ticket1/0"),
        (
            Method::GET,
            "/api/videos/vk_demo/playback/ticket1/0/playlist.m3u8",
        ),
        (Method::GET, "/api/videos/vk_demo/playback/ticket1/0/seg/0"),
        (Method::DELETE, "/api/videos/vk_demo"),
        (Method::GET, "/api/jobs"),
        (Method::POST, "/api/jobs"),
        (Method::GET, "/api/jobs/temp-files"),
        (Method::DELETE, "/api/jobs/temp-files"),
        (Method::POST, "/api/jobs/temp-files/resume"),
        (Method::POST, "/api/jobs/batch-delete"),
        (Method::POST, "/api/jobs/1/cancel"),
        (Method::POST, "/api/jobs/1/retry-failed"),
        (Method::GET, "/api/jobs/1"),
        (Method::DELETE, "/api/jobs/1"),
    ];

    // Match each explicit Axum method against a concrete path in the matrix.
    // A fixed count alone would not detect a newly registered endpoint.
    let registrations = include_str!("../src/api/mod.rs");
    let method_re = regex::Regex::new(r"\b(get|post|put|patch|delete|head|options)\s*\(").unwrap();
    let param_re = regex::Regex::new(r"^\{[^}]+\}$").unwrap();
    let mut uncovered = public_routes
        .iter()
        .chain(&protected_routes)
        .collect::<Vec<_>>();
    for registration in registrations.split(".route(").skip(1) {
        let (path, methods) = registration
            .trim_start()
            .strip_prefix('"')
            .unwrap()
            .split_once('"')
            .unwrap();
        if path == "/api/ws" {
            continue; // tested via an actual WebSocket handshake
        }
        let pattern = path
            .split('/')
            .map(|part| {
                if param_re.is_match(part) {
                    "[^/]+".to_owned()
                } else {
                    regex::escape(part)
                }
            })
            .collect::<Vec<_>>()
            .join("/");
        let matcher = regex::Regex::new(&format!("^{pattern}$")).unwrap();
        let handlers = methods
            .split(".route_layer(")
            .next()
            .unwrap()
            .split(".merge(")
            .next()
            .unwrap();
        for captures in method_re.captures_iter(handlers) {
            let verb = &captures[1];
            let index = uncovered
                .iter()
                .position(|(method, url)| {
                    method.as_str().eq_ignore_ascii_case(verb) && matcher.is_match(url)
                })
                .unwrap_or_else(|| panic!("missing route matrix coverage for {verb} {path}"));
            uncovered.swap_remove(index);
        }
    }
    assert!(uncovered.is_empty(), "stale route cases: {uncovered:?}");

    // 1. Every protected route rejects unauthenticated requests with 401 and sets security headers.
    for (method, path) in &protected_routes {
        let req = Request::builder()
            .method(method.clone())
            .uri(*path)
            .header(header::HOST, "localhost")
            .body(Body::empty())
            .expect("build req");
        let resp = app.clone().oneshot(req).await.expect("oneshot");
        assert_eq!(
            resp.status(),
            StatusCode::UNAUTHORIZED,
            "expected 401 for unauthenticated {method} {path}"
        );
        assert_security_headers(resp.headers(), &format!("401 {method} {path}"));
    }

    // 2. Every mutating route (public + protected) rejects untrusted cross-origin with 403.
    let cookie = login_cookie(&app).await;
    for (method, path) in public_routes.iter().chain(protected_routes.iter()) {
        if !matches!(
            *method,
            Method::POST | Method::PUT | Method::PATCH | Method::DELETE
        ) {
            continue;
        }
        let req = Request::builder()
            .method(method.clone())
            .uri(*path)
            .header(header::HOST, "localhost")
            .header(header::ORIGIN, "https://evil.example")
            .header(header::COOKIE, &cookie)
            .body(Body::empty())
            .expect("build cross-origin req");
        let resp = app.clone().oneshot(req).await.expect("oneshot");
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "expected 403 for cross-origin {method} {path}"
        );
        assert_security_headers(resp.headers(), &format!("403 {method} {path}"));
    }

    // 3. Public GET routes succeed without auth and include security headers.
    for (method, path) in [(Method::GET, "/api/health"), (Method::GET, "/api/auth/me")] {
        let req = Request::builder()
            .method(method.clone())
            .uri(path)
            .header(header::HOST, "localhost")
            .body(Body::empty())
            .expect("public get");
        let resp = app.clone().oneshot(req).await.expect("oneshot");
        assert_eq!(resp.status(), StatusCode::OK, "public {method} {path}");
        assert_security_headers(resp.headers(), &format!("200 {method} {path}"));
    }

    state.db.close().await.expect("close db");
}

#[tokio::test]
async fn frontend_json_schema_parity_for_core_endpoints() {
    let (state, _guard) = make_state("schema-parity").await;
    let app = build_router(state.clone());
    let cookie = login_cookie(&app).await;

    // Seed target, video, job, job item, and temp file.
    let target = state
        .repo
        .upsert_target(&TargetUpsert {
            site: "pornhub".to_owned(),
            username: "schema_creator".to_owned(),
            target_type: "model".to_owned(),
            display_name: "Schema Creator".to_owned(),
            enabled: true,
            preferred_quality: "1080p".to_owned(),
            avatar_url: "https://cdn.example/avatar.jpg".to_owned(),
            init_baseline: false,
        })
        .await
        .expect("upsert target");
    assert!(target.get("id").and_then(Value::as_i64).is_some());

    state
        .repo
        .upsert_video(
            "vk_schema_1",
            &VideoUpsert {
                viewkey: "vk_schema_1".to_owned(),
                site: "pornhub".to_owned(),
                title: "Sample Video".to_owned(),
                uploader: "schema_creator".to_owned(),
                uploader_display_name: "Schema Creator".to_owned(),
                target_type: "model".to_owned(),
                video_page_url: "https://www.pornhub.com/view_video.php?viewkey=vk_schema_1"
                    .to_owned(),
                quality: "1080p".to_owned(),
                status: "uploaded".to_owned(),
                file_size: 123456,
                local_path: String::new(),
                remote_path: "pikpak:Pornhub/schema_creator/sample.mp4".to_owned(),
                upload_requested: Some(true),
                published_at: "2026-12-15".to_owned(),
                duration_seconds: 321,
                ..VideoUpsert::default()
            },
        )
        .await
        .expect("upsert video");

    let mut job_params = Map::new();
    job_params.insert(
        "urls".to_owned(),
        json!(["https://www.pornhub.com/view_video.php?viewkey=vk_schema_1"]),
    );
    let job = state
        .repo
        .create_job("manual_urls", "Schema Job", &job_params)
        .await
        .expect("create job");
    let job_id = job["id"].as_i64().expect("job id");
    state
        .repo
        .add_job_items(
            job_id,
            &[JobItemInput {
                site: "pornhub".to_owned(),
                viewkey: "vk_schema_1".to_owned(),
                title: "Sample Video".to_owned(),
                uploader: "schema_creator".to_owned(),
                target_type: "model".to_owned(),
                page_url: "https://www.pornhub.com/view_video.php?viewkey=vk_schema_1".to_owned(),
                download_url: "https://cdn.secret.example/video.m3u8?token=secret123".to_owned(),
                video_format: "hls".to_owned(),
                referer_url: "https://www.pornhub.com/view_video.php?viewkey=vk_schema_1"
                    .to_owned(),
                quality: "1080p".to_owned(),
                status: "pending".to_owned(),
                upload_requested: Some(true),
                published_at: "2026-12-15".to_owned(),
                duration_seconds: 321,
                ..JobItemInput::default()
            }],
        )
        .await
        .expect("add job items");

    let temp_folder = state.env.temp_dir().join("schema_creator");
    std::fs::create_dir_all(&temp_folder).expect("mkdir temp");
    std::fs::write(
        temp_folder.join("Sample [vk_schema_1].mp4.tmp"),
        vec![0u8; 4096],
    )
    .expect("write temp file");

    let get_json = |uri: &'static str| {
        let app = app.clone();
        let cookie = cookie.clone();
        async move {
            let req = Request::builder()
                .method(Method::GET)
                .uri(uri)
                .header(header::HOST, "localhost")
                .header(header::COOKIE, &cookie)
                .body(Body::empty())
                .expect("get req");
            let resp = app.oneshot(req).await.expect("resp");
            assert_eq!(resp.status(), StatusCode::OK, "GET {uri}");
            json_body(resp).await
        }
    };

    // 1. /api/overview exact top-level + nested schema matching OverviewResponse
    let overview = get_json("/api/overview").await;
    let ov_keys: BTreeSet<&str> = overview
        .as_object()
        .expect("overview obj")
        .keys()
        .map(String::as_str)
        .collect();
    let expected_ov: BTreeSet<&str> = [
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
    assert_eq!(ov_keys, expected_ov);
    assert_eq!(overview["targets_total"], json!(1));
    assert_eq!(overview["temp_files_count"], json!(1));
    for key in ["configured", "username", "valid", "message"] {
        assert!(overview["cookie"].get(key).is_some(), "cookie.{key}");
        assert!(overview["xh_cookie"].get(key).is_some(), "xh_cookie.{key}");
    }
    for key in ["enabled", "time", "scan_mode", "next_run_at"] {
        assert!(overview["schedule"].get(key).is_some(), "schedule.{key}");
    }
    for key in [
        "current_ms",
        "avg_ms",
        "max_ms",
        "warning_count",
        "warning_threshold_ms",
    ] {
        assert!(
            overview["event_loop"].get(key).is_some(),
            "event_loop.{key}"
        );
    }
    for key in [
        "total",
        "uploaded",
        "downloaded",
        "baseline",
        "published_7d",
        "baseline_missing_metadata",
    ] {
        assert!(overview["videos"].get(key).is_some(), "videos.{key}");
    }
    assert!(overview["disk"]["free_bytes"].is_number());
    assert!(overview["disk"]["total_bytes"].is_number());

    // 2. /api/settings exact RuntimeSettings + SelectorSettings keys
    let settings_resp = get_json("/api/settings").await;
    let settings_obj = settings_resp["settings"].as_object().expect("settings obj");
    let expected_settings_keys = [
        "ph_username",
        "ph_password",
        "ph_logged_in_username",
        "ph_cookie",
        "xh_username",
        "xh_password",
        "xh_cookie",
        "xh_logged_in_username",
        "account_avatar_version",
        "has_cookie",
        "has_xh_cookie",
        "yescaptcha_enabled",
        "yescaptcha_client_key",
        "yescaptcha_ph_task_type",
        "yescaptcha_xh_task_type",
        "yescaptcha_timeout_seconds",
        "proxy_url",
        "request_timeout",
        "max_retries_page_fetch",
        "retry_delay_base",
        "retry_delay_max",
        "page_delay_min",
        "page_delay_max",
        "max_concurrent_downloads",
        "max_concurrent_video_details",
        "max_concurrent_list_pages",
        "download_attempts",
        "min_file_size_bytes",
        "preferred_quality",
        "xh_preferred_codec",
        "upload_batch_size",
        "upload_workers",
        "max_pending_upload_files",
        "min_free_disk_gb",
        "uploader_enabled",
        "rclone_bin",
        "rclone_remote",
        "rclone_backup_remotes",
        "rclone_remote_strategy",
        "rclone_remote_base_dir",
        "rclone_xh_remote_base_dir",
        "rclone_transfers",
        "rclone_checkers",
        "rclone_pikpak_upload_concurrency",
        "rclone_pikpak_chunk_size",
        "rclone_drive_chunk_size",
        "rclone_drive_stop_on_upload_limit",
        "rclone_extra_flags",
        "rclone_checksum_mode",
        "rclone_ignore_checksum",
        "rclone_ignore_size",
        "rclone_verify_download",
        "rclone_tpslimit",
        "rclone_tpslimit_burst",
        "rclone_log_level",
        "rclone_timeout_seconds",
        "schedule_enabled",
        "schedule_time",
        "update_target_concurrency",
        "update_scan_mode",
        "notify_if_no_updates",
        "serverchan_enabled",
        "serverchan_send_key",
        "serverchan_api_url",
        "selectors",
    ];
    for key in expected_settings_keys {
        assert!(settings_obj.contains_key(key), "missing settings.{key}");
    }
    let selectors_obj = settings_obj["selectors"]
        .as_object()
        .expect("selectors obj");
    for key in [
        "list_page_main_containers",
        "list_page_li_in_container",
        "list_page_li_fallback",
        "list_page_video_link_tag_primary",
        "list_page_video_link_tag_fallback_href",
        "list_page_video_image_for_title",
        "list_page_video_span_div_for_title",
        "detail_page_h1_titles",
        "detail_page_og_title_meta",
        "detail_page_title_tag",
        "detail_page_uploader_container",
        "detail_page_uploader_link_in_container",
        "subs_page_main_container",
        "subs_page_user_link_in_container",
        "pornstar_page_video_container_check",
    ] {
        assert!(selectors_obj.contains_key(key), "missing selectors.{key}");
    }
    assert!(settings_resp["cookie_status"]["valid"].is_null());
    assert!(settings_resp["cookie_status"]["message"].is_string());
    assert!(settings_resp["xh_cookie_status"]["valid"].is_null());
    assert!(settings_resp["xh_cookie_status"]["message"].is_string());

    // 3. /api/targets TargetRecord keys
    let targets_resp = get_json("/api/targets").await;
    let t0 = &targets_resp["items"][0];
    for key in [
        "id",
        "site",
        "username",
        "target_type",
        "display_name",
        "avatar_url",
        "avatar_cache_url",
        "enabled",
        "baseline_pending",
        "preferred_quality",
        "created_at",
        "last_checked_at",
        "last_new_count",
        "last_error",
        "today_new_date",
        "today_new_count",
        "video_total_count",
        "video_saved_count",
        "video_baseline_count",
    ] {
        assert!(t0.get(key).is_some(), "missing target.{key}");
    }

    // 4. /api/videos VideoListResponse + VideoRecord keys
    let videos_resp = get_json("/api/videos").await;
    for key in ["items", "total", "page", "page_size", "facets", "stats"] {
        assert!(videos_resp.get(key).is_some(), "missing videos.{key}");
    }
    let v0 = &videos_resp["items"][0];
    for key in [
        "viewkey",
        "site",
        "title",
        "uploader",
        "uploader_display_name",
        "target_type",
        "video_page_url",
        "quality",
        "status",
        "file_size",
        "duration_seconds",
        "published_at",
        "created_at",
        "downloaded_at",
        "uploaded_at",
        "local_path",
        "remote_path",
        "upload_requested",
    ] {
        assert!(v0.get(key).is_some(), "missing video.{key}");
    }
    for key in ["sites", "uploaders", "uploader_labels", "qualities"] {
        assert!(
            videos_resp["facets"].get(key).is_some(),
            "missing facets.{key}"
        );
    }

    // 5. /api/jobs & /api/jobs/{id} JobRecord + JobDetailResponse + JobItemRecord keys
    let jobs_resp = get_json("/api/jobs?limit=10").await;
    let j0 = &jobs_resp["items"][0];
    for key in [
        "id",
        "kind",
        "trigger",
        "status",
        "label",
        "params",
        "created_at",
        "total_items",
        "done_items",
        "uploaded_items",
        "failed_items",
        "skipped_items",
        "has_export_text",
    ] {
        assert!(j0.get(key).is_some(), "missing job summary.{key}");
    }
    assert!(j0.get("params_json").is_none());
    assert!(j0.get("export_text").is_none());
    assert_eq!(j0["params"]["url_count"], json!(1));
    assert_eq!(j0["params"]["url_sites"], json!(["pornhub"]));

    let detail_req = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/jobs/{job_id}"))
        .header(header::HOST, "localhost")
        .header(header::COOKIE, &cookie)
        .body(Body::empty())
        .expect("detail req");
    let detail_resp = app.clone().oneshot(detail_req).await.expect("detail resp");
    assert_eq!(detail_resp.status(), StatusCode::OK);
    let detail = json_body(detail_resp).await;
    for key in [
        "job",
        "items",
        "total",
        "total_all",
        "page",
        "page_size",
        "status",
        "status_counts",
        "paginated",
        "live_progress",
    ] {
        assert!(detail.get(key).is_some(), "missing job detail.{key}");
    }
    let item0 = &detail["items"][0];
    for key in [
        "id",
        "job_id",
        "status",
        "site",
        "viewkey",
        "title",
        "uploader",
        "target_type",
        "page_url",
        "download_url",
        "video_format",
        "is_hls",
        "referer_url",
        "quality",
        "temp_path",
        "local_path",
        "bytes_downloaded",
        "bytes_total",
        "retry_count",
        "error_message",
        "updated_at",
        "upload_requested",
        "published_at",
        "duration_seconds",
        "speed_bps",
    ] {
        assert!(item0.get(key).is_some(), "missing job item.{key}");
    }
    // Masking & HLS detection parity:
    assert_eq!(item0["download_url"], json!(""));
    assert_eq!(item0["is_hls"], json!(true));

    // 6. /api/jobs/temp-files TempFileEntry keys
    let temps = get_json("/api/jobs/temp-files").await;
    let tf0 = &temps["items"][0];
    for key in [
        "site",
        "name",
        "folder",
        "viewkey",
        "size_bytes",
        "path",
        "quality",
        "verified_checkpoint",
    ] {
        assert!(tf0.get(key).is_some(), "missing temp_file.{key}");
    }
    assert_eq!(tf0["viewkey"], json!("vk_schema_1"));
    assert_eq!(tf0["quality"], json!(""));

    state.db.close().await.expect("close db");
}

#[tokio::test]
async fn cookie_test_broadcasts_overview_changed_and_redacts_secrets() {
    let (state, _guard) = make_state("cookie-broadcast").await;
    let secret_cookie = "ss=super_secret_cookie_value_999888";
    let mut patch = Map::new();
    patch.insert(
        "ph_cookie".to_owned(),
        Value::String(secret_cookie.to_owned()),
    );
    state
        .repo
        .patch_settings(&patch)
        .await
        .expect("save cookie");

    state.set_parser_transport(Some(Arc::new(move |req: RawHttpRequest| {
        Box::pin(async move {
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: req.url,
                text: r#"<html><body><div id="topRightProfileMenu" data-username="AliceCase"></div></body></html>"#.to_owned(),
                set_cookies: Vec::new(),
                location: None,
            })
        })
    })));

    let sub = state.events.subscribe();
    let app = build_router(state.clone());
    let cookie = login_cookie(&app).await;

    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/settings/cookie/test")
        .header(header::HOST, "localhost")
        .header(header::COOKIE, &cookie)
        .body(Body::empty())
        .expect("cookie test req");
    let resp = app.oneshot(req).await.expect("cookie test resp");
    assert_eq!(resp.status(), StatusCode::OK);
    let body = json_body(resp).await;
    assert_eq!(body["valid"], json!(true));
    assert_eq!(body["logged_in_username"], json!("AliceCase"));
    assert!(
        !body["message"]
            .as_str()
            .unwrap_or("")
            .contains(secret_cookie)
    );

    // Verify `overview_changed` was broadcast when cookie status updated.
    let mut saw_overview_changed = false;
    while let Some(evt) = sub.try_pop() {
        if evt.get("type").and_then(Value::as_str) == Some("overview_changed") {
            saw_overview_changed = true;
        }
    }
    assert!(
        saw_overview_changed,
        "cookie status update must broadcast overview_changed"
    );
    state.events.unsubscribe(&sub);
    state.db.close().await.expect("close db");
}

async fn assert_sqlite_db_opens_losslessly(copy_path: &Path) {
    // Snapshot pre-open row counts directly with rusqlite before Rust Database touches it.
    let (pre_targets, pre_videos, pre_jobs): (i64, i64, i64) = {
        let conn = rusqlite::Connection::open(copy_path).expect("open pre-check");
        let count_of = |table: &str| -> i64 {
            conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
                .unwrap_or(0)
        };
        (count_of("targets"), count_of("videos"), count_of("jobs"))
    };

    let db = Database::new(copy_path);
    db.connect().await.expect("connect Rust Database on copy");
    let repo = Repository::new(db.clone());

    let user_version: i64 = db
        .with_read(|conn| {
            conn.query_row("PRAGMA user_version", [], |row| row.get(0))
                .map_err(anyhow::Error::from)
        })
        .await
        .expect("read user_version");
    assert_eq!(user_version, SCHEMA_VERSION);

    let settings = repo.get_settings().await.expect("read settings");
    assert!(settings.request_timeout >= 5.0);

    let targets = repo.list_targets().await.expect("list targets");
    assert_eq!(targets.len() as i64, pre_targets);

    let (videos_page, total_videos) = repo
        .query_videos(&VideoQuery {
            page: 1,
            page_size: 30,
            ..VideoQuery::default()
        })
        .await
        .expect("query videos");
    assert_eq!(total_videos, pre_videos);
    assert!(videos_page.len() as i64 <= pre_videos);

    let stats = repo.get_video_stats_all().await.expect("video stats");
    assert_eq!(stats["total"].as_i64(), Some(pre_videos));

    let jobs = repo.list_jobs(200).await.expect("list jobs");
    assert_eq!(jobs.len() as i64, pre_jobs.min(200));

    db.close().await.expect("close db");
}

fn snapshot_database(src: &Path, dest: &Path) {
    let db = rusqlite::Connection::open_with_flags(src, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .expect("open source read-only");
    db.backup("main", dest, None)
        .expect("snapshot committed data including WAL");
}

#[test]
fn snapshot_includes_commits_not_yet_checkpointed() {
    let guard = TempDirGuard(unique_dir("wal-snapshot"));
    let src = guard.0.join("source.db");
    let dest = guard.0.join("snapshot.db");
    let writer = rusqlite::Connection::open(&src).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
         CREATE TABLE jobs(id INTEGER PRIMARY KEY);
         PRAGMA wal_checkpoint(TRUNCATE);
         INSERT INTO jobs VALUES(42);",
        )
        .unwrap();
    assert!(guard.0.join("source.db-wal").metadata().unwrap().len() > 0);
    snapshot_database(&src, &dest);
    let snapshot = rusqlite::Connection::open(dest).unwrap();
    assert_eq!(
        snapshot
            .query_row("SELECT id FROM jobs", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        42
    );
}

#[tokio::test]
async fn python_sqlite_database_opens_losslessly_and_queries_cleanly() {
    let guard = TempDirGuard(unique_dir("sqlite-compat"));

    // 1. Always verify full v1 -> v20 migration and lossless read on a synthetic legacy DB
    // (runs deterministically both locally and on clean CI runners without `data/phdl.db`).
    let synthetic_path = guard.0.join("phdl-synthetic.db");
    {
        let conn = rusqlite::Connection::open(&synthetic_path).expect("create synthetic db");
        conn.execute_batch(SCHEMA_SQL).expect("seed base v1 schema");
        conn.execute_batch(
            "INSERT INTO targets (username, target_type, created_at)
             VALUES ('legacy_user', 'model', '2026-01-01T00:00:00+00:00');
             INSERT INTO videos (viewkey, title, uploader, target_type, status, created_at)
             VALUES ('vk_legacy_1', 'Legacy Video', 'legacy_user', 'model', 'uploaded', '2026-01-01T00:00:00+00:00');
             INSERT INTO jobs (kind, trigger, status, label, params_json, created_at)
             VALUES ('manual_target', 'manual', 'completed', 'Legacy Job', '{}', '2026-01-01T00:00:00+00:00');",
        )
        .expect("seed synthetic legacy rows");
    }
    assert_sqlite_db_opens_losslessly(&synthetic_path).await;

    // 2. When a real Python SQLite DB exists in `../data/phdl.db`, also verify a temp copy.
    let repo_db = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .map(|root| root.join("data").join("phdl.db"));
    if let Some(ref src) = repo_db
        && src.is_file()
    {
        let copy_path = guard.0.join("phdl-real-copy.db");
        snapshot_database(src, &copy_path);
        assert_sqlite_db_opens_losslessly(&copy_path).await;
    }

    // Also verify session cookie name constant matches frontend expectation.
    assert_eq!(SESSION_COOKIE_NAME, "phdl_session");
    let _ = HeaderValue::from_static("ok");
}

#[tokio::test]
async fn pornhub_client_uses_http1_and_chrome_navigation_headers_without_h2_priority() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use phdl_backend::parsers::client::{FetchOptions, TaskHttpClientConfig, TaskHttpContext};

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let mut buf = vec![0u8; 8192];
        let n = stream.read(&mut buf).await.expect("read req");
        let raw_req = String::from_utf8_lossy(&buf[..n]).into_owned();
        let reply = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
        stream.write_all(reply.as_bytes()).await.expect("write");
        raw_req
    });

    let url = format!("http://{addr}/model/demo/videos?page=1");
    let referer = format!("http://{addr}/");
    // Leaving `site` unset uses the same default HTTP/1.1 PornHub client builder without
    // triggering HTTPS auto-upgrade on the plain loopback test socket.
    let ctx = TaskHttpContext::new(
        TaskHttpClientConfig::default()
            .cookie_str("platform=pc; accessAgeDisclaimerPH=1")
            .timeout_secs(5.0)
            .max_retries(0),
    )
    .expect("build pornhub-mode ctx");

    let res = ctx
        .fetch_with_pow(&url, FetchOptions::get().referer(referer))
        .await
        .expect("fetch loopback");
    assert_eq!(res.status_code, 200);
    assert_eq!(res.text, "ok");

    let raw_req = server.await.expect("server join");
    let lower = raw_req.to_ascii_lowercase();
    assert!(
        raw_req.starts_with("GET /model/demo/videos?page=1 HTTP/1.1\r\n"),
        "expected HTTP/1.1 request line, got:\n{raw_req}"
    );
    assert!(
        lower.contains("accept-encoding: gzip, deflate, br"),
        "missing Chrome Accept-Encoding header:\n{raw_req}"
    );
    assert!(
        lower.contains("upgrade-insecure-requests: 1"),
        "missing upgrade-insecure-requests:\n{raw_req}"
    );
    assert!(
        lower.contains("sec-fetch-user: ?1"),
        "missing sec-fetch-user:\n{raw_req}"
    );
    assert!(
        lower.contains("sec-fetch-site: same-origin"),
        "expected sec-fetch-site: same-origin for same-origin Referer:\n{raw_req}"
    );
    assert!(
        !lower.contains("\r\npriority:"),
        "HTTP/1.1 PornHub request must not send HTTP/2-only priority header:\n{raw_req}"
    );
}

#[tokio::test]
async fn concurrent_stale_pow_challenge_with_expired_key_does_not_clobber_solved_key() {
    use phdl_backend::parsers::client::{FetchOptions, TaskHttpClientConfig, TaskHttpContext};

    const CHALLENGE_HTML: &str = r#"<html><body><script>
var p=100;
var s=5;
if ((s>>0)&1) p+=2*3; else p-=1*1;
if ((s>>1)&1) p+=10; else p-=4;
p+=8; n=leastFactor(p);
document.cookie="KEY="+n+"*"+(p/n)+":"+s+":424242:1";
location.reload(true);
</script></body></html>"#;

    let barrier = Arc::new(tokio::sync::Barrier::new(4));
    let barrier_c = barrier.clone();
    let ctx = Arc::new(
        TaskHttpContext::new(
            TaskHttpClientConfig::default()
                .site("pornhub")
                .retry_delay_base(0.0)
                .min_request_interval(0.0)
                .transport(Arc::new(move |req: RawHttpRequest| {
                    let barrier_c = barrier_c.clone();
                    Box::pin(async move {
                        if req.cookies.get("KEY").map(String::as_str) == Some("2*55:5:424242:1")
                            && req.cookies.get("htjschalref").map(String::as_str) == Some("ref123")
                        {
                            return Ok(RawHttpResponse {
                                status_code: 200,
                                final_url: req.url,
                                text: "<html>ok</html>".to_owned(),
                                set_cookies: Vec::new(),
                                location: None,
                            });
                        }
                        // Hold all 4 initial requests until all are in-flight simultaneously,
                        // then return PoW challenge with an expired KEY Set-Cookie.
                        barrier_c.wait().await;
                        Ok(RawHttpResponse {
                            status_code: 200,
                            final_url: req.url,
                            text: CHALLENGE_HTML.to_owned(),
                            set_cookies: vec![
                                "KEY=; Max-Age=0; Path=/".to_owned(),
                                "htjschalref=ref123; Path=/".to_owned(),
                            ],
                            location: None,
                        })
                    })
                })),
        )
        .expect("build ctx"),
    );

    let mut handles = Vec::new();
    for page in 1..=4 {
        let ctx = ctx.clone();
        handles.push(tokio::spawn(async move {
            let url = format!("https://www.pornhub.com/model/demo/videos?page={page}");
            ctx.fetch_with_pow(&url, FetchOptions::get()).await
        }));
    }

    for handle in handles {
        let res = handle
            .await
            .expect("join")
            .expect("pow fetch should succeed");
        assert_eq!(res.status_code, 200);
        assert_eq!(res.text, "<html>ok</html>");
    }
    assert_eq!(ctx.challenge_solve_count(), 1);
    assert_eq!(ctx.challenge_reuse_count(), 3);
}
