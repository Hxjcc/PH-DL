//! Phase 3B end-to-end tests: TaskManager orchestrator (all 8 job kinds),
//! streaming download/upload pipeline, multi-remote failover & cooldown,
//! temp-file lifecycle, cancellation, in-place retry/resume, and all 10 new
//! HTTP endpoints.

#![allow(clippy::too_many_arguments)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use phdl_backend::auth::AuthManager;
use phdl_backend::build_router;
use phdl_backend::config::EnvSettings;
use phdl_backend::db::Database;
use phdl_backend::db::repo::{Repository, TargetUpsert, VideoUpsert};
use phdl_backend::events::EventBus;
use phdl_backend::loop_monitor::EventLoopMonitor;
use phdl_backend::parsers::client::{RawHttpRequest, RawHttpResponse, TaskTransportFn};
use phdl_backend::services::avatar_cache::AvatarCacheService;
use phdl_backend::services::downloader::DownloadOutcome;
use phdl_backend::services::filename::video_filename_base;
use phdl_backend::state::AppState;
use serde_json::{Map, Value, json};
use tower::ServiceExt;

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);
const TEST_PASSWORD: &str = "phase3b-test-password-123";
const TEST_ORIGIN: &str = "http://localhost";

fn unique_dir(label: &str) -> PathBuf {
    let n = TEST_COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "phdl-phase3b-{label}-{}-{nanos}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp test dir");
    dir
}

fn valid_mp4_bytes(size: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(size.max(64));
    out.extend_from_slice(&20u32.to_be_bytes());
    out.extend_from_slice(b"ftypisom\x00\x00\x02\x00isom");
    out.extend_from_slice(&16u32.to_be_bytes());
    out.extend_from_slice(b"moov\x00\x00\x00\x00\x00\x00\x00\x00");
    let body_len = size.saturating_sub(out.len()).max(32);
    out.extend_from_slice(&((body_len + 8) as u32).to_be_bytes());
    out.extend_from_slice(b"mdat");
    out.resize(out.len() + body_len, 0x5a);
    out
}

fn write_executable_script(dir: &Path, name: &str, script: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, script).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("script meta").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod +x");
    path
}

fn mock_rclone_script(dir: &Path, remote_store: &Path, fail_remote_quota: Option<&str>) -> PathBuf {
    let fail_clause = match fail_remote_quota {
        Some(remote) => format!(
            r#"
if echo "$*" | grep -q "{remote}:"; then
  echo '{{"level":"error","msg":"googleapi: Error 403: User rate limit exceeded., userRateLimitExceeded"}}' >&2
  exit 7
fi
"#
        ),
        None => String::new(),
    };
    let script = format!(
        r#"#!/usr/bin/env bash
set -euo pipefail
STORE="{store}"
mkdir -p "$STORE"
cmd="${{1:-}}"
shift || true
case "$cmd" in
  config)
    if [[ "${{1:-}}" == "dump" ]]; then
      echo '{{"pikpak":{{"type":"drive"}},"backup":{{"type":"drive"}}}}'
      exit 0
    fi
    exit 0
    ;;
  listremotes)
    echo "pikpak:"
    echo "backup:"
    exit 0
    ;;
  mkdir)
    exit 0
    ;;
  copy|copyto)
    {fail_clause}
    # Copy any local files passed as positional args or --files-from into STORE
    files_from=""
    args=("$@")
    src=""
    dst=""
    i=0
    while [[ $i -lt ${{#args[@]}} ]]; do
      a="${{args[$i]}}"
      if [[ "$a" == "--files-from" || "$a" == "--files-from-raw" ]]; then
        i=$((i+1))
        files_from="${{args[$i]}}"
      elif [[ "$a" == --files-from-raw=* ]]; then
        files_from="${{a#--files-from-raw=}}"
      elif [[ "$a" == --files-from=* ]]; then
        files_from="${{a#--files-from=}}"
      elif [[ "$a" == --* ]]; then
        case "$a" in
          --*=*) ;;
          --transfers|--checkers|--tpslimit|--tpslimit-burst|--log-level|--drive-chunk-size|--pikpak-chunk-size|--stats|--bwlimit|--contimeout|--timeout|--retries|--low-level-retries|--stats-log-level)
            i=$((i+1))
            ;;
        esac
      elif [[ -z "$src" ]]; then
        src="$a"
      elif [[ -z "$dst" ]]; then
        dst="$a"
      fi
      i=$((i+1))
    done
    if [[ "$cmd" == "copyto" && -f "$src" ]]; then
      base=$(basename "$dst")
      cp -f "$src" "$STORE/$base"
      echo '{{"level":"info","msg":"Copied (new)","object":"'"$base"'"}}' >&2
    elif [[ -n "$files_from" && -f "$files_from" ]]; then
      while IFS= read -r rel; do
        [[ -z "$rel" ]] && continue
        if [[ -f "$src/$rel" ]]; then
          base=$(basename "$rel")
          cp -f "$src/$rel" "$STORE/$base"
          echo '{{"level":"info","msg":"Copied (new)","object":"'"$rel"'"}}' >&2
        fi
      done < "$files_from"
    fi
    exit 0
    ;;
  lsjson)
    # Find the non-flag remote path argument and return JSON object for --stat
    target=""
    for a in "$@"; do
      if [[ "$a" != --* ]]; then
        target="$a"
        break
      fi
    done
    base=$(basename "$target")
    if [[ -f "$STORE/$base" ]]; then
      sz=$(stat -c %s "$STORE/$base")
      md5=$(md5sum "$STORE/$base" | awk '{{print $1}}')
      echo "{{\"Path\":\"$base\",\"Name\":\"$base\",\"Size\":$sz,\"IsDir\":false,\"Hashes\":{{\"md5\":\"$md5\"}}}}"
      exit 0
    fi
    exit 3
    ;;
  *)
    exit 0
    ;;
esac
"#,
        store = remote_store.display(),
        fail_clause = fail_clause
    );
    write_executable_script(dir, "mock-rclone.sh", &script)
}

async fn make_state(label: &str, rclone_bin: Option<String>) -> (AppState, PathBuf) {
    let dir = unique_dir(label);
    let mut env = EnvSettings {
        data_dir: dir.clone(),
        admin_password: TEST_PASSWORD.to_owned(),
        secret_key: "phase3b-test-secret-key-at-least-32-bytes-long".to_owned(),
        ..Default::default()
    };
    if let Some(bin) = rclone_bin {
        env.rclone_bin = bin;
    }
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
    state.set_target_probe_fallback();
    (state, dir)
}

async fn login_cookie(app: &axum::Router) -> String {
    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/auth/login")
        .header(header::HOST, "localhost")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ORIGIN, TEST_ORIGIN)
        .body(Body::from(json!({"password": TEST_PASSWORD}).to_string()))
        .expect("build login req");
    let resp = app.clone().oneshot(req).await.expect("login oneshot");
    assert_eq!(resp.status(), StatusCode::OK);
    let set_cookie = resp
        .headers()
        .get(header::SET_COOKIE)
        .expect("set-cookie header")
        .to_str()
        .expect("cookie utf8");
    set_cookie
        .split(';')
        .next()
        .expect("cookie pair")
        .to_owned()
}

async fn api_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    cookie: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method.clone())
        .uri(uri)
        .header(header::HOST, "localhost")
        .header(header::COOKIE, cookie);
    if matches!(
        method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    ) {
        builder = builder.header(header::ORIGIN, TEST_ORIGIN);
    }
    let body_stream = match body {
        Some(v) => {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let resp = app
        .clone()
        .oneshot(builder.body(body_stream).expect("build request"))
        .await
        .expect("oneshot");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .expect("read body");
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

async fn wait_job_finished(
    repo: &Repository,
    job_id: i64,
    timeout: Duration,
) -> Map<String, Value> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(Some(job)) = repo.get_job(job_id).await {
            let st = job.get("status").and_then(Value::as_str).unwrap_or("");
            if !matches!(st, "queued" | "scanning" | "running") {
                return job;
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for job #{job_id} to finish"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

fn ph_cookie_ok_html(username: &str) -> String {
    format!(
        r#"<html><body><div class="profileUserName" data-username="{username}">{username}</div><a href="/users/{username}">Profile</a><a href="/logout">Log out</a></body></html>"#
    )
}

fn ph_list_html(model: &str, videos: &[(&str, &str)]) -> String {
    let mut items = String::new();
    for (vk, title) in videos {
        items.push_str(&format!(
            r#"<li class="pcVideoListItem" data-video-vkey="{vk}">
                <a href="/view_video.php?viewkey={vk}" title="{title}">{title}</a>
                <var class="duration">5:10</var>
            </li>"#
        ));
    }
    format!(
        r#"<html><body>
            <div class="name"><h1>{model} Display</h1></div>
            <img id="getAvatar" src="https://di.phncdn.com/avatars/{model}.jpg" />
            <button data-subscribe-url="/user/subscribe_add_json?id=42&token=tok" data-subscribed="0" data-id="42">Subscribe</button>
            <ul id="mostRecentVideosSection">{items}</ul>
        </body></html>"#
    )
}

fn ph_video_html(vk: &str, title: &str, uploader: &str, media_url: &str, quality: &str) -> String {
    format!(
        r#"<html><head><title>{title} - Pornhub</title></head><body>
            <div class="userInfo"><div class="usernameBadgesWrapper"><a href="/model/{uploader}">{uploader}</a></div></div>
            <script>
            var flashvars_12345 = {{
                "video_title": "{title}",
                "video_duration": 310,
                "mediaDefinitions": [
                    {{"format": "mp4", "quality": "{quality}", "videoUrl": "{media_url}"}}
                ]
            }};
            </script>
            <span class="title-container"><h1>{title}</h1></span>
            <meta itemprop="uploadDate" content="2026-10-05T00:00:00+00:00" />
            <!-- {vk} -->
        </body></html>"#
    )
}

#[tokio::test]
async fn manual_target_download_upload_auto_track_subscribe_and_export() {
    let script_dir = unique_dir("rclone-scripts");
    let remote_store = script_dir.join("remote_store");
    let rclone_bin = mock_rclone_script(&script_dir, &remote_store, None);
    let (state, dir) = make_state(
        "manual-target",
        Some(rclone_bin.to_string_lossy().into_owned()),
    )
    .await;

    let mut patch = Map::new();
    patch.insert("ph_cookie".to_owned(), json!("session_id=ok; ua=1"));
    patch.insert("uploader_enabled".to_owned(), json!(true));
    patch.insert("rclone_remote".to_owned(), json!("pikpak"));
    patch.insert("min_file_size_bytes".to_owned(), json!(64));
    patch.insert("min_free_disk_gb".to_owned(), json!(0.0));
    state
        .repo
        .patch_settings(&patch)
        .await
        .expect("patch settings");

    let subscribe_called = Arc::new(AtomicUsize::new(0));
    let sub_flag = subscribe_called.clone();
    let transport: TaskTransportFn = Arc::new(move |req: RawHttpRequest| {
        let sub_flag = sub_flag.clone();
        Box::pin(async move {
            let url = req.url.clone();
            if url.contains("subscribe_add_json") {
                sub_flag.fetch_add(1, Ordering::SeqCst);
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: r#"{"success":"PASS","message":"Subscribed"}"#.to_owned(),
                    set_cookies: Vec::new(),
                });
            }
            if url.contains("/users/")
                || url.ends_with("pornhub.com/")
                || url.contains("/user/settings")
                || url.contains("/likedvideos")
            {
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: ph_cookie_ok_html("tester"),
                    set_cookies: Vec::new(),
                });
            }
            if url.contains("/model/alice/videos") {
                let html = if url.contains("page=2") {
                    "<html><body><ul id=\"mostRecentVideosSection\"></ul></body></html>".to_owned()
                } else {
                    ph_list_html("alice", &[("vk1001", "Clip One")])
                };
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: html,
                    set_cookies: Vec::new(),
                });
            }
            if url.contains("viewkey=vk1001") {
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: ph_video_html(
                        "vk1001",
                        "Clip One",
                        "alice",
                        "https://ev.phncdn.com/videos/202610/05/vk1001_1080p.mp4",
                        "1080",
                    ),
                    set_cookies: Vec::new(),
                });
            }
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                location: None,
                text: ph_cookie_ok_html("tester"),
                set_cookies: Vec::new(),
            })
        })
    });
    state.set_parser_transport(Some(transport));
    state.tasks.set_download_override(Some(Arc::new(|opts| {
        Box::pin(async move {
            std::fs::create_dir_all(&opts.download_dir).expect("mkdir dl");
            let base = video_filename_base(&opts.title, &opts.viewkey);
            let final_path = opts.download_dir.join(format!("{base}.mp4"));
            let data = valid_mp4_bytes(4096);
            std::fs::write(&final_path, &data).expect("write mp4");
            DownloadOutcome {
                success: true,
                local_path: Some(final_path),
                file_size: data.len() as u64,
                quality: if opts.quality.is_empty() {
                    "1080p".to_owned()
                } else {
                    opts.quality
                },
                download_url: opts.download_url,
                ..DownloadOutcome::default()
            }
        })
    })));
    state.tasks.start();

    let app = build_router(state.clone());
    let cookie = login_cookie(&app).await;

    // 1) export_only mode
    let (status, exp_resp) = api_json(
        &app,
        Method::POST,
        "/api/jobs",
        &cookie,
        Some(json!({
            "source_mode": "target",
            "site": "pornhub",
            "usernames": ["alice"],
            "target_type": "model",
            "pages": "1",
            "export_only": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resp={exp_resp}");
    let exp_id = exp_resp["job"]["id"].as_i64().expect("export job id");
    let exp_done = wait_job_finished(&state.repo, exp_id, Duration::from_secs(10)).await;
    assert_eq!(exp_done["status"], json!("completed"));
    assert!(
        exp_done["export_text"]
            .as_str()
            .unwrap_or("")
            .contains("viewkey=vk1001")
    );

    // 2) Full download + upload + auto_track + subscribe_creator
    let (status, dl_resp) = api_json(
        &app,
        Method::POST,
        "/api/jobs",
        &cookie,
        Some(json!({
            "source_mode": "target",
            "site": "pornhub",
            "usernames": ["alice"],
            "target_type": "model",
            "pages": "1",
            "auto_upload": true,
            "add_to_auto_track": true,
            "subscribe_creator": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resp={dl_resp}");
    let dl_id = dl_resp["job"]["id"].as_i64().expect("dl job id");
    let dl_done = wait_job_finished(&state.repo, dl_id, Duration::from_secs(15)).await;
    assert_eq!(dl_done["status"], json!("completed"), "job={dl_done:?}");
    assert_eq!(dl_done["uploaded_items"], json!(1));
    assert_eq!(subscribe_called.load(Ordering::SeqCst), 1);

    let video = state
        .repo
        .get_video("vk1001")
        .await
        .expect("get video")
        .expect("video exists");
    assert_eq!(video["status"], json!("uploaded"));
    assert_eq!(video["local_path"], json!(""));
    assert!(
        video["remote_path"]
            .as_str()
            .unwrap_or("")
            .starts_with("pikpak:")
    );

    let targets = state.repo.list_targets().await.expect("list targets");
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0]["username"], json!("alice"));

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&script_dir);
}

#[tokio::test]
async fn baseline_sync_and_enrich_metadata_endpoints_and_404_skip() {
    let (state, dir) = make_state("baseline-enrich", None).await;
    let mut patch = Map::new();
    patch.insert("ph_cookie".to_owned(), json!("session_id=ok"));
    state
        .repo
        .patch_settings(&patch)
        .await
        .expect("patch settings");

    let transport: TaskTransportFn = Arc::new(move |req: RawHttpRequest| {
        Box::pin(async move {
            let url = req.url.clone();
            if url.contains("/model/bob/videos") {
                let html = if url.contains("page=2") {
                    "<html><body><ul id=\"mostRecentVideosSection\"></ul></body></html>".to_owned()
                } else {
                    ph_list_html("bob", &[("vk2001", "Alive Clip"), ("vk2002", "Gone Media")])
                };
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: html,
                    set_cookies: Vec::new(),
                });
            }
            if url.contains("viewkey=vk2001") {
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: ph_video_html(
                        "vk2001",
                        "Alive Clip",
                        "bob",
                        "https://ev.phncdn.com/videos/202610/05/alive.mp4",
                        "720",
                    ),
                    set_cookies: Vec::new(),
                });
            }
            if url.contains("viewkey=vk2002") {
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: ph_video_html(
                        "vk2002",
                        "Gone Media",
                        "bob",
                        "https://ev.phncdn.com/videos/202610/05/gone.mp4",
                        "1080",
                    ),
                    set_cookies: Vec::new(),
                });
            }
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                location: None,
                text: ph_cookie_ok_html("tester"),
                set_cookies: Vec::new(),
            })
        })
    });
    state.set_parser_transport(Some(transport));
    state
        .tasks
        .set_probe_size_override(Some(Arc::new(|url: String| {
            Box::pin(async move {
                if url.contains("gone.mp4") {
                    (None, Some(404))
                } else {
                    (Some(12_345_678), Some(206))
                }
            })
        })));
    state.tasks.start();

    let app = build_router(state.clone());
    let cookie = login_cookie(&app).await;

    // Create target
    let target = state
        .repo
        .upsert_target(&TargetUpsert {
            username: "bob".to_owned(),
            target_type: "model".to_owned(),
            site: "pornhub".to_owned(),
            enabled: true,
            ..TargetUpsert::default()
        })
        .await
        .expect("create target");
    let tid = target["id"].as_i64().expect("tid");

    // 1) sync-baseline
    let (status, resp) = api_json(
        &app,
        Method::POST,
        &format!("/api/targets/{tid}/sync-baseline?pages=1"),
        &cookie,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resp={resp}");
    let base_id = resp["job"]["id"].as_i64().expect("baseline job id");
    let base_done = wait_job_finished(&state.repo, base_id, Duration::from_secs(10)).await;
    assert_eq!(base_done["status"], json!("completed"));
    assert_eq!(base_done["done_items"], json!(2));

    let v1 = state.repo.get_video("vk2001").await.unwrap().unwrap();
    assert_eq!(v1["status"], json!("baseline"));
    assert_eq!(v1["quality"], json!(""));

    // 2) enrich metadata (empty body works too!)
    let (status, enrich_resp) = api_json(
        &app,
        Method::POST,
        "/api/videos/metadata/enrich",
        &cookie,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "resp={enrich_resp}");
    assert_eq!(enrich_resp["count"], json!(2));
    let enrich_id = enrich_resp["job"]["id"].as_i64().expect("enrich job id");
    let enrich_done = wait_job_finished(&state.repo, enrich_id, Duration::from_secs(10)).await;
    assert_eq!(
        enrich_done["status"],
        json!("completed"),
        "job={enrich_done:?}"
    );
    assert_eq!(enrich_done["done_items"], json!(1));
    assert_eq!(enrich_done["skipped_items"], json!(1));

    let v1_after = state.repo.get_video("vk2001").await.unwrap().unwrap();
    assert_eq!(v1_after["quality"], json!("720p"));
    assert_eq!(v1_after["file_size"], json!(12_345_678));

    let v2_after = state.repo.get_video("vk2002").await.unwrap().unwrap();
    assert_eq!(v2_after["metadata_unavailable"], json!(1));

    // 3) Calling enrich again returns 400 because 0 candidates remain
    let (status, _) = api_json(
        &app,
        Method::POST,
        "/api/videos/metadata/enrich",
        &cookie,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn run_update_check_and_auto_download_plus_redownload_and_urls_validation() {
    let (state, dir) = make_state("run-update", None).await;
    let mut patch = Map::new();
    patch.insert("ph_cookie".to_owned(), json!("session_id=ok"));
    patch.insert("uploader_enabled".to_owned(), json!(false));
    patch.insert("min_file_size_bytes".to_owned(), json!(64));
    patch.insert("min_free_disk_gb".to_owned(), json!(0.0));
    state
        .repo
        .patch_settings(&patch)
        .await
        .expect("patch settings");

    let transport: TaskTransportFn = Arc::new(move |req: RawHttpRequest| {
        Box::pin(async move {
            let url = req.url.clone();
            if url.contains("/model/carol/videos") {
                let html = if url.contains("page=2") {
                    "<html><body><ul id=\"mostRecentVideosSection\"></ul></body></html>".to_owned()
                } else {
                    ph_list_html("carol", &[("vk3001", "New Drop")])
                };
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: html,
                    set_cookies: Vec::new(),
                });
            }
            if url.contains("viewkey=vk3001") {
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: ph_video_html(
                        "vk3001",
                        "New Drop",
                        "carol",
                        "https://ev.phncdn.com/videos/202610/05/newdrop.mp4",
                        "1080",
                    ),
                    set_cookies: Vec::new(),
                });
            }
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                location: None,
                text: ph_cookie_ok_html("tester"),
                set_cookies: Vec::new(),
            })
        })
    });
    state.set_parser_transport(Some(transport));
    state.tasks.set_download_override(Some(Arc::new(|opts| {
        Box::pin(async move {
            std::fs::create_dir_all(&opts.download_dir).expect("mkdir dl");
            let base = video_filename_base(&opts.title, &opts.viewkey);
            let final_path = opts.download_dir.join(format!("{base}.mp4"));
            let data = valid_mp4_bytes(2048);
            std::fs::write(&final_path, &data).expect("write mp4");
            DownloadOutcome {
                success: true,
                local_path: Some(final_path),
                file_size: data.len() as u64,
                quality: "1080p".to_owned(),
                download_url: opts.download_url,
                ..DownloadOutcome::default()
            }
        })
    })));
    state.tasks.start();

    let app = build_router(state.clone());
    let cookie = login_cookie(&app).await;

    let target = state
        .repo
        .upsert_target(&TargetUpsert {
            username: "carol".to_owned(),
            target_type: "model".to_owned(),
            site: "pornhub".to_owned(),
            enabled: true,
            ..TargetUpsert::default()
        })
        .await
        .expect("target");
    let tid = target["id"].as_i64().unwrap();

    // 1) check_updates (auto_download=false)
    let (status, chk) = api_json(
        &app,
        Method::POST,
        "/api/targets/run-update",
        &cookie,
        Some(json!({"target_ids": [tid], "auto_download": false})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "chk={chk}");
    let chk_id = chk["job"]["id"].as_i64().unwrap();
    let chk_done = wait_job_finished(&state.repo, chk_id, Duration::from_secs(10)).await;
    assert_eq!(chk_done["status"], json!("completed"));
    assert_eq!(chk_done["total_items"], json!(1));
    assert!(
        chk_done["export_text"]
            .as_str()
            .unwrap_or("")
            .contains("vk3001")
    );

    // 2) auto_update (auto_download=true)
    let (status, upd) = api_json(
        &app,
        Method::POST,
        "/api/targets/run-update",
        &cookie,
        Some(json!({"target_ids": [tid], "auto_download": true})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let upd_id = upd["job"]["id"].as_i64().unwrap();
    let upd_done = wait_job_finished(&state.repo, upd_id, Duration::from_secs(10)).await;
    assert_eq!(upd_done["status"], json!("completed"), "upd={upd_done:?}");
    let v = state.repo.get_video("vk3001").await.unwrap().unwrap();
    assert_eq!(v["status"], json!("downloaded"));

    // 3) redownload endpoint
    let (status, redl) = api_json(
        &app,
        Method::POST,
        "/api/videos/vk3001/redownload",
        &cookie,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "redl={redl}");
    let redl_id = redl["job"]["id"].as_i64().unwrap();
    let redl_done = wait_job_finished(&state.repo, redl_id, Duration::from_secs(10)).await;
    assert_eq!(
        redl_done["status"],
        json!("completed"),
        "redl={redl_done:?}"
    );

    // 4) redownload unknown viewkey -> 404
    let (status, _) = api_json(
        &app,
        Method::POST,
        "/api/videos/missing_vk/redownload",
        &cookie,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 5) POST /api/jobs validation errors
    let (status, _) = api_json(
        &app,
        Method::POST,
        "/api/jobs",
        &cookie,
        Some(json!({"source_mode": "urls", "urls": ["https://example.com/not-supported"]})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, _) = api_json(
        &app,
        Method::POST,
        "/api/jobs",
        &cookie,
        Some(
            json!({"source_mode": "target", "usernames": ["alice"], "pages": "1", "videos": "1-1"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn temp_files_endpoints_409_in_use_cancel_and_retry_failed_in_place() {
    let (state, dir) = make_state("temp-cancel-retry", None).await;
    let mut patch = Map::new();
    patch.insert("ph_cookie".to_owned(), json!("session_id=ok"));
    patch.insert("uploader_enabled".to_owned(), json!(false));
    patch.insert("min_file_size_bytes".to_owned(), json!(64));
    patch.insert("min_free_disk_gb".to_owned(), json!(0.0));
    state
        .repo
        .patch_settings(&patch)
        .await
        .expect("patch settings");

    let app = build_router(state.clone());
    let cookie = login_cookie(&app).await;

    // Seed a temp file on disk
    let folder_dir = state.env.temp_dir().join("dave");
    std::fs::create_dir_all(&folder_dir).unwrap();
    let tmp_path = folder_dir.join("Clip Temp [vk4001].mp4.tmp");
    std::fs::write(&tmp_path, vec![0xaa; 512]).unwrap();

    // GET /api/jobs/temp-files
    let (status, list_val) =
        api_json(&app, Method::GET, "/api/jobs/temp-files", &cookie, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list_val["items"].as_array().unwrap().len(), 1);
    assert_eq!(list_val["items"][0]["viewkey"], json!("vk4001"));
    assert_eq!(list_val["items"][0]["folder"], json!("dave"));
    assert_eq!(list_val["items"][0]["size_bytes"], json!(512));

    // POST /api/jobs/temp-files/resume enqueues resume_temp (worker not started yet)
    let (status, res_val) = api_json(
        &app,
        Method::POST,
        "/api/jobs/temp-files/resume",
        &cookie,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "res={res_val}");
    let resume_job_id = res_val["job"]["id"].as_i64().unwrap();

    // DELETE /api/jobs/temp-files must return 409 because resume_temp job is queued!
    let (status, conflict) =
        api_json(&app, Method::DELETE, "/api/jobs/temp-files", &cookie, None).await;
    assert_eq!(status, StatusCode::CONFLICT, "conflict={conflict}");

    // Cancel queued resume_temp job
    let (status, cancel_val) = api_json(
        &app,
        Method::POST,
        &format!("/api/jobs/{resume_job_id}/cancel"),
        &cookie,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "cancel={cancel_val}");
    assert_eq!(cancel_val["cancelled"], json!(true));

    // Cancelling already-finished job returns 400
    let (status, _) = api_json(
        &app,
        Method::POST,
        &format!("/api/jobs/{resume_job_id}/cancel"),
        &cookie,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Now DELETE /api/jobs/temp-files succeeds!
    let (status, cleared) =
        api_json(&app, Method::DELETE, "/api/jobs/temp-files", &cookie, None).await;
    assert_eq!(status, StatusCode::OK, "cleared={cleared}");
    assert_eq!(cleared["removed"], json!(1));

    // Now test in-place retry-failed: fail first download, then succeed on retry-failed!
    let dl_calls = Arc::new(AtomicUsize::new(0));
    let dl_calls_c = dl_calls.clone();
    let transport: TaskTransportFn = Arc::new(move |req: RawHttpRequest| {
        Box::pin(async move {
            let url = req.url.clone();
            if url.contains("viewkey=vk4002") {
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: ph_video_html(
                        "vk4002",
                        "Retryable Clip",
                        "dave",
                        "https://ev.phncdn.com/videos/202610/05/retry.mp4",
                        "720",
                    ),
                    set_cookies: Vec::new(),
                });
            }
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                location: None,
                text: ph_cookie_ok_html("tester"),
                set_cookies: Vec::new(),
            })
        })
    });
    state.set_parser_transport(Some(transport));
    state
        .tasks
        .set_download_override(Some(Arc::new(move |opts| {
            let count = dl_calls_c.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                // Fail on pass 1 and pass 2 of initial run (calls 0 and 1), succeed on retry-failed (call >= 2)
                if count < 2 {
                    return DownloadOutcome {
                        success: false,
                        retryable: true,
                        error: "模拟临时网络超时".to_owned(),
                        ..DownloadOutcome::default()
                    };
                }
                std::fs::create_dir_all(&opts.download_dir).unwrap();
                let base = video_filename_base(&opts.title, &opts.viewkey);
                let fp = opts.download_dir.join(format!("{base}.mp4"));
                let data = valid_mp4_bytes(1024);
                std::fs::write(&fp, &data).unwrap();
                DownloadOutcome {
                    success: true,
                    local_path: Some(fp),
                    file_size: data.len() as u64,
                    quality: "720p".to_owned(),
                    download_url: opts.download_url,
                    ..DownloadOutcome::default()
                }
            })
        })));
    state.tasks.start();

    let (status, create_val) = api_json(
        &app,
        Method::POST,
        "/api/jobs",
        &cookie,
        Some(json!({
            "source_mode": "urls",
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vk4002"],
            "auto_upload": false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let jid = create_val["job"]["id"].as_i64().unwrap();
    let failed_job = wait_job_finished(&state.repo, jid, Duration::from_secs(10)).await;
    assert_eq!(failed_job["status"], json!("partial_failed"));
    assert_eq!(failed_job["failed_items"], json!(1));
    assert_eq!(
        dl_calls.load(Ordering::SeqCst),
        2,
        "pass 1 + pass 2 reparse retry"
    );

    // In-place retry-failed
    let (status, retried) = api_json(
        &app,
        Method::POST,
        &format!("/api/jobs/{jid}/retry-failed"),
        &cookie,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "retried={retried}");
    assert_eq!(retried["job"]["id"], json!(jid));
    let done_job = wait_job_finished(&state.repo, jid, Duration::from_secs(10)).await;
    assert_eq!(done_job["status"], json!("completed"), "done={done_job:?}");
    assert_eq!(done_job["params"]["resume_count"], json!(1));

    // Missing job -> 404
    let (status, _) = api_json(
        &app,
        Method::POST,
        "/api/jobs/999999/retry-failed",
        &cookie,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn multi_remote_failover_cooldown_and_restore_queued_jobs() {
    let script_dir = unique_dir("rclone-failover");
    let remote_store = script_dir.join("remote_store");
    // Fail "pikpak:" with rate limit error so TaskManager fails over to "backup:"!
    let rclone_bin = mock_rclone_script(&script_dir, &remote_store, Some("pikpak"));
    let (state, dir) =
        make_state("failover", Some(rclone_bin.to_string_lossy().into_owned())).await;

    let mut patch = Map::new();
    patch.insert("ph_cookie".to_owned(), json!("session_id=ok"));
    patch.insert("uploader_enabled".to_owned(), json!(true));
    patch.insert("rclone_remote".to_owned(), json!("pikpak"));
    patch.insert("rclone_backup_remotes".to_owned(), json!("backup"));
    patch.insert("rclone_remote_strategy".to_owned(), json!("failover"));
    patch.insert("min_file_size_bytes".to_owned(), json!(64));
    patch.insert("min_free_disk_gb".to_owned(), json!(0.0));
    state
        .repo
        .patch_settings(&patch)
        .await
        .expect("patch settings");

    let transport: TaskTransportFn = Arc::new(move |req: RawHttpRequest| {
        Box::pin(async move {
            let url = req.url.clone();
            if url.contains("viewkey=vk5001") {
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: ph_video_html(
                        "vk5001",
                        "Failover Clip",
                        "erin",
                        "https://ev.phncdn.com/videos/202610/05/failover.mp4",
                        "1080",
                    ),
                    set_cookies: Vec::new(),
                });
            }
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                location: None,
                text: ph_cookie_ok_html("tester"),
                set_cookies: Vec::new(),
            })
        })
    });
    state.set_parser_transport(Some(transport));
    state.tasks.set_download_override(Some(Arc::new(|opts| {
        Box::pin(async move {
            std::fs::create_dir_all(&opts.download_dir).unwrap();
            let base = video_filename_base(&opts.title, &opts.viewkey);
            let fp = opts.download_dir.join(format!("{base}.mp4"));
            let data = valid_mp4_bytes(2048);
            std::fs::write(&fp, &data).unwrap();
            DownloadOutcome {
                success: true,
                local_path: Some(fp),
                file_size: data.len() as u64,
                quality: "1080p".to_owned(),
                download_url: opts.download_url,
                ..DownloadOutcome::default()
            }
        })
    })));

    // Pre-insert a queued job directly in DB to verify restore_queued_jobs()
    let mut params = Map::new();
    params.insert(
        "urls".to_owned(),
        json!(["https://www.pornhub.com/view_video.php?viewkey=vk5001"]),
    );
    params.insert("auto_upload".to_owned(), json!(true));
    params.insert("group_by_uploader".to_owned(), json!(true));
    let persisted = state
        .repo
        .create_job_with_trigger("manual_urls", "恢复测试", &params, "manual")
        .await
        .expect("create persisted job");
    let jid = persisted["id"].as_i64().unwrap();

    let restored = state.tasks.restore_queued_jobs().await.expect("restore");
    assert_eq!(restored, 1);
    state.tasks.start();

    let done = wait_job_finished(&state.repo, jid, Duration::from_secs(15)).await;
    let items_dbg = state.repo.list_job_items(jid, None).await.unwrap();
    assert_eq!(
        done["status"],
        json!("completed"),
        "done={done:?} items={items_dbg:?}"
    );
    assert_eq!(done["uploaded_items"], json!(1));

    // Verify uploaded to "backup:" and "pikpak" is now on cooldown!
    let v = state.repo.get_video("vk5001").await.unwrap().unwrap();
    assert_eq!(v["status"], json!("uploaded"));
    assert!(
        v["remote_path"]
            .as_str()
            .unwrap_or("")
            .starts_with("backup:"),
        "remote_path={}",
        v["remote_path"]
    );
    let cooldowns = state.tasks.get_remote_cooldowns_snapshot();
    assert!(cooldowns.contains_key("pikpak"), "cooldowns={cooldowns:?}");

    // Clearing via AppState hook clears TaskManager cooldowns
    state.clear_remote_cooldowns(None);
    assert!(state.tasks.get_remote_cooldowns_snapshot().is_empty());

    // Also verify enqueue_scheduled_job deduplicates per day
    // Seed before enqueue so the worker cannot scan before the fixture exists.
    state.tasks.stop().await;
    let sched1 = state
        .tasks
        .enqueue_scheduled_job("2026-12-18")
        .await
        .expect("sched1");
    assert!(sched1.is_some());
    let sched2 = state
        .tasks
        .enqueue_scheduled_job("2026-12-18")
        .await
        .expect("sched2");
    assert!(sched2.is_none());

    // Also verify pending upload reconciliation cleans up ghost missing files
    state
        .repo
        .upsert_video(
            "vk_ghost",
            &VideoUpsert {
                viewkey: "vk_ghost".to_owned(),
                site: "pornhub".to_owned(),
                title: "Ghost".to_owned(),
                status: "downloaded".to_owned(),
                local_path: state
                    .env
                    .downloads_dir()
                    .join("nonexistent.mp4")
                    .to_string_lossy()
                    .into_owned(),
                upload_requested: Some(true),
                ..VideoUpsert::default()
            },
        )
        .await
        .unwrap();
    state.tasks.start();
    let sched_id = sched1.unwrap();
    let _ = wait_job_finished(&state.repo, sched_id, Duration::from_secs(10)).await;
    let ghost = state.repo.get_video("vk_ghost").await.unwrap().unwrap();
    assert_eq!(ghost["local_path"], json!(""));
    assert_eq!(ghost["upload_requested"], json!(0));

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&script_dir);
}

#[tokio::test]
async fn all_remotes_exhausted_halts_and_preserves_local_file_plus_disk_wait_retry() {
    let script_dir = unique_dir("rclone-exhaust");
    let remote_store = script_dir.join("remote_store");
    // Fail "pikpak:" with storage quota exceeded and configure no backups.
    let rclone_bin = mock_rclone_script(&script_dir, &remote_store, Some("pikpak"));
    let (state, dir) = make_state(
        "exhaust-disk-wait",
        Some(rclone_bin.to_string_lossy().into_owned()),
    )
    .await;

    let mut patch = Map::new();
    patch.insert("ph_cookie".to_owned(), json!("session_id=ok"));
    patch.insert("uploader_enabled".to_owned(), json!(true));
    patch.insert("rclone_remote".to_owned(), json!("pikpak"));
    patch.insert("rclone_backup_remotes".to_owned(), json!(""));
    patch.insert("min_file_size_bytes".to_owned(), json!(64));
    patch.insert("min_free_disk_gb".to_owned(), json!(0.0));
    state
        .repo
        .patch_settings(&patch)
        .await
        .expect("patch settings");

    let transport: TaskTransportFn = Arc::new(move |req: RawHttpRequest| {
        Box::pin(async move {
            let url = req.url.clone();
            if url.contains("viewkey=vk6001") {
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: ph_video_html(
                        "vk6001",
                        "Quota Halt Clip",
                        "frank",
                        "https://ev.phncdn.com/videos/202610/05/halt.mp4",
                        "720",
                    ),
                    set_cookies: Vec::new(),
                });
            }
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                location: None,
                text: ph_cookie_ok_html("tester"),
                set_cookies: Vec::new(),
            })
        })
    });
    state.set_parser_transport(Some(transport));

    // Return disk_wait=true on attempt 0, then succeed on attempt 1!
    let dl_attempts = Arc::new(AtomicUsize::new(0));
    let dl_attempts_c = dl_attempts.clone();
    state
        .tasks
        .set_download_override(Some(Arc::new(move |opts| {
            let attempt = dl_attempts_c.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if attempt == 0 {
                    return DownloadOutcome {
                        success: false,
                        disk_wait: true,
                        disk_wait_bytes: 1024,
                        retryable: true,
                        error: "等待上传腾出磁盘空间".to_owned(),
                        ..DownloadOutcome::default()
                    };
                }
                std::fs::create_dir_all(&opts.download_dir).unwrap();
                let base = video_filename_base(&opts.title, &opts.viewkey);
                let fp = opts.download_dir.join(format!("{base}.mp4"));
                let data = valid_mp4_bytes(2048);
                std::fs::write(&fp, &data).unwrap();
                DownloadOutcome {
                    success: true,
                    local_path: Some(fp),
                    file_size: data.len() as u64,
                    quality: "720p".to_owned(),
                    download_url: opts.download_url,
                    ..DownloadOutcome::default()
                }
            })
        })));
    state.tasks.start();

    let mut params = Map::new();
    params.insert(
        "urls".to_owned(),
        json!(["https://www.pornhub.com/view_video.php?viewkey=vk6001"]),
    );
    params.insert("auto_upload".to_owned(), json!(true));
    let job = state
        .tasks
        .enqueue_job("manual_urls", "限额暂停测试", params, "manual")
        .await
        .expect("enqueue");
    let jid = job["id"].as_i64().unwrap();
    let done = wait_job_finished(&state.repo, jid, Duration::from_secs(15)).await;

    // Verify disk_wait retried download and succeeded, then all remotes exhausted halted job as partial_failed
    assert_eq!(dl_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(done["status"], json!("partial_failed"), "done={done:?}");
    assert!(
        done["error_message"]
            .as_str()
            .unwrap_or("")
            .contains("750GB"),
        "err={}",
        done["error_message"]
    );
    // Local file MUST be preserved on disk and in DB!
    let v = state.repo.get_video("vk6001").await.unwrap().unwrap();
    assert_eq!(v["status"], json!("downloaded"));
    let lp = v["local_path"].as_str().unwrap_or("");
    assert!(
        !lp.is_empty() && Path::new(lp).is_file(),
        "local file must remain preserved: {lp}"
    );

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&script_dir);
}

async fn enqueue(state: &AppState, kind: &str, params: Value) -> i64 {
    let job = state
        .tasks
        .enqueue_job(kind, kind, params.as_object().unwrap().clone(), "manual")
        .await
        .unwrap();
    job["id"].as_i64().unwrap()
}

async fn offline_tasks(label: &str) -> (AppState, PathBuf) {
    let (state, dir) = make_state(label, None).await;
    let settings = json!({
        "ph_cookie": "session_id=ok",
        "min_file_size_bytes": 64,
        "min_free_disk_gb": 0.0,
        "max_concurrent_downloads": 1,
        "max_concurrent_video_details": 6,
        "max_retries_page_fetch": 0,
        "retry_delay_base": 0.0,
        "page_delay_min": 0.0,
        "page_delay_max": 0.0,
        "uploader_enabled": false,
    });
    state
        .repo
        .patch_settings(settings.as_object().unwrap())
        .await
        .unwrap();
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let mut url = req.url;
            let mut status_code = 200;
            let text = if url.contains("/videos") {
                url = url.replace("/model/old/", "/pornstar/canonical/");
                ph_list_html(
                    "canonical",
                    &[
                        ("vkpass1", "Keep"),
                        ("vkblock1", "Keep blocked"),
                        ("vklow1", "Keep low"),
                        ("vkgone1", "Keep gone"),
                        ("vkskip1", "Other"),
                    ],
                )
            } else if let Some((_, key)) = url.split_once("viewkey=") {
                let (title, quality) = match key {
                    "vkblock1" => ("Keep blocked", "1080"),
                    "vklow1" => ("Keep low", "720"),
                    "vkskip1" => ("Other", "1080"),
                    "vkgone1" => {
                        status_code = 404;
                        ("Keep gone", "1080")
                    }
                    _ => ("Keep", "1080"),
                };
                ph_video_html(
                    key,
                    title,
                    "canonical",
                    &format!("https://ev.phncdn.com/videos/202610/05/{key}.mp4"),
                    quality,
                )
            } else {
                ph_cookie_ok_html("tester")
            };
            Ok(RawHttpResponse {
                status_code,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    (state, dir)
}

#[tokio::test]
async fn full_prefetch_cancellation_releases_all_producers_and_runs_next_job() {
    let (state, dir) = offline_tasks("cancel-full-prefetch").await;
    let entered = Arc::new(tokio::sync::Notify::new());
    let started = entered.clone();
    state
        .tasks
        .set_download_override(Some(Arc::new(move |opts| {
            let started = started.clone();
            Box::pin(async move {
                started.notify_one();
                opts.cancel_event.unwrap().cancelled().await;
                DownloadOutcome {
                    cancelled: true,
                    ..DownloadOutcome::default()
                }
            })
        })));
    let urls: Vec<_> = (0..24)
        .map(|id| format!("https://www.pornhub.com/view_video.php?viewkey=vkqueue{id}"))
        .collect();
    let first = enqueue(&state, "manual_urls", json!({"urls": urls})).await;
    let second = enqueue(&state, "check_updates", json!({})).await;
    state.tasks.start();
    tokio::time::timeout(Duration::from_secs(10), async {
        entered.notified().await;
        loop {
            let items = state.repo.list_job_items(first, None).await.unwrap();
            // One being downloaded, four buffered, at least four waiting on send.
            if items.iter().filter(|row| row["download_url"] != "").count() >= 9 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("prefetch queue did not saturate");
    assert!(state.tasks.cancel_job(first).await.unwrap());
    let done = wait_job_finished(&state.repo, second, Duration::from_secs(4)).await;
    assert_eq!(done["status"], "completed");
    let cancelled = state.repo.get_job(first).await.unwrap().unwrap();
    assert_eq!(cancelled["status"], "cancelled");
    assert_eq!(state.tasks.queued_count(), 0);
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn mismatched_mp4_is_neither_reused_nor_uploaded_or_forgotten() {
    let (state, dir) = offline_tasks("wrong-copy").await;
    let path = state.env.downloads_dir().join("replacement.mp4");
    let bytes = valid_mp4_bytes(4096);
    std::fs::write(&path, &bytes).unwrap();
    let expected = 2 * bytes.len() as i64;
    let spec = VideoUpsert::new("vkpass1")
        .with_status("downloaded")
        .with_quality("1080p")
        .with_local_path(path.to_string_lossy())
        .with_file_size(expected)
        .with_upload_requested(Some(true));
    state.repo.upsert_video("vkpass1", &spec).await.unwrap();
    let small = state.env.downloads_dir().join("too-small.mp4");
    std::fs::write(&small, [0; 16]).unwrap();
    let too_small = VideoUpsert::new("vksmall")
        .with_status("downloaded")
        .with_local_path(small.to_string_lossy())
        .with_file_size(16)
        .with_upload_requested(Some(true));
    state
        .repo
        .upsert_video("vksmall", &too_small)
        .await
        .unwrap();
    let patch = json!({"uploader_enabled": true, "rclone_remote": "pikpak"});
    state
        .repo
        .patch_settings(patch.as_object().unwrap())
        .await
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    state.tasks.set_download_override(Some(Arc::new(move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { DownloadOutcome::default() })
    })));
    let compensation = enqueue(&state, "auto_update", json!({"auto_upload": true})).await;
    let manual = enqueue(
        &state,
        "manual_urls",
        json!({
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vkpass1"],
            "auto_upload": true,
        }),
    )
    .await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, manual, Duration::from_secs(8)).await;
    let pending = state.repo.list_job_items(compensation, None).await.unwrap();
    assert!(pending.is_empty());
    assert_eq!(done["failed_items"], 1);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let row = state.repo.get_video("vkpass1").await.unwrap().unwrap();
    assert_eq!(row["file_size"], expected);
    assert_eq!(row["local_path"], path.to_string_lossy().as_ref());
    assert_eq!(row["upload_requested"], 1);
    assert_eq!(row["status"], "downloaded");
    assert_eq!(std::fs::read(path).unwrap(), bytes);
    let retained = state.repo.get_video("vksmall").await.unwrap().unwrap();
    assert_eq!(retained["upload_requested"], 1);
    assert_eq!(retained["local_path"], small.to_string_lossy().as_ref());
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn export_applies_detail_filters_deduplicates_and_counts_only_real_errors() {
    let (state, dir) = offline_tasks("export-contract").await;
    let events = state.events.subscribe();
    let filters = json!({
        "export_only": true, "quality": "1080p", "keywords": "keep",
        "exclude_keywords": "blocked", "pages": "1", "target_type": "model",
        "usernames": ["old", "other"]
    });
    let target = enqueue(&state, "manual_target", filters.clone()).await;
    let mut options = filters;
    options["urls"] = json!([
        "https://www.pornhub.com/view_video.php?viewkey=vkpass1",
        "https://www.pornhub.com/view_video.php?viewkey=vkblock1",
        "https://www.pornhub.com/view_video.php?viewkey=vklow1",
        "https://www.pornhub.com/view_video.php?viewkey=vkgone1",
        "https://www.pornhub.com/view_video.php?viewkey=vkskip1",
        "https://www.pornhub.com/view_video.php?viewkey=vkpass1&duplicate=1"
    ]);
    options["add_to_auto_track"] = json!(true);
    let urls = enqueue(&state, "manual_urls", options).await;
    state.tasks.start();
    for job in [target, urls] {
        let done = wait_job_finished(&state.repo, job, Duration::from_secs(10)).await;
        assert_eq!(done["status"], "partial_failed", "{done:?}");
        assert_eq!(done["done_items"], 1);
        assert_eq!(done["total_items"], 2);
        assert_eq!(done["failed_items"], 1);
        assert_eq!(
            done["export_text"],
            "https://www.pornhub.com/view_video.php?viewkey=vkpass1\n"
        );
        assert!(
            state
                .repo
                .list_job_items(job, None)
                .await
                .unwrap()
                .is_empty()
        );
    }
    let targets = state.repo.list_targets().await.unwrap();
    assert!(targets.iter().any(|t| t["username"] == "canonical"));
    let packets: Vec<_> = std::iter::from_fn(|| events.try_pop()).collect();
    assert!(packets.iter().any(|p| {
        p["type"] == "job_scan"
            && p["data"]["mode"] == "pages"
            && p["data"]["current_target"] == "canonical"
            && p["data"]["total_targets"] == 2
    }));
    assert!(!state.events.scan_status_snapshot().contains_key(&target));
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn storage_failures_roll_back_readback_and_block_successors_until_recovered() {
    let (state, dir) = make_state("queue-faults", None).await;
    state
        .db
        .execute(
            "CREATE TRIGGER lose_readback AFTER INSERT ON jobs BEGIN
           INSERT INTO settings(key,value_json,updated_at) VALUES ('readback_marker','1','now');
           DELETE FROM jobs WHERE id = NEW.id;
         END",
            (),
        )
        .await
        .unwrap();
    let result = state
        .tasks
        .enqueue_job("check_updates", "fault", Map::new(), "manual")
        .await;
    assert!(result.is_err());
    let marker = state
        .db
        .fetch_one("SELECT 1 FROM settings WHERE key='readback_marker'", ())
        .await
        .unwrap();
    assert!(marker.is_none());
    assert_eq!(state.tasks.queued_count(), 0);
    state
        .db
        .execute("DROP TRIGGER lose_readback", ())
        .await
        .unwrap();
    let first = enqueue(&state, "check_updates", json!({})).await;
    let second = enqueue(&state, "check_updates", json!({})).await;
    state
        .db
        .execute(
            "CREATE TRIGGER reject_finish BEFORE UPDATE OF status ON jobs
         WHEN NEW.status IN ('completed','failed','partial_failed','cancelled')
         BEGIN SELECT RAISE(ABORT,'injected terminal failure'); END",
            (),
        )
        .await
        .unwrap();
    state.tasks.start();
    tokio::time::timeout(Duration::from_secs(5), async {
        while state.tasks.worker_healthy() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(state.tasks.current_job_id(), Some(first));
    let queued = state.repo.get_job(second).await.unwrap().unwrap();
    assert_eq!(queued["status"], "queued");
    state
        .db
        .execute("DROP TRIGGER reject_finish", ())
        .await
        .unwrap();
    let next = wait_job_finished(&state.repo, second, Duration::from_secs(6)).await;
    assert_eq!(next["status"], "completed");
    let cancelled = state.repo.get_job(first).await.unwrap().unwrap();
    assert_eq!(cancelled["status"], "cancelled");
    assert!(state.tasks.worker_healthy());
    state.tasks.stop().await;
    let partial = state.env.temp_dir().join("Clip [vk4001].mp4.tmp");
    std::fs::write(&partial, [0xaa; 512]).unwrap();
    state.db.close().await.unwrap();
    assert!(state.tasks.clear_idle_temp_files().await.is_err());
    assert!(partial.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn failed_baseline_page_rolls_back_and_retry_keeps_canonical_identity() {
    let (state, dir) = offline_tasks("baseline-fault").await;
    let target = state
        .repo
        .upsert_target(&TargetUpsert::new("old").with_init_baseline(true))
        .await
        .unwrap();
    let id = target["id"].as_i64().unwrap();
    state
        .db
        .execute(
            "CREATE TRIGGER reject_page BEFORE INSERT ON videos WHEN NEW.viewkey='vkblock1'
         BEGIN SELECT RAISE(ABORT,'injected baseline failure'); END",
            (),
        )
        .await
        .unwrap();
    let events = state.events.subscribe();
    let params = json!({"target_id": id, "pages": "1"});
    let first = enqueue(&state, "baseline_sync", params.clone()).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, first, Duration::from_secs(8)).await;
    assert_eq!(done["status"], "failed", "{done:?}");
    assert_eq!(done["done_items"], 0);
    assert!(state.repo.get_video("vkpass1").await.unwrap().is_none());
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    assert_eq!(row["baseline_pending"], json!(true));
    assert_eq!(row["username"], "canonical");
    assert_eq!(row["target_type"], "pornstar");
    state
        .db
        .execute("DROP TRIGGER reject_page", ())
        .await
        .unwrap();
    let retry = enqueue(&state, "baseline_sync", params).await;
    let done = wait_job_finished(&state.repo, retry, Duration::from_secs(8)).await;
    assert_eq!(done["status"], "completed", "{done:?}");
    assert_eq!(done["done_items"], 5);
    let video = state.repo.get_video("vkpass1").await.unwrap().unwrap();
    assert_eq!(video["uploader"], "canonical");
    assert_eq!(video["target_type"], "pornstar");
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    assert_eq!(row["baseline_pending"], json!(false));
    assert!(std::iter::from_fn(|| events.try_pop()).any(|p| {
        p["type"] == "job_scan" && p["data"]["mode"] == "baseline" && p["data"]["found_videos"] == 5
    }));
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn failed_download_item_transition_rolls_back_ledger_and_preserves_file() {
    let (state, dir) = offline_tasks("ledger-fault").await;
    state
        .db
        .execute(
            "CREATE TRIGGER reject_download BEFORE UPDATE OF status ON job_items
         WHEN NEW.status='downloaded' BEGIN SELECT RAISE(ABORT,'injected item failure'); END",
            (),
        )
        .await
        .unwrap();
    let path = state.env.downloads_dir().join("retained.mp4");
    let output = path.clone();
    state.tasks.set_download_override(Some(Arc::new(move |_| {
        let path = output.clone();
        Box::pin(async move {
            let bytes = valid_mp4_bytes(4096);
            std::fs::write(&path, &bytes).unwrap();
            DownloadOutcome {
                success: true,
                file_size: bytes.len() as u64,
                local_path: Some(path),
                ..DownloadOutcome::default()
            }
        })
    })));
    let job = enqueue(
        &state,
        "manual_urls",
        json!({
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vkpass1"]
        }),
    )
    .await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    assert_eq!(done["status"], "partial_failed");
    assert_eq!(done["done_items"], 0);
    assert_eq!(done["failed_items"], 1);
    assert!(state.repo.get_video("vkpass1").await.unwrap().is_none());
    assert!(path.exists());

    state
        .db
        .execute("DROP TRIGGER reject_download", ())
        .await
        .unwrap();
    state
        .db
        .execute(
            "CREATE TRIGGER reject_video BEFORE INSERT ON videos
             BEGIN SELECT RAISE(ABORT,'injected video failure'); END",
            (),
        )
        .await
        .unwrap();
    let second = enqueue(
        &state,
        "manual_urls",
        json!({"urls": ["https://www.pornhub.com/view_video.php?viewkey=vkpass1"]}),
    )
    .await;
    let done = wait_job_finished(&state.repo, second, Duration::from_secs(8)).await;
    assert_eq!(done["status"], "partial_failed");
    assert_eq!(done["done_items"], 0);
    assert_eq!(done["failed_items"], 1);
    assert!(state.repo.get_video("vkpass1").await.unwrap().is_none());
    assert!(path.exists());
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn dropped_enqueue_request_cannot_orphan_a_committed_job() {
    let (state, dir) = make_state("detached-enqueue", None).await;
    let db = state.db.clone();
    let (ready, started) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let writer = tokio::spawn(async move {
        db.with_write_tx(move |_| {
            ready.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        })
        .await
        .unwrap();
    });
    started.await.unwrap();
    {
        let request = state
            .tasks
            .enqueue_job("check_updates", "detached", Map::new(), "manual");
        tokio::pin!(request);
        assert!(futures_util::poll!(&mut request).is_pending());
    }
    release.send(()).unwrap();
    writer.await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.tasks.queued_count() != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let ids = state.repo.list_queued_job_ids().await.unwrap();
    assert_eq!(ids.len(), 1);
    state.tasks.start();
    let done = wait_job_finished(&state.repo, ids[0], Duration::from_secs(5)).await;
    assert_eq!(done["status"], "completed");
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn local_copy_requires_an_independent_item_or_ledger_size() {
    use phdl_backend::engine::task_manager::helpers::{
        LocalFileError, existing_local_file, expected_file_size,
    };

    let dir = unique_dir("local-size");
    let file = dir.join("test.mp4");
    let path = file.to_str().unwrap();
    let media = valid_mp4_bytes(2048);
    let size = media.len() as u64;
    let ledger = json!({"file_size": size});
    let item = json!({"bytes_total": size + 1});
    let expected = expected_file_size(item.as_object(), ledger.as_object());
    assert_eq!(expected, Some(size + 1));
    assert_eq!(
        existing_local_file(path, &dir, 64, expected),
        Err(LocalFileError::Missing)
    );
    std::fs::write(&file, media).unwrap();
    assert_eq!(
        existing_local_file(path, &dir, 64, expected),
        Err(LocalFileError::SizeMismatch)
    );
    let fallback = expected_file_size(json!({"bytes_total": 0}).as_object(), ledger.as_object());
    assert_eq!(fallback, Some(size));
    assert_eq!(
        existing_local_file(path, &dir, 64, fallback).unwrap().1,
        size
    );
    assert_eq!(
        existing_local_file(path, &dir, size + 1, fallback),
        Err(LocalFileError::TooSmall)
    );
    std::fs::write(&file, vec![0; size as usize]).unwrap();
    assert_eq!(
        existing_local_file(path, &dir, 64, fallback),
        Err(LocalFileError::Invalid)
    );
    std::fs::remove_dir_all(dir).unwrap();
}
