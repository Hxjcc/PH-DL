//! Phase 3B end-to-end tests: TaskManager orchestrator (all 8 job kinds),
//! streaming download/upload pipeline, multi-remote failover & cooldown,
//! temp-file lifecycle, cancellation, in-place retry/resume, and all 10 new
//! HTTP endpoints.

#![allow(clippy::too_many_arguments)]

use std::collections::HashMap;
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
use phdl_backend::db::repo::{JobItemInput, Repository, TargetUpsert, VideoUpsert};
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
    mock_rclone_script_with(dir, remote_store, fail_remote_quota, None, None)
}

/// Build the mock rclone binary. `copy_counter` appends one line per
/// `copy`/`copyto` invocation; `quota_gate` makes the injected quota failure
/// active only while that file exists, so tests can simulate quota recovery.
fn mock_rclone_script_with(
    dir: &Path,
    remote_store: &Path,
    fail_remote_quota: Option<&str>,
    copy_counter: Option<&Path>,
    quota_gate: Option<&Path>,
) -> PathBuf {
    let fail_body = match fail_remote_quota {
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
    let fail_clause = if fail_body.is_empty() {
        String::new()
    } else if let Some(gate) = quota_gate {
        format!("if [[ -f \"{}\" ]]; then\n{fail_body}fi\n", gate.display())
    } else {
        fail_body
    };
    let count_clause = match copy_counter {
        Some(path) => format!("echo \"$*\" >> \"{}\"\n", path.display()),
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
    {count_clause}{fail_clause}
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

// ---------------------------------------------------------------------------
// #33: target rename must distinguish DB constraint conflicts from other
// storage failures, keep the old identity when the write fails, and never
// migrate history for an unconfirmed rename.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn canonical_rename_storage_failure_is_reported_and_keeps_old_identity() {
    let (state, dir) = offline_tasks("canonical-storage-error").await;
    let target = state
        .repo
        .upsert_target(&TargetUpsert::new("old"))
        .await
        .unwrap();
    let id = target["id"].as_i64().unwrap();
    state
        .repo
        .upsert_video(
            "vkpass1",
            &VideoUpsert::new("vkpass1")
                .with_title("Keep")
                .with_uploader("old")
                .with_target_type("model"),
        )
        .await
        .unwrap();
    state
        .db
        .execute(
            "CREATE TRIGGER reject_target_rename BEFORE UPDATE OF username ON targets
             WHEN OLD.username = 'old'
             BEGIN SELECT RAISE(ABORT,'storage boom'); END",
            (),
        )
        .await
        .unwrap();
    let job = enqueue(&state, "check_updates", json!({"target_ids": [id]})).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    assert_ne!(done["status"], json!("completed"), "done={done:?}");
    assert!(
        matches!(done["status"].as_str(), Some("partial_failed" | "failed")),
        "done={done:?}"
    );
    assert!(
        done["error_message"]
            .as_str()
            .unwrap_or("")
            .contains("storage boom"),
        "done={done:?}"
    );
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    assert_eq!(row["username"], "old", "row={row:?}");
    assert_eq!(row["target_type"], "model", "row={row:?}");
    let last_error = row["last_error"].as_str().unwrap_or("");
    assert!(
        last_error.contains("storage boom"),
        "last_error={last_error}"
    );
    let video = state.repo.get_video("vkpass1").await.unwrap().unwrap();
    assert_eq!(video["uploader"], "old", "video={video:?}");
    assert_eq!(video["target_type"], "model", "video={video:?}");

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn canonical_rename_conflict_keeps_existing_target_and_history() {
    let (state, dir) = offline_tasks("canonical-conflict").await;
    let old = state
        .repo
        .upsert_target(&TargetUpsert::new("old"))
        .await
        .unwrap();
    let existing = state
        .repo
        .upsert_target(&TargetUpsert::new("canonical").with_target_type("pornstar"))
        .await
        .unwrap();
    let old_id = old["id"].as_i64().unwrap();
    let existing_id = existing["id"].as_i64().unwrap();
    state
        .repo
        .upsert_video(
            "vkpass1",
            &VideoUpsert::new("vkpass1")
                .with_title("Keep")
                .with_uploader("old")
                .with_target_type("model"),
        )
        .await
        .unwrap();
    let job = enqueue(&state, "check_updates", json!({"target_ids": [old_id]})).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    assert_eq!(done["status"], "completed", "done={done:?}");

    let old_row = state.repo.get_target(old_id).await.unwrap().unwrap();
    assert_eq!(old_row["username"], "old", "old={old_row:?}");
    assert_eq!(old_row["target_type"], "model", "old={old_row:?}");
    assert_eq!(old_row["last_error"], "", "old={old_row:?}");
    let existing_row = state.repo.get_target(existing_id).await.unwrap().unwrap();
    assert_eq!(
        existing_row["username"], "canonical",
        "existing={existing_row:?}"
    );
    assert_eq!(
        existing_row["target_type"], "pornstar",
        "existing={existing_row:?}"
    );
    let video = state.repo.get_video("vkpass1").await.unwrap().unwrap();
    assert_eq!(video["uploader"], "old", "video={video:?}");
    assert_eq!(video["target_type"], "model", "video={video:?}");

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn canonical_rename_success_updates_target_and_history() {
    let (state, dir) = offline_tasks("canonical-success").await;
    let target = state
        .repo
        .upsert_target(&TargetUpsert::new("old"))
        .await
        .unwrap();
    let id = target["id"].as_i64().unwrap();
    state
        .repo
        .upsert_video(
            "vkpass1",
            &VideoUpsert::new("vkpass1")
                .with_title("Keep")
                .with_uploader("old")
                .with_target_type("model"),
        )
        .await
        .unwrap();
    let job = enqueue(&state, "check_updates", json!({"target_ids": [id]})).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    assert_eq!(done["status"], "completed", "done={done:?}");
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    assert_eq!(row["username"], "canonical", "row={row:?}");
    assert_eq!(row["target_type"], "pornstar", "row={row:?}");
    assert_eq!(row["last_error"], "", "row={row:?}");
    let video = state.repo.get_video("vkpass1").await.unwrap().unwrap();
    assert_eq!(video["uploader"], "canonical", "video={video:?}");
    assert_eq!(video["target_type"], "pornstar", "video={video:?}");

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

// ---------------------------------------------------------------------------
// #36: xHamster separate-audio-only masters are retained in check results but
// never queued for download or retried by rescan.
// ---------------------------------------------------------------------------

const XH_AUDIO_ONLY_VIEWKEY: &str = "xhAudio01";
const XH_AUDIO_ONLY_MASTER: &str = "https://media.xhcdn.com/separate-audio/master.m3u8";

fn xh_separate_audio_detail_html(viewkey: &str, title: &str) -> String {
    format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {
                "id": 7_000_001,
                "idHashSlug": viewkey,
                "title": title,
                "duration": 42
            },
            "xplayerSettings": {"sources": {"hls": {"h264": {"url": XH_AUDIO_ONLY_MASTER}}}}
        })
    )
}

fn install_xh_separate_audio_transport(state: &AppState) {
    let playlist = "#EXTM3U\n\
        #EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"Default\",DEFAULT=YES,URI=\"audio.m3u8\"\n\
        #EXT-X-STREAM-INF:BANDWIDTH=1200,RESOLUTION=1920x1080,AUDIO=\"a\"\n1080p.m3u8\n"
        .to_owned();
    state.set_parser_transport(Some(Arc::new(move |req| {
        let playlist = playlist.clone();
        Box::pin(async move {
            let url = req.url.clone();
            let (status_code, text) = if url.contains("xhamster.com/creators/alice") {
                if xh_list_page_number(&url) == 1 {
                    (
                        200,
                        xh_list_page_html(Some(1), &[(XH_AUDIO_ONLY_VIEWKEY, "Audio Only Clip")]),
                    )
                } else {
                    (404, String::new())
                }
            } else if url.contains("xhamster.com/videos") {
                (
                    200,
                    xh_separate_audio_detail_html(XH_AUDIO_ONLY_VIEWKEY, "Audio Only Clip"),
                )
            } else if url == XH_AUDIO_ONLY_MASTER {
                (200, playlist)
            } else {
                (200, ph_cookie_ok_html("tester"))
            };
            Ok(RawHttpResponse {
                status_code,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
}

#[tokio::test]
async fn xhamster_separate_audio_only_kept_in_check_notes_and_skipped_in_auto_update() {
    let (state, dir) = offline_tasks("xh-separate-audio").await;
    install_xh_separate_audio_transport(&state);
    let downloads = Arc::new(AtomicUsize::new(0));
    let downloads_c = downloads.clone();
    state.tasks.set_download_override(Some(Arc::new(move |_| {
        downloads_c.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { DownloadOutcome::default() })
    })));
    let target = state
        .repo
        .upsert_target(
            &TargetUpsert::new("alice")
                .with_site("xhamster")
                .with_target_type("creator"),
        )
        .await
        .unwrap();
    let id = target["id"].as_i64().unwrap();

    let check = enqueue(&state, "check_updates", json!({"target_ids": [id]})).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, check, Duration::from_secs(10)).await;
    assert_eq!(done["status"], "completed", "done={done:?}");
    let export = done["export_text"].as_str().unwrap_or("");
    assert!(export.contains("Audio Only Clip"), "export={export}");
    assert!(export.contains("暂不支持下载"), "export={export}");
    assert!(export.contains("仅支持站内播放"), "export={export}");
    assert!(
        state
            .repo
            .list_job_items(check, None)
            .await
            .unwrap()
            .is_empty(),
        "check_updates must not create download items"
    );
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    assert_eq!(row["last_error"], "", "row={row:?}");
    assert_eq!(row["last_new_count"], 0, "row={row:?}");
    assert!(!row["last_checked_at"].as_str().unwrap_or("").is_empty());

    let auto = enqueue(&state, "auto_update", json!({"target_ids": [id]})).await;
    let auto_done = wait_job_finished(&state.repo, auto, Duration::from_secs(10)).await;
    assert_eq!(auto_done["status"], "completed", "auto={auto_done:?}");
    let items = state.repo.list_job_items(auto, None).await.unwrap();
    assert_eq!(items.len(), 1, "items={items:?}");
    assert_eq!(items[0]["viewkey"], json!(XH_AUDIO_ONLY_VIEWKEY));
    assert_eq!(items[0]["status"], json!("skipped"), "item={:?}", items[0]);
    assert_eq!(items[0]["download_url"], json!(""), "item={:?}", items[0]);
    let message = items[0]["error_message"].as_str().unwrap_or("");
    assert!(message.contains("暂不支持下载"), "message={message}");
    assert_eq!(downloads.load(Ordering::SeqCst), 0);
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    assert_eq!(row["last_error"], "", "row={row:?}");
    assert_eq!(row["last_new_count"], 0, "row={row:?}");

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn xhamster_separate_audio_only_rescan_does_not_retry_skipped_item() {
    let (state, dir) = offline_tasks("xh-separate-audio-rescan").await;
    install_xh_separate_audio_transport(&state);
    let downloads = Arc::new(AtomicUsize::new(0));
    let downloads_c = downloads.clone();
    state.tasks.set_download_override(Some(Arc::new(move |_| {
        downloads_c.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { DownloadOutcome::default() })
    })));
    let target = state
        .repo
        .upsert_target(
            &TargetUpsert::new("alice")
                .with_site("xhamster")
                .with_target_type("creator"),
        )
        .await
        .unwrap();
    let id = target["id"].as_i64().unwrap();
    let job = enqueue(
        &state,
        "auto_update",
        json!({"target_ids": [id], "resume_mode": "rescan"}),
    )
    .await;
    state
        .repo
        .add_job_items_batch(
            job,
            &[JobItemInput {
                site: "xhamster".to_owned(),
                viewkey: XH_AUDIO_ONLY_VIEWKEY.to_owned(),
                title: "Audio Only Clip".to_owned(),
                uploader: "alice".to_owned(),
                target_type: "creator".to_owned(),
                page_url: "https://xhamster.com/videos/audio-only-clip-xhAudio01".to_owned(),
                status: "skipped".to_owned(),
                error_message: "当前视频仅提供独立音轨 HLS 源，暂不支持下载（仅支持站内播放）"
                    .to_owned(),
                ..JobItemInput::default()
            }],
        )
        .await
        .unwrap();
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(10)).await;
    assert_eq!(done["status"], "completed", "done={done:?}");
    let items = state.repo.list_job_items(job, None).await.unwrap();
    assert_eq!(items.len(), 1, "items={items:?}");
    assert_eq!(items[0]["status"], json!("skipped"), "item={:?}", items[0]);
    assert_eq!(items[0]["download_url"], json!(""), "item={:?}", items[0]);
    assert_eq!(downloads.load(Ordering::SeqCst), 0);
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    assert_eq!(row["last_error"], "", "row={row:?}");
    assert_eq!(row["last_new_count"], 0, "row={row:?}");

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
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
    let retry_events = state.events.subscribe();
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
    let mut attempts = 0;
    let mut saw_pending_retry = false;
    while let Some(event) = retry_events.try_pop() {
        let data = &event["data"];
        if event["type"] == "item_updated" && data["job_id"] == jid {
            match data["status"].as_str() {
                Some("downloading") => attempts += 1,
                Some("pending") if attempts == 1 => saw_pending_retry = true,
                Some("failed") => assert_eq!(attempts, 2, "automatic retry still available"),
                _ => {}
            }
        }
        if event["type"] == "job_updated" && data["id"] == jid && attempts < 2 {
            assert_eq!(data["failed_items"], 0);
        }
    }
    state.events.unsubscribe(&retry_events);
    assert!(saw_pending_retry);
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

// ---------------------------------------------------------------------------
// Wave 1: remote filename integrity and upload collision protection (#01)
// ---------------------------------------------------------------------------

fn pending_upload_spec(viewkey: &str, title: &str, local_path: &Path, size: usize) -> VideoUpsert {
    let mut spec = VideoUpsert::new(viewkey)
        .with_uploader("example")
        .with_title(title)
        .with_status("downloaded")
        .with_local_path(local_path.to_string_lossy())
        .with_quality("1080p")
        .with_file_size(size as i64)
        .with_upload_requested(Some(true));
    spec.published_at = "2026-10-01".into();
    spec
}

#[tokio::test]
async fn full_audit_remote_names_preserve_both_files() {
    let scripts = unique_dir("audit-remote");
    let remote = scripts.join("store");
    let bin = mock_rclone_script(&scripts, &remote, None);
    let (state, dir) = make_state("remote-collision", Some(bin.to_string_lossy().into())).await;
    let settings = json!({
        "uploader_enabled": true,
        "rclone_remote": "pikpak",
        "min_file_size_bytes": 64,
        "upload_workers": 1,
        "min_free_disk_gb": 0.0,
        "upload_batch_size": 1
    });
    state
        .repo
        .patch_settings(settings.as_object().unwrap())
        .await
        .unwrap();
    let title = "A".repeat(180);
    let keys = ["vk00000000001", "vk00000000002"];
    let mut local_files = Vec::new();
    for (index, key) in keys.iter().copied().enumerate() {
        let bytes = valid_mp4_bytes(4096 + index * 1024);
        let name = format!("{}.1080p.mp4", video_filename_base(&title, key));
        let path = state.env.downloads_dir().join(name);
        std::fs::write(&path, &bytes).unwrap();
        local_files.push(path.clone());
        let spec = pending_upload_spec(key, &title, &path, bytes.len());
        state.repo.upsert_video(key, &spec).await.unwrap();
    }
    let job_id = enqueue(&state, "auto_update", json!({})).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job_id, Duration::from_secs(20)).await;
    let a = state.repo.get_video(keys[0]).await.unwrap().unwrap();
    let b = state.repo.get_video(keys[1]).await.unwrap().unwrap();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    assert_eq!(done["status"], "completed", "{done:?}");
    assert_ne!(a["remote_path"], b["remote_path"]);
    assert_eq!(std::fs::read_dir(&remote).unwrap().count(), 2);
    for path in &local_files {
        assert!(!path.exists(), "local file should be cleaned: {path:?}");
    }
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(scripts);
}

#[tokio::test]
async fn remote_names_preserve_language_quality_suffix_variants() {
    let scripts = unique_dir("name-variants-scripts");
    let remote = scripts.join("store");
    let bin = mock_rclone_script(&scripts, &remote, None);
    let (state, dir) = make_state("name-variants", Some(bin.to_string_lossy().into())).await;
    let settings = json!({
        "uploader_enabled": true,
        "rclone_remote": "pikpak",
        "min_file_size_bytes": 64,
        "upload_workers": 1,
        "min_free_disk_gb": 0.0,
        "upload_batch_size": 1
    });
    state
        .repo
        .patch_settings(settings.as_object().unwrap())
        .await
        .unwrap();
    let titles = [("en", "A".repeat(180)), ("zh", "中".repeat(61))];
    let suffixes = ["", ".1080p", ".1080p.2"];
    let mut expected: HashMap<String, (Vec<u8>, PathBuf)> = HashMap::new();
    let mut expected_count = 0usize;
    for (language_index, (_language, title)) in titles.iter().enumerate() {
        for (variant_index, suffix) in suffixes.iter().enumerate() {
            for key_index in 0..2 {
                let key = format!("vk{language_index}{variant_index}0000000{key_index}");
                let local_name = format!("{}{suffix}.mp4", video_filename_base(title, &key));
                let path = state.env.downloads_dir().join(local_name);
                let bytes = valid_mp4_bytes(
                    4096 + (language_index * 911 + variant_index * 307 + key_index * 101) % 2048,
                );
                std::fs::write(&path, &bytes).unwrap();
                let spec = pending_upload_spec(&key, title, &path, bytes.len());
                state.repo.upsert_video(&key, &spec).await.unwrap();
                expected.insert(key, (bytes, path));
                expected_count += 1;
            }
        }
    }
    assert_eq!(expected_count, 12);
    let job_id = enqueue(&state, "auto_update", json!({})).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job_id, Duration::from_secs(40)).await;
    let mut remote_paths = std::collections::HashSet::new();
    let mut remote_contents: HashMap<String, Vec<u8>> = HashMap::new();
    for (key, (bytes, local_path)) in &expected {
        let row = state.repo.get_video(key).await.unwrap().unwrap();
        let remote_path = row["remote_path"].as_str().unwrap().to_owned();
        assert!(!remote_path.is_empty(), "missing remote path for {key}");
        assert!(
            remote_paths.insert(remote_path.clone()),
            "duplicate {remote_path}"
        );
        let name = remote_path.rsplit('/').next().unwrap();
        let remote_file = remote.join(name);
        let stored = std::fs::read(&remote_file)
            .unwrap_or_else(|error| panic!("missing remote file {remote_file:?}: {error}"));
        assert_eq!(&stored, bytes, "content mismatch for {key}");
        assert!(remote_contents.insert(remote_path, stored).is_none());
        assert_eq!(row["status"], "uploaded", "{key}");
        assert_eq!(row["local_path"], "", "{key}");
        assert!(
            !local_path.exists(),
            "local file not cleaned: {local_path:?}"
        );
    }
    assert_eq!(remote_contents.len(), 12);
    assert_eq!(std::fs::read_dir(&remote).unwrap().count(), 12);
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    assert_eq!(done["status"], "completed", "{done:?}");
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(scripts);
}

#[tokio::test]
async fn upload_conflict_across_batches_preserves_local_file() {
    let scripts = unique_dir("conflict-scripts");
    let remote = scripts.join("store");
    let bin = mock_rclone_script(&scripts, &remote, None);
    let (state, dir) = make_state("upload-conflict", Some(bin.to_string_lossy().into())).await;
    let settings = json!({
        "uploader_enabled": true,
        "rclone_remote": "pikpak",
        "min_file_size_bytes": 64,
        "upload_workers": 1,
        "min_free_disk_gb": 0.0,
        "upload_batch_size": 1
    });
    state
        .repo
        .patch_settings(settings.as_object().unwrap())
        .await
        .unwrap();
    let title = "Same Conflict";
    let keys = ["VKConflictA", "vkconflicta"];
    let mut expected: HashMap<String, (Vec<u8>, PathBuf)> = HashMap::new();
    for (index, key) in keys.iter().copied().enumerate() {
        let bytes = valid_mp4_bytes(4096 + index * 512);
        let name = format!("{}.mp4", video_filename_base(title, key));
        let path = state.env.downloads_dir().join(name);
        std::fs::write(&path, &bytes).unwrap();
        let spec = pending_upload_spec(key, title, &path, bytes.len());
        state.repo.upsert_video(key, &spec).await.unwrap();
        expected.insert(key.to_owned(), (bytes, path));
    }
    let job_id = enqueue(&state, "auto_update", json!({})).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job_id, Duration::from_secs(20)).await;
    let first = state.repo.get_video(keys[0]).await.unwrap().unwrap();
    let second = state.repo.get_video(keys[1]).await.unwrap().unwrap();
    let items = state.repo.list_job_items(job_id, None).await.unwrap();
    let remote_count = std::fs::read_dir(&remote).map(|it| it.count()).unwrap_or(0);
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    assert_eq!(done["failed_items"], 1, "{done:?}");
    assert_ne!(done["status"], "completed", "{done:?}");
    assert_eq!(remote_count, 1);
    let (uploaded_key, uploaded, conflicted_key, conflicted) =
        if !first["remote_path"].as_str().unwrap_or("").is_empty() {
            (keys[0], first, keys[1], second)
        } else {
            (keys[1], second, keys[0], first)
        };
    assert!(
        !uploaded["remote_path"].as_str().unwrap_or("").is_empty(),
        "{uploaded_key} should have uploaded"
    );
    assert_eq!(conflicted["remote_path"], "", "{conflicted_key}");
    assert_eq!(conflicted["status"], "downloaded", "{conflicted_key}");
    assert_eq!(conflicted["upload_requested"], 1, "{conflicted_key}");
    let conflicted_path = conflicted["local_path"].as_str().unwrap().to_owned();
    assert!(
        Path::new(&conflicted_path).exists(),
        "conflicting local file must be preserved: {conflicted_path}"
    );
    assert_eq!(
        std::fs::read(&conflicted_path).unwrap(),
        expected[conflicted_key].0
    );
    let uploaded_path = &expected[uploaded_key].1;
    assert!(
        !uploaded_path.exists(),
        "uploaded local file should be cleaned"
    );
    let failed_item = items
        .iter()
        .find(|item| item["viewkey"] == conflicted_key)
        .expect("conflict job item should exist");
    assert_eq!(failed_item["status"], "failed", "{failed_item:?}");
    assert!(
        failed_item["error_message"]
            .as_str()
            .unwrap_or("")
            .contains("远端路径冲突"),
        "{failed_item:?}"
    );
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(scripts);
}

// ---------------------------------------------------------------------------
// Wave 1: settings corruption protection (#04)
// ---------------------------------------------------------------------------

async fn runtime_settings_row(state: &AppState) -> String {
    let row = state
        .db
        .fetch_one("SELECT value_json FROM settings WHERE key='runtime'", ())
        .await
        .unwrap()
        .unwrap();
    row["value_json"].as_str().unwrap().to_owned()
}

async fn write_runtime_settings_row(state: &AppState, value: &str) {
    state
        .db
        .execute(
            "INSERT INTO settings (key, value_json, updated_at) VALUES ('runtime', ?, '2026-01-01') \
             ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json",
            (value.to_owned(),),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn full_audit_unreadable_setting_cannot_erase_unrelated_choices() {
    let (state, dir) = offline_tasks("audit-config").await;
    let raw = json!({
        "max_concurrent_downloads": 17,
        "rclone_remote": "mybackup",
        "uploader_enabled": false,
        "schedule_time": "13:31",
        "update_scan_mode": "full"
    });
    let raw_text = raw.to_string();
    write_runtime_settings_row(&state, &raw_text).await;
    let patch = json!({"notify_if_no_updates": true});
    let error = state
        .repo
        .patch_settings(patch.as_object().unwrap())
        .await
        .expect_err("an unrelated patch must not overwrite a corrupted row");
    assert!(
        error.to_string().contains("max_concurrent_downloads"),
        "error should identify the invalid field: {error}"
    );
    let row = runtime_settings_row(&state).await;
    assert_eq!(row, raw_text, "raw row bytes must stay untouched");
    let saved: Value = serde_json::from_str(&row).unwrap();
    for key in [
        "max_concurrent_downloads",
        "rclone_remote",
        "uploader_enabled",
        "schedule_time",
        "update_scan_mode",
    ] {
        assert_eq!(saved[key], raw[key], "{key}");
    }
    state.db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn corrupted_settings_patch_repairs_field_and_preserves_others() {
    let (state, dir) = make_state("settings-repair", None).await;
    let raw = json!({
        "max_concurrent_downloads": 17,
        "rclone_remote": "mybackup",
        "rclone_remote_base_dir": "CustomBase",
        "uploader_enabled": false,
        "schedule_time": "13:31",
        "update_scan_mode": "full",
        "upload_batch_size": 7,
        "notify_if_no_updates": true,
        "ph_cookie": "sid=keep-me-12345678"
    });
    write_runtime_settings_row(&state, &raw.to_string()).await;
    let patch = json!({"max_concurrent_downloads": 8});
    let (_, updated) = state
        .repo
        .patch_settings(patch.as_object().unwrap())
        .await
        .expect("patching the invalid field should repair the row");
    assert_eq!(updated.max_concurrent_downloads, 8);
    assert_eq!(updated.rclone_remote, "mybackup");
    assert_eq!(updated.rclone_remote_base_dir, "CustomBase");
    assert!(!updated.uploader_enabled);
    assert_eq!(updated.schedule_time, "13:31");
    assert_eq!(updated.update_scan_mode, "full");
    assert_eq!(updated.upload_batch_size, 7);
    assert!(updated.notify_if_no_updates);
    assert_eq!(updated.ph_cookie, "sid=keep-me-12345678");
    let saved: Value = serde_json::from_str(&runtime_settings_row(&state).await).unwrap();
    assert_eq!(saved["max_concurrent_downloads"], json!(8));
    for key in [
        "rclone_remote",
        "rclone_remote_base_dir",
        "uploader_enabled",
        "schedule_time",
        "update_scan_mode",
        "upload_batch_size",
        "notify_if_no_updates",
        "ph_cookie",
    ] {
        assert_eq!(saved[key], raw[key], "{key}");
    }
    let read_back = state.repo.get_settings().await.unwrap();
    assert_eq!(read_back.max_concurrent_downloads, 8);
    assert_eq!(read_back.rclone_remote, "mybackup");
    assert_eq!(read_back.ph_cookie, "sid=keep-me-12345678");
    state.db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn truncated_or_non_object_settings_are_rejected_without_writing() {
    for (label, raw_text) in [
        (
            "truncated",
            "{\"rclone_remote\":\"mybackup\",\"uploader_enabled\":false",
        ),
        ("array", "[1, 2, 3]"),
        ("scalar", "\"not-an-object\""),
    ] {
        let (state, dir) = make_state(&format!("settings-{label}"), None).await;
        write_runtime_settings_row(&state, raw_text).await;
        let read_only = state
            .repo
            .get_settings()
            .await
            .expect("read-only fallback must not fail");
        assert_eq!(read_only.rclone_bin, "rclone");
        let patch = json!({"notify_if_no_updates": true});
        let error = state
            .repo
            .patch_settings(patch.as_object().unwrap())
            .await
            .expect_err("unparseable settings must reject patches");
        let message = error.to_string();
        assert!(
            message.contains("配置数据损坏") || message.contains("JSON"),
            "error should explain the corrupted config: {message}"
        );
        assert_eq!(
            runtime_settings_row(&state).await,
            raw_text,
            "raw row bytes must stay untouched for {label}"
        );
        state.db.close().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test]
async fn fresh_empty_settings_initialize_defaults() {
    let (state, dir) = make_state("settings-fresh", None).await;
    let defaults = state.repo.get_settings().await.unwrap();
    assert_eq!(defaults.schedule_time, "04:00");
    assert_eq!(defaults.max_concurrent_downloads, 4);
    assert_eq!(defaults.rclone_bin, "rclone");
    let row = state
        .db
        .fetch_one("SELECT value_json FROM settings WHERE key='runtime'", ())
        .await
        .unwrap();
    assert!(row.is_none(), "fresh database has no runtime row yet");
    let patch = json!({"ph_username": "fresh-user", "max_concurrent_downloads": 2});
    let (current, updated) = state
        .repo
        .patch_settings(patch.as_object().unwrap())
        .await
        .unwrap();
    assert_eq!(current.ph_username, "");
    assert_eq!(updated.ph_username, "fresh-user");
    assert_eq!(updated.max_concurrent_downloads, 2);
    let stored = state.repo.get_settings().await.unwrap();
    assert_eq!(stored.ph_username, "fresh-user");
    assert_eq!(stored.max_concurrent_downloads, 2);
    state.db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn upload_conflict_with_shared_batch_setting_never_overwrites() {
    let scripts = unique_dir("batch-conflict-scripts");
    let remote = scripts.join("store");
    let bin = mock_rclone_script(&scripts, &remote, None);
    let (state, dir) = make_state("batch-conflict", Some(bin.to_string_lossy().into())).await;
    let settings = json!({
        "uploader_enabled": true,
        "rclone_remote": "pikpak",
        "min_file_size_bytes": 64,
        "upload_workers": 1,
        "min_free_disk_gb": 0.0,
        "upload_batch_size": 2
    });
    state
        .repo
        .patch_settings(settings.as_object().unwrap())
        .await
        .unwrap();
    let title = "Batch Conflict";
    let keys = ["VKBatchConflictA", "vkbatchconflicta"];
    let mut locals = Vec::new();
    for (index, key) in keys.iter().copied().enumerate() {
        let bytes = valid_mp4_bytes(4096 + index * 256);
        let name = format!("{}.mp4", video_filename_base(title, key));
        let path = state.env.downloads_dir().join(name);
        std::fs::write(&path, &bytes).unwrap();
        locals.push(path.clone());
        let spec = pending_upload_spec(key, title, &path, bytes.len());
        state.repo.upsert_video(key, &spec).await.unwrap();
    }
    let job_id = enqueue(&state, "auto_update", json!({})).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job_id, Duration::from_secs(20)).await;
    let rows = [
        state.repo.get_video(keys[0]).await.unwrap().unwrap(),
        state.repo.get_video(keys[1]).await.unwrap().unwrap(),
    ];
    let items = state.repo.list_job_items(job_id, None).await.unwrap();
    let remote_count = std::fs::read_dir(&remote).map(|it| it.count()).unwrap_or(0);
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    let uploaded_rows = rows
        .iter()
        .filter(|row| !row["remote_path"].as_str().unwrap_or("").is_empty())
        .count();
    let rejected_rows = rows.len() - uploaded_rows;
    assert!(uploaded_rows <= 1, "{done:?}");
    assert!(rejected_rows >= 1, "{done:?}");
    assert_ne!(done["status"], "completed", "{done:?}");
    assert_eq_done_count(&done, "failed_items", rejected_rows);
    assert_eq_done_count(&done, "uploaded_items", uploaded_rows);
    assert_eq!(
        remote_count, uploaded_rows,
        "only one viewkey may reach the remote"
    );
    for (index, row) in rows.iter().enumerate() {
        let key = keys[index];
        let item = items
            .iter()
            .find(|item| item["viewkey"] == key)
            .expect("job item should exist");
        if row["remote_path"].as_str().unwrap_or("").is_empty() {
            assert_eq!(row["status"], "downloaded", "{key}");
            assert_eq!(row["upload_requested"], 1, "{key}");
            assert!(
                locals[index].exists(),
                "local file must be preserved: {key}"
            );
            assert_eq!(item["status"], "failed", "{item:?}");
            assert!(
                item["error_message"]
                    .as_str()
                    .unwrap_or("")
                    .contains("远端路径冲突"),
                "{item:?}"
            );
        } else {
            assert_eq!(row["status"], "uploaded", "{key}");
            assert_eq!(row["local_path"], "", "{key}");
            assert!(
                !locals[index].exists(),
                "uploaded local file should be cleaned"
            );
        }
    }
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(scripts);
}

fn assert_eq_done_count(done: &Map<String, Value>, field: &str, expected: usize) {
    assert_eq!(
        done.get(field).and_then(Value::as_i64),
        Some(expected as i64),
        "{field} in {done:?}"
    );
}

// ---------------------------------------------------------------------------
// R1: pagination three-state evidence (absorbed from docs/v2.1.0-review.md)
// ---------------------------------------------------------------------------

async fn check_full_baseline_with_pager(label: &str, first_pager: &'static str) {
    let (state, dir) = offline_tasks(label).await;
    let row = state
        .repo
        .upsert_target(&TargetUpsert::new("example").with_init_baseline(true))
        .await
        .unwrap();
    let id = row["id"].as_i64().unwrap();
    state.set_parser_transport(Some(Arc::new(move |req| {
        Box::pin(async move {
            let url = url::Url::parse(&req.url).unwrap();
            let page = url
                .query_pairs()
                .find(|(key, _)| key == "page")
                .map(|(_, value)| value.parse::<u32>().unwrap())
                .unwrap_or(1);
            let (status_code, text) = if !url.path().ends_with("/videos") {
                (200, ph_cookie_ok_html("tester"))
            } else {
                match page {
                    1 => (
                        200,
                        ph_list_html("example", &[("vkpageone", "One")])
                            .replace("</body>", &format!("{first_pager}</body>")),
                    ),
                    2 => {
                        let last = r#"<div class="pagination3"><ul>
                            <li class="page_current">2</li><li class="page_next disabled"></li>
                            </ul></div>"#;
                        (
                            200,
                            ph_list_html("example", &[("vkpagetwo", "Two")])
                                .replace("</body>", &format!("{last}</body>")),
                        )
                    }
                    _ => (404, String::new()),
                }
            };
            Ok(RawHttpResponse {
                status_code,
                final_url: req.url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let job = enqueue(
        &state,
        "baseline_sync",
        json!({"target_id": id, "pages": "all"}),
    )
    .await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    let got_second = state.repo.get_video("vkpagetwo").await.unwrap().is_some();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert!(
        got_second,
        "second page missing, status={}, done_items={}, baseline_pending={}, known_pages={}",
        done["status"], done["done_items"], row["baseline_pending"], row["known_pages"]
    );
    assert_eq!(done["status"], "completed");
    assert_eq!(done["done_items"], 2);
    assert_eq!(row["known_pages"], 2);
    assert_eq!(row["baseline_pending"], false);
}

#[tokio::test]
async fn full_baseline_follows_visible_later_number_without_next_button() {
    let pager = r#"<div class="pagination3"><ul>
        <li class="page_current">1</li>
        <li class="page_number"><a href="?page=2">2</a></li>
        </ul></div>"#;
    check_full_baseline_with_pager("numbered-pager", pager).await;
}

#[tokio::test]
async fn full_baseline_does_not_mistake_short_page_with_more_results_for_end() {
    let counter = r#"<div class="showingInfo">Showing 1-1 of 2</div>"#;
    check_full_baseline_with_pager("showing-info", counter).await;
}

#[tokio::test]
async fn full_baseline_with_next_button_reaches_last_page() {
    let pager = r#"<div class="pagination3"><ul>
        <li class="page_current">1</li>
        <li class="page_next"><a href="?page=2">Next</a></li>
        </ul></div>"#;
    check_full_baseline_with_pager("next-control", pager).await;
}

// ---------------------------------------------------------------------------
// #10: a profile shell without a list container or explicit empty-state text
// must not be accepted as a valid empty baseline.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn full_baseline_shell_only_profile_page_keeps_pending_and_reports_error() {
    let (state, dir) = offline_tasks("baseline-shell-only").await;
    let row = state
        .repo
        .upsert_target(&TargetUpsert::new("shellonly").with_init_baseline(true))
        .await
        .unwrap();
    let id = row["id"].as_i64().unwrap();
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let url = req.url.clone();
            let text = if url.contains("/videos") {
                r#"<html><body><div id="profileContent"></div></body></html>"#.to_owned()
            } else {
                ph_cookie_ok_html("tester")
            };
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let job = enqueue(
        &state,
        "baseline_sync",
        json!({"target_id": id, "pages": "all"}),
    )
    .await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(done["status"], "failed", "job={done:?}");
    assert_eq!(row["baseline_pending"], true, "row={row:?}");
    assert_eq!(row["known_pages"], 0, "row={row:?}");
    let last_error = row["last_error"].as_str().unwrap_or("");
    assert!(
        last_error.contains("列表容器缺失或页面不完整"),
        "last_error={last_error}"
    );
    assert!(
        !done["error_message"].as_str().unwrap_or("").is_empty(),
        "job={done:?}"
    );
}

// ---------------------------------------------------------------------------
// #12: xHamster middle duplicate pages must not discard later valid pages.
// ---------------------------------------------------------------------------

fn xh_list_page_html(max_pages: Option<i64>, videos: &[(&str, &str)]) -> String {
    let thumbs: Vec<Value> = videos
        .iter()
        .map(|(viewkey, title)| json!({"idHashSlug": viewkey, "title": title}))
        .collect();
    let mut initials = Map::new();
    if let Some(max_pages) = max_pages {
        initials.insert("maxVideoPages".to_owned(), json!(max_pages));
    }
    initials.insert(
        "videoListComponent".to_owned(),
        json!({"videoThumbProps": thumbs}),
    );
    format!(
        "<script>window.initials={};</script>",
        Value::Object(initials)
    )
}

fn xh_list_page_number(url: &str) -> i64 {
    url.rsplit_once("/newest/")
        .and_then(|(_, tail)| tail.split('?').next())
        .and_then(|tail| tail.trim_matches('/').parse::<i64>().ok())
        .unwrap_or(1)
}

type XhFixturePage = (i64, Option<i64>, Vec<(&'static str, &'static str)>);

async fn xh_baseline_with_pages(
    label: &str,
    initial_known_pages: i64,
    pages: Vec<XhFixturePage>,
) -> (Map<String, Value>, Map<String, Value>) {
    let (state, dir) = offline_tasks(label).await;
    let row = state
        .repo
        .upsert_target(
            &TargetUpsert::new("alice")
                .with_site("xhamster")
                .with_target_type("creator")
                .with_init_baseline(true),
        )
        .await
        .unwrap();
    let id = row["id"].as_i64().unwrap();
    if initial_known_pages > 0 {
        state
            .repo
            .update_target_known_pages(id, initial_known_pages)
            .await
            .unwrap();
    }
    let pages = Arc::new(pages);
    state.set_parser_transport(Some(Arc::new(move |req| {
        let pages = pages.clone();
        Box::pin(async move {
            let url = req.url.clone();
            let page_no = xh_list_page_number(&url);
            let (status_code, text) = match pages.iter().find(|(page, _, _)| *page == page_no) {
                Some((_, max_pages, videos)) => (200, xh_list_page_html(*max_pages, videos)),
                None => (404, String::new()),
            };
            Ok(RawHttpResponse {
                status_code,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let job = enqueue(
        &state,
        "baseline_sync",
        json!({"target_id": id, "pages": "all"}),
    )
    .await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    (done, row)
}

#[tokio::test]
async fn full_baseline_xhamster_collects_later_page_after_middle_duplicate() {
    let (state, dir) = offline_tasks("xh-middle-duplicate").await;
    let row = state
        .repo
        .upsert_target(
            &TargetUpsert::new("alice")
                .with_site("xhamster")
                .with_target_type("creator")
                .with_init_baseline(true),
        )
        .await
        .unwrap();
    let id = row["id"].as_i64().unwrap();
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let url = req.url.clone();
            let (status_code, text) = match xh_list_page_number(&url) {
                1 | 2 => (200, xh_list_page_html(Some(3), &[("xhAaa01", "Clip A")])),
                3 => (200, xh_list_page_html(Some(3), &[("xhBbb02", "Clip B")])),
                _ => (404, String::new()),
            };
            Ok(RawHttpResponse {
                status_code,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let job = enqueue(
        &state,
        "baseline_sync",
        json!({"target_id": id, "pages": "all"}),
    )
    .await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    let got_a = state.repo.get_video("xhAaa01").await.unwrap().is_some();
    let got_b = state.repo.get_video("xhBbb02").await.unwrap().is_some();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert!(
        got_a && got_b,
        "expected A and B, a={got_a}, b={got_b}, job={done:?}"
    );
    assert_eq!(done["status"], "completed", "job={done:?}");
    assert_eq!(done["done_items"], 2);
    assert_eq!(row["known_pages"], 3);
    assert_eq!(row["baseline_pending"], false);
}

#[tokio::test]
async fn full_baseline_xhamster_repeated_last_page_terminates_with_covered_pages() {
    let (state, dir) = offline_tasks("xh-last-duplicate").await;
    let row = state
        .repo
        .upsert_target(
            &TargetUpsert::new("alice")
                .with_site("xhamster")
                .with_target_type("creator")
                .with_init_baseline(true),
        )
        .await
        .unwrap();
    let id = row["id"].as_i64().unwrap();
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let url = req.url.clone();
            let (status_code, text) = match xh_list_page_number(&url) {
                1 => (200, xh_list_page_html(Some(3), &[("xhAaa01", "Clip A")])),
                2 | 3 => (200, xh_list_page_html(Some(3), &[("xhBbb02", "Clip B")])),
                _ => (404, String::new()),
            };
            Ok(RawHttpResponse {
                status_code,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let job = enqueue(
        &state,
        "baseline_sync",
        json!({"target_id": id, "pages": "all"}),
    )
    .await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    let got_a = state.repo.get_video("xhAaa01").await.unwrap().is_some();
    let got_b = state.repo.get_video("xhBbb02").await.unwrap().is_some();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert!(got_a && got_b, "a={got_a}, b={got_b}, job={done:?}");
    assert_eq!(done["status"], "completed", "job={done:?}");
    assert_eq!(done["done_items"], 2);
    // The repeated last page contributes no new video, so it is not counted.
    assert_eq!(row["known_pages"], 2);
    assert_eq!(row["baseline_pending"], false);
}

#[tokio::test]
async fn full_baseline_xhamster_unbounded_duplicate_pages_abort_as_incomplete() {
    let (done, row) = xh_baseline_with_pages(
        "xh-unbounded-duplicate",
        4,
        vec![
            (1, None, vec![("xhAaa01", "Clip A")]),
            (2, None, vec![("xhAaa01", "Clip A")]),
            (3, None, vec![("xhAaa01", "Clip A")]),
        ],
    )
    .await;
    assert_eq!(done["status"], "failed", "job={done:?}");
    assert_eq!(row["baseline_pending"], true, "row={row:?}");
    // known_pages is never overwritten by an aborted scan.
    assert_eq!(row["known_pages"], 4, "row={row:?}");
    assert!(
        row["last_error"]
            .as_str()
            .unwrap_or("")
            .contains("列表页重复"),
        "row={row:?}"
    );
}

#[tokio::test]
async fn full_baseline_xhamster_duplicate_limit_aborts_even_when_max_pages_known() {
    let (done, row) = xh_baseline_with_pages(
        "xh-duplicate-limit",
        6,
        vec![
            (1, Some(6), vec![("xhAaa01", "Clip A")]),
            (2, Some(6), vec![("xhAaa01", "Clip A")]),
            (3, Some(6), vec![("xhAaa01", "Clip A")]),
            (4, Some(6), vec![("xhAaa01", "Clip A")]),
            (5, Some(6), vec![("xhAaa01", "Clip A")]),
            (6, Some(6), vec![("xhAaa01", "Clip A")]),
        ],
    )
    .await;
    assert_eq!(done["status"], "failed", "job={done:?}");
    assert_eq!(row["baseline_pending"], true, "row={row:?}");
    assert_eq!(row["known_pages"], 6, "row={row:?}");
    assert!(
        row["last_error"]
            .as_str()
            .unwrap_or("")
            .contains("没有新增视频"),
        "row={row:?}"
    );
}

// ---------------------------------------------------------------------------
// known_pages refresh must be limited to clean, natural, complete scans.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn known_pages_not_overwritten_by_catch_up_scan() {
    let (state, dir) = offline_tasks("known-pages-catch-up").await;
    let row = state
        .repo
        .upsert_target(&TargetUpsert::new("regress").with_init_baseline(false))
        .await
        .unwrap();
    let id = row["id"].as_i64().unwrap();
    state.repo.update_target_known_pages(id, 5).await.unwrap();
    state
        .repo
        .upsert_video(
            "vkKnown1",
            &VideoUpsert::new("vkKnown1")
                .with_site("pornhub")
                .with_title("Known")
                .with_uploader("regress")
                .with_target_type("model"),
        )
        .await
        .unwrap();
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let url = req.url.clone();
            let text = if url.contains("/videos") {
                ph_list_html("regress", &[("vkKnown1", "Known")])
            } else {
                ph_cookie_ok_html("tester")
            };
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let job = enqueue(&state, "check_updates", json!({"target_ids": [id]})).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(done["status"], "completed", "job={done:?}");
    assert_eq!(row["known_pages"], 5, "row={row:?}");
}

#[tokio::test]
async fn known_pages_not_overwritten_by_explicit_page_selection() {
    let (state, dir) = offline_tasks("known-pages-explicit").await;
    let row = state
        .repo
        .upsert_target(&TargetUpsert::new("regress").with_init_baseline(true))
        .await
        .unwrap();
    let id = row["id"].as_i64().unwrap();
    state.repo.update_target_known_pages(id, 5).await.unwrap();
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let url = req.url.clone();
            let text = if url.contains("/videos") {
                let pager = r#"<div class="pagination3"><ul>
                    <li class="page_current">1</li>
                    <li class="page_next"><a href="?page=2">Next</a></li>
                    </ul></div>"#;
                ph_list_html("regress", &[("vkExplicit1", "One")])
                    .replace("</body>", &format!("{pager}</body>"))
            } else {
                ph_cookie_ok_html("tester")
            };
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let job = enqueue(
        &state,
        "baseline_sync",
        json!({"target_id": id, "pages": "1"}),
    )
    .await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(done["status"], "completed", "job={done:?}");
    assert_eq!(row["known_pages"], 5, "row={row:?}");
}

#[tokio::test]
async fn known_pages_not_overwritten_by_cancelled_scan() {
    let (state, dir) = offline_tasks("known-pages-cancel").await;
    let row = state
        .repo
        .upsert_target(&TargetUpsert::new("regress").with_init_baseline(true))
        .await
        .unwrap();
    let id = row["id"].as_i64().unwrap();
    state.repo.update_target_known_pages(id, 5).await.unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let entered_transport = entered.clone();
    state.set_parser_transport(Some(Arc::new(move |req| {
        let entered = entered_transport.clone();
        Box::pin(async move {
            let url = req.url.clone();
            if url.contains("page=2") {
                entered.notify_one();
                std::future::pending::<()>().await;
            }
            let text = if url.contains("/videos") {
                let pager = r#"<div class="pagination3"><ul>
                    <li class="page_current">1</li>
                    <li class="page_number"><a href="?page=2">2</a></li>
                    </ul></div>"#;
                ph_list_html("regress", &[("vkCancel1", "One")])
                    .replace("</body>", &format!("{pager}</body>"))
            } else {
                ph_cookie_ok_html("tester")
            };
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let job = enqueue(
        &state,
        "baseline_sync",
        json!({"target_id": id, "pages": "all"}),
    )
    .await;
    state.tasks.start();
    tokio::time::timeout(Duration::from_secs(8), async {
        entered.notified().await;
    })
    .await
    .expect("page 2 request never started");
    assert!(state.tasks.cancel_job(job).await.unwrap());
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(done["status"], "cancelled", "job={done:?}");
    assert_eq!(row["known_pages"], 5, "row={row:?}");
    assert_eq!(row["baseline_pending"], true, "row={row:?}");
}

#[tokio::test]
async fn known_pages_not_overwritten_when_a_page_fails() {
    let (state, dir) = offline_tasks("known-pages-error").await;
    let row = state
        .repo
        .upsert_target(&TargetUpsert::new("regress").with_init_baseline(true))
        .await
        .unwrap();
    let id = row["id"].as_i64().unwrap();
    state.repo.update_target_known_pages(id, 5).await.unwrap();
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let url = req.url.clone();
            if url.contains("page=2") {
                return Ok(RawHttpResponse {
                    status_code: 500,
                    final_url: url,
                    text: "upstream error".to_owned(),
                    ..RawHttpResponse::default()
                });
            }
            let text = if url.contains("/videos") {
                let pager = r#"<div class="pagination3"><ul>
                    <li class="page_current">1</li>
                    <li class="page_number"><a href="?page=2">2</a></li>
                    </ul></div>"#;
                ph_list_html("regress", &[("vkError1", "One")])
                    .replace("</body>", &format!("{pager}</body>"))
            } else {
                ph_cookie_ok_html("tester")
            };
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let job = enqueue(
        &state,
        "baseline_sync",
        json!({"target_id": id, "pages": "all"}),
    )
    .await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(done["status"], "failed", "job={done:?}");
    assert_eq!(row["known_pages"], 5, "row={row:?}");
    assert_eq!(row["baseline_pending"], true, "row={row:?}");
    assert!(
        row["last_error"]
            .as_str()
            .unwrap_or("")
            .contains("HTTP 500"),
        "row={row:?}"
    );
}

// ---------------------------------------------------------------------------
// #10 follow-up: genuine explicit empty lists and repeated baseline syncs of
// already recorded videos must still complete normally.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn full_baseline_explicit_empty_list_still_completes() {
    let (state, dir) = offline_tasks("baseline-explicit-empty").await;
    let row = state
        .repo
        .upsert_target(&TargetUpsert::new("emptyprof").with_init_baseline(true))
        .await
        .unwrap();
    let id = row["id"].as_i64().unwrap();
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let url = req.url.clone();
            let text = if url.contains("/videos") {
                r#"<html><body><ul id="mostRecentVideosSection" class="videos"></ul></body></html>"#
                    .to_owned()
            } else {
                ph_cookie_ok_html("tester")
            };
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let job = enqueue(
        &state,
        "baseline_sync",
        json!({"target_id": id, "pages": "all"}),
    )
    .await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(8)).await;
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(done["status"], "completed", "job={done:?}");
    assert_eq!(done["done_items"], 0);
    assert_eq!(row["baseline_pending"], false, "row={row:?}");
    assert_eq!(row["last_error"], "", "row={row:?}");
    assert_eq!(row["known_pages"], 0, "row={row:?}");
}

#[tokio::test]
async fn full_baseline_repeat_sync_with_already_recorded_videos_still_completes() {
    let (state, dir) = offline_tasks("baseline-repeat-sync").await;
    let row = state
        .repo
        .upsert_target(&TargetUpsert::new("repeatprof").with_init_baseline(true))
        .await
        .unwrap();
    let id = row["id"].as_i64().unwrap();
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let url = req.url.clone();
            let text = if url.contains("/videos") {
                let counter = r#"<div class="showingInfo">Showing 1-1 of 1</div>"#;
                ph_list_html("repeatprof", &[("vkRepeat1", "Repeat")])
                    .replace("</body>", &format!("{counter}</body>"))
            } else {
                ph_cookie_ok_html("tester")
            };
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let first = enqueue(
        &state,
        "baseline_sync",
        json!({"target_id": id, "pages": "all"}),
    )
    .await;
    state.tasks.start();
    let first_done = wait_job_finished(&state.repo, first, Duration::from_secs(8)).await;
    assert_eq!(first_done["status"], "completed", "job={first_done:?}");
    let second = enqueue(
        &state,
        "baseline_sync",
        json!({"target_id": id, "pages": "all"}),
    )
    .await;
    let second_done = wait_job_finished(&state.repo, second, Duration::from_secs(8)).await;
    let row = state.repo.get_target(id).await.unwrap().unwrap();
    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(second_done["status"], "completed", "job={second_done:?}");
    assert_eq!(second_done["done_items"], 1);
    assert_eq!(row["known_pages"], 1, "row={row:?}");
    assert_eq!(row["baseline_pending"], false, "row={row:?}");
    assert_eq!(row["last_error"], "", "row={row:?}");
}

#[tokio::test]
async fn startup_queue_recovery_failure_reports_unhealthy_then_recovers_queued_job() {
    let (state, dir) = offline_tasks("queue-recovery-health").await;
    let queued_job = enqueue(&state, "check_updates", json!({"target_ids": [999_999]})).await;
    state.db.close().await.unwrap();
    let restore = state.tasks.restore_queued_jobs().await;
    assert!(
        restore.is_err(),
        "queue restore must fail while the database is unavailable"
    );
    assert!(!state.tasks.queue_recovered());
    let app = build_router(state.clone());
    let health = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(health.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["status"], "queue_recovering");
    assert_eq!(payload["version"], phdl_backend::APP_VERSION);

    // Once storage is back, starting the worker must retry the initial queue
    // restore and pick up the job that was queued before the failed restore.
    state.db.connect().await.unwrap();
    state.tasks.start();
    let done = wait_job_finished(&state.repo, queued_job, Duration::from_secs(8)).await;
    assert_eq!(done["status"], "completed", "job={done:?}");
    assert!(state.tasks.queue_recovered());
    let health = app
        .oneshot(
            Request::builder()
                .uri("/api/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn cancelling_task_during_pornhub_cookie_check_releases_worker_without_clearing_status() {
    let (state, dir) = offline_tasks("cancel-ph-cookie-check").await;
    state
        .repo
        .patch_settings(
            json!({"ph_cookie": "session_id=slow", "request_timeout": 10.0})
                .as_object()
                .unwrap(),
        )
        .await
        .unwrap();
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let entered_for_transport = entered.clone();
    state.set_parser_transport(Some(Arc::new(move |req| {
        let entered = entered_for_transport.clone();
        Box::pin(async move {
            let text = if req.url.contains("/settings/security") {
                entered.add_permits(1);
                tokio::time::sleep(Duration::from_secs(5)).await;
                ph_cookie_ok_html("tester")
            } else if req.url.contains("/videos") {
                ph_list_html("alice", &[("vkdelay1", "Delayed")])
            } else {
                ph_cookie_ok_html("tester")
            };
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: req.url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let target = state
        .repo
        .upsert_target(&TargetUpsert::new("alice"))
        .await
        .unwrap();
    let target_id = target["id"].as_i64().unwrap();
    let first = enqueue(&state, "check_updates", json!({"target_ids": [target_id]})).await;
    let second = enqueue(&state, "check_updates", json!({"target_ids": [999_999]})).await;
    state.tasks.start();
    let permit = tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .expect("cookie check should start")
        .expect("entered permit");
    drop(permit);
    let cancelled_at = Instant::now();
    assert!(state.tasks.cancel_job(first).await.unwrap());
    let first_done = wait_job_finished(&state.repo, first, Duration::from_secs(2)).await;
    let elapsed = cancelled_at.elapsed();
    assert_eq!(first_done["status"], "cancelled", "job={first_done:?}");
    assert!(
        elapsed < Duration::from_secs(1),
        "worker was not released promptly after cancellation: {elapsed:?}"
    );
    let second_done = wait_job_finished(&state.repo, second, Duration::from_secs(3)).await;
    assert_eq!(second_done["status"], "completed", "job={second_done:?}");
    let cookie_status = state.runtime.cookie_status();
    assert_ne!(
        cookie_status.valid,
        Some(false),
        "cancellation must not be recorded as an invalid cookie: {cookie_status:?}"
    );
    assert!(!cookie_status.message.contains("准备失败"));

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn cancelling_task_during_xhamster_cookie_check_releases_worker_without_clearing_status() {
    let (state, dir) = offline_tasks("cancel-xh-cookie-check").await;
    state
        .repo
        .patch_settings(
            json!({"xh_cookie": "xh_session=slow", "request_timeout": 10.0})
                .as_object()
                .unwrap(),
        )
        .await
        .unwrap();
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let entered_for_transport = entered.clone();
    state.set_parser_transport(Some(Arc::new(move |req| {
        let entered = entered_for_transport.clone();
        Box::pin(async move {
            let text = if req.url.contains("/my/favorites/videos") {
                entered.add_permits(1);
                tokio::time::sleep(Duration::from_secs(5)).await;
                "<html><body></body></html>".to_owned()
            } else {
                ph_cookie_ok_html("tester")
            };
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: req.url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let target = state
        .repo
        .upsert_target(
            &TargetUpsert::new("_currentUser_")
                .with_site("xhamster")
                .with_target_type("favorites"),
        )
        .await
        .unwrap();
    let target_id = target["id"].as_i64().unwrap();
    let first = enqueue(&state, "check_updates", json!({"target_ids": [target_id]})).await;
    let second = enqueue(&state, "check_updates", json!({"target_ids": [999_999]})).await;
    state.tasks.start();
    let permit = tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .expect("xHamster cookie check should start")
        .expect("entered permit");
    drop(permit);
    let cancelled_at = Instant::now();
    assert!(state.tasks.cancel_job(first).await.unwrap());
    let first_done = wait_job_finished(&state.repo, first, Duration::from_secs(2)).await;
    let elapsed = cancelled_at.elapsed();
    assert_eq!(first_done["status"], "cancelled", "job={first_done:?}");
    assert!(
        elapsed < Duration::from_secs(1),
        "worker was not released promptly after cancellation: {elapsed:?}"
    );
    let second_done = wait_job_finished(&state.repo, second, Duration::from_secs(3)).await;
    assert_eq!(second_done["status"], "completed", "job={second_done:?}");
    let cookie_status = state.runtime.xh_cookie_status();
    assert_ne!(
        cookie_status.valid,
        Some(false),
        "cancellation must not be recorded as an invalid xHamster cookie: {cookie_status:?}"
    );
    assert!(!cookie_status.message.contains("准备失败"));

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

// ---------------------------------------------------------------------------
// #05: cross-target dedupe priority must be independent of target order and
// target concurrency.
// ---------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq)]
struct DedupRunSummary {
    job_status: String,
    downloads: Vec<(String, String)>,
    items: Vec<(String, String, String, String)>,
    target_new: Vec<(String, i64)>,
    target_gaps: Vec<(String, i64)>,
    downloaded_videos: Vec<(String, String)>,
}

async fn run_cross_target_dedup_case(
    label: &str,
    reverse: bool,
    concurrency: usize,
) -> DedupRunSummary {
    let (state, dir) = offline_tasks(label).await;
    state
        .repo
        .patch_settings(
            json!({
                "update_scan_mode": "full",
                "update_target_concurrency": concurrency,
            })
            .as_object()
            .unwrap(),
        )
        .await
        .unwrap();
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let url = req.url.clone();
            let (status_code, text) = if url.contains("/settings/security") {
                (200, ph_cookie_ok_html("tester"))
            } else if url.contains("/model/alice/videos") {
                (
                    200,
                    ph_list_html(
                        "alice",
                        &[("vkshared720", "Shared"), ("vkunique1080", "Unique")],
                    ),
                )
            } else if url.contains("/model/bob/videos") {
                (
                    200,
                    ph_list_html("bob", &[("vkshared720", "Shared"), ("vkbfail720", "Fail")]),
                )
            } else if url.contains("viewkey=vkshared720") {
                (
                    200,
                    ph_video_html(
                        "vkshared720",
                        "Shared",
                        "alice",
                        "https://ev.phncdn.com/videos/202610/05/shared.mp4",
                        "720",
                    ),
                )
            } else if url.contains("viewkey=vkunique1080") {
                (
                    200,
                    ph_video_html(
                        "vkunique1080",
                        "Unique",
                        "alice",
                        "https://ev.phncdn.com/videos/202610/05/unique.mp4",
                        "1080",
                    ),
                )
            } else if url.contains("viewkey=vkbfail720") {
                (
                    200,
                    ph_video_html(
                        "vkbfail720",
                        "Fail",
                        "bob",
                        "https://ev.phncdn.com/videos/202610/05/bfail.mp4",
                        "720",
                    ),
                )
            } else {
                (200, ph_cookie_ok_html("tester"))
            };
            Ok(RawHttpResponse {
                status_code,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let downloads = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
    let downloads_c = downloads.clone();
    state
        .tasks
        .set_download_override(Some(Arc::new(move |opts| {
            let downloads = downloads_c.clone();
            Box::pin(async move {
                downloads
                    .lock()
                    .unwrap()
                    .push((opts.viewkey.clone(), opts.quality.clone()));
                if opts.viewkey == "vkbfail720" {
                    return DownloadOutcome {
                        success: false,
                        error: "simulated download failure".to_owned(),
                        retryable: false,
                        ..DownloadOutcome::default()
                    };
                }
                std::fs::create_dir_all(&opts.download_dir).expect("mkdir dl");
                let base = video_filename_base(&opts.title, &opts.viewkey);
                let final_path = opts.download_dir.join(format!("{base}.mp4"));
                let data = valid_mp4_bytes(2048);
                std::fs::write(&final_path, &data).expect("write mp4");
                DownloadOutcome {
                    success: true,
                    local_path: Some(final_path),
                    file_size: data.len() as u64,
                    quality: opts.quality.clone(),
                    download_url: opts.download_url,
                    ..DownloadOutcome::default()
                }
            })
        })));
    let alice = state
        .repo
        .upsert_target(&TargetUpsert::new("alice").with_preferred_quality("1080"))
        .await
        .unwrap();
    let bob = state
        .repo
        .upsert_target(&TargetUpsert::new("bob").with_preferred_quality("720"))
        .await
        .unwrap();
    let alice_id = alice["id"].as_i64().unwrap();
    let bob_id = bob["id"].as_i64().unwrap();
    let ids = if reverse {
        vec![bob_id, alice_id]
    } else {
        vec![alice_id, bob_id]
    };
    let job = enqueue(&state, "auto_update", json!({"target_ids": ids})).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(20)).await;
    let mut downloads: Vec<(String, String)> = downloads.lock().unwrap().clone();
    downloads.sort();
    let mut items: Vec<(String, String, String, String)> = state
        .repo
        .list_job_items(job, None)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row["viewkey"].as_str().unwrap_or("").to_owned(),
                row["status"].as_str().unwrap_or("").to_owned(),
                row["quality"].as_str().unwrap_or("").to_owned(),
                row["uploader"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect();
    items.sort();
    let alice_row = state.repo.get_target(alice_id).await.unwrap().unwrap();
    let bob_row = state.repo.get_target(bob_id).await.unwrap().unwrap();
    let mut target_new = vec![
        (
            "alice".to_owned(),
            alice_row["last_new_count"].as_i64().unwrap_or(-1),
        ),
        (
            "bob".to_owned(),
            bob_row["last_new_count"].as_i64().unwrap_or(-1),
        ),
    ];
    target_new.sort();
    let mut target_gaps = vec![
        (
            "alice".to_owned(),
            alice_row["download_gap"].as_i64().unwrap_or(-1),
        ),
        (
            "bob".to_owned(),
            bob_row["download_gap"].as_i64().unwrap_or(-1),
        ),
    ];
    target_gaps.sort();
    let mut downloaded_videos = Vec::new();
    for viewkey in ["vkshared720", "vkunique1080", "vkbfail720"] {
        if let Some(video) = state.repo.get_video(viewkey).await.unwrap() {
            downloaded_videos.push((
                viewkey.to_owned(),
                video["status"].as_str().unwrap_or("").to_owned(),
            ));
        }
    }
    downloaded_videos.sort();
    let job_status = done["status"].as_str().unwrap_or("").to_owned();
    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
    DedupRunSummary {
        job_status,
        downloads,
        items,
        target_new,
        target_gaps,
        downloaded_videos,
    }
}

#[tokio::test]
async fn update_check_dedupe_prefers_downloadable_candidate_for_all_orders_and_concurrency() {
    let forward_one = run_cross_target_dedup_case("dedupe-fwd-1", false, 1).await;
    let reverse_one = run_cross_target_dedup_case("dedupe-rev-1", true, 1).await;
    let forward_eight = run_cross_target_dedup_case("dedupe-fwd-8", false, 8).await;
    let reverse_eight = run_cross_target_dedup_case("dedupe-rev-8", true, 8).await;

    for run in [&forward_one, &reverse_one, &forward_eight, &reverse_eight] {
        assert_eq!(
            run.downloads,
            vec![
                ("vkbfail720".to_owned(), "720p".to_owned()),
                ("vkshared720".to_owned(), "720p".to_owned()),
                ("vkunique1080".to_owned(), "1080p".to_owned()),
            ],
            "downloads={:?}",
            run.downloads
        );
        assert_eq!(
            run.items,
            vec![
                (
                    "vkbfail720".to_owned(),
                    "failed".to_owned(),
                    "720p".to_owned(),
                    "bob".to_owned()
                ),
                (
                    "vkshared720".to_owned(),
                    "downloaded".to_owned(),
                    "720p".to_owned(),
                    "bob".to_owned()
                ),
                (
                    "vkunique1080".to_owned(),
                    "downloaded".to_owned(),
                    "1080p".to_owned(),
                    "alice".to_owned()
                ),
            ],
            "items={:?}",
            run.items
        );
        assert_eq!(
            run.target_new,
            vec![("alice".to_owned(), 1), ("bob".to_owned(), 2)],
            "target_new={:?}",
            run.target_new
        );
        assert_eq!(
            run.target_gaps,
            vec![("alice".to_owned(), 0), ("bob".to_owned(), 1)],
            "target_gaps={:?}",
            run.target_gaps
        );
        assert_eq!(
            run.downloaded_videos,
            vec![
                ("vkshared720".to_owned(), "downloaded".to_owned()),
                ("vkunique1080".to_owned(), "downloaded".to_owned()),
            ],
            "downloaded_videos={:?}",
            run.downloaded_videos
        );
        assert_eq!(run.job_status, "partial_failed");
    }
    assert_eq!(forward_one, reverse_one);
    assert_eq!(forward_one, forward_eight);
    assert_eq!(forward_one, reverse_eight);
}

// ---------------------------------------------------------------------------
// #07: credential preparation failures must only skip targets that depend on
// the failed credentials.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn missing_xhamster_favorites_auth_does_not_block_public_pornhub_targets() {
    let (state, dir) = offline_tasks("xh-favorites-auth-isolation").await;
    let requests = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let requests_transport = requests.clone();
    state.set_parser_transport(Some(Arc::new(move |req| {
        let requests = requests_transport.clone();
        Box::pin(async move {
            let url = req.url.clone();
            requests.lock().unwrap().push(url.clone());
            let (status_code, text) = if url.contains("/settings/security") {
                (200, ph_cookie_ok_html("tester"))
            } else if url.contains("/model/alice/videos") {
                (200, ph_list_html("alice", &[("vkauth01", "Auth OK")]))
            } else if url.contains("viewkey=vkauth01") {
                (
                    200,
                    ph_video_html(
                        "vkauth01",
                        "Auth OK",
                        "alice",
                        "https://ev.phncdn.com/videos/202610/05/authok.mp4",
                        "1080",
                    ),
                )
            } else {
                (200, ph_cookie_ok_html("tester"))
            };
            Ok(RawHttpResponse {
                status_code,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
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
                quality: opts.quality.clone(),
                download_url: opts.download_url,
                ..DownloadOutcome::default()
            }
        })
    })));
    let ph_target = state
        .repo
        .upsert_target(&TargetUpsert::new("alice"))
        .await
        .unwrap();
    let xh_target = state
        .repo
        .upsert_target(
            &TargetUpsert::new("_currentUser_")
                .with_site("xhamster")
                .with_target_type("favorites"),
        )
        .await
        .unwrap();
    let ph_id = ph_target["id"].as_i64().unwrap();
    let xh_id = xh_target["id"].as_i64().unwrap();
    state.tasks.start();

    let check_job = enqueue(
        &state,
        "check_updates",
        json!({"target_ids": [ph_id, xh_id]}),
    )
    .await;
    let check_done = wait_job_finished(&state.repo, check_job, Duration::from_secs(15)).await;
    assert_eq!(check_done["status"], "partial_failed", "job={check_done:?}");
    let check_error = check_done["error_message"].as_str().unwrap_or("");
    assert!(
        check_error.contains("1 个目标检查失败") && check_error.contains("xHamster 认证"),
        "error_message={check_error}"
    );
    assert_eq!(check_done["total_items"], 1, "job={check_done:?}");
    assert!(
        check_done["export_text"]
            .as_str()
            .unwrap_or("")
            .contains("vkauth01")
    );
    let ph_row = state.repo.get_target(ph_id).await.unwrap().unwrap();
    assert_eq!(ph_row["last_error"], "", "ph_row={ph_row:?}");
    assert_eq!(ph_row["last_new_count"], 1, "ph_row={ph_row:?}");
    assert!(!ph_row["last_checked_at"].as_str().unwrap_or("").is_empty());
    let xh_row = state.repo.get_target(xh_id).await.unwrap().unwrap();
    let xh_error = xh_row["last_error"].as_str().unwrap_or("");
    assert!(
        xh_error.contains("[xHamster 认证]") && xh_error.contains("收藏夹"),
        "xh_error={xh_error}"
    );
    assert_eq!(xh_row["last_new_count"], 0, "xh_row={xh_row:?}");
    assert!(!xh_row["last_checked_at"].as_str().unwrap_or("").is_empty());
    assert!(
        !requests
            .lock()
            .unwrap()
            .iter()
            .any(|url| url.contains("xhamster")),
        "xHamster favorites target must be skipped before any list request"
    );

    let update_job = enqueue(&state, "auto_update", json!({"target_ids": [ph_id, xh_id]})).await;
    let update_done = wait_job_finished(&state.repo, update_job, Duration::from_secs(15)).await;
    assert_eq!(
        update_done["status"], "partial_failed",
        "job={update_done:?}"
    );
    let update_error = update_done["error_message"].as_str().unwrap_or("");
    assert!(
        update_error.contains("xHamster 认证"),
        "error_message={update_error}"
    );
    let video = state.repo.get_video("vkauth01").await.unwrap().unwrap();
    assert_eq!(video["status"], "downloaded", "video={video:?}");
    let items = state.repo.list_job_items(update_job, None).await.unwrap();
    assert_eq!(items.len(), 1, "items={items:?}");
    assert_eq!(items[0]["status"], "downloaded", "items={items:?}");
    assert_eq!(items[0]["uploader"], "alice", "items={items:?}");
    let ph_row = state.repo.get_target(ph_id).await.unwrap().unwrap();
    assert_eq!(ph_row["last_error"], "", "ph_row={ph_row:?}");
    assert_eq!(ph_row["last_new_count"], 1, "ph_row={ph_row:?}");
    let xh_row = state.repo.get_target(xh_id).await.unwrap().unwrap();
    assert!(
        xh_row["last_error"]
            .as_str()
            .unwrap_or("")
            .contains("[xHamster 认证]"),
        "xh_row={xh_row:?}"
    );
    assert!(
        !requests
            .lock()
            .unwrap()
            .iter()
            .any(|url| url.contains("xhamster")),
        "xHamster favorites target must stay skipped during auto_update"
    );

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn pornhub_auth_failure_does_not_block_public_xhamster_target() {
    let (state, dir) = offline_tasks("ph-auth-xh-public").await;
    state
        .repo
        .patch_settings(
            json!({"ph_cookie": "session_id=expired"})
                .as_object()
                .unwrap(),
        )
        .await
        .unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let requests_transport = requests.clone();
    state.set_parser_transport(Some(Arc::new(move |req| {
        let requests = requests_transport.clone();
        Box::pin(async move {
            let url = req.url.clone();
            requests.lock().unwrap().push(url.clone());
            let (status_code, text) = if url.contains("/settings/security") {
                (401, String::new())
            } else if url.contains("xhamster") {
                (200, xh_list_page_html(Some(1), &[]))
            } else {
                (200, ph_cookie_ok_html("tester"))
            };
            Ok(RawHttpResponse {
                status_code,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let ph_target = state
        .repo
        .upsert_target(&TargetUpsert::new("alice"))
        .await
        .unwrap();
    let xh_target = state
        .repo
        .upsert_target(
            &TargetUpsert::new("bob")
                .with_site("xhamster")
                .with_target_type("creator"),
        )
        .await
        .unwrap();
    let ph_id = ph_target["id"].as_i64().unwrap();
    let xh_id = xh_target["id"].as_i64().unwrap();
    let job = enqueue(
        &state,
        "check_updates",
        json!({"target_ids": [ph_id, xh_id]}),
    )
    .await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(15)).await;
    assert_eq!(done["status"], "partial_failed", "job={done:?}");
    let job_error = done["error_message"].as_str().unwrap_or("");
    assert!(
        job_error.contains("PornHub 认证"),
        "error_message={job_error}"
    );
    let ph_row = state.repo.get_target(ph_id).await.unwrap().unwrap();
    assert!(
        ph_row["last_error"]
            .as_str()
            .unwrap_or("")
            .contains("[PornHub 认证]"),
        "ph_row={ph_row:?}"
    );
    assert_eq!(ph_row["last_new_count"], 0, "ph_row={ph_row:?}");
    assert!(!ph_row["last_checked_at"].as_str().unwrap_or("").is_empty());
    let xh_row = state.repo.get_target(xh_id).await.unwrap().unwrap();
    assert_eq!(xh_row["last_error"], "", "xh_row={xh_row:?}");
    assert_eq!(xh_row["last_new_count"], 0, "xh_row={xh_row:?}");
    assert!(!xh_row["last_checked_at"].as_str().unwrap_or("").is_empty());
    let recorded = requests.lock().unwrap().clone();
    assert!(
        recorded.iter().any(|url| url.contains("xhamster")),
        "public xHamster target should still be scanned: {recorded:?}"
    );
    assert!(
        !recorded
            .iter()
            .any(|url| url.contains("/model/alice/videos")),
        "PornHub target must be skipped when PornHub auth preparation failed: {recorded:?}"
    );

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

// ---------------------------------------------------------------------------
// #05 + #18: rescan keeps target attribution and can upgrade a historical
// filtered/skipped item once another target proves the video downloadable.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rescan_upgrades_historical_skipped_item_with_priority_owner() {
    let (state, dir) = offline_tasks("rescan-upgrade-shared").await;
    state
        .repo
        .patch_settings(json!({"update_scan_mode": "full"}).as_object().unwrap())
        .await
        .unwrap();
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let url = req.url.clone();
            let (status_code, text) = if url.contains("/settings/security") {
                (200, ph_cookie_ok_html("tester"))
            } else if url.contains("/model/alice/videos") {
                (
                    200,
                    ph_list_html(
                        "alice",
                        &[("vkshared720", "Shared"), ("vkunique1080", "Unique")],
                    ),
                )
            } else if url.contains("/model/bob/videos") {
                (200, ph_list_html("bob", &[("vkshared720", "Shared")]))
            } else if url.contains("viewkey=vkshared720") {
                (
                    200,
                    ph_video_html(
                        "vkshared720",
                        "Shared",
                        "alice",
                        "https://ev.phncdn.com/videos/202610/05/shared.mp4",
                        "720",
                    ),
                )
            } else if url.contains("viewkey=vkunique1080") {
                (
                    200,
                    ph_video_html(
                        "vkunique1080",
                        "Unique",
                        "alice",
                        "https://ev.phncdn.com/videos/202610/05/unique.mp4",
                        "1080",
                    ),
                )
            } else {
                (200, ph_cookie_ok_html("tester"))
            };
            Ok(RawHttpResponse {
                status_code,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let downloads = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
    let downloads_c = downloads.clone();
    state
        .tasks
        .set_download_override(Some(Arc::new(move |opts| {
            let downloads = downloads_c.clone();
            Box::pin(async move {
                downloads
                    .lock()
                    .unwrap()
                    .push((opts.viewkey.clone(), opts.quality.clone()));
                std::fs::create_dir_all(&opts.download_dir).expect("mkdir dl");
                let base = video_filename_base(&opts.title, &opts.viewkey);
                let final_path = opts.download_dir.join(format!("{base}.mp4"));
                let data = valid_mp4_bytes(2048);
                std::fs::write(&final_path, &data).expect("write mp4");
                DownloadOutcome {
                    success: true,
                    local_path: Some(final_path),
                    file_size: data.len() as u64,
                    quality: opts.quality.clone(),
                    download_url: opts.download_url,
                    ..DownloadOutcome::default()
                }
            })
        })));
    let alice = state
        .repo
        .upsert_target(&TargetUpsert::new("alice").with_preferred_quality("1080"))
        .await
        .unwrap();
    let bob = state
        .repo
        .upsert_target(&TargetUpsert::new("bob").with_preferred_quality("720"))
        .await
        .unwrap();
    let alice_id = alice["id"].as_i64().unwrap();
    let bob_id = bob["id"].as_i64().unwrap();
    let job = enqueue(
        &state,
        "auto_update",
        json!({"target_ids": [alice_id, bob_id], "resume_mode": "rescan"}),
    )
    .await;
    // Historical rescan state: target A had skipped the shared 720p video
    // because it only accepts 1080p.
    state
        .repo
        .add_job_items_batch(
            job,
            &[JobItemInput {
                site: "pornhub".to_owned(),
                viewkey: "vkshared720".to_owned(),
                title: "Shared".to_owned(),
                uploader: "alice".to_owned(),
                target_type: "model".to_owned(),
                page_url: "https://www.pornhub.com/view_video.php?viewkey=vkshared720".to_owned(),
                status: "skipped".to_owned(),
                error_message: "无偏好画质 (1080p)".to_owned(),
                ..JobItemInput::default()
            }],
        )
        .await
        .unwrap();
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(20)).await;
    let mut items: Vec<(String, String, String, String)> = state
        .repo
        .list_job_items(job, None)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row["viewkey"].as_str().unwrap_or("").to_owned(),
                row["status"].as_str().unwrap_or("").to_owned(),
                row["quality"].as_str().unwrap_or("").to_owned(),
                row["uploader"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect();
    items.sort();
    let mut downloads = downloads.lock().unwrap().clone();
    downloads.sort();
    let alice_row = state.repo.get_target(alice_id).await.unwrap().unwrap();
    let bob_row = state.repo.get_target(bob_id).await.unwrap().unwrap();

    assert_eq!(done["status"], "completed", "job={done:?}");
    assert_eq!(
        downloads,
        vec![
            ("vkshared720".to_owned(), "720p".to_owned()),
            ("vkunique1080".to_owned(), "1080p".to_owned()),
        ],
        "downloads={downloads:?}"
    );
    assert_eq!(
        items,
        vec![
            (
                "vkshared720".to_owned(),
                "downloaded".to_owned(),
                "720p".to_owned(),
                "bob".to_owned()
            ),
            (
                "vkunique1080".to_owned(),
                "downloaded".to_owned(),
                "1080p".to_owned(),
                "alice".to_owned()
            ),
        ],
        "items={items:?}"
    );
    assert_eq!(alice_row["last_new_count"], 1, "alice={alice_row:?}");
    assert_eq!(bob_row["last_new_count"], 1, "bob={bob_row:?}");
    assert_eq!(alice_row["download_gap"], 0, "alice={alice_row:?}");
    assert_eq!(bob_row["download_gap"], 0, "bob={bob_row:?}");

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

// ---------------------------------------------------------------------------
// #18: rescan pre-indexes unfinished historical items and never restarts done
// items; the index is isolated by (site, uploader, target_type).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rescan_history_index_recovers_pending_without_restarting_done_items() {
    let (state, dir) = offline_tasks("rescan-history-index").await;
    state.set_parser_transport(Some(Arc::new(|req| {
        Box::pin(async move {
            let url = req.url.clone();
            let text = if url.contains("/settings/security") {
                ph_cookie_ok_html("tester")
            } else {
                r#"<html><body><ul id="mostRecentVideosSection" class="videos"></ul></body></html>"#
                    .to_owned()
            };
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let alice = state
        .repo
        .upsert_target(&TargetUpsert::new("alice"))
        .await
        .unwrap();
    let dave = state
        .repo
        .upsert_target(&TargetUpsert::new("dave"))
        .await
        .unwrap();
    let alice_id = alice["id"].as_i64().unwrap();
    let dave_id = dave["id"].as_i64().unwrap();
    let job = enqueue(
        &state,
        "auto_update",
        json!({"target_ids": [alice_id, dave_id], "resume_mode": "rescan"}),
    )
    .await;

    let done_count = 5000usize;
    let mut done_specs = Vec::with_capacity(done_count);
    for index in 0..done_count {
        let viewkey = format!("vkhistdone{index:05}");
        done_specs.push(JobItemInput {
            site: "pornhub".to_owned(),
            viewkey: viewkey.clone(),
            title: format!("Done {index}"),
            uploader: "alice".to_owned(),
            target_type: "model".to_owned(),
            page_url: format!("https://www.pornhub.com/view_video.php?viewkey={viewkey}"),
            download_url: format!("https://ev.phncdn.com/videos/202610/05/{viewkey}.mp4"),
            status: "downloaded".to_owned(),
            quality: "1080p".to_owned(),
            upload_requested: Some(false),
            ..JobItemInput::default()
        });
    }
    let inserted_done = state
        .repo
        .add_job_items_batch(job, &done_specs)
        .await
        .unwrap();
    let done_sample_id = inserted_done[0]["id"].as_i64().unwrap();

    let pending_specs = [
        (
            "vkpendok",
            "pornhub",
            "alice",
            "model",
            "https://www.pornhub.com/view_video.php?viewkey=vkpendok",
        ),
        (
            "vkpendfailmatch",
            "pornhub",
            "dave",
            "model",
            "https://www.pornhub.com/view_video.php?viewkey=vkpendfailmatch",
        ),
        (
            "vkpendfailuploader",
            "pornhub",
            "eve",
            "model",
            "https://www.pornhub.com/view_video.php?viewkey=vkpendfailuploader",
        ),
        (
            "vkpendfailtype",
            "pornhub",
            "alice",
            "pornstar",
            "https://www.pornhub.com/view_video.php?viewkey=vkpendfailtype",
        ),
        (
            "vkpendfailsite",
            "xhamster",
            "alice",
            "model",
            "https://xhamster.com/videos/pending-site-xhsite01",
        ),
    ];
    let pending_inputs: Vec<JobItemInput> = pending_specs
        .iter()
        .map(
            |(viewkey, site, uploader, target_type, page_url)| JobItemInput {
                site: (*site).to_owned(),
                viewkey: (*viewkey).to_owned(),
                title: (*viewkey).to_owned(),
                uploader: (*uploader).to_owned(),
                target_type: (*target_type).to_owned(),
                page_url: (*page_url).to_owned(),
                download_url: format!("https://ev.phncdn.com/videos/202610/05/{viewkey}.mp4"),
                status: "pending".to_owned(),
                quality: "1080p".to_owned(),
                upload_requested: Some(false),
                ..JobItemInput::default()
            },
        )
        .collect();
    let inserted_pending = state
        .repo
        .add_job_items_batch(job, &pending_inputs)
        .await
        .unwrap();
    let pending_ids: HashMap<String, i64> = inserted_pending
        .iter()
        .map(|row| {
            (
                row["viewkey"].as_str().unwrap_or("").to_owned(),
                row["id"].as_i64().unwrap_or(0),
            )
        })
        .collect();

    let downloads = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let downloads_c = downloads.clone();
    state
        .tasks
        .set_download_override(Some(Arc::new(move |opts| {
            let downloads = downloads_c.clone();
            Box::pin(async move {
                downloads.lock().unwrap().push(opts.viewkey.clone());
                if opts.viewkey != "vkpendok" {
                    return DownloadOutcome {
                        success: false,
                        error: "simulated pending failure".to_owned(),
                        retryable: false,
                        ..DownloadOutcome::default()
                    };
                }
                std::fs::create_dir_all(&opts.download_dir).expect("mkdir dl");
                let base = video_filename_base(&opts.title, &opts.viewkey);
                let final_path = opts.download_dir.join(format!("{base}.mp4"));
                let data = valid_mp4_bytes(2048);
                std::fs::write(&final_path, &data).expect("write mp4");
                DownloadOutcome {
                    success: true,
                    local_path: Some(final_path),
                    file_size: data.len() as u64,
                    quality: opts.quality.clone(),
                    download_url: opts.download_url,
                    ..DownloadOutcome::default()
                }
            })
        })));
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(30)).await;
    let mut downloaded_viewkeys = downloads.lock().unwrap().clone();
    downloaded_viewkeys.sort();
    let done_sample = state
        .repo
        .get_job_item(done_sample_id)
        .await
        .unwrap()
        .unwrap();
    let alice_row = state.repo.get_target(alice_id).await.unwrap().unwrap();
    let dave_row = state.repo.get_target(dave_id).await.unwrap().unwrap();

    assert_eq!(done["status"], "partial_failed", "job={done:?}");
    assert_eq!(
        downloaded_viewkeys,
        vec![
            "vkpendfailmatch".to_owned(),
            "vkpendfailsite".to_owned(),
            "vkpendfailtype".to_owned(),
            "vkpendfailuploader".to_owned(),
            "vkpendok".to_owned(),
        ],
        "only unfinished items may be resumed: {downloaded_viewkeys:?}"
    );
    assert_eq!(
        done_sample["status"], "downloaded",
        "historical done items must stay untouched: {done_sample:?}"
    );
    for (viewkey, expected) in [
        ("vkpendok", "downloaded"),
        ("vkpendfailmatch", "failed"),
        ("vkpendfailuploader", "failed"),
        ("vkpendfailtype", "failed"),
        ("vkpendfailsite", "failed"),
    ] {
        let item_id = pending_ids[viewkey];
        let item = state.repo.get_job_item(item_id).await.unwrap().unwrap();
        assert_eq!(item["status"], expected, "viewkey={viewkey} item={item:?}");
    }
    assert_eq!(alice_row["last_error"], "", "alice={alice_row:?}");
    assert_eq!(dave_row["last_error"], "", "dave={dave_row:?}");
    assert_eq!(
        alice_row["download_gap"], 0,
        "mismatched uploader/type/site items must not mark alice: {alice_row:?}"
    );
    assert_eq!(
        dave_row["download_gap"], 1,
        "matching failed pending item must mark dave: {dave_row:?}"
    );

    state.tasks.stop().await;
    state.db.close().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

// ---------------------------------------------------------------------------
// #22: a whole-chain quota cooldown is preserved across jobs. While it is
// active no further rclone copy is attempted and local files stay pending;
// once the window expires (or is explicitly cleared) uploads resume.
// ---------------------------------------------------------------------------

fn rclone_copy_calls(counter: &Path) -> usize {
    std::fs::read_to_string(counter)
        .map(|text| text.lines().filter(|line| !line.trim().is_empty()).count())
        .unwrap_or(0)
}

fn rclone_copy_calls_for(counter: &Path, remote: &str) -> usize {
    std::fs::read_to_string(counter)
        .map(|text| {
            text.lines()
                .filter(|line| line.contains(&format!("{remote}:")))
                .count()
        })
        .unwrap_or(0)
}

#[tokio::test]
async fn remote_cooldown_persists_across_jobs_and_resumes_after_expiry_or_manual_clear() {
    let script_dir = unique_dir("rclone-cooldown-window");
    let remote_store = script_dir.join("remote_store");
    let copy_counter = script_dir.join("copy-calls.log");
    let quota_gate = script_dir.join("quota-gate");
    std::fs::write(&quota_gate, "limited").expect("write quota gate");
    let rclone_bin = mock_rclone_script_with(
        &script_dir,
        &remote_store,
        Some("pikpak"),
        Some(&copy_counter),
        Some(&quota_gate),
    );
    let (state, dir) = make_state(
        "cooldown-window",
        Some(rclone_bin.to_string_lossy().into_owned()),
    )
    .await;
    // Fake clock shared by TaskManager cooldown bookkeeping.
    let clock = Arc::new(AtomicU64::new(1_000));
    let clock_c = clock.clone();
    state.tasks.set_now_seconds_fn(Some(Arc::new(move || {
        clock_c.load(Ordering::SeqCst) as f64
    })));
    let patch = json!({
        "ph_cookie": "session_id=ok",
        "uploader_enabled": true,
        "rclone_remote": "pikpak",
        "rclone_backup_remotes": "",
        "rclone_remote_strategy": "failover",
        "min_file_size_bytes": 64,
        "min_free_disk_gb": 0.0,
        "max_concurrent_downloads": 1,
    });
    state
        .repo
        .patch_settings(patch.as_object().unwrap())
        .await
        .expect("patch settings");

    let transport: TaskTransportFn = Arc::new(move |req: RawHttpRequest| {
        Box::pin(async move {
            let url = req.url.clone();
            let detail = if url.contains("viewkey=vk7001") {
                Some(("vk7001", "Cooldown Clip One"))
            } else if url.contains("viewkey=vk7002") {
                Some(("vk7002", "Cooldown Clip Two"))
            } else {
                None
            };
            if let Some((vk, title)) = detail {
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: ph_video_html(
                        vk,
                        title,
                        "gina",
                        &format!("https://ev.phncdn.com/videos/202610/05/{vk}.mp4"),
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
    state.tasks.start();

    // Job 1: the only remote hits the upload limit and gets a cooldown.
    let first = enqueue(
        &state,
        "manual_urls",
        json!({
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vk7001"],
            "auto_upload": true,
        }),
    )
    .await;
    let first_done = wait_job_finished(&state.repo, first, Duration::from_secs(20)).await;
    assert_eq!(
        first_done["status"],
        json!("partial_failed"),
        "first={first_done:?}"
    );
    assert!(
        first_done["error_message"]
            .as_str()
            .unwrap_or("")
            .contains("750GB"),
        "first={first_done:?}"
    );
    assert_eq!(
        rclone_copy_calls(&copy_counter),
        1,
        "first job must attempt exactly one copy"
    );
    let cooldowns = state.tasks.get_remote_cooldowns_snapshot();
    assert_eq!(
        cooldowns
            .get("pikpak")
            .and_then(|value| value.get("remaining_seconds")),
        Some(&json!(21_600)),
        "cooldowns={cooldowns:?}"
    );
    let video_one = state.repo.get_video("vk7001").await.unwrap().unwrap();
    let local_one = video_one["local_path"].as_str().unwrap_or("").to_owned();
    assert_eq!(
        video_one["status"],
        json!("downloaded"),
        "video={video_one:?}"
    );
    assert_eq!(
        video_one["upload_requested"],
        json!(1),
        "video={video_one:?}"
    );
    assert!(
        Path::new(&local_one).is_file(),
        "local file must be preserved: {local_one}"
    );

    // Jobs 2 and 3 run inside the same cooldown window and pick up the
    // pending local file. They must not issue any new rclone copy nor clear
    // the cooldown, and must end as a clear partial failure.
    let mut false_successes = Vec::new();
    for attempt in 0..2 {
        let job = enqueue(&state, "auto_update", json!({"auto_upload": true})).await;
        let done = wait_job_finished(&state.repo, job, Duration::from_secs(20)).await;
        let error = done["error_message"].as_str().unwrap_or("");
        assert_eq!(
            done["status"],
            json!("partial_failed"),
            "attempt={attempt} job={done:?}"
        );
        assert!(error.contains("冷却"), "attempt={attempt} error={error}");
        assert!(
            error.contains("最早解封时间"),
            "attempt={attempt} error={error}"
        );
        assert!(
            error.contains("本地时间"),
            "attempt={attempt} error={error}"
        );
        assert!(error.contains("pikpak"), "attempt={attempt} error={error}");
        assert_eq!(
            rclone_copy_calls(&copy_counter),
            1,
            "attempt={attempt}: cooldown must prevent extra rclone copy"
        );
        let logs = state.events.recent_logs(500);
        assert!(logs.iter().any(|log| {
            log["job_id"] == job
                && log["message"]
                    .as_str()
                    .is_some_and(|msg| msg.contains("成功 0 个，待处理 1 个"))
        }));
        for log in logs {
            if log["job_id"] == job
                && log["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("已补偿上传 1 个"))
            {
                false_successes.push(log["message"].clone());
            }
        }
        let snapshot = state.tasks.get_remote_cooldowns_snapshot();
        assert!(
            snapshot.contains_key("pikpak"),
            "attempt={attempt} snapshot={snapshot:?}"
        );
        let items = state.repo.list_job_items(job, None).await.unwrap();
        assert_eq!(items.len(), 1, "attempt={attempt} items={items:?}");
        assert_eq!(
            items[0]["status"],
            json!("cancelled"),
            "attempt={attempt} items={items:?}"
        );
        let item_error = items[0]["error_message"].as_str().unwrap_or("");
        assert!(
            item_error.contains("冷却"),
            "attempt={attempt} item_error={item_error}"
        );
        assert!(
            item_error.contains("最早解封时间"),
            "attempt={attempt} item_error={item_error}"
        );
        assert_eq!(
            items[0]["local_path"],
            json!(local_one),
            "attempt={attempt} items={items:?}"
        );
        let video = state.repo.get_video("vk7001").await.unwrap().unwrap();
        assert_eq!(video["status"], json!("downloaded"));
        assert_eq!(video["upload_requested"], json!(1));
        assert_eq!(video["local_path"], json!(local_one));
        assert!(
            Path::new(&local_one).is_file(),
            "attempt={attempt}: local file must stay"
        );
    }

    // Advance the fake clock past the 6h window and lift the simulated quota.
    std::fs::remove_file(&quota_gate).expect("remove quota gate");
    clock.store(1_000 + 21_601, Ordering::SeqCst);
    let recovered = enqueue(&state, "auto_update", json!({"auto_upload": true})).await;
    let recovered_done = wait_job_finished(&state.repo, recovered, Duration::from_secs(20)).await;
    assert_eq!(
        recovered_done["status"],
        json!("completed"),
        "recovered={recovered_done:?}"
    );
    assert_eq!(
        recovered_done["uploaded_items"],
        json!(1),
        "recovered={recovered_done:?}"
    );
    assert!(state.events.recent_logs(500).iter().any(|log| {
        log["job_id"] == recovered
            && log["message"]
                .as_str()
                .is_some_and(|msg| msg.contains("成功 1 个，待处理 0 个"))
    }));
    assert_eq!(
        rclone_copy_calls(&copy_counter),
        2,
        "upload must resume after the cooldown expires"
    );
    assert!(state.tasks.get_remote_cooldowns_snapshot().is_empty());
    let video_one = state.repo.get_video("vk7001").await.unwrap().unwrap();
    assert_eq!(
        video_one["status"],
        json!("uploaded"),
        "video={video_one:?}"
    );
    assert_eq!(video_one["local_path"], json!(""), "video={video_one:?}");
    assert_eq!(
        video_one["upload_requested"],
        json!(0),
        "video={video_one:?}"
    );
    assert!(
        !Path::new(&local_one).exists(),
        "local file should be cleaned after a verified upload"
    );
    let recovered_items = state.repo.list_job_items(recovered, None).await.unwrap();
    assert_eq!(recovered_items.len(), 1);
    assert_eq!(
        recovered_items[0]["status"],
        json!("done"),
        "items={recovered_items:?}"
    );

    // A fresh quota failure records a new cooldown; the manual clear hook must
    // still release it immediately so the next job uploads without waiting.
    std::fs::write(&quota_gate, "limited").expect("rewrite quota gate");
    let second_download = enqueue(
        &state,
        "manual_urls",
        json!({
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vk7002"],
            "auto_upload": true,
        }),
    )
    .await;
    let second_download_done =
        wait_job_finished(&state.repo, second_download, Duration::from_secs(20)).await;
    assert_eq!(
        second_download_done["status"],
        json!("partial_failed"),
        "job={second_download_done:?}"
    );
    assert_eq!(rclone_copy_calls(&copy_counter), 3);
    assert!(
        state
            .tasks
            .get_remote_cooldowns_snapshot()
            .contains_key("pikpak")
    );
    state.clear_remote_cooldowns(Some(&["pikpak".to_owned()]));
    assert!(
        state.tasks.get_remote_cooldowns_snapshot().is_empty(),
        "manual clear must release the cooldown immediately"
    );
    std::fs::remove_file(&quota_gate).expect("remove quota gate again");
    let manual_recovery = enqueue(&state, "auto_update", json!({"auto_upload": true})).await;
    let manual_recovery_done =
        wait_job_finished(&state.repo, manual_recovery, Duration::from_secs(20)).await;
    assert_eq!(
        manual_recovery_done["status"],
        json!("completed"),
        "job={manual_recovery_done:?}"
    );
    assert_eq!(rclone_copy_calls(&copy_counter), 4);
    let video_two = state.repo.get_video("vk7002").await.unwrap().unwrap();
    assert_eq!(
        video_two["status"],
        json!("uploaded"),
        "video={video_two:?}"
    );
    assert_eq!(video_two["local_path"], json!(""), "video={video_two:?}");

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&script_dir);
    assert!(
        false_successes.is_empty(),
        "no files uploaded during cooldown: {false_successes:?}"
    );
}

// ---------------------------------------------------------------------------
// #22: a cooled remote is skipped while a healthy backup keeps uploading;
// failover and the cooldown table stay intact across jobs.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cooled_remote_is_skipped_while_healthy_backup_keeps_uploading() {
    let script_dir = unique_dir("rclone-cooldown-backup");
    let remote_store = script_dir.join("remote_store");
    let copy_counter = script_dir.join("copy-calls.log");
    let rclone_bin = mock_rclone_script_with(
        &script_dir,
        &remote_store,
        Some("pikpak"),
        Some(&copy_counter),
        None,
    );
    let (state, dir) = make_state(
        "cooldown-backup",
        Some(rclone_bin.to_string_lossy().into_owned()),
    )
    .await;
    let clock = Arc::new(AtomicU64::new(2_000));
    let clock_c = clock.clone();
    state.tasks.set_now_seconds_fn(Some(Arc::new(move || {
        clock_c.load(Ordering::SeqCst) as f64
    })));
    let patch = json!({
        "ph_cookie": "session_id=ok",
        "uploader_enabled": true,
        "rclone_remote": "pikpak",
        "rclone_backup_remotes": "backup",
        "rclone_remote_strategy": "failover",
        "min_file_size_bytes": 64,
        "min_free_disk_gb": 0.0,
        "max_concurrent_downloads": 1,
    });
    state
        .repo
        .patch_settings(patch.as_object().unwrap())
        .await
        .expect("patch settings");

    let transport: TaskTransportFn = Arc::new(move |req: RawHttpRequest| {
        Box::pin(async move {
            let url = req.url.clone();
            let detail = if url.contains("viewkey=vk7101") {
                Some(("vk7101", "Backup Clip One"))
            } else if url.contains("viewkey=vk7102") {
                Some(("vk7102", "Backup Clip Two"))
            } else {
                None
            };
            if let Some((vk, title)) = detail {
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    location: None,
                    text: ph_video_html(
                        vk,
                        title,
                        "hannah",
                        &format!("https://ev.phncdn.com/videos/202610/05/{vk}.mp4"),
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
    state.tasks.start();

    // Job 1: pikpak hits its limit, the healthy backup takes over.
    let first = enqueue(
        &state,
        "manual_urls",
        json!({
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vk7101"],
            "auto_upload": true,
        }),
    )
    .await;
    let first_done = wait_job_finished(&state.repo, first, Duration::from_secs(20)).await;
    assert_eq!(
        first_done["status"],
        json!("completed"),
        "first={first_done:?}"
    );
    assert_eq!(rclone_copy_calls_for(&copy_counter, "pikpak"), 1);
    assert_eq!(rclone_copy_calls_for(&copy_counter, "backup"), 1);
    let video_one = state.repo.get_video("vk7101").await.unwrap().unwrap();
    assert!(
        video_one["remote_path"]
            .as_str()
            .unwrap_or("")
            .starts_with("backup:"),
        "video={video_one:?}"
    );
    assert!(
        state
            .tasks
            .get_remote_cooldowns_snapshot()
            .contains_key("pikpak")
    );

    // Job 2 inside the same cooldown window: pikpak must not be contacted at
    // all; the healthy backup receives the upload.
    let second = enqueue(
        &state,
        "manual_urls",
        json!({
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vk7102"],
            "auto_upload": true,
        }),
    )
    .await;
    let second_done = wait_job_finished(&state.repo, second, Duration::from_secs(20)).await;
    assert_eq!(
        second_done["status"],
        json!("completed"),
        "second={second_done:?}"
    );
    assert_eq!(
        rclone_copy_calls_for(&copy_counter, "pikpak"),
        1,
        "cooled pikpak must not receive another copy"
    );
    assert_eq!(rclone_copy_calls_for(&copy_counter, "backup"), 2);
    let video_two = state.repo.get_video("vk7102").await.unwrap().unwrap();
    assert!(
        video_two["remote_path"]
            .as_str()
            .unwrap_or("")
            .starts_with("backup:"),
        "video={video_two:?}"
    );
    assert!(
        state
            .tasks
            .get_remote_cooldowns_snapshot()
            .contains_key("pikpak")
    );

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&script_dir);
}

// ---------------------------------------------------------------------------
// #06: manual downloads that reuse a local file must still honour
// include/exclude keywords. No upload, no local cleanup, and no ledger change
// is allowed when the reliable title is filtered out.
// ---------------------------------------------------------------------------

async fn seed_reusable_local_video(
    state: &AppState,
    viewkey: &str,
    title: &str,
    file_name: &str,
) -> (PathBuf, Vec<u8>) {
    let bytes = valid_mp4_bytes(2048);
    let path = state.env.downloads_dir().join(file_name);
    std::fs::write(&path, &bytes).expect("write local video");
    let spec = VideoUpsert::new(viewkey)
        .with_site("pornhub")
        .with_title(title)
        .with_status("downloaded")
        .with_quality("1080p")
        .with_local_path(path.to_string_lossy())
        .with_file_size(bytes.len() as i64)
        .with_upload_requested(Some(false));
    state.repo.upsert_video(viewkey, &spec).await.unwrap();
    (path, bytes)
}

#[tokio::test]
async fn manual_download_local_reuse_respects_keyword_filters() {
    let scripts = unique_dir("keyword-reuse-scripts");
    let remote_store = scripts.join("remote_store");
    let copy_counter = scripts.join("copy-calls.log");
    let rclone_bin =
        mock_rclone_script_with(&scripts, &remote_store, None, Some(&copy_counter), None);
    let (state, dir) = make_state(
        "keyword-reuse",
        Some(rclone_bin.to_string_lossy().into_owned()),
    )
    .await;
    let settings = json!({
        "ph_cookie": "session_id=ok",
        "uploader_enabled": true,
        "rclone_remote": "pikpak",
        "min_file_size_bytes": 64,
        "min_free_disk_gb": 0.0,
        "upload_workers": 1,
        "upload_batch_size": 1,
        "max_concurrent_downloads": 1,
        "max_concurrent_video_details": 2,
        "max_retries_page_fetch": 0,
        "retry_delay_base": 0.0,
        "page_delay_min": 0.0,
        "page_delay_max": 0.0,
    });
    state
        .repo
        .patch_settings(settings.as_object().unwrap())
        .await
        .unwrap();
    let detail_requests = Arc::new(AtomicUsize::new(0));
    let detail_counter = detail_requests.clone();
    state.set_parser_transport(Some(Arc::new(move |req| {
        let detail_counter = detail_counter.clone();
        Box::pin(async move {
            let url = req.url.clone();
            if url.contains("viewkey=") {
                detail_counter.fetch_add(1, Ordering::SeqCst);
            }
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url.clone(),
                text: ph_cookie_ok_html("tester"),
                ..RawHttpResponse::default()
            })
        })
    })));
    state.tasks.start();

    // 1) The ledger title hits exclude_keywords.
    let (excluded_path, excluded_bytes) = seed_reusable_local_video(
        &state,
        "vkKeywordExcluded",
        "Keep blocked",
        "keyword-excluded.mp4",
    )
    .await;
    let excluded_job = enqueue(
        &state,
        "manual_urls",
        json!({
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vkKeywordExcluded"],
            "auto_upload": true,
            "exclude_keywords": "blocked",
        }),
    )
    .await;
    let excluded_done = wait_job_finished(&state.repo, excluded_job, Duration::from_secs(10)).await;
    assert_eq!(
        excluded_done["status"],
        json!("completed"),
        "job={excluded_done:?}"
    );
    let excluded_items = state.repo.list_job_items(excluded_job, None).await.unwrap();
    assert_eq!(excluded_items.len(), 1, "items={excluded_items:?}");
    assert_eq!(
        excluded_items[0]["status"],
        json!("skipped"),
        "item={:?}",
        excluded_items[0]
    );
    assert!(
        excluded_items[0]["error_message"]
            .as_str()
            .unwrap_or("")
            .contains("命中排除关键词"),
        "item={:?}",
        excluded_items[0]
    );
    assert_eq!(
        excluded_items[0]["upload_requested"],
        json!(1),
        "the skip must not clear the upload intent: {:?}",
        excluded_items[0]
    );
    assert_eq!(std::fs::read(&excluded_path).unwrap(), excluded_bytes);
    let excluded_ledger = state
        .repo
        .get_video("vkKeywordExcluded")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(excluded_ledger["status"], json!("downloaded"));
    assert_eq!(
        excluded_ledger["local_path"],
        json!(excluded_path.to_string_lossy())
    );
    assert_eq!(excluded_ledger["title"], json!("Keep blocked"));
    assert_eq!(excluded_ledger["upload_requested"], json!(0));
    assert_eq!(rclone_copy_calls(&copy_counter), 0);
    assert_eq!(
        detail_requests.load(Ordering::SeqCst),
        0,
        "a reliable ledger title must be filtered before any detail fetch"
    );

    // 2) include_keywords rejects a title that lacks the keyword.
    let (include_path, include_bytes) = seed_reusable_local_video(
        &state,
        "vkKeywordMissing",
        "Keep fine",
        "keyword-missing.mp4",
    )
    .await;
    let include_job = enqueue(
        &state,
        "manual_urls",
        json!({
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vkKeywordMissing"],
            "auto_upload": true,
            "keywords": "blocked",
        }),
    )
    .await;
    let include_done = wait_job_finished(&state.repo, include_job, Duration::from_secs(10)).await;
    assert_eq!(
        include_done["status"],
        json!("completed"),
        "job={include_done:?}"
    );
    let include_items = state.repo.list_job_items(include_job, None).await.unwrap();
    assert_eq!(include_items.len(), 1, "items={include_items:?}");
    assert_eq!(
        include_items[0]["status"],
        json!("skipped"),
        "item={:?}",
        include_items[0]
    );
    assert!(
        include_items[0]["error_message"]
            .as_str()
            .unwrap_or("")
            .contains("不含指定关键词"),
        "item={:?}",
        include_items[0]
    );
    assert_eq!(std::fs::read(&include_path).unwrap(), include_bytes);
    let include_ledger = state
        .repo
        .get_video("vkKeywordMissing")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(include_ledger["status"], json!("downloaded"));
    assert_eq!(
        include_ledger["local_path"],
        json!(include_path.to_string_lossy())
    );
    assert_eq!(rclone_copy_calls(&copy_counter), 0);
    assert_eq!(detail_requests.load(Ordering::SeqCst), 0);

    // 3) include + exclude: include passes, exclude wins and blocks upload.
    let (both_path, both_bytes) =
        seed_reusable_local_video(&state, "vkKeywordBoth", "Keep blocked", "keyword-both.mp4")
            .await;
    let both_job = enqueue(
        &state,
        "manual_urls",
        json!({
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vkKeywordBoth"],
            "auto_upload": true,
            "keywords": "keep",
            "exclude_keywords": "blocked",
        }),
    )
    .await;
    let both_done = wait_job_finished(&state.repo, both_job, Duration::from_secs(10)).await;
    assert_eq!(both_done["status"], json!("completed"), "job={both_done:?}");
    let both_items = state.repo.list_job_items(both_job, None).await.unwrap();
    assert_eq!(both_items.len(), 1, "items={both_items:?}");
    assert_eq!(
        both_items[0]["status"],
        json!("skipped"),
        "item={:?}",
        both_items[0]
    );
    assert!(
        both_items[0]["error_message"]
            .as_str()
            .unwrap_or("")
            .contains("命中排除关键词"),
        "item={:?}",
        both_items[0]
    );
    assert_eq!(std::fs::read(&both_path).unwrap(), both_bytes);
    assert_eq!(rclone_copy_calls(&copy_counter), 0);
    assert_eq!(detail_requests.load(Ordering::SeqCst), 0);

    // 4) Without keyword filters the same local reuse still uploads and cleans up.
    let (upload_path, _) = seed_reusable_local_video(
        &state,
        "vkKeywordUpload",
        "Keep happy",
        "keyword-upload.mp4",
    )
    .await;
    let upload_job = enqueue(
        &state,
        "manual_urls",
        json!({
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vkKeywordUpload"],
            "auto_upload": true,
        }),
    )
    .await;
    let upload_done = wait_job_finished(&state.repo, upload_job, Duration::from_secs(15)).await;
    assert_eq!(
        upload_done["status"],
        json!("completed"),
        "job={upload_done:?}"
    );
    assert_eq!(
        upload_done["uploaded_items"],
        json!(1),
        "job={upload_done:?}"
    );
    let upload_ledger = state
        .repo
        .get_video("vkKeywordUpload")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(upload_ledger["status"], json!("uploaded"));
    assert_eq!(upload_ledger["local_path"], json!(""));
    assert!(
        upload_ledger["remote_path"]
            .as_str()
            .unwrap_or("")
            .starts_with("pikpak:"),
        "ledger={upload_ledger:?}"
    );
    assert!(!upload_path.exists(), "uploaded local file must be cleaned");
    assert!(rclone_copy_calls(&copy_counter) >= 1);
    assert_eq!(detail_requests.load(Ordering::SeqCst), 0);

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&scripts);
}

#[tokio::test]
async fn manual_download_local_reuse_requires_detail_when_title_is_placeholder() {
    let scripts = unique_dir("keyword-detail-scripts");
    let remote_store = scripts.join("remote_store");
    let copy_counter = scripts.join("copy-calls.log");
    let rclone_bin =
        mock_rclone_script_with(&scripts, &remote_store, None, Some(&copy_counter), None);
    let (state, dir) = make_state(
        "keyword-detail",
        Some(rclone_bin.to_string_lossy().into_owned()),
    )
    .await;
    let settings = json!({
        "ph_cookie": "session_id=ok",
        "uploader_enabled": true,
        "rclone_remote": "pikpak",
        "min_file_size_bytes": 64,
        "min_free_disk_gb": 0.0,
        "upload_workers": 1,
        "upload_batch_size": 1,
        "max_concurrent_downloads": 1,
        "max_concurrent_video_details": 2,
        "max_retries_page_fetch": 0,
        "retry_delay_base": 0.0,
        "page_delay_min": 0.0,
        "page_delay_max": 0.0,
    });
    state
        .repo
        .patch_settings(settings.as_object().unwrap())
        .await
        .unwrap();
    // No reliable title: the ledger title is empty and the job item title is
    // only the viewkey placeholder.
    let (local_path, local_bytes) = seed_reusable_local_video(
        &state,
        "vkKeywordPlaceholder",
        "",
        "keyword-placeholder.mp4",
    )
    .await;
    let detail_requests = Arc::new(AtomicUsize::new(0));
    let detail_counter = detail_requests.clone();
    state.set_parser_transport(Some(Arc::new(move |req| {
        let detail_counter = detail_counter.clone();
        Box::pin(async move {
            let url = req.url.clone();
            if url.contains("viewkey=vkKeywordPlaceholder") {
                detail_counter.fetch_add(1, Ordering::SeqCst);
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url.clone(),
                    location: None,
                    text: ph_video_html(
                        "vkKeywordPlaceholder",
                        "Keep blocked",
                        "alice",
                        "https://ev.phncdn.com/videos/202610/05/keyword-placeholder.mp4",
                        "1080",
                    ),
                    set_cookies: Vec::new(),
                });
            }
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url.clone(),
                text: ph_cookie_ok_html("tester"),
                ..RawHttpResponse::default()
            })
        })
    })));
    let download_calls = Arc::new(AtomicUsize::new(0));
    let download_counter = download_calls.clone();
    state.tasks.set_download_override(Some(Arc::new(move |_| {
        download_counter.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { DownloadOutcome::default() })
    })));
    state.tasks.start();
    let job = enqueue(
        &state,
        "manual_urls",
        json!({
            "urls": ["https://www.pornhub.com/view_video.php?viewkey=vkKeywordPlaceholder"],
            "auto_upload": true,
            "exclude_keywords": "blocked",
        }),
    )
    .await;
    let done = wait_job_finished(&state.repo, job, Duration::from_secs(10)).await;
    assert_eq!(done["status"], json!("completed"), "job={done:?}");
    assert!(
        detail_requests.load(Ordering::SeqCst) >= 1,
        "a placeholder title must keep the detail fetch instead of reusing the local file"
    );
    let items = state.repo.list_job_items(job, None).await.unwrap();
    assert_eq!(items.len(), 1, "items={items:?}");
    assert_eq!(items[0]["status"], json!("skipped"), "item={:?}", items[0]);
    assert!(
        items[0]["error_message"]
            .as_str()
            .unwrap_or("")
            .contains("命中排除关键词"),
        "item={:?}",
        items[0]
    );
    assert_eq!(
        download_calls.load(Ordering::SeqCst),
        0,
        "the detail filter must stop the download"
    );
    assert_eq!(rclone_copy_calls(&copy_counter), 0);
    assert_eq!(std::fs::read(&local_path).unwrap(), local_bytes);
    let ledger = state
        .repo
        .get_video("vkKeywordPlaceholder")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ledger["status"], json!("downloaded"));
    assert_eq!(ledger["title"], json!(""));
    assert_eq!(ledger["local_path"], json!(local_path.to_string_lossy()));

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&scripts);
}

// ---------------------------------------------------------------------------
// #30: replaying check_updates must drop the previous export text and derived
// counts; a zero-result rescan must never expose stale links.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn check_updates_rescan_clears_stale_export_and_counts() {
    let (state, dir) = offline_tasks("check-export-reset").await;
    let empty_list =
        r#"<html><body><ul id="mostRecentVideosSection" class="videos"></ul></body></html>"#;
    let pager = r#"<div class="pagination3"><ul>
                    <li class="page_current">1</li>
                    <li class="page_number"><a href="?page=2">2</a></li>
                    </ul></div>"#;
    let phase = Arc::new(AtomicUsize::new(0));
    let phase_transport = phase.clone();
    state.set_parser_transport(Some(Arc::new(move |req| {
        let phase = phase_transport.clone();
        Box::pin(async move {
            let url = req.url.clone();
            let current = phase.load(Ordering::SeqCst);
            if url.contains("/model/alice/videos") {
                if url.contains("page=2") {
                    let text = if current == 0 || current == 1 {
                        "upstream error".to_owned()
                    } else {
                        empty_list.to_owned()
                    };
                    return Ok(RawHttpResponse {
                        status_code: if current == 0 || current == 1 {
                            500
                        } else {
                            200
                        },
                        final_url: url,
                        text,
                        ..RawHttpResponse::default()
                    });
                }
                let videos: &[(&str, &str)] = match current {
                    0 => &[("vkRound1", "Round One")],
                    1 => &[("vkRound2", "Round Two")],
                    _ => &[],
                };
                let text = if videos.is_empty() {
                    empty_list.to_owned()
                } else {
                    let mut html = ph_list_html("alice", videos);
                    if current == 0 || current == 1 {
                        html = html.replace("</body>", &format!("{pager}</body>"));
                    }
                    html
                };
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url,
                    text,
                    ..RawHttpResponse::default()
                });
            }
            if let Some((_, key)) = url.split_once("viewkey=") {
                let key = key.split('&').next().unwrap_or(key);
                let title = match key {
                    "vkRound1" => "Round One",
                    "vkRound2" => "Round Two",
                    _ => "Round Video",
                };
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: url.clone(),
                    text: ph_video_html(
                        key,
                        title,
                        "alice",
                        &format!("https://ev.phncdn.com/videos/202610/05/{key}.mp4"),
                        "1080",
                    ),
                    ..RawHttpResponse::default()
                });
            }
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: url.clone(),
                text: ph_cookie_ok_html("tester"),
                ..RawHttpResponse::default()
            })
        })
    })));
    let target = state
        .repo
        .upsert_target(&TargetUpsert::new("alice"))
        .await
        .unwrap();
    let target_id = target["id"].as_i64().unwrap();
    state.tasks.start();
    let app = build_router(state.clone());
    let cookie = login_cookie(&app).await;

    // Round 1: one discovered video plus a failing page 2 => partial_failed
    // with a non-empty export.
    let job = enqueue(&state, "check_updates", json!({"target_ids": [target_id]})).await;
    let round1 = wait_job_finished(&state.repo, job, Duration::from_secs(10)).await;
    assert_eq!(
        round1["status"],
        json!("partial_failed"),
        "round1={round1:?}"
    );
    let export1 = round1["export_text"].as_str().unwrap_or("").to_owned();
    assert!(export1.contains("vkRound1"), "export1={export1}");
    assert_eq!(round1["total_items"], json!(1), "round1={round1:?}");
    assert_eq!(round1["done_items"], json!(1), "round1={round1:?}");
    let (status, listed1) = api_json(&app, Method::GET, "/api/jobs?limit=10", &cookie, None).await;
    assert_eq!(status, StatusCode::OK, "listed1={listed1}");
    let summary1 = listed1["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == json!(job))
        .expect("round1 job listed");
    assert_eq!(
        summary1["has_export_text"],
        json!(true),
        "summary1={summary1:?}"
    );

    // Requeue directly right after a non-empty result: the previous export
    // text and derived counts must be cleared before the next scan starts.
    state.tasks.stop().await;
    let mut requeue_patch = Map::new();
    requeue_patch.insert("resume_mode".to_owned(), json!("rescan"));
    let requeued = state
        .repo
        .requeue_job_in_place(job, &requeue_patch, true, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(requeued["status"], json!("queued"), "requeued={requeued:?}");
    assert_eq!(
        requeued["error_message"],
        json!(""),
        "requeued={requeued:?}"
    );
    assert_eq!(requeued["export_text"], json!(""), "requeued={requeued:?}");
    assert_eq!(requeued["total_items"], json!(0), "requeued={requeued:?}");
    assert_eq!(requeued["done_items"], json!(0), "requeued={requeued:?}");
    assert_eq!(requeued["failed_items"], json!(0), "requeued={requeued:?}");
    assert_eq!(requeued["params"]["resume_mode"], json!("rescan"));
    assert_eq!(requeued["params"]["resume_count"], json!(1));

    // Round 2: a new video arrives. Only this round's link may be exported;
    // round 1's text must not leak through.
    phase.store(1, Ordering::SeqCst);
    let restored = state.tasks.restore_queued_jobs().await.unwrap();
    assert!(restored >= 1, "restored={restored}");
    state.tasks.start();
    let round2 = wait_job_finished(&state.repo, job, Duration::from_secs(10)).await;
    assert_eq!(
        round2["status"],
        json!("partial_failed"),
        "round2={round2:?}"
    );
    let export2 = round2["export_text"].as_str().unwrap_or("").to_owned();
    assert!(export2.contains("vkRound2"), "export2={export2}");
    assert!(
        !export2.contains("vkRound1"),
        "stale export leaked: {export2}"
    );
    assert_eq!(round2["total_items"], json!(1), "round2={round2:?}");

    // Round 3: rescan through the retry endpoint finds nothing. The finished
    // job must have an empty export even though round 2 exported links.
    phase.store(2, Ordering::SeqCst);
    let (status, retried3) = api_json(
        &app,
        Method::POST,
        &format!("/api/jobs/{job}/retry-failed"),
        &cookie,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "retried3={retried3}");
    let round3 = wait_job_finished(&state.repo, job, Duration::from_secs(10)).await;
    assert_eq!(round3["status"], json!("completed"), "round3={round3:?}");
    assert_eq!(round3["export_text"], json!(""), "round3={round3:?}");
    assert_eq!(round3["total_items"], json!(0), "round3={round3:?}");
    assert_eq!(round3["done_items"], json!(0), "round3={round3:?}");
    assert_eq!(round3["failed_items"], json!(0), "round3={round3:?}");
    let (status, listed3) = api_json(&app, Method::GET, "/api/jobs?limit=10", &cookie, None).await;
    assert_eq!(status, StatusCode::OK, "listed3={listed3}");
    let summary3 = listed3["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == json!(job))
        .expect("round3 job listed");
    assert_eq!(
        summary3["has_export_text"],
        json!(false),
        "summary3={summary3:?}"
    );

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn update_check_emits_live_target_progress_before_all_targets_finish() {
    let (state, dir) = offline_tasks("live-scan-progress").await;
    let patch = json!({
        "update_target_concurrency": 2,
        "update_scan_mode": "full",
        "page_delay_min": 0.0,
        "page_delay_max": 0.0,
    });
    state
        .repo
        .patch_settings(patch.as_object().unwrap())
        .await
        .unwrap();

    for name in ["fast_one", "slow_two"] {
        state
            .repo
            .upsert_target(&TargetUpsert::new(name))
            .await
            .unwrap();
    }

    let (release_tx, release_rx) = tokio::sync::watch::channel(false);

    state.set_parser_transport(Some(Arc::new(move |req| {
        let mut release_rx = release_rx.clone();
        Box::pin(async move {
            let url = url::Url::parse(&req.url).unwrap();
            let path = url.path();
            if path.contains("/model/slow_two/videos") {
                let _ = release_rx.wait_for(|&released| released).await;
                let html = format!(
                    r#"<div class="showingInfo">Showing 1-1 of 1</div>{}"#,
                    ph_list_html("slow_two", &[("vkSlow2", "Slow Video")])
                );
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: req.url,
                    text: html,
                    ..RawHttpResponse::default()
                });
            }
            if path.contains("/model/fast_one/videos") {
                let html = format!(
                    r#"<div class="showingInfo">Showing 1-1 of 1</div>{}"#,
                    ph_list_html("fast_one", &[("vkFast1", "Fast Video")])
                );
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: req.url,
                    text: html,
                    ..RawHttpResponse::default()
                });
            }
            if path.contains("view_video.php") {
                let vkey = url
                    .query_pairs()
                    .find(|(k, _)| k == "viewkey")
                    .map(|(_, v)| v.into_owned())
                    .unwrap_or_else(|| "vkFast1".to_owned());
                let html = ph_video_html(
                    &vkey,
                    &format!("Title {vkey}"),
                    "fast_one",
                    &format!("https://ev-h.phncdn.com/videos/{vkey}.mp4"),
                    "720",
                );
                return Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: req.url,
                    text: html,
                    ..RawHttpResponse::default()
                });
            }
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: req.url,
                text: ph_cookie_ok_html("tester"),
                ..RawHttpResponse::default()
            })
        })
    })));

    let job_id = enqueue(&state, "check_updates", json!({})).await;
    state.tasks.start();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut saw_live_progress = false;
    while tokio::time::Instant::now() < deadline {
        if let Some(status) = state.events.scan_status_snapshot().get(&job_id) {
            let scanned = status.get("scanned").and_then(Value::as_i64).unwrap_or(0);
            let total = status.get("total").and_then(Value::as_i64).unwrap_or(0);
            let found_new = status.get("found_new").and_then(Value::as_i64).unwrap_or(0);
            if scanned == 1 && total == 2 && found_new == 1 {
                saw_live_progress = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = release_tx.send(true);
    assert!(
        saw_live_progress,
        "scan_status must advance to scanned=1/2 and found_new=1 while remaining targets are still scanning: {:?}",
        state.events.scan_status_snapshot()
    );

    let done = wait_job_finished(&state.repo, job_id, Duration::from_secs(8)).await;
    assert_eq!(done["status"], json!("completed"), "done={done:?}");
    assert_eq!(done["total_items"], json!(2), "done={done:?}");

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn upload_conflict_with_two_concurrent_workers_preserves_local_file() {
    let scripts = unique_dir("conflict-concurrent-workers");
    let remote = scripts.join("store");
    let bin = mock_rclone_script(&scripts, &remote, Some("sleep 0.25"));
    let (state, dir) = make_state(
        "upload-conflict-concurrent",
        Some(bin.to_string_lossy().into()),
    )
    .await;
    let settings = json!({
        "uploader_enabled": true,
        "rclone_remote": "pikpak",
        "min_file_size_bytes": 64,
        "upload_workers": 2,
        "min_free_disk_gb": 0.0,
        "upload_batch_size": 1
    });
    state
        .repo
        .patch_settings(settings.as_object().unwrap())
        .await
        .unwrap();
    let title = "Concurrent Collision";
    let keys = ["VKConcA", "vkconca"];
    let mut expected: HashMap<String, (Vec<u8>, PathBuf)> = HashMap::new();
    for (index, key) in keys.iter().copied().enumerate() {
        let bytes = valid_mp4_bytes(4096 + index * 1024);
        let name = format!("{}.mp4", video_filename_base(title, key));
        let path = state.env.downloads_dir().join(name);
        std::fs::write(&path, &bytes).unwrap();
        let spec = pending_upload_spec(key, title, &path, bytes.len());
        state.repo.upsert_video(key, &spec).await.unwrap();
        expected.insert(key.to_owned(), (bytes, path));
    }
    let job_id = enqueue(&state, "auto_update", json!({})).await;
    state.tasks.start();
    let done = wait_job_finished(&state.repo, job_id, Duration::from_secs(20)).await;
    let first = state.repo.get_video(keys[0]).await.unwrap().unwrap();
    let second = state.repo.get_video(keys[1]).await.unwrap().unwrap();
    let remote_count = std::fs::read_dir(&remote).map(|it| it.count()).unwrap_or(0);
    state.tasks.stop().await;
    state.db.close().await.unwrap();

    assert_eq!(done["failed_items"], 1, "{done:?}");
    assert_ne!(done["status"], "completed", "{done:?}");
    assert_eq!(remote_count, 1);
    let (uploaded, conflicted_key, conflicted) =
        if !first["remote_path"].as_str().unwrap_or("").is_empty() {
            (first, keys[1], second)
        } else {
            (second, keys[0], first)
        };
    assert!(!uploaded["remote_path"].as_str().unwrap_or("").is_empty());
    assert_eq!(conflicted["remote_path"], "");
    assert_eq!(conflicted["status"], "downloaded");
    let conflicted_path = conflicted["local_path"].as_str().unwrap().to_owned();
    assert!(Path::new(&conflicted_path).exists());
    assert_eq!(
        std::fs::read(&conflicted_path).unwrap(),
        expected[conflicted_key].0
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&scripts);
}

#[tokio::test]
async fn baseline_scope_dedup_expands_queued_and_queues_wider_after_running() {
    let (state, dir) = offline_tasks("baseline-scope-dedup").await;
    let patch = json!({
        "page_delay_min": 0.0,
        "page_delay_max": 0.0,
    });
    state
        .repo
        .patch_settings(patch.as_object().unwrap())
        .await
        .unwrap();

    let three_page_transport = |hold_running: Option<(
        Arc<tokio::sync::Semaphore>,
        Arc<tokio::sync::Semaphore>,
    )>|
     -> TaskTransportFn {
        Arc::new(move |req: RawHttpRequest| {
            let hold = hold_running.clone();
            Box::pin(async move {
                let url = url::Url::parse(&req.url).unwrap();
                let page = url
                    .query_pairs()
                    .find(|(k, _)| k == "page")
                    .and_then(|(_, v)| v.parse::<i64>().ok())
                    .unwrap_or(1);
                if !url.path().ends_with("/videos") {
                    return Ok(RawHttpResponse {
                        status_code: 200,
                        final_url: req.url,
                        text: ph_cookie_ok_html("tester"),
                        ..RawHttpResponse::default()
                    });
                }
                if page == 1
                    && let Some((entered, release)) = hold
                {
                    entered.add_permits(1);
                    if let Ok(permit) = release.acquire().await {
                        permit.forget();
                    }
                }
                let (vkey, next_li) = match page {
                    1 => (
                        "vkScope1",
                        r#"<li class="page_next"><a href="?page=2">Next</a></li>"#,
                    ),
                    2 => (
                        "vkScope2",
                        r#"<li class="page_next"><a href="?page=3">Next</a></li>"#,
                    ),
                    3 => (
                        "vkScope3",
                        r#"<li class="page_next disabled"><a href="">Next</a></li>"#,
                    ),
                    _ => {
                        return Ok(RawHttpResponse {
                            status_code: 404,
                            final_url: req.url,
                            text: String::new(),
                            ..RawHttpResponse::default()
                        });
                    }
                };
                let pager = format!(
                    r#"<div class="pagination3"><ul>
                        <li class="page_current">{page}</li>
                        <li class="page_number"><a href="?page=3">3</a></li>
                        {next_li}
                    </ul></div>"#
                );
                let html = ph_list_html("scoped", &[(vkey, vkey)])
                    .replace("</body>", &format!("{pager}</body>"));
                Ok(RawHttpResponse {
                    status_code: 200,
                    final_url: req.url,
                    text: html,
                    ..RawHttpResponse::default()
                })
            })
        })
    };

    // Case A: queued pages="1" expanded in place to pages="all" before worker starts.
    let spec_a = TargetUpsert::new("scoped_a").with_init_baseline(true);
    let (target_a, job_a1) = state
        .repo
        .upsert_target_with_baseline_job(&spec_a, "", "1", "manual")
        .await
        .unwrap();
    let job_a1_id = job_a1.as_ref().unwrap()["id"].as_i64().unwrap();
    let target_a_id = target_a["id"].as_i64().unwrap();

    let (_, job_a2) = state
        .repo
        .upsert_target_with_baseline_job(&spec_a, "", "all", "manual")
        .await
        .unwrap();
    assert!(
        job_a2.is_none(),
        "queued baseline job should expand in place"
    );
    let expanded = state.repo.get_job(job_a1_id).await.unwrap().unwrap();
    assert_eq!(expanded["params"]["pages"], json!("all"));

    state.set_parser_transport(Some(three_page_transport(None)));
    state.tasks.restore_queued_jobs().await.unwrap();
    state.tasks.start();
    let done_a = wait_job_finished(&state.repo, job_a1_id, Duration::from_secs(10)).await;
    assert_eq!(done_a["status"], json!("completed"));
    for vk in ["vkScope1", "vkScope2", "vkScope3"] {
        assert!(
            state.repo.get_video(vk).await.unwrap().is_some(),
            "expanded baseline must record {vk}"
        );
    }
    let row_a = state.repo.get_target(target_a_id).await.unwrap().unwrap();
    assert_eq!(row_a["baseline_pending"], json!(false));

    // Case B: narrower pages="1" is already running -> wider pages="all" queues a
    // follow-up job and baseline_pending stays true until the wider job finishes.
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    state.set_parser_transport(Some(three_page_transport(Some((
        entered.clone(),
        release.clone(),
    )))));
    let spec_b = TargetUpsert::new("scoped_b").with_init_baseline(true);
    let (target_b, job_b1) = state
        .tasks
        .enqueue_target_with_baseline(&spec_b, "1")
        .await
        .unwrap();
    let target_b_id = target_b["id"].as_i64().unwrap();
    let job_b1_id = job_b1.as_ref().unwrap()["id"].as_i64().unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .expect("job_b1 started")
        .unwrap()
        .forget();

    let (_, job_b2) = state
        .tasks
        .enqueue_target_with_baseline(&spec_b, "all")
        .await
        .unwrap();
    let job_b2_id = job_b2
        .as_ref()
        .expect("wider baseline must enqueue follow-up job when narrower is running")["id"]
        .as_i64()
        .unwrap();
    assert_ne!(job_b1_id, job_b2_id);

    release.add_permits(1);
    let done_b1 = wait_job_finished(&state.repo, job_b1_id, Duration::from_secs(10)).await;
    assert_eq!(done_b1["status"], json!("completed"));
    // Wait for job_b2 to reach page 1 (Semaphore permit cannot be lost even if
    // job_b2 started before wait_job_finished returned).
    tokio::time::timeout(Duration::from_secs(5), entered.acquire())
        .await
        .expect("job_b2 started")
        .unwrap()
        .forget();
    // While job_b2 is still running, baseline_pending must NOT have been cleared by job_b1.
    let mid_b = state.repo.get_target(target_b_id).await.unwrap().unwrap();
    assert_eq!(
        mid_b["baseline_pending"],
        json!(true),
        "narrower baseline finishing must not clear baseline_pending while wider baseline is active"
    );
    release.add_permits(1);
    let done_b2 = wait_job_finished(&state.repo, job_b2_id, Duration::from_secs(10)).await;
    assert_eq!(done_b2["status"], json!("completed"));
    let final_b = state.repo.get_target(target_b_id).await.unwrap().unwrap();
    assert_eq!(final_b["baseline_pending"], json!(false));
    assert_eq!(final_b["known_pages"], json!(3));

    state.tasks.stop().await;
    let _ = state.db.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}
