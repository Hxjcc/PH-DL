//! Phase 3A tests: bounded subprocesses, MP4/HLS downloaders, rclone uploader,
//! adaptive disk scheduler and daily auto-update scheduler.

#![allow(
    clippy::await_holding_lock,
    clippy::field_reassign_with_default,
    clippy::too_many_arguments,
    clippy::type_complexity,
    clippy::needless_range_loop
)]

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{Request as AxumRequest, State};
use axum::http::{HeaderName, HeaderValue, Request, StatusCode, header};
use axum::response::Response;
use phdl_backend::auth::AuthManager;
use phdl_backend::build_router;
use phdl_backend::config::{EnvSettings, RuntimeSettings, SelectorSettings};
use phdl_backend::db::Database;
use phdl_backend::db::repo::Repository;
use phdl_backend::engine::disk_scheduler::{
    AdaptiveDiskScheduler, AdaptiveDiskSchedulerOptions, SmartUploadPool, UploadQueuedItem,
    monotonic_seconds,
};
use phdl_backend::engine::scheduler::UpdateScheduler;
use phdl_backend::events::EventBus;
use phdl_backend::loop_monitor::EventLoopMonitor;
use phdl_backend::parsers::client::{
    CancelFlag, RawHttpRequest, RawHttpResponse, TaskHttpClientConfig, TaskHttpContext,
    TaskTransportFn,
};
use phdl_backend::parsers::pornhub::video::DetailFetchOptions;
use phdl_backend::parsers::xhamster::video::fetch_xhamster_video_detail;
use phdl_backend::services::avatar_cache::AvatarCacheService;
use phdl_backend::services::downloader::{
    DownloadCheckpoint, DownloadDiskBudget, DownloadOutcome, Mp4DownloadOptions,
    ProbeDownloadOptions, RANGE_BYTES, add_completed_range, download_mp4_with_resume,
    missing_ranges, playlist_resource, probe_download_size, read_download_checkpoint,
};
use phdl_backend::services::filename::video_filename_base;
use phdl_backend::services::hls::{
    HLS_JOB_BUFFER_BYTES, HlsDownloadOptions, HlsMemoryBudget, download_hls_to_mp4, is_hls_url,
    media_dir_size, parse_hls_media_playlist, read_hls_manifest,
};
use phdl_backend::services::subprocesses::{ProcessOptions, run_bounded_process};
use phdl_backend::services::uploader::{
    RcloneRemote, RemoteVerification, UploadBatchOptions, UploadBudget, UploadBudgetError,
    UploadSessionCache, build_rclone_copy_opts, build_remote_dir, classify_rclone_limit_kind,
    copy_budget_request, detect_remote_type, list_rclone_remotes, plan_copy_budget,
    resolve_upload_buffer_budget, summarize_rclone_error, test_rclone_remotes, upload_file_batch,
};
use phdl_backend::state::AppState;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tower::ServiceExt;

static COUNTER: AtomicU64 = AtomicU64::new(0);
const PASSWORD: &str = "correct-horse-battery-staple";

fn temp_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "phdl-phase3a-{label}-{}-{nanos}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn mp4_payload(sample: u8) -> Vec<u8> {
    fn boxed(kind: &[u8; 4], data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&((data.len() + 8) as u32).to_be_bytes());
        out.extend_from_slice(kind);
        out.extend_from_slice(data);
        out
    }
    let mut out = boxed(b"ftyp", b"isom\x00\x00\x02\x00isom");
    out.extend(boxed(b"moov", &[0u8; 12]));
    out.extend(boxed(b"mdat", &vec![sample; 256]));
    out
}

fn large_mp4(size: usize) -> Vec<u8> {
    let base = mp4_payload(0xab);
    let head = &base[..base.len() - (256 + 8)];
    let media_bytes = size - head.len() - 8;
    let range = 4 * 1024 * 1024;
    let mut out = Vec::with_capacity(size);
    out.extend_from_slice(head);
    out.extend_from_slice(&((media_bytes + 8) as u32).to_be_bytes());
    out.extend_from_slice(b"mdat");
    let mut index = 0usize;
    while index < media_bytes {
        let end = (index + range).min(media_bytes);
        let value = (index / range) as u8;
        out.extend(std::iter::repeat_n(value, end - index));
        index = end;
    }
    assert_eq!(out.len(), size);
    out
}

fn fingerprint(url: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(url.as_bytes());
    hex::encode(hasher.finalize())
}

type BoxFutureResponse = Pin<Box<dyn Future<Output = Response> + Send>>;
type AsyncHandler = Arc<dyn Fn(AxumRequest) -> BoxFutureResponse + Send + Sync>;

#[derive(Clone)]
struct HandlerState(AsyncHandler);

async fn dispatch(State(state): State<HandlerState>, request: AxumRequest) -> Response {
    (state.0)(request).await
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

// ---------------------------------------------------------------------------
// Wave 1: HLS manifest version identity (#02)
// ---------------------------------------------------------------------------

fn write_concat_mock_ffmpeg(dir: &Path, log: &Path) -> PathBuf {
    let script_path = dir.join("mock-concat-ffmpeg.sh");
    let script = format!(
        r#"#!/bin/sh
prev=""
out=""
input=""
for arg in "$@"; do
  printf '%s\n' "$arg" >> "{log}"
  if [ "$prev" = "-i" ]; then
    input="$arg"
  fi
  out="$arg"
  prev="$arg"
done
cp "$input" "$out"
"#,
        log = log.display()
    );
    std::fs::write(&script_path, script).unwrap();
    let mut permissions = std::fs::metadata(&script_path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script_path, permissions).unwrap();
    script_path
}

fn mp4_box(kind: &[u8; 4], data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&((data.len() + 8) as u32).to_be_bytes());
    out.extend_from_slice(kind);
    out.extend_from_slice(data);
    out
}

fn hls_head_segment(version: u8) -> Vec<u8> {
    let mut out = mp4_box(b"ftyp", b"isom\x00\x00\x02\x00isom");
    out.extend(mp4_box(b"moov", &[version; 16]));
    out
}

fn hls_tail_segment(version: u8) -> Vec<u8> {
    mp4_box(b"mdat", &[version; 128])
}

async fn run_hls_phase(
    _server: &TestServer,
    dir: &Path,
    viewkey: &str,
    title: &str,
    url: &str,
    ffmpeg: &Path,
    partial: Option<PathBuf>,
    logs: &Arc<Mutex<Vec<String>>>,
) -> DownloadOutcome {
    let logs_clone = logs.clone();
    let mut options = hls_options(dir, viewkey, title, url, "720p", ffmpeg);
    options.max_attempts = 1;
    options.segment_concurrency = 1;
    options.partial_path = partial;
    options.on_log = Some(Arc::new(move |_level: &str, message: &str| {
        logs_clone.lock().unwrap().push(message.to_owned());
    }));
    download_hls_to_mp4(options).await
}

#[tokio::test]
async fn hls_playlist_path_change_discards_old_checkpoint() {
    let media_dir = temp_dir("hls-identity-media");
    let ffmpeg = write_concat_mock_ffmpeg(&media_dir, &media_dir.join("ffmpeg.log"));
    let phase = Arc::new(AtomicUsize::new(0));
    let hits = Arc::new(Mutex::new(Vec::new()));
    let server = spawn_handler({
        let phase = phase.clone();
        let hits = hits.clone();
        move |request| {
            let phase = phase.clone();
            let hits = hits.clone();
            Box::pin(async move {
                let path = request.uri().path().to_owned();
                hits.lock().unwrap().push(path.clone());
                let current = phase.load(Ordering::SeqCst);
                match path.as_str() {
                    "/video/list0.m3u8" => response(
                        200,
                        &[],
                        b"#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:0\n#EXTINF:2,\ns0.ts\n#EXTINF:2,\ns1.ts\n#EXT-X-ENDLIST\n".to_vec(),
                    ),
                    "/video/list1.m3u8" => response(
                        200,
                        &[],
                        b"#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:100\n#EXTINF:2,\ns0.ts\n#EXTINF:2,\ns1.ts\n#EXT-X-ENDLIST\n".to_vec(),
                    ),
                    "/video/s0.ts" => response(
                        200,
                        &[],
                        if current == 0 {
                            hls_head_segment(0x11)
                        } else {
                            hls_head_segment(0x22)
                        },
                    ),
                    "/video/s1.ts" => {
                        if current == 0 {
                            response(410, &[], Vec::new())
                        } else {
                            response(200, &[], hls_tail_segment(0x22))
                        }
                    }
                    _ => response(404, &[], Vec::new()),
                }
            })
        }
    })
    .await;
    let dir = temp_dir("hls-identity");
    let logs = Arc::new(Mutex::new(Vec::new()));
    let first = run_hls_phase(
        &server,
        &dir,
        "xhIdentity1",
        "Identity",
        &format!("{}/video/list0.m3u8", server.base_url),
        &ffmpeg,
        None,
        &logs,
    )
    .await;
    assert!(!first.success, "first phase should stop on HTTP 410");
    let partial = first.temp_path.expect("partial HLS directory");
    assert!(partial.exists());
    phase.store(1, Ordering::SeqCst);
    hits.lock().unwrap().clear();
    let second = run_hls_phase(
        &server,
        &dir,
        "xhIdentity1",
        "Identity",
        &format!("{}/video/list1.m3u8", server.base_url),
        &ffmpeg,
        Some(partial),
        &logs,
    )
    .await;
    assert!(second.success, "error={}", second.error);
    let mut expected_new = hls_head_segment(0x22);
    expected_new.extend(hls_tail_segment(0x22));
    assert_eq!(
        std::fs::read(second.local_path.unwrap()).unwrap(),
        expected_new
    );
    let hits = hits.lock().unwrap();
    assert!(hits.contains(&"/video/list1.m3u8".to_owned()), "{hits:?}");
    assert!(hits.contains(&"/video/s0.ts".to_owned()), "{hits:?}");
    assert!(hits.contains(&"/video/s1.ts".to_owned()), "{hits:?}");
    assert!(!hits.contains(&"/video/list0.m3u8".to_owned()), "{hits:?}");
    assert!(
        logs.lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("清单版本变化，放弃旧断点重新下载")),
        "expected manifest version change log: {:?}",
        logs.lock().unwrap()
    );
}

#[tokio::test]
async fn hls_media_sequence_change_discards_old_checkpoint() {
    let media_dir = temp_dir("hls-seq-media");
    let ffmpeg = write_concat_mock_ffmpeg(&media_dir, &media_dir.join("ffmpeg.log"));
    let phase = Arc::new(AtomicUsize::new(0));
    let hits = Arc::new(Mutex::new(Vec::new()));
    let server = spawn_handler({
        let phase = phase.clone();
        let hits = hits.clone();
        move |request| {
            let phase = phase.clone();
            let hits = hits.clone();
            Box::pin(async move {
                let path = request.uri().path().to_owned();
                hits.lock().unwrap().push(path.clone());
                let current = phase.load(Ordering::SeqCst);
                match path.as_str() {
                    "/video/list0.m3u8" => {
                        let seq = if current == 0 { 0 } else { 100 };
                        response(
                            200,
                            &[],
                            format!(
                                "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:{seq}\n#EXTINF:2,\ns0.ts\n#EXTINF:2,\ns1.ts\n#EXT-X-ENDLIST\n"
                            )
                            .into_bytes(),
                        )
                    }
                    "/video/s0.ts" => response(
                        200,
                        &[],
                        if current == 0 {
                            hls_head_segment(0x33)
                        } else {
                            hls_head_segment(0x44)
                        },
                    ),
                    "/video/s1.ts" => {
                        if current == 0 {
                            response(410, &[], Vec::new())
                        } else {
                            response(200, &[], hls_tail_segment(0x44))
                        }
                    }
                    _ => response(404, &[], Vec::new()),
                }
            })
        }
    })
    .await;
    let dir = temp_dir("hls-sequence");
    let logs = Arc::new(Mutex::new(Vec::new()));
    let url = format!("{}/video/list0.m3u8", server.base_url);
    let first = run_hls_phase(
        &server,
        &dir,
        "xhSequence1",
        "Sequence",
        &url,
        &ffmpeg,
        None,
        &logs,
    )
    .await;
    assert!(!first.success);
    let partial = first.temp_path.expect("partial HLS directory");
    phase.store(1, Ordering::SeqCst);
    hits.lock().unwrap().clear();
    let second = run_hls_phase(
        &server,
        &dir,
        "xhSequence1",
        "Sequence",
        &url,
        &ffmpeg,
        Some(partial),
        &logs,
    )
    .await;
    assert!(second.success, "error={}", second.error);
    let mut expected_new = hls_head_segment(0x44);
    expected_new.extend(hls_tail_segment(0x44));
    assert_eq!(
        std::fs::read(second.local_path.unwrap()).unwrap(),
        expected_new
    );
    let hits = hits.lock().unwrap();
    assert!(hits.contains(&"/video/s0.ts".to_owned()), "{hits:?}");
    assert!(hits.contains(&"/video/s1.ts".to_owned()), "{hits:?}");
    assert!(
        logs.lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("清单版本变化，放弃旧断点重新下载")),
        "expected manifest version change log: {:?}",
        logs.lock().unwrap()
    );
}

#[tokio::test]
async fn hls_signature_refresh_keeps_resume_checkpoint() {
    let media_dir = temp_dir("hls-signature-media");
    let ffmpeg = write_concat_mock_ffmpeg(&media_dir, &media_dir.join("ffmpeg.log"));
    let phase = Arc::new(AtomicUsize::new(0));
    let hits = Arc::new(Mutex::new(Vec::new()));
    let server = spawn_handler({
        let phase = phase.clone();
        let hits = hits.clone();
        move |request| {
            let phase = phase.clone();
            let hits = hits.clone();
            Box::pin(async move {
                let path = request.uri().path().to_owned();
                hits.lock().unwrap().push(path.clone());
                let current = phase.load(Ordering::SeqCst);
                let token = if request
                    .uri()
                    .query()
                    .is_some_and(|query| query.contains("token=new"))
                {
                    "new"
                } else {
                    "old"
                };
                match path.as_str() {
                    "/video/list0.m3u8" => response(
                        200,
                        &[],
                        format!(
                            "#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:0\n#EXTINF:2,\ns0.ts?token={token}\n#EXTINF:2,\ns1.ts?token={token}\n#EXT-X-ENDLIST\n"
                        )
                        .into_bytes(),
                    ),
                    "/video/s0.ts" => response(200, &[], hls_head_segment(0x55)),
                    "/video/s1.ts" => {
                        if current == 0 {
                            response(410, &[], Vec::new())
                        } else {
                            response(200, &[], hls_tail_segment(0x55))
                        }
                    }
                    _ => response(404, &[], Vec::new()),
                }
            })
        }
    })
    .await;
    let dir = temp_dir("hls-signature");
    let logs = Arc::new(Mutex::new(Vec::new()));
    let first = run_hls_phase(
        &server,
        &dir,
        "xhSignature1",
        "Signature",
        &format!("{}/video/list0.m3u8?token=old", server.base_url),
        &ffmpeg,
        None,
        &logs,
    )
    .await;
    assert!(!first.success);
    let partial = first.temp_path.expect("partial HLS directory");
    phase.store(1, Ordering::SeqCst);
    hits.lock().unwrap().clear();
    let second = run_hls_phase(
        &server,
        &dir,
        "xhSignature1",
        "Signature",
        &format!("{}/video/list0.m3u8?token=new", server.base_url),
        &ffmpeg,
        Some(partial),
        &logs,
    )
    .await;
    assert!(second.success, "error={}", second.error);
    let mut expected = hls_head_segment(0x55);
    expected.extend(hls_tail_segment(0x55));
    assert_eq!(std::fs::read(second.local_path.unwrap()).unwrap(), expected);
    let hits = hits.lock().unwrap();
    assert!(hits.contains(&"/video/list0.m3u8".to_owned()), "{hits:?}");
    assert!(hits.contains(&"/video/s1.ts".to_owned()), "{hits:?}");
    assert!(
        !hits.contains(&"/video/s0.ts".to_owned()),
        "signature-only refresh must reuse the completed first segment: {hits:?}"
    );
    assert!(
        !logs
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("清单版本变化")),
        "resume should not report a manifest version change"
    );
}

async fn spawn_handler<F>(handler: F) -> TestServer
where
    F: Fn(AxumRequest) -> BoxFutureResponse + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let app = Router::new()
        .fallback(dispatch)
        .with_state(HandlerState(Arc::new(handler)));
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    TestServer {
        base_url: format!("http://127.0.0.1:{port}"),
        handle,
    }
}

fn header_value(request: &AxumRequest, name: &str) -> Option<String> {
    request
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

fn response(status: u16, headers: &[(&str, String)], body: Vec<u8>) -> Response {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = StatusCode::from_u16(status).expect("status");
    for (name, value) in headers {
        if let (Ok(header_name), Ok(header_value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            response.headers_mut().insert(header_name, header_value);
        }
    }
    response
}

fn parse_range_bounds(header: &str, total: usize) -> (usize, usize) {
    let raw = header.trim_start_matches("bytes=");
    let (start, end) = raw.split_once('-').expect("range separator");
    let start: usize = start.parse().expect("range start");
    let end = if end.is_empty() {
        total
    } else {
        (end.parse::<usize>().expect("range end") + 1).min(total)
    };
    (start, end)
}

fn internal_error(message: impl Into<String>) -> std::io::Error {
    std::io::Error::other(message.into())
}

// ---------------------------------------------------------------------------
// 1. Subprocesses
// ---------------------------------------------------------------------------

fn cmd(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|part| (*part).to_owned()).collect()
}

#[tokio::test]
async fn subprocesses_capture_stdout_stderr_and_limits() {
    let normal = run_bounded_process(
        &cmd(&["/bin/sh", "-c", "printf 'hello'; printf 'warn\\n' >&2"]),
        ProcessOptions::default(),
    )
    .await
    .expect("spawn");
    assert_eq!(normal.exit_code, 0);
    assert_eq!(normal.stdout, "hello");
    assert_eq!(normal.stderr, "warn");

    let env = HashMap::from([("FOO".to_owned(), "bar".to_owned())]);
    let with_env = run_bounded_process(
        &cmd(&["/bin/sh", "-c", "printf '%s' \"$FOO\""]),
        ProcessOptions {
            env: Some(env),
            ..ProcessOptions::default()
        },
    )
    .await
    .expect("spawn");
    assert_eq!(with_env.stdout, "bar");

    let overflow = run_bounded_process(
        &cmd(&[
            "/bin/sh",
            "-c",
            "dd if=/dev/zero bs=1048576 count=9 2>/dev/null",
        ]),
        ProcessOptions::default(),
    )
    .await
    .expect("spawn");
    assert_eq!(overflow.stdout, "");
    assert_ne!(overflow.exit_code, 0);
    assert!(
        overflow.stderr.contains("子进程标准输出超过 8 MiB"),
        "stderr={}",
        overflow.stderr
    );

    let rolling = run_bounded_process(
        &cmd(&[
            "/bin/sh",
            "-c",
            "i=0; while [ $i -lt 12000 ]; do printf 'line-%05d\\n' \"$i\" >&2; i=$((i+1)); done",
        ]),
        ProcessOptions::default(),
    )
    .await
    .expect("spawn");
    assert_eq!(rolling.exit_code, 0);
    assert!(rolling.stderr.len() <= 64 * 1024);
    assert!(rolling.stderr.contains("line-11999"));
    assert!(!rolling.stderr.contains("line-00000"));

    let filtered = run_bounded_process(
        &cmd(&[
            "/bin/sh",
            "-c",
            "printf 'keep one\\ndrop me\\nkeep two\\n' >&2",
        ]),
        ProcessOptions {
            filter_stderr: Some(Box::new(|line| {
                if line.starts_with("drop") {
                    None
                } else {
                    Some(format!("F:{line}"))
                }
            })),
            ..ProcessOptions::default()
        },
    )
    .await
    .expect("spawn");
    assert_eq!(filtered.stderr, "F:keep one\nF:keep two");

    let missing = run_bounded_process(
        &cmd(&["/definitely/missing/binary"]),
        ProcessOptions::default(),
    )
    .await;
    assert!(matches!(missing, Err(error) if error.kind() == std::io::ErrorKind::NotFound));
}

#[tokio::test]
async fn subprocesses_timeout_and_cancel() {
    let started = Instant::now();
    let timed_out = run_bounded_process(
        &cmd(&["/bin/sh", "-c", "exec sleep 30"]),
        ProcessOptions {
            timeout: Some(Duration::from_millis(200)),
            ..ProcessOptions::default()
        },
    )
    .await
    .expect("spawn");
    assert_eq!(timed_out.exit_code, 124);
    assert!(started.elapsed() < Duration::from_secs(5));

    let cancel = CancelFlag::new();
    let cancel_clone = cancel.clone();
    let task = tokio::spawn(async move {
        run_bounded_process(
            &cmd(&["/bin/sh", "-c", "exec sleep 30"]),
            ProcessOptions {
                timeout: Some(Duration::from_secs(30)),
                cancel: Some(cancel_clone),
                ..ProcessOptions::default()
            },
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    cancel.cancel();
    let cancelled = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("cancel timeout")
        .expect("join")
        .expect("spawn");
    assert_eq!(cancelled.exit_code, 130);

    let already_cancelled = CancelFlag::new();
    already_cancelled.cancel();
    let immediate = run_bounded_process(
        &cmd(&["/bin/sh", "-c", "exec sleep 5"]),
        ProcessOptions {
            cancel: Some(already_cancelled),
            ..ProcessOptions::default()
        },
    )
    .await
    .expect("spawn");
    assert_eq!(immediate.exit_code, 130);
}

// ---------------------------------------------------------------------------
// 2. Downloader
// ---------------------------------------------------------------------------

fn mp4_options(
    dir: &Path,
    viewkey: &str,
    title: &str,
    url: &str,
    quality: &str,
) -> Mp4DownloadOptions {
    Mp4DownloadOptions {
        viewkey: viewkey.to_owned(),
        title: title.to_owned(),
        download_url: url.to_owned(),
        page_url: format!("https://www.pornhub.com/view_video.php?viewkey={viewkey}"),
        referer_url: "https://www.pornhub.com/".to_owned(),
        quality: quality.to_owned(),
        download_dir: dir.join("downloads"),
        temp_dir: dir.join("temp"),
        max_attempts: 1,
        min_file_size_bytes: 64,
        retry_delay_base: 0.0,
        retry_delay_max: 0.0,
        ..Mp4DownloadOptions::default()
    }
}

#[tokio::test]
async fn probe_download_size_parses_range_and_skips_hls() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let requests_clone = requests.clone();
    let server = spawn_handler(move |request| {
        let requests_clone = requests_clone.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            let headers: HashMap<String, String> = request
                .headers()
                .iter()
                .filter_map(|(name, value)| {
                    value
                        .to_str()
                        .ok()
                        .map(|value| (name.as_str().to_lowercase(), value.to_owned()))
                })
                .collect();
            requests_clone.lock().unwrap().push((path, headers));
            response(
                206,
                &[
                    ("Content-Range", "bytes 0-0/123456789".to_owned()),
                    ("Content-Length", "1".to_owned()),
                ],
                vec![b'a'],
            )
        })
    })
    .await;
    let url = format!("{}/video.mp4", server.base_url);
    let options = ProbeDownloadOptions {
        referer_url: "https://www.pornhub.com/view_video.php?viewkey=vk_size",
        cookie_str: "sess=abc",
        proxy_url: None,
        timeout: Some(Duration::from_secs(5)),
        site: None,
    };
    let mut status = None;
    let size = probe_download_size(&url, &options, Some(&mut status)).await;
    assert_eq!(size, Some(123_456_789));
    assert_eq!(status, Some(206));
    {
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let headers = &requests[0].1;
        assert_eq!(headers.get("range").map(String::as_str), Some("bytes=0-0"));
        assert_eq!(headers.get("cookie").map(String::as_str), Some("sess=abc"));
        assert!(
            headers
                .get("referer")
                .is_some_and(|value| value.ends_with("viewkey=vk_size"))
        );
    }
    let skipped =
        probe_download_size(&format!("{}/index.m3u8", server.base_url), &options, None).await;
    assert_eq!(skipped, None);
    assert_eq!(requests.lock().unwrap().len(), 1);

    let ok_server =
        spawn_handler(|_request| Box::pin(async move { response(200, &[], vec![b'x'; 777]) }))
            .await;
    let options2 = ProbeDownloadOptions {
        referer_url: "",
        cookie_str: "",
        proxy_url: None,
        timeout: Some(Duration::from_secs(5)),
        site: None,
    };
    let size2 = probe_download_size(
        &format!("{}/video.mp4", ok_server.base_url),
        &options2,
        None,
    )
    .await;
    assert_eq!(size2, Some(777));
}

#[tokio::test]
async fn downloader_single_stream_and_range_resume() {
    let media = Arc::new(mp4_payload(0xab));
    let media_clone = media.clone();
    let server = spawn_handler(move |_request| {
        let media = media_clone.clone();
        Box::pin(async move {
            response(
                200,
                &[
                    ("Content-Length", media.len().to_string()),
                    ("ETag", "\"fixture-v1\"".to_owned()),
                ],
                media.as_ref().clone(),
            )
        })
    })
    .await;
    let dir = temp_dir("dl-single");
    let url = format!("{}/video.mp4", server.base_url);
    let outcome =
        download_mp4_with_resume(mp4_options(&dir, "vkfull", "Full Video", &url, "1080p")).await;
    assert!(outcome.success, "error={}", outcome.error);
    let local = outcome.local_path.expect("local path");
    assert_eq!(std::fs::read(&local).unwrap(), media.as_slice());
    assert_eq!(outcome.file_size, media.len() as u64);
    assert_eq!(outcome.quality, "1080p");
    assert!(
        std::fs::read_dir(dir.join("temp"))
            .unwrap()
            .next()
            .is_none()
    );

    // Range resume from an existing part + sidecar checkpoint.
    let requests = Arc::new(Mutex::new(Vec::new()));
    let requests_clone = requests.clone();
    let media_clone = media.clone();
    let resume_server = spawn_handler(move |request| {
        let media = media_clone.clone();
        let requests_clone = requests_clone.clone();
        Box::pin(async move {
            let range = header_value(&request, "range");
            let if_range = header_value(&request, "if-range");
            let cookie = header_value(&request, "cookie");
            let offset = 64usize;
            let expected_range = format!("bytes={offset}-");
            assert_eq!(range.as_deref(), Some(expected_range.as_str()));
            assert_eq!(if_range.as_deref(), Some("\"fixture-v1\""));
            requests_clone
                .lock()
                .unwrap()
                .push((range.clone(), if_range, cookie));
            response(
                206,
                &[
                    ("ETag", "\"fixture-v1\"".to_owned()),
                    (
                        "Content-Range",
                        format!("bytes {offset}-{}/{}", media.len() - 1, media.len()),
                    ),
                    ("Content-Length", (media.len() - offset).to_string()),
                ],
                media[offset..].to_vec(),
            )
        })
    })
    .await;
    let dir2 = temp_dir("dl-resume");
    let temp_dir = dir2.join("temp");
    std::fs::create_dir_all(&temp_dir).unwrap();
    let base_name = phdl_backend::services::filename::video_filename_base("Resume", "vkresume");
    let part = temp_dir.join(format!("{base_name}.mp4.tmp"));
    std::fs::write(&part, &media[..64]).unwrap();
    let url2 = format!("{}/video.mp4", resume_server.base_url);
    let checkpoint = json!({
        "version": 2,
        "viewkey": "vkresume",
        "quality": "1080p",
        "request_fingerprint": fingerprint(&url2),
        "response_fingerprint": fingerprint(&url2),
        "etag": "\"fixture-v1\"",
        "last_modified": "",
        "total": media.len(),
    });
    std::fs::write(part.with_extension("tmp.json"), checkpoint.to_string()).unwrap();
    let options = Mp4DownloadOptions {
        partial_path: Some(part.clone()),
        cookie_str: "sess=ok".to_owned(),
        max_attempts: 1,
        ..mp4_options(&dir2, "vkresume", "Resume", &url2, "1080p")
    };
    let outcome2 = download_mp4_with_resume(options).await;
    assert!(outcome2.success, "error={}", outcome2.error);
    assert_eq!(
        std::fs::read(outcome2.local_path.unwrap()).unwrap(),
        media.as_slice()
    );
    assert!(!part.exists());
    assert!(!part.with_extension("tmp.json").exists());
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].2.as_deref(), Some("sess=ok"));
}

#[tokio::test]
async fn downloader_multi_range_parallel_and_single_stream_fallback() {
    let media = Arc::new(large_mp4(10 * 1024 * 1024 + 23));
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let state_media = media.clone();
    let state_active = active.clone();
    let state_peak = peak.clone();
    let state_requests = requests.clone();
    let server = spawn_handler(move |request| {
        let media = state_media.clone();
        let active = state_active.clone();
        let peak = state_peak.clone();
        let requests = state_requests.clone();
        Box::pin(async move {
            let range = header_value(&request, "range");
            let if_range = header_value(&request, "if-range");
            let Some(range) = range else {
                return response(
                    200,
                    &[("ETag", "\"multi\"".to_owned())],
                    media.as_ref().clone(),
                );
            };
            let (start, end) = parse_range_bounds(&range, media.len());
            requests.lock().unwrap().push((range, if_range));
            if start > 0 {
                active.fetch_add(1, Ordering::SeqCst);
                let current = active.load(Ordering::SeqCst);
                peak.fetch_max(current, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(40)).await;
                active.fetch_sub(1, Ordering::SeqCst);
            }
            response(
                206,
                &[
                    ("ETag", "\"multi\"".to_owned()),
                    (
                        "Content-Range",
                        format!("bytes {start}-{}/{}", end - 1, media.len()),
                    ),
                    ("Content-Length", (end - start).to_string()),
                    ("Content-Encoding", "identity".to_owned()),
                ],
                media[start..end].to_vec(),
            )
        })
    })
    .await;
    let dir = temp_dir("dl-multi");
    let url = format!("{}/video.mp4", server.base_url);
    let mut options = mp4_options(&dir, "vkmulti", "Multi", &url, "1080p");
    options.range_connections = 3;
    options.min_multi_range_bytes = RANGE_BYTES;
    options.max_attempts = 1;
    let outcome = download_mp4_with_resume(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    assert_eq!(
        std::fs::read(outcome.local_path.unwrap()).unwrap(),
        media.as_slice()
    );
    assert!(peak.load(Ordering::SeqCst) >= 2, "expected parallel ranges");
    {
        let requests = requests.lock().unwrap();
        let mut bounds: Vec<(u64, u64)> = requests
            .iter()
            .map(|(range, _)| {
                let (start, end) = parse_range_bounds(range, media.len());
                (start as u64, end as u64)
            })
            .collect();
        bounds.sort_unstable();
        let mut expected = missing_ranges(media.len() as u64, &[]);
        expected.sort_unstable();
        assert_eq!(bounds, expected);
        assert!(
            requests
                .iter()
                .skip(1)
                .all(|(_, if_range)| if_range.as_deref() == Some("\"multi\""))
        );
    }

    // Constrain *secondary* requests across two files, then cancel a third waiter.
    peak.store(0, Ordering::SeqCst);
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let limited = |vk| {
        let mut opts = mp4_options(&dir, vk, vk, &url, "1080p");
        opts.range_connections = 4;
        opts.min_multi_range_bytes = RANGE_BYTES;
        opts.range_semaphore = Some(slots.clone());
        opts
    };
    let (one, two) = tokio::join!(
        download_mp4_with_resume(limited("vklimit1")),
        download_mp4_with_resume(limited("vklimit2")),
    );
    assert!(one.success && two.success);
    assert_eq!(peak.load(Ordering::SeqCst), 1);
    let held = slots.acquire().await.unwrap();
    let mut waiting = limited("vklimit3");
    let cancel = CancelFlag::new();
    waiting.cancel_event = Some(cancel.clone());
    let task = tokio::spawn(download_mp4_with_resume(waiting));
    tokio::time::sleep(Duration::from_millis(100)).await;
    cancel.cancel();
    let outcome = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("permit wait must observe cancellation")
        .unwrap();
    assert!(outcome.cancelled);
    drop(held);

    // ETag mismatch on a secondary range degrades to a single full stream.
    let media2 = Arc::new(large_mp4(6 * 1024 * 1024 + 11));
    let requests2 = Arc::new(Mutex::new(Vec::new()));
    let media2_clone = media2.clone();
    let requests2_clone = requests2.clone();
    let server2 = spawn_handler(move |request| {
        let media = media2_clone.clone();
        let requests = requests2_clone.clone();
        Box::pin(async move {
            let range = header_value(&request, "range");
            requests.lock().unwrap().push(range.clone());
            let Some(range) = range else {
                return response(
                    200,
                    &[
                        ("ETag", "\"v1\"".to_owned()),
                        ("Content-Length", media.len().to_string()),
                    ],
                    media.as_ref().clone(),
                );
            };
            let (start, end) = parse_range_bounds(&range, media.len());
            let etag = if start > 0 { "\"changed\"" } else { "\"v1\"" };
            response(
                206,
                &[
                    ("ETag", etag.to_owned()),
                    (
                        "Content-Range",
                        format!("bytes {start}-{}/{}", end - 1, media.len()),
                    ),
                    ("Content-Length", (end - start).to_string()),
                ],
                media[start..end].to_vec(),
            )
        })
    })
    .await;
    let dir2 = temp_dir("dl-fallback");
    let url2 = format!("{}/video.mp4", server2.base_url);
    let logs = Arc::new(Mutex::new(Vec::new()));
    let logs_clone = logs.clone();
    let mut options2 = mp4_options(&dir2, "vkfallback", "Fallback", &url2, "1080p");
    options2.range_connections = 3;
    options2.min_multi_range_bytes = RANGE_BYTES;
    options2.max_attempts = 1;
    options2.on_log = Some(Arc::new(move |_, message| {
        logs_clone.lock().unwrap().push(message.to_owned());
    }));
    let outcome2 = download_mp4_with_resume(options2).await;
    assert!(outcome2.success, "error={}", outcome2.error);
    assert_eq!(
        std::fs::read(outcome2.local_path.unwrap()).unwrap(),
        media2.as_slice()
    );
    assert!(
        logs.lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("切换为单连接下载"))
    );
    let requests2 = requests2.lock().unwrap();
    assert!(requests2.iter().any(|range| range.is_none()));
    assert!(
        requests2[0]
            .as_deref()
            .is_some_and(|value| value.starts_with("bytes=0-"))
    );
}

fn mock_task_context(
    handler: impl Fn(&RawHttpRequest) -> RawHttpResponse + Send + Sync + 'static,
) -> TaskHttpContext {
    let transport: TaskTransportFn = Arc::new(move |req| {
        let response = handler(&req);
        Box::pin(async move { Ok(response) })
    });
    let config = TaskHttpClientConfig::default()
        .retry_delay_base(0.0)
        .retry_delay_max(0.0)
        .min_request_interval(0.0)
        .transport(transport);
    TaskHttpContext::new(config).expect("task context")
}

fn raw_ok(req: &RawHttpRequest, text: impl Into<String>) -> RawHttpResponse {
    RawHttpResponse {
        status_code: 200,
        text: text.into(),
        final_url: req.url.clone(),
        location: None,
        set_cookies: Vec::new(),
    }
}

fn refresh_task_context(media_url: String, hls_format: bool) -> TaskHttpContext {
    let page_url = "https://www.pornhub.com/view_video.php?viewkey=vk403".to_owned();
    let media_json = if hls_format {
        json!([{
            "format": "hls",
            "quality": "1080",
            "videoUrl": "https://cdn.example/master.m3u8"
        }])
    } else {
        json!([{
            "format": "mp4",
            "quality": "1080",
            "videoUrl": media_url
        }])
    };
    let page_html = format!(
        "<script>var flashvars_1 = {};</script>",
        json!({
            "video_title": "Expired Video",
            "mediaDefinitions": [
                {"remote": true, "format": "mp4", "videoUrl": "https://www.pornhub.com/video/get_media?v=vk403"}
            ]
        })
    );
    mock_task_context(move |req| {
        if req.url == page_url {
            raw_ok(req, page_html.clone())
        } else if req.url == "https://www.pornhub.com/video/get_media?v=vk403" {
            raw_ok(req, media_json.to_string())
        } else {
            RawHttpResponse {
                status_code: 404,
                text: "not found".to_owned(),
                final_url: req.url.clone(),
                location: None,
                set_cookies: Vec::new(),
            }
        }
    })
}

#[tokio::test]
async fn downloader_refreshes_expired_link_and_rejects_hls_switch() {
    let media = Arc::new(mp4_payload(0xcd));
    let media_clone = media.clone();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let requests_clone = requests.clone();
    let server = spawn_handler(move |request| {
        let media = media_clone.clone();
        let requests_clone = requests_clone.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            requests_clone
                .lock()
                .unwrap()
                .push((path.clone(), header_value(&request, "referer")));
            if path == "/fresh.mp4" {
                response(
                    200,
                    &[("Content-Length", media.len().to_string())],
                    media.as_ref().clone(),
                )
            } else {
                response(403, &[], Vec::new())
            }
        })
    })
    .await;
    let dir = temp_dir("dl-refresh");
    let expired_url = format!("{}/expired.mp4", server.base_url);
    let fresh_url = format!("{}/fresh.mp4", server.base_url);
    let ctx = refresh_task_context(fresh_url.clone(), false);
    let logs = Arc::new(Mutex::new(Vec::new()));
    let logs_clone = logs.clone();
    let options = Mp4DownloadOptions {
        parse_ctx: Some(Arc::new(ctx)),
        page_url: "https://www.pornhub.com/view_video.php?viewkey=vk403".to_owned(),
        referer_url: "https://www.pornhub.com/old-referer".to_owned(),
        max_attempts: 2,
        on_log: Some(Arc::new(move |_, message| {
            logs_clone.lock().unwrap().push(message.to_owned());
        })),
        ..mp4_options(&dir, "vk403", "Expired", &expired_url, "1080p")
    };
    let outcome = download_mp4_with_resume(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    assert_eq!(outcome.download_url, fresh_url);
    assert_eq!(
        std::fs::read(outcome.local_path.unwrap()).unwrap(),
        media.as_slice()
    );
    let requests = requests.lock().unwrap();
    assert_eq!(requests[0].0, "/expired.mp4");
    assert!(requests.iter().any(|(path, _)| path == "/fresh.mp4"));
    assert!(
        logs.lock()
            .unwrap()
            .iter()
            .any(|line| line.contains("直链疑似过期"))
    );

    // HLS format switch must be rejected.
    let server2 =
        spawn_handler(|_request| Box::pin(async move { response(403, &[], Vec::new()) })).await;
    let dir2 = temp_dir("dl-refresh-hls");
    let expired2 = format!("{}/expired.mp4", server2.base_url);
    let ctx2 = refresh_task_context(String::new(), true);
    let options2 = Mp4DownloadOptions {
        parse_ctx: Some(Arc::new(ctx2)),
        page_url: "https://www.pornhub.com/view_video.php?viewkey=vk403".to_owned(),
        max_attempts: 2,
        ..mp4_options(&dir2, "vk403", "Expired", &expired2, "1080p")
    };
    let outcome2 = download_mp4_with_resume(options2).await;
    assert!(!outcome2.success);
    assert_eq!(outcome2.download_url, expired2);
    assert!(
        outcome2.error.contains("HTTP 403"),
        "error={}",
        outcome2.error
    );
}

#[tokio::test]
async fn downloader_disk_budget_floor_and_conflict_suffixing() {
    let dir = temp_dir("dl-budget");
    let budget = DownloadDiskBudget::with_disk_usage_fn(&dir, 900, Arc::new(|_path| (1000, 0)));
    let error = budget.reserve(200).err().expect("reserve error");
    assert_eq!(error.required_bytes, 200);
    assert!(!error.during_write);
    assert!(error.message.contains("磁盘余量不足"));
    let floor_budget =
        DownloadDiskBudget::with_disk_usage_fn(&dir, 1100, Arc::new(|_path| (1000, 0)));
    let zero_error = floor_budget
        .reserve(0)
        .err()
        .expect("reserve(0) floor error");
    assert_eq!(zero_error.required_bytes, 0);
    let guard = budget.reserve(100).expect("reserve succeeds");
    assert_eq!(budget.reserved_bytes(), 100);
    {
        let ticket = guard.write_guard(50).expect("write guard");
        drop(ticket);
    }
    assert_eq!(budget.reserved_bytes(), 50);
    drop(guard);
    assert_eq!(budget.reserved_bytes(), 0);

    let write_budget =
        DownloadDiskBudget::with_disk_usage_fn(&dir, 1000, Arc::new(|_path| (1050, 0)));
    let write_guard = write_budget.reserve(40).expect("reserve");
    let write_error = write_guard.write_guard(60).err().expect("write floor");
    assert!(write_error.during_write);
    assert!(write_error.required_bytes >= 60);
    assert!(write_error.message.contains("写入会低于磁盘保留空间"));

    let media = Arc::new(mp4_payload(0xef));
    let media_clone = media.clone();
    let server = spawn_handler(move |_request| {
        let media = media_clone.clone();
        Box::pin(async move {
            response(
                200,
                &[("Content-Length", media.len().to_string())],
                media.as_ref().clone(),
            )
        })
    })
    .await;
    let dir_disk = temp_dir("dl-disk-wait");
    let url = format!("{}/video.mp4", server.base_url);
    let tight_budget =
        DownloadDiskBudget::with_disk_usage_fn(&dir_disk, 1500, Arc::new(|_path| (1000, 0)));
    let mut options = mp4_options(&dir_disk, "vkdisk", "Disk", &url, "1080p");
    options.disk_budget = Some(tight_budget);
    let outcome = download_mp4_with_resume(options).await;
    assert!(!outcome.success);
    assert!(outcome.disk_wait);
    assert_eq!(outcome.disk_wait_bytes, media.len() as u64);
    assert!(outcome.error.contains("磁盘"));

    let dir_conflict = temp_dir("dl-conflict");
    let final_dir = dir_conflict.join("downloads");
    std::fs::create_dir_all(&final_dir).unwrap();
    let base_name = phdl_backend::services::filename::video_filename_base("Conflict", "vkconflict");
    let existing = final_dir.join(format!("{base_name}.mp4"));
    let existing_quality = final_dir.join(format!("{base_name}.1080p.mp4"));
    std::fs::write(&existing, b"existing-base").unwrap();
    std::fs::write(&existing_quality, b"existing-quality").unwrap();
    let mut options = mp4_options(&dir_conflict, "vkconflict", "Conflict", &url, "1080p");
    options.replace_existing = false;
    let outcome = download_mp4_with_resume(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    let local = outcome.local_path.unwrap();
    assert_ne!(local, existing);
    assert_ne!(local, existing_quality);
    assert_eq!(
        local.file_name().and_then(|name| name.to_str()),
        Some(format!("{base_name}.1080p.2.mp4").as_str())
    );
    assert_eq!(std::fs::read(&local).unwrap(), media.as_slice());
    assert_eq!(std::fs::read(&existing).unwrap(), b"existing-base");
    assert_eq!(
        std::fs::read(&existing_quality).unwrap(),
        b"existing-quality"
    );
}

// ---------------------------------------------------------------------------
// 3. HLS
// ---------------------------------------------------------------------------

fn write_mock_ffmpeg(dir: &Path, good_mp4: &Path, bad_payload: &Path, log: &Path) -> PathBuf {
    let script_path = dir.join("mock-ffmpeg.sh");
    let script = format!(
        r#"#!/bin/sh
prev=""
out=""
input=""
for arg in "$@"; do
  printf '%s\n' "$arg" >> "{log}"
  if [ "$prev" = "-i" ]; then
    input="$arg"
  fi
  out="$arg"
  prev="$arg"
done
if [ -f "{bad}" ] && [ -n "$input" ] && cmp -s "$input" "{bad}"; then
  echo "moov atom not found" >&2
  exit 1
fi
cp "{good}" "$out"
exit 0
"#,
        log = log.display(),
        bad = bad_payload.display(),
        good = good_mp4.display()
    );
    std::fs::write(&script_path, script).unwrap();
    let mut permissions = std::fs::metadata(&script_path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script_path, permissions).unwrap();
    script_path
}

fn hls_options(
    dir: &Path,
    viewkey: &str,
    title: &str,
    playlist_url: &str,
    quality: &str,
    ffmpeg_bin: &Path,
) -> HlsDownloadOptions {
    HlsDownloadOptions {
        viewkey: viewkey.to_owned(),
        title: title.to_owned(),
        playlist_url: playlist_url.to_owned(),
        referer_url: "https://xhamster.com/".to_owned(),
        quality: quality.to_owned(),
        download_dir: dir.join("downloads"),
        temp_dir: dir.join("temp"),
        max_attempts: 1,
        retry_delay_base: 0.0,
        retry_delay_max: 0.0,
        min_file_size_bytes: 64,
        ffmpeg_bin: Some(ffmpeg_bin.to_string_lossy().into_owned()),
        ..HlsDownloadOptions::default()
    }
}

#[tokio::test]
async fn hls_master_fmp4_and_ts_segment_download_remux() {
    assert!(is_hls_url("https://cdn.example/master.m3u8?token=x"));
    assert!(!is_hls_url("https://cdn.example/video.mp4"));
    assert_eq!(HlsMemoryBudget::default().max_bytes(), HLS_JOB_BUFFER_BYTES);
    assert_eq!(
        parse_hls_media_playlist(
            "#EXTM3U\n#EXTINF:2,\na.ts\n#EXT-X-ENDLIST\n",
            "https://cdn.example/index.m3u8"
        )
        .segment_durations,
        vec![2.0]
    );

    let media_dir = temp_dir("hls-media");
    let good_mp4 = media_dir.join("good.mp4");
    let good_bytes = mp4_payload(0xcc);
    std::fs::write(&good_mp4, &good_bytes).unwrap();
    let bad_payload = media_dir.join("bad.bin");
    let ffmpeg_log = media_dir.join("ffmpeg.log");
    let ffmpeg = write_mock_ffmpeg(&media_dir, &good_mp4, &bad_payload, &ffmpeg_log);
    let master = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000000,RESOLUTION=1280x720\n720p.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=2000000,RESOLUTION=1920x1080\n1080p.m3u8\n";
    let media_playlist = "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:2,\nseg0.m4s\n#EXTINF:2,\nseg1.m4s\n#EXT-X-ENDLIST\n";
    let hits = Arc::new(Mutex::new(Vec::new()));
    let hits_clone = hits.clone();
    let server = spawn_handler(move |request| {
        let hits_clone = hits_clone.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            hits_clone.lock().unwrap().push(path.clone());
            match path.as_str() {
                "/master.m3u8" => response(200, &[], master.as_bytes().to_vec()),
                "/720p.m3u8" => response(200, &[], media_playlist.as_bytes().to_vec()),
                "/init.mp4" => response(200, &[], vec![0x10; 32]),
                "/seg0.m4s" => response(200, &[], vec![0x20; 64]),
                "/seg1.m4s" => response(200, &[], vec![0x30; 64]),
                _ => response(404, &[], vec![]),
            }
        })
    })
    .await;
    let dir = temp_dir("hls-master");
    let playlist_url = format!("{}/master.m3u8", server.base_url);
    let options = hls_options(&dir, "xhMaster1", "Master", &playlist_url, "720p", &ffmpeg);
    let outcome = download_hls_to_mp4(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    assert_eq!(outcome.quality, "720p");
    assert_eq!(
        std::fs::read(outcome.local_path.unwrap()).unwrap(),
        good_bytes
    );
    let hits = hits.lock().unwrap();
    assert_eq!(
        hits.as_slice(),
        [
            "/master.m3u8",
            "/720p.m3u8",
            "/init.mp4",
            "/seg0.m4s",
            "/seg1.m4s"
        ]
    );
    let log = std::fs::read_to_string(&ffmpeg_log).unwrap();
    assert!(log.contains("-protocol_whitelist"));
    assert!(log.contains("file,pipe"));
    assert!(log.contains("-c\ncopy"));
    assert!(!log.contains("-movflags"));
    assert!(!log.contains("+faststart"));
    assert!(!log.contains("-bsf:a"));

    // TS detection passes aac_adtstoasc to the first ffmpeg attempt.
    let ts_playlist = "#EXTM3U\n#EXTINF:4,\nseg0.ts\n#EXTINF:4,\nseg1.ts\n#EXT-X-ENDLIST\n";
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let active_clone = active.clone();
    let peak_clone = peak.clone();
    let ts_server = spawn_handler(move |request| {
        let active = active_clone.clone();
        let peak = peak_clone.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            if path.ends_with(".m3u8") {
                return response(200, &[], ts_playlist.as_bytes().to_vec());
            }
            active.fetch_add(1, Ordering::SeqCst);
            peak.fetch_max(active.load(Ordering::SeqCst), Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(30)).await;
            active.fetch_sub(1, Ordering::SeqCst);
            response(200, &[], vec![0x47u8; 188 * 4])
        })
    })
    .await;
    let dir_ts = temp_dir("hls-ts");
    let ffmpeg_log_ts = media_dir.join("ffmpeg-ts.log");
    let ffmpeg_ts = write_mock_ffmpeg(&media_dir, &good_mp4, &bad_payload, &ffmpeg_log_ts);
    let ts_url = format!("{}/video/index.m3u8", ts_server.base_url);
    let mut options_ts = hls_options(&dir_ts, "xhTs1", "TS", &ts_url, "720p", &ffmpeg_ts);
    options_ts.segment_concurrency = 2;
    let outcome_ts = download_hls_to_mp4(options_ts).await;
    assert!(outcome_ts.success, "error={}", outcome_ts.error);
    assert!(peak.load(Ordering::SeqCst) >= 2);
    let log_ts = std::fs::read_to_string(&ffmpeg_log_ts).unwrap();
    assert!(log_ts.contains("-bsf:a"));
    assert!(log_ts.contains("aac_adtstoasc"));
}

#[tokio::test]
async fn hls_remux_progress_and_semaphore_serialization() {
    let media_dir = temp_dir("hls-remux-progress");
    let good_mp4 = media_dir.join("good.mp4");
    let good_bytes = mp4_payload(0xee);
    std::fs::write(&good_mp4, &good_bytes).unwrap();
    let lock_dir = media_dir.join("remux.lock");
    let script_path = media_dir.join("mock-slow-ffmpeg.sh");
    let script = format!(
        r#"#!/bin/sh
if ! mkdir "{lock}" 2>/dev/null; then
  echo "concurrent remux overlap" >&2
  exit 42
fi
cleanup() {{ rmdir "{lock}" 2>/dev/null || true; }}
trap cleanup EXIT
out=""
for arg in "$@"; do
  out="$arg"
done
dd if="{good}" of="$out" bs=32 count=1 2>/dev/null
sleep 0.55
cp "{good}" "$out"
exit 0
"#,
        lock = lock_dir.display(),
        good = good_mp4.display(),
    );
    std::fs::write(&script_path, script).unwrap();
    let mut permissions = std::fs::metadata(&script_path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script_path, permissions).unwrap();

    let ts_playlist = "#EXTM3U\n#EXTINF:4,\nseg0.ts\n#EXTINF:4,\nseg1.ts\n#EXT-X-ENDLIST\n";
    let server = spawn_handler(move |request| {
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            if path.ends_with(".m3u8") {
                response(200, &[], ts_playlist.as_bytes().to_vec())
            } else {
                response(200, &[], vec![0x47u8; 188 * 4])
            }
        })
    })
    .await;

    let raw_expected = (188 * 4 * 2) as u64;
    let remux_sem = Arc::new(tokio::sync::Semaphore::new(1));
    let events_a = Arc::new(Mutex::new(Vec::<(u64, u64, f64, String)>::new()));
    let events_b = Arc::new(Mutex::new(Vec::<(u64, u64, f64, String)>::new()));

    let dir_a = temp_dir("hls-remux-a");
    let dir_b = temp_dir("hls-remux-b");
    let url = format!("{}/video/index.m3u8", server.base_url);

    let mut opts_a = hls_options(&dir_a, "xhRemuxA", "RemuxA", &url, "720p", &script_path);
    opts_a.remux_semaphore = Some(remux_sem.clone());
    {
        let events = events_a.clone();
        opts_a.on_progress = Some(Arc::new(move |dl, tot, spd, phase| {
            if phase == "remuxing" {
                events
                    .lock()
                    .unwrap()
                    .push((dl, tot, spd, phase.to_owned()));
            }
        }));
    }

    let mut opts_b = hls_options(&dir_b, "xhRemuxB", "RemuxB", &url, "720p", &script_path);
    opts_b.remux_semaphore = Some(remux_sem.clone());
    {
        let events = events_b.clone();
        opts_b.on_progress = Some(Arc::new(move |dl, tot, spd, phase| {
            if phase == "remuxing" {
                events
                    .lock()
                    .unwrap()
                    .push((dl, tot, spd, phase.to_owned()));
            }
        }));
    }

    let (out_a, out_b) = tokio::join!(download_hls_to_mp4(opts_a), download_hls_to_mp4(opts_b));
    assert!(out_a.success, "a error={}", out_a.error);
    assert!(out_b.success, "b error={}", out_b.error);

    for (label, events) in [("a", events_a), ("b", events_b)] {
        let ticks = events.lock().unwrap();
        assert!(
            ticks
                .iter()
                .any(|(dl, tot, _, _)| *dl == 0 && *tot == raw_expected),
            "{label}: expected initial remuxing tick, got {ticks:?}"
        );
        assert!(
            ticks.iter().any(|(dl, tot, spd, _)| *dl > 0
                && *dl <= raw_expected
                && *tot == raw_expected
                && *spd > 0.0),
            "{label}: expected live remuxing progress tick, got {ticks:?}"
        );
    }
}

struct HlsRecoveryRun {
    outcome: DownloadOutcome,
    working_url: String,
    hits: Vec<String>,
    logs: Vec<String>,
}

async fn run_hls_recovery_case(
    broken_body: &'static str,
    height: u32,
    has_mp4: bool,
    allowed_qualities: Option<&[&str]>,
) -> HlsRecoveryRun {
    let media_dir = temp_dir("hls-fallback-cdn");
    let good_mp4 = media_dir.join("good.mp4");
    let good_bytes = mp4_payload(0xaa);
    std::fs::write(&good_mp4, &good_bytes).unwrap();
    let bad_payload = media_dir.join("bad.bin");
    let ffmpeg_log = media_dir.join("ffmpeg.log");
    let ffmpeg = write_mock_ffmpeg(&media_dir, &good_mp4, &bad_payload, &ffmpeg_log);

    let working_playlist = "#EXTM3U\n#EXTINF:4,\nseg0.ts\n#EXTINF:4,\nseg1.ts\n#EXT-X-ENDLIST\n";
    let hits = Arc::new(Mutex::new(Vec::<String>::new()));
    let hits_clone = hits.clone();
    let server = spawn_handler(move |request| {
        let hits = hits_clone.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            hits.lock().unwrap().push(path.clone());
            match path.as_str() {
                "/broken/720p.h264.mp4.m3u8" => response(200, &[], broken_body.as_bytes().to_vec()),
                "/fallback/index.m3u8" => response(200, &[], working_playlist.as_bytes().to_vec()),
                "/fallback/seg0.ts" | "/fallback/seg1.ts" => {
                    response(200, &[], vec![0x47u8; 188 * 4])
                }
                _ => response(404, &[], vec![]),
            }
        })
    })
    .await;

    let broken_url = format!("{}/broken/720p.h264.mp4.m3u8", server.base_url);
    let working_url = format!("{}/fallback/index.m3u8", server.base_url);
    let page_url = "https://xhamster.com/videos/broken-primary-xhDJqTn";
    let primary_master = format!("{}/broken/master.m3u8", server.base_url);
    let fallback_master = format!("{}/fallback/master.m3u8", server.base_url);
    let mut sources =
        json!({"hls": {"h264": {"url": primary_master, "fallback": fallback_master}}});
    if has_mp4 {
        sources["standard"] = json!({"h264": [{
            "quality": "720p",
            "url": broken_url,
            "fallback": format!("{}/direct.mp4", server.base_url)
        }]});
    }
    let page_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {"idHashSlug": "xhDJqTn", "title": "Fallback Test"},
            "xplayerSettings": {"sources": sources}
        })
    );
    let primary_master_m3u8 =
        format!("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2000000,RESOLUTION=1280x720\n{broken_url}\n");
    let width = if height == 720 { 1280 } else { 854 };
    let fallback_master_m3u8 = format!(
        "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2000000,RESOLUTION={width}x{height}\n{working_url}\n"
    );

    let broken_url_c = broken_url.clone();
    let working_url_c = working_url.clone();
    let primary_master_c = primary_master.clone();
    let fallback_master_c = fallback_master.clone();
    let ctx = mock_task_context(move |req| {
        if req.url == page_url {
            raw_ok(req, page_html.clone())
        } else if req.url == primary_master_c {
            raw_ok(req, primary_master_m3u8.clone())
        } else if req.url == fallback_master_c {
            raw_ok(req, fallback_master_m3u8.clone())
        } else if req.url == broken_url_c {
            raw_ok(req, broken_body)
        } else if req.url == working_url_c {
            raw_ok(req, working_playlist)
        } else {
            RawHttpResponse {
                status_code: 404,
                text: String::new(),
                final_url: req.url.clone(),
                location: None,
                set_cookies: Vec::new(),
            }
        }
    });

    let dir = temp_dir("hls-fallback-out");
    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let logs_c = logs.clone();
    let mut opts = hls_options(
        &dir,
        "xhDJqTn",
        "Fallback Test",
        &broken_url,
        "720p",
        &ffmpeg,
    );
    opts.page_url = page_url.to_owned();
    opts.parse_ctx = Some(Arc::new(ctx));
    opts.max_attempts = 1;
    if let Some(allowed) = allowed_qualities {
        opts.preferred_qualities = Some(
            allowed
                .iter()
                .map(|quality| (*quality).to_owned())
                .collect(),
        );
    }
    opts.on_log = Some(Arc::new(move |_lvl, msg| {
        logs_c.lock().unwrap().push(msg.to_owned());
    }));

    let outcome = download_hls_to_mp4(opts).await;
    HlsRecoveryRun {
        outcome,
        working_url,
        hits: hits.lock().unwrap().clone(),
        logs: logs.lock().unwrap().clone(),
    }
}

async fn check_hls_recovery(broken_body: &'static str, height: u32, has_mp4: bool) {
    let run = run_hls_recovery_case(broken_body, height, has_mp4, None).await;
    let good_bytes = mp4_payload(0xaa);
    let HlsRecoveryRun {
        outcome,
        working_url,
        hits,
        logs,
    } = run;
    assert!(outcome.success, "error={}", outcome.error);
    assert_eq!(outcome.quality, format!("{height}p"));
    assert_eq!(outcome.download_url, working_url);
    assert_eq!(
        std::fs::read(outcome.local_path.unwrap()).unwrap(),
        good_bytes
    );
    assert!(
        hits.contains(&"/fallback/index.m3u8".to_owned()),
        "fallback HLS line should be downloaded after switching: {hits:?}"
    );
    assert!(
        logs.iter().any(|msg| msg.contains("已切换备用线路重试")),
        "expected fallback switch log"
    );
}

#[tokio::test]
async fn hls_invalid_playlist_switches_to_fallback_cdn_end_to_end() {
    check_hls_recovery(
        "720p.h264.mp4<html>\r\n720p.h264.mp4/head>\r\n<body></body>\r\n",
        720,
        false,
    )
    .await;
}

#[tokio::test]
async fn hls_recovery_tries_lower_variant_when_only_hls_source_left() {
    check_hls_recovery("<html>unavailable</html>", 480, false).await;
}

#[tokio::test]
async fn hls_recovery_can_still_use_lower_variant_with_mp4_present() {
    check_hls_recovery("<html>unavailable</html>", 480, true).await;
}

#[tokio::test]
async fn hls_recovery_tries_complete_vod_when_primary_is_truncated() {
    check_hls_recovery(
        "#EXTM3U\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:4,\nseg0.ts\n",
        720,
        false,
    )
    .await;
}

#[tokio::test]
async fn hls_recovery_keeps_locked_quality_when_only_lower_fallback_exists() {
    let run = run_hls_recovery_case("<html>unavailable</html>", 480, true, Some(&["720"])).await;
    let HlsRecoveryRun {
        outcome,
        hits,
        logs,
        ..
    } = run;
    assert!(!outcome.success);
    assert!(
        !outcome.retryable,
        "locked 720p failure must not be retryable"
    );
    assert_eq!(outcome.quality, "720p");
    assert!(
        outcome.error.contains("非 HLS"),
        "error should explain that 720p only yielded a non-HLS URL: {}",
        outcome.error
    );
    assert!(
        !hits.contains(&"/fallback/index.m3u8".to_owned()),
        "480p fallback must not be requested when 720p is locked: {hits:?}"
    );
    assert!(
        !logs.iter().any(|msg| msg.contains("已切换备用线路重试")),
        "locked 720p must not switch to the 480p line: {logs:?}"
    );
}

#[tokio::test]
async fn hls_recovery_allows_lower_variant_within_allowed_qualities() {
    let run =
        run_hls_recovery_case("<html>unavailable</html>", 480, true, Some(&["720", "480"])).await;
    let HlsRecoveryRun {
        outcome,
        working_url,
        hits,
        ..
    } = run;
    assert!(outcome.success, "error={}", outcome.error);
    assert_eq!(outcome.quality, "480p");
    assert_eq!(outcome.download_url, working_url);
    assert!(
        hits.contains(&"/fallback/index.m3u8".to_owned()),
        "allowed 480p fallback should be downloaded: {hits:?}"
    );
}

#[tokio::test]
async fn xhamster_probe_rejects_truncated_vod_and_live_lines() {
    let page_url = "https://xhamster.com/videos/probe-fixture-xhProbe1";
    let master_url = "https://cdn.example/probe/master.m3u8";
    let truncated_url = "https://cdn.example/probe/720p.m3u8";
    let live_url = "https://cdn.example/probe/480p.m3u8";
    let complete_url = "https://cdn.example/probe/360p.m3u8";
    let page_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {"idHashSlug": "xhProbe1", "title": "Probe Fixture"},
            "xplayerSettings": {"sources": {
                "hls": {"h264": {"url": master_url}}
            }}
        })
    );
    let master = format!(
        "#EXTM3U\n\
         #EXT-X-STREAM-INF:BANDWIDTH=3000000,RESOLUTION=1280x720\n{truncated_url}\n\
         #EXT-X-STREAM-INF:BANDWIDTH=1000000,RESOLUTION=854x480\n{live_url}\n\
         #EXT-X-STREAM-INF:BANDWIDTH=500000,RESOLUTION=640x360\n{complete_url}\n"
    );
    let ctx = mock_task_context(move |req| match req.url.as_str() {
        url if url == page_url => raw_ok(req, page_html.clone()),
        url if url == master_url => raw_ok(req, master.clone()),
        url if url == truncated_url => raw_ok(
            req,
            "#EXTM3U\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:4,\nseg.ts\n",
        ),
        url if url == live_url => raw_ok(req, "#EXTM3U\n#EXTINF:4,\nseg.ts\n"),
        url if url == complete_url => raw_ok(req, "#EXTM3U\n#EXTINF:4,\nseg.ts\n#EXT-X-ENDLIST\n"),
        _ => RawHttpResponse {
            status_code: 404,
            text: String::new(),
            final_url: req.url.clone(),
            location: None,
            set_cookies: Vec::new(),
        },
    });
    // A non-empty exclusion set turns on variant probing. The truncated VOD
    // and the live stream must be rejected so the complete 360p line wins.
    let detail = fetch_xhamster_video_detail(
        &ctx,
        page_url,
        &DetailFetchOptions::default()
            .excluded_hls_hosts(BTreeSet::from(["cdn.example".to_owned()])),
    )
    .await;
    assert_eq!(detail.video_format, "hls", "error={:?}", detail.error);
    assert_eq!(detail.quality, "360p");
    assert_eq!(detail.download_url.as_deref(), Some(complete_url));
}

#[tokio::test]
async fn hls_resume_spill_and_playlist_rejections() {
    let media_dir = temp_dir("hls2-media");
    let good_mp4 = media_dir.join("good.mp4");
    std::fs::write(&good_mp4, mp4_payload(0xdd)).unwrap();
    let bad_payload = media_dir.join("bad.bin");
    let ffmpeg_log = media_dir.join("ffmpeg.log");
    let ffmpeg = write_mock_ffmpeg(&media_dir, &good_mp4, &bad_payload, &ffmpeg_log);

    // Resume from a partial manifest + stream.part.
    let base_url = Arc::new(Mutex::new(String::new()));
    let hits = Arc::new(Mutex::new(Vec::new()));
    let hits_clone = hits.clone();
    let ts_playlist =
        "#EXTM3U\n#EXTINF:4,\nseg0.ts\n#EXTINF:4,\nseg1.ts\n#EXTINF:4,\nseg2.ts\n#EXT-X-ENDLIST\n";
    let server = spawn_handler(move |request| {
        let hits = hits_clone.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            hits.lock().unwrap().push(path.clone());
            if path.ends_with(".m3u8") {
                response(200, &[], ts_playlist.as_bytes().to_vec())
            } else {
                response(200, &[], vec![0x47u8; 188 * 3])
            }
        })
    })
    .await;
    let dir = temp_dir("hls-resume");
    std::fs::create_dir_all(dir.join("temp")).unwrap();
    let playlist_url = format!("{}/video/index.m3u8", server.base_url);
    *base_url.lock().unwrap() = server.base_url.clone();
    let base_name = phdl_backend::services::filename::video_filename_base("Resume", "xhResume");
    let hls_dir = dir.join("temp").join(format!("{base_name}.hls"));
    std::fs::create_dir_all(&hls_dir).unwrap();
    let seg0 = vec![0x47u8; 188 * 3];
    std::fs::write(hls_dir.join("stream.part"), &seg0).unwrap();
    let mut hasher = Sha256::new();
    hasher.update(playlist_resource(&playlist_url).as_bytes());
    hasher.update(b"\nmedia_sequence=0\ndiscontinuity_sequence=0\nkey_resource=");
    hasher.update(playlist_resource("").as_bytes());
    for index in 0..3 {
        let segment_url = format!("{}/video/seg{index}.ts", server.base_url);
        hasher.update(format!("\n{}\t4.0", playlist_resource(&segment_url)).as_bytes());
    }
    let playlist_id = hex::encode(hasher.finalize());
    let manifest = json!({
        "engine": "aiohttp",
        "version": 6,
        "viewkey": "xhResume",
        "quality": "720",
        "segment_count": 3,
        "playlist_id": playlist_id,
        "playlist_resource": playlist_resource(&playlist_url),
        "media_sequence": 0,
        "discontinuity_sequence": 0,
        "key_resource": "",
        "is_fmp4": false,
        "init_written": false,
        "completed_segments": 1,
        "stream_bytes": seg0.len(),
    });
    std::fs::write(
        hls_dir.join("manifest.json"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    let options = hls_options(&dir, "xhResume", "Resume", &playlist_url, "720p", &ffmpeg);
    let outcome = download_hls_to_mp4(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    let hits = hits.lock().unwrap();
    assert!(hits.contains(&"/video/index.m3u8".to_owned()));
    assert!(!hits.contains(&"/video/seg0.ts".to_owned()));
    assert!(hits.contains(&"/video/seg1.ts".to_owned()));
    assert!(hits.contains(&"/video/seg2.ts".to_owned()));

    // Tight memory budget spills every segment to disk.
    let spill_playlist = "#EXTM3U\n#EXTINF:2,\nseg0.ts\n#EXTINF:2,\nseg1.ts\n#EXT-X-ENDLIST\n";
    let spill_server = spawn_handler(move |request| {
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            if path.ends_with(".m3u8") {
                response(200, &[], spill_playlist.as_bytes().to_vec())
            } else {
                response(200, &[], vec![0x47u8; 256 * 1024 + 17])
            }
        })
    })
    .await;
    let dir_spill = temp_dir("hls-spill");
    let budget = HlsMemoryBudget::new(1024 * 1024, 4, 1);
    assert_eq!(budget.payload_limit(), 0);
    let mut options_spill = hls_options(
        &dir_spill,
        "xhSpill",
        "Spill",
        &format!("{}/video/index.m3u8", spill_server.base_url),
        "720p",
        &ffmpeg,
    );
    options_spill.memory_budget = Some(budget.clone());
    options_spill.spill_to_disk = true;
    options_spill.segment_concurrency = 2;
    let outcome_spill = download_hls_to_mp4(options_spill).await;
    assert!(outcome_spill.success, "error={}", outcome_spill.error);
    assert_eq!(budget.used_bytes(), 0);
    assert_eq!(budget.peak_bytes(), 0);
    let leftover: Vec<PathBuf> = std::fs::read_dir(dir_spill.join("temp"))
        .map(|entries| entries.flatten().map(|entry| entry.path()).collect())
        .unwrap_or_default();
    assert!(leftover.is_empty(), "leftover={leftover:?}");

    // Reject unsupported playlists without retrying.
    for (body, expected) in [
        (
            "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"key\"\n#EXTINF:4,\nseg.ts\n#EXT-X-ENDLIST\n",
            "加密",
        ),
        (
            "#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"Default\",DEFAULT=YES,URI=\"audio.m3u8\"\n#EXTINF:4,\nseg.ts\n#EXT-X-ENDLIST\n",
            "音视频分离",
        ),
        // No VOD/EVENT declaration and no ENDLIST: an unsupported live stream,
        // which stays non-retryable and never triggers a fallback switch.
        ("#EXTM3U\n#EXTINF:4,\nseg.ts\n", "结束标记"),
        // Declared VOD but truncated before ENDLIST: a corrupt on-demand
        // playlist. Without a parse context there is no line to switch to, so
        // the download still fails non-retryably with the distinct reason.
        (
            "#EXTM3U\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:4,\nseg.ts\n",
            "VOD/EVENT",
        ),
    ] {
        let hits_reject = Arc::new(Mutex::new(Vec::new()));
        let hits_reject_clone = hits_reject.clone();
        let body = body.to_owned();
        let reject_server = spawn_handler(move |request| {
            let hits = hits_reject_clone.clone();
            let body = body.clone();
            Box::pin(async move {
                hits.lock().unwrap().push(request.uri().path().to_owned());
                response(200, &[], body.into_bytes())
            })
        })
        .await;
        let dir_reject = temp_dir("hls-reject");
        let mut options_reject = hls_options(
            &dir_reject,
            "xhReject",
            "Reject",
            &format!("{}/video/index.m3u8", reject_server.base_url),
            "720p",
            &ffmpeg,
        );
        options_reject.max_attempts = 3;
        options_reject.retry_delay_base = 0.0;
        let outcome_reject = download_hls_to_mp4(options_reject).await;
        assert!(!outcome_reject.success);
        assert!(!outcome_reject.retryable);
        assert!(
            outcome_reject.error.contains(expected),
            "error={} expected={expected}",
            outcome_reject.error
        );
        assert_eq!(hits_reject.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn hls_corrupt_stream_quarantine_and_retry() {
    let media_dir = temp_dir("hls-corrupt-media");
    let good_mp4 = media_dir.join("good.mp4");
    let good_bytes = mp4_payload(0xee);
    std::fs::write(&good_mp4, &good_bytes).unwrap();
    let bad_bytes = vec![b'x'; 4096];
    let bad_payload = media_dir.join("bad.bin");
    std::fs::write(&bad_payload, &bad_bytes).unwrap();
    let ffmpeg_log = media_dir.join("ffmpeg.log");
    let ffmpeg = write_mock_ffmpeg(&media_dir, &good_mp4, &bad_payload, &ffmpeg_log);
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = hits.clone();
    let bad_clone = bad_bytes.clone();
    let server = spawn_handler(move |request| {
        let hits = hits_clone.clone();
        let bad = bad_clone.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            if path.ends_with(".m3u8") {
                return response(
                    200,
                    &[],
                    b"#EXTM3U\n#EXTINF:4,\nseg.ts\n#EXT-X-ENDLIST\n".to_vec(),
                );
            }
            let index = hits.fetch_add(1, Ordering::SeqCst);
            if index == 0 {
                response(200, &[], bad)
            } else {
                response(200, &[], vec![0x47u8; 188 * 3])
            }
        })
    })
    .await;
    let dir = temp_dir("hls-corrupt");
    let mut options = hls_options(
        &dir,
        "xhBad1",
        "Bad",
        &format!("{}/video/index.m3u8", server.base_url),
        "720p",
        &ffmpeg,
    );
    options.max_attempts = 3;
    options.retry_delay_base = 0.0;
    let outcome = download_hls_to_mp4(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    assert_eq!(
        std::fs::read(outcome.local_path.unwrap()).unwrap(),
        good_bytes
    );
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    let hls_dir = dir.join("temp").join(format!(
        "{}.hls",
        phdl_backend::services::filename::video_filename_base("Bad", "xhBad1")
    ));
    assert!(!hls_dir.exists());

    // Second corrupt failure becomes non-retryable and cleans the quarantined dir.
    let bad_server = spawn_handler(move |request| {
        let bad = bad_bytes.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            if path.ends_with(".m3u8") {
                response(
                    200,
                    &[],
                    b"#EXTM3U\n#EXTINF:4,\nseg.ts\n#EXT-X-ENDLIST\n".to_vec(),
                )
            } else {
                response(200, &[], bad.clone())
            }
        })
    })
    .await;
    let dir2 = temp_dir("hls-corrupt2");
    let mut options2 = hls_options(
        &dir2,
        "xhBad2",
        "BadTwo",
        &format!("{}/video/index.m3u8", bad_server.base_url),
        "720p",
        &ffmpeg,
    );
    options2.max_attempts = 3;
    options2.retry_delay_base = 0.0;
    let outcome2 = download_hls_to_mp4(options2).await;
    assert!(!outcome2.success);
    assert!(!outcome2.retryable);
    assert!(outcome2.temp_path.is_none());
    assert_eq!(outcome2.file_size, 0);
    let hls_dir2 = dir2.join("temp").join(format!(
        "{}.hls",
        phdl_backend::services::filename::video_filename_base("BadTwo", "xhBad2")
    ));
    assert!(!hls_dir2.exists());
    assert_eq!(media_dir_size(&hls_dir2), 0);
    assert!(read_hls_manifest(&hls_dir2).is_none());
    let quarantine_dir = temp_dir("hls-quarantine-size");
    std::fs::write(quarantine_dir.join("invalid-stream.mp4"), b"corrupt-data").unwrap();
    assert_eq!(media_dir_size(&quarantine_dir), 0);
}

#[tokio::test]
async fn mp4_coalesced_small_chunks_and_midstream_resume() {
    let media = Arc::new(large_mp4(1_300_000));
    let media_for_full = media.clone();
    let full_server = spawn_handler(move |_request| {
        let media = media_for_full.clone();
        Box::pin(async move {
            let chunks: Vec<Result<Vec<u8>, std::io::Error>> = media
                .chunks(16 * 1024)
                .map(|chunk| Ok(chunk.to_vec()))
                .collect();
            let mut resp = Response::new(Body::from_stream(futures_util::stream::iter(chunks)));
            *resp.status_mut() = StatusCode::OK;
            resp.headers_mut().insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&media.len().to_string()).unwrap(),
            );
            resp.headers_mut()
                .insert(header::ETAG, HeaderValue::from_static("\"coalesce-v1\""));
            resp
        })
    })
    .await;

    let dir = temp_dir("dl-coalesce-full");
    let url = format!("{}/video.mp4", full_server.base_url);
    let progress_events = Arc::new(Mutex::new(Vec::<u64>::new()));
    let progress_clone = progress_events.clone();
    let mut options = mp4_options(&dir, "vkcoal1", "CoalesceFull", &url, "1080p");
    options.range_connections = 1;
    options.on_progress = Some(Arc::new(move |downloaded, _total, _speed| {
        progress_clone.lock().unwrap().push(downloaded);
    }));
    let outcome = download_mp4_with_resume(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    assert_eq!(
        std::fs::read(outcome.local_path.unwrap()).unwrap(),
        media.as_slice()
    );
    let events = progress_events.lock().unwrap();
    assert_eq!(events.last().copied(), Some(media.len() as u64));

    // Mid-stream disconnect after 20 * 16 KiB (320 KiB < 512 KiB coalescing threshold)
    // must flush the buffered bytes to disk so retry resumes from exact byte 327680.
    let drop_after = 20usize * 16 * 1024;
    let media_for_resume = media.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen_ranges = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
    let attempts_clone = attempts.clone();
    let seen_ranges_clone = seen_ranges.clone();
    let resume_server = spawn_handler(move |request| {
        let media = media_for_resume.clone();
        let attempts = attempts_clone.clone();
        let seen_ranges = seen_ranges_clone.clone();
        Box::pin(async move {
            let range = header_value(&request, "range");
            seen_ranges.lock().unwrap().push(range.clone());
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                let prefix = media[..drop_after].to_vec();
                let stream = futures_util::stream::unfold(0usize, move |offset| {
                    let prefix = prefix.clone();
                    async move {
                        if offset < prefix.len() {
                            let end = (offset + 16 * 1024).min(prefix.len());
                            Some((
                                Ok::<Vec<u8>, std::io::Error>(prefix[offset..end].to_vec()),
                                end,
                            ))
                        } else if offset == prefix.len() {
                            // Let hyper flush all prior 16 KiB frames onto the socket before resetting.
                            tokio::time::sleep(Duration::from_millis(25)).await;
                            Some((
                                Err(std::io::Error::new(
                                    std::io::ErrorKind::ConnectionReset,
                                    "simulated mid-stream disconnect",
                                )),
                                offset + 1,
                            ))
                        } else {
                            None
                        }
                    }
                });
                let mut resp = Response::new(Body::from_stream(stream));
                *resp.status_mut() = StatusCode::OK;
                resp.headers_mut().insert(
                    header::CONTENT_LENGTH,
                    HeaderValue::from_str(&media.len().to_string()).unwrap(),
                );
                resp.headers_mut()
                    .insert(header::ETAG, HeaderValue::from_static("\"resume-v1\""));
                return resp;
            }
            let (start, end) =
                parse_range_bounds(range.as_deref().unwrap_or("bytes=0-"), media.len());
            let chunks: Vec<Result<Vec<u8>, std::io::Error>> = media[start..end]
                .chunks(16 * 1024)
                .map(|chunk| Ok(chunk.to_vec()))
                .collect();
            let mut resp = Response::new(Body::from_stream(futures_util::stream::iter(chunks)));
            *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
            resp.headers_mut().insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes {start}-{}/{}", end - 1, media.len()))
                    .unwrap(),
            );
            resp.headers_mut().insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&(end - start).to_string()).unwrap(),
            );
            resp.headers_mut()
                .insert(header::ETAG, HeaderValue::from_static("\"resume-v1\""));
            resp
        })
    })
    .await;

    let dir2 = temp_dir("dl-coalesce-resume");
    let url2 = format!("{}/video.mp4", resume_server.base_url);
    let mut options2 = mp4_options(&dir2, "vkcoal2", "CoalesceResume", &url2, "1080p");
    options2.range_connections = 1;
    options2.max_attempts = 2;
    options2.retry_delay_base = 0.0;
    let outcome2 = download_mp4_with_resume(options2).await;
    assert!(outcome2.success, "error={}", outcome2.error);
    assert_eq!(
        std::fs::read(outcome2.local_path.unwrap()).unwrap(),
        media.as_slice()
    );
    let ranges = seen_ranges.lock().unwrap();
    assert_eq!(ranges.len(), 2);
    assert_eq!(ranges[0], None);
    assert_eq!(ranges[1].as_deref(), Some("bytes=327680-"));
}

#[tokio::test]
async fn hls_spill_coalesced_small_chunks_preserves_exact_bytes() {
    let media_dir = temp_dir("hls-spill-coalesce-media");
    let good_mp4 = media_dir.join("good.mp4");
    let good_bytes = mp4_payload(0xef);
    std::fs::write(&good_mp4, &good_bytes).unwrap();
    let captured_stream = media_dir.join("captured-stream.bin");
    let script_path = media_dir.join("mock-ffmpeg-capture.sh");
    let script = format!(
        r#"#!/bin/sh
input=""
out=""
prev=""
for arg in "$@"; do
  if [ "$prev" = "-i" ]; then
    input="$arg"
  fi
  prev="$arg"
  out="$arg"
done
cp "$input" "{captured}"
cp "{good}" "$out"
exit 0
"#,
        captured = captured_stream.display(),
        good = good_mp4.display(),
    );
    std::fs::write(&script_path, script).unwrap();
    let mut permissions = std::fs::metadata(&script_path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script_path, permissions).unwrap();

    // Two >256 KiB TS segments with deterministic non-repeating bytes, streamed in 16 KiB frames.
    let seg_len = 300 * 1024 + 37;
    let mut seg0 = vec![0u8; seg_len];
    let mut seg1 = vec![0u8; seg_len];
    for (idx, byte) in seg0.iter_mut().enumerate() {
        *byte = if idx.is_multiple_of(188) {
            0x47
        } else {
            ((idx * 7 + 3) % 251) as u8
        };
    }
    for (idx, byte) in seg1.iter_mut().enumerate() {
        *byte = if idx.is_multiple_of(188) {
            0x47
        } else {
            ((idx * 13 + 11) % 251) as u8
        };
    }
    let expected_stream: Vec<u8> = [seg0.as_slice(), seg1.as_slice()].concat();
    let seg0_arc = Arc::new(seg0);
    let seg1_arc = Arc::new(seg1);
    let playlist = "#EXTM3U\n#EXTINF:2,\nseg0.ts\n#EXTINF:2,\nseg1.ts\n#EXT-X-ENDLIST\n";
    let server = spawn_handler(move |request| {
        let seg0 = seg0_arc.clone();
        let seg1 = seg1_arc.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            if path.ends_with(".m3u8") {
                return response(200, &[], playlist.as_bytes().to_vec());
            }
            let payload = if path.ends_with("seg0.ts") {
                seg0
            } else {
                seg1
            };
            let chunks: Vec<Result<Vec<u8>, std::io::Error>> = payload
                .chunks(16 * 1024)
                .map(|chunk| Ok(chunk.to_vec()))
                .collect();
            let mut resp = Response::new(Body::from_stream(futures_util::stream::iter(chunks)));
            *resp.status_mut() = StatusCode::OK;
            resp.headers_mut().insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_str(&payload.len().to_string()).unwrap(),
            );
            resp
        })
    })
    .await;

    let dir = temp_dir("hls-spill-coalesce");
    let budget = HlsMemoryBudget::new(1024 * 1024, 4, 1);
    assert_eq!(budget.payload_limit(), 0);
    let mut options = hls_options(
        &dir,
        "xhSpillCoal",
        "SpillCoalesce",
        &format!("{}/video/index.m3u8", server.base_url),
        "720p",
        &script_path,
    );
    options.memory_budget = Some(budget.clone());
    options.spill_to_disk = true;
    options.segment_concurrency = 2;
    let outcome = download_hls_to_mp4(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    assert_eq!(budget.used_bytes(), 0);
    assert_eq!(std::fs::read(&captured_stream).unwrap(), expected_stream);
}

// ---------------------------------------------------------------------------
// 4. Uploader
// ---------------------------------------------------------------------------

fn write_mock_rclone(root: &Path) -> PathBuf {
    let script_path = root.join("mock-rclone.sh");
    let state = root.join("rclone-state");
    let store = state.join("remote");
    std::fs::create_dir_all(&store).unwrap();
    let script = format!(
        r#"#!/bin/sh
STATE="{state}"
STORE="{store}"
LOG="{log}"
printf '%s\n' "$*" >> "$LOG"
action="$1"
skip_copy=""
for arg in "$@"; do
  if [ "$arg" = "--skip-copy-marker-placeholder" ]; then skip_copy=1; fi
done
if [ "$action" = "version" ]; then
  echo "rclone v1.69.0-mock"
  exit 0
fi
if [ "$action" = "listremotes" ]; then
  printf 'pikpak: pikpak\ngdrive: drive\ngd1: drive\ngd2: drive\ngd3: drive\n'
  exit 0
fi
if [ "$action" = "config" ]; then
  echo "chunk_size = 8Mi"
  exit 0
fi
if [ "$action" = "mkdir" ]; then
  exit 0
fi
if [ "$action" = "lsd" ]; then
  target="$2"
  if [ "$target" = "gd2:Pornhub" ]; then
    echo "directory not found" >&2
    exit 3
  fi
  if [ "$target" = "gd3:Pornhub" ]; then
    echo "invalid_grant: token expired" >&2
    exit 1
  fi
  exit 0
fi
if [ "$action" = "copy" ]; then
  if [ -f "$STATE/drive_limit" ]; then
    printf '{{"level":"error","msg":"Failed to copy","error":"googleapi: Error 403: User rate limit exceeded., userRateLimitExceeded"}}\n' >&2
    echo "Fatal error received - not attempting retries" >&2
    exit 7
  fi
  if [ -f "$STATE/skip_copy" ]; then
    exit 0
  fi
  root="$2"
  remote_dir="$3"
  list=""
  prev=""
  for arg in "$@"; do
    if [ "$prev" = "--files-from-raw" ]; then list="$arg"; fi
    prev="$arg"
  done
  store_rel="${{remote_dir#*:}}"
  while IFS= read -r rel; do
    [ -z "$rel" ] && continue
    src="$root/$rel"
    if [ -f "$src" ]; then
      dest="$STORE/$store_rel/$rel"
      mkdir -p "$(dirname "$dest")"
      cp "$src" "$dest"
      size=$(stat -c%s "$src")
      half=$((size / 2))
      printf '{{"level":"notice","stats":{{"speed":200000,"transferring":[{{"name":"%s","bytes":%d,"size":%d,"speed":200000}}]}}}}\n' "$rel" "$half" "$size" >&2
      printf '{{"level":"info","msg":"Copied (new)","object":"%s","size":%d}}\n' "$rel" "$size" >&2
    fi
  done < "$list"
  exit 0
fi
if [ "$action" = "copyto" ]; then
  if [ -f "$STATE/drive_limit" ]; then
    printf '{{"level":"error","msg":"Failed to copyto","error":"googleapi: Error 403: User rate limit exceeded., userRateLimitExceeded"}}\n' >&2
    exit 7
  fi
  src="$2"
  dest_arg="$3"
  store_rel="${{dest_arg#*:}}"
  dest="$STORE/$store_rel"
  mkdir -p "$(dirname "$dest")"
  cp "$src" "$dest"
  size=$(stat -c%s "$src")
  base=$(basename "$dest_arg")
  half=$((size / 2))
  printf '{{"level":"notice","stats":{{"speed":200000,"transferring":[{{"name":"%s","bytes":%d,"size":%d,"speed":200000}}]}}}}\n' "$base" "$half" "$size" >&2
  printf '{{"level":"info","msg":"Copied (new)","object":"%s","size":%d}}\n' "$base" "$size" >&2
  exit 0
fi
if [ "$action" = "lsjson" ]; then
  target=""
  for arg in "$@"; do
    case "$arg" in
      *:*) target="$arg" ;;
    esac
  done
  store_rel="${{target#*:}}"
  file="$STORE/$store_rel"
  if [ -f "$file" ]; then
    size=$(stat -c%s "$file")
    md5=$(md5sum "$file" | awk '{{print $1}}')
    printf '{{"Size":%d,"IsDir":false,"Hashes":{{"md5":"%s"}}}}\n' "$size" "$md5"
    exit 0
  fi
  echo "object not found" >&2
  exit 3
fi
if [ "$action" = "cat" ]; then
  target="$2"
  store_rel="${{target#*:}}"
  file="$STORE/$store_rel"
  if [ -f "$file" ]; then cat "$file"; exit 0; fi
  exit 1
fi
exit 0
"#,
        state = state.display(),
        store = store.display(),
        log = state.join("commands.log").display()
    );
    std::fs::write(&script_path, script).unwrap();
    let mut permissions = std::fs::metadata(&script_path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&script_path, permissions).unwrap();
    script_path
}

fn rclone_state(root: &Path) -> PathBuf {
    root.join("rclone-state")
}

fn upload_settings(remote: &str, script: &Path) -> RuntimeSettings {
    RuntimeSettings {
        rclone_remote: remote.to_owned(),
        rclone_remote_base_dir: "Pornhub".to_owned(),
        rclone_bin: script.to_string_lossy().into_owned(),
        min_file_size_bytes: 64,
        rclone_checksum_mode: "auto".to_owned(),
        ..RuntimeSettings::default()
    }
}

#[tokio::test]
async fn uploader_remotes_test_and_remote_type() {
    let root = temp_dir("ul-remotes");
    let script = write_mock_rclone(&root);
    let settings = upload_settings("gd1", &script);
    let remotes = list_rclone_remotes(&settings, None).await;
    assert!(remotes.contains(&RcloneRemote {
        name: "gd1".to_owned(),
        remote_type: "drive".to_owned()
    }));
    assert_eq!(
        detect_remote_type(&settings, None).await.as_deref(),
        Some("drive")
    );

    let mut with_backup = settings.clone();
    with_backup.rclone_backup_remotes = "gd2".to_owned();
    let (ok, message, results) = test_rclone_remotes(&with_backup).await;
    assert!(ok, "message={message}");
    assert!(message.contains("全部 2 个远端可用"), "message={message}");
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|item| item.ok));
    assert!(results[1].message.contains("首次上传时自动创建"));

    let mut with_failing = settings.clone();
    with_failing.rclone_backup_remotes = "gd2, gd3".to_owned();
    let (ok, message, results) = test_rclone_remotes(&with_failing).await;
    assert!(!ok);
    assert!(message.contains("可用 2/3"), "message={message}");
    let statuses: Vec<bool> = results.iter().map(|item| item.ok).collect();
    assert_eq!(statuses, vec![true, true, false]);
    assert!(results[2].message.contains("invalid_grant"));
}

#[tokio::test]
async fn uploader_batch_same_name_renamed_stats_and_inline_verify() {
    let root = temp_dir("ul-batch");
    let script = write_mock_rclone(&root);
    let state = rclone_state(&root);

    // pikpak: same-name copy + renamed copyto, JSON stats, MD5 lsjson verification.
    let downloads = root.join("downloads");
    std::fs::create_dir_all(&downloads).unwrap();
    let file1 = downloads.join("Same [vk1].mp4");
    let file2 = downloads.join("Rename [vk2].mp4");
    let payload = mp4_payload(0xaa);
    std::fs::write(&file1, &payload).unwrap();
    std::fs::write(&file2, &payload).unwrap();
    let settings = upload_settings("pikpak", &script);
    let progress = Arc::new(Mutex::new(Vec::new()));
    let progress_clone = progress.clone();
    let options = UploadBatchOptions {
        on_progress: Some(Arc::new(move |vk, sent, total, speed, phase| {
            progress_clone.lock().unwrap().push((
                vk.to_owned(),
                sent,
                total,
                speed,
                phase.to_owned(),
            ));
        })),
        remote_names_by_viewkey: Some(HashMap::from([(
            "vk2".to_owned(),
            "Custom [vk2].mp4".to_owned(),
        )])),
        ..UploadBatchOptions::default()
    };
    let result = upload_file_batch(
        &downloads,
        "alice",
        &[
            ("vk1".to_owned(), file1.clone()),
            ("vk2".to_owned(), file2.clone()),
        ],
        &settings,
        None,
        &options,
    )
    .await;
    assert!(result.error.is_empty(), "error={}", result.error);
    assert_eq!(result.uploaded_viewkeys, vec!["vk1", "vk2"]);
    assert!(result.failed_viewkeys.is_empty());
    assert_eq!(result.remote_dir, "pikpak:Pornhub/alice");
    assert_eq!(
        result.remote_paths.get("vk2").map(String::as_str),
        Some("pikpak:Pornhub/alice/Custom [vk2].mp4")
    );
    let commands = std::fs::read_to_string(state.join("commands.log")).unwrap();
    assert!(commands.lines().any(|line| line.contains("copy ")));
    assert!(commands.lines().any(|line| line.contains("copyto ")));
    assert!(commands.lines().any(|line| line.contains("lsjson")));
    assert!(
        commands
            .lines()
            .any(|line| line.contains("--files-from-raw"))
    );
    let events = progress.lock().unwrap();
    assert!(events.iter().any(|(vk, sent, total, speed, phase)| {
        vk == "vk1" && *phase == "uploading" && *sent > 0 && *sent <= *total && *speed > 0.0
    }));
    assert!(events.iter().any(|(vk, sent, total, _, phase)| {
        vk == "vk1" && phase == "uploading" && sent == total
    }));
    assert!(
        events
            .iter()
            .any(|(vk, _, _, _, phase)| vk == "vk1" && phase == "verifying")
    );
    assert!(
        events
            .iter()
            .any(|(vk, _, _, _, phase)| vk == "vk2" && phase == "uploading")
    );

    // Drive inline checksum fast path skips lsjson for a confirmed copy.
    let drive_dir = root.join("drive-downloads");
    std::fs::create_dir_all(&drive_dir).unwrap();
    let inline_file = drive_dir.join("Inline [vk3].mp4");
    std::fs::write(&inline_file, &payload).unwrap();
    let drive_settings = upload_settings("gdrive", &script);
    let _ = std::fs::remove_file(state.join("commands.log"));
    let result_inline = upload_file_batch(
        &drive_dir,
        "alice",
        &[("vk3".to_owned(), inline_file.clone())],
        &drive_settings,
        None,
        &UploadBatchOptions::default(),
    )
    .await;
    assert!(
        result_inline.error.is_empty(),
        "error={}",
        result_inline.error
    );
    assert_eq!(result_inline.uploaded_viewkeys, vec!["vk3"]);
    let commands = std::fs::read_to_string(state.join("commands.log")).unwrap();
    assert!(
        !commands.lines().any(|line| line.contains("lsjson")),
        "commands={commands}"
    );

    // Drive hash mismatch forces copyto --ignore-times after lsjson.
    let mismatch_dir = root.join("drive-mismatch");
    std::fs::create_dir_all(&mismatch_dir).unwrap();
    let mismatch_file = mismatch_dir.join("Mismatch [vk4].mp4");
    std::fs::write(&mismatch_file, mp4_payload(0xaa)).unwrap();
    let remote_existing = state
        .join("remote")
        .join("Pornhub")
        .join("alice")
        .join("Mismatch [vk4].mp4");
    std::fs::create_dir_all(remote_existing.parent().unwrap()).unwrap();
    std::fs::write(&remote_existing, mp4_payload(0xbb)).unwrap();
    std::fs::write(state.join("skip_copy"), "1").unwrap();
    let _ = std::fs::remove_file(state.join("commands.log"));
    let result_mismatch = upload_file_batch(
        &mismatch_dir,
        "alice",
        &[("vk4".to_owned(), mismatch_file.clone())],
        &drive_settings,
        None,
        &UploadBatchOptions::default(),
    )
    .await;
    let _ = std::fs::remove_file(state.join("skip_copy"));
    assert!(
        result_mismatch.error.is_empty(),
        "error={}",
        result_mismatch.error
    );
    assert_eq!(result_mismatch.uploaded_viewkeys, vec!["vk4"]);
    let commands = std::fs::read_to_string(state.join("commands.log")).unwrap();
    assert!(
        commands
            .lines()
            .any(|line| line.contains("copyto") && line.contains("--ignore-times")),
        "commands={commands}"
    );
    assert!(commands.lines().any(|line| line.contains("lsjson")));
}

#[tokio::test]
async fn uploader_skips_renamed_entries_on_fatal_drive_limit() {
    let root = temp_dir("ul-limit");
    let script = write_mock_rclone(&root);
    let state = rclone_state(&root);
    let downloads = root.join("downloads");
    std::fs::create_dir_all(&downloads).unwrap();
    let f1 = downloads.join("Same [vkA].mp4");
    let f2 = downloads.join("Rename [vkB].mp4");
    let payload = mp4_payload(0xab);
    std::fs::write(&f1, &payload).unwrap();
    std::fs::write(&f2, &payload).unwrap();
    std::fs::write(state.join("drive_limit"), "1").unwrap();
    let settings = upload_settings("gdrive", &script);
    let options = UploadBatchOptions {
        remote_names_by_viewkey: Some(HashMap::from([(
            "vkB".to_owned(),
            "Renamed [vkB].mp4".to_owned(),
        )])),
        ..UploadBatchOptions::default()
    };
    let result = upload_file_batch(
        &downloads,
        "alice",
        &[
            ("vkA".to_owned(), f1.clone()),
            ("vkB".to_owned(), f2.clone()),
        ],
        &settings,
        None,
        &options,
    )
    .await;
    assert!(result.uploaded_viewkeys.is_empty());
    assert_eq!(result.failed_viewkeys.len(), 2);
    assert!(result.error.contains("750GB"), "error={}", result.error);
    assert_eq!(result.fatal_limit_error, result.error);
    assert_eq!(
        classify_rclone_limit_kind(&result.fatal_limit_error),
        "upload_limit"
    );
    let commands = std::fs::read_to_string(state.join("commands.log")).unwrap();
    assert!(!commands.lines().any(|line| line.contains("copyto")));
    assert!(f1.exists() && f2.exists());
    let (transient, fatal) = summarize_rclone_error(
        &[
            "googleapi: Error 403: User rate limit exceeded., userRateLimitExceeded".to_owned(),
            "Fatal error received - not attempting retries".to_owned(),
        ],
        7,
        Some("drive"),
        "copyto",
    );
    assert!(transient.contains("750GB"));
    assert_eq!(fatal, transient);
    let (summary, fatal_none) = summarize_rclone_error(
        &[
            "Failed to copyto: connection reset by peer".to_owned(),
            "Fatal error received - not attempting retries".to_owned(),
        ],
        1,
        Some("drive"),
        "copyto",
    );
    assert!(summary.contains("connection reset by peer"));
    assert!(fatal_none.is_empty());
}

#[tokio::test]
async fn uploader_budget_fifo_fairness_and_concurrency_cap() {
    let budget = UploadBudget::new(2, 128);
    let guard1 = budget.reserve(1, 32, None, None).await.expect("guard1");
    assert_eq!(guard1.granted(), 1);
    let guard2 = budget.reserve(1, 32, None, None).await.expect("guard2");
    assert_eq!(guard2.granted(), 1);

    let wait_a = Arc::new(AtomicBool::new(false));
    let wait_a_clone = wait_a.clone();
    let budget_a = budget.clone();
    let task_a = tokio::spawn(async move {
        budget_a
            .reserve(
                1,
                32,
                None,
                Some(Box::new(move || {
                    wait_a_clone.store(true, Ordering::SeqCst);
                })),
            )
            .await
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while !wait_a.load(Ordering::SeqCst) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(wait_a.load(Ordering::SeqCst));
    let wait_b = Arc::new(AtomicBool::new(false));
    let wait_b_clone = wait_b.clone();
    let budget_b = budget.clone();
    let task_b = tokio::spawn(async move {
        budget_b
            .reserve(
                1,
                32,
                None,
                Some(Box::new(move || {
                    wait_b_clone.store(true, Ordering::SeqCst);
                })),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(wait_b.load(Ordering::SeqCst));
    drop(guard2);
    let guard_a = tokio::time::timeout(Duration::from_secs(2), task_a)
        .await
        .expect("task_a")
        .expect("join")
        .expect("guard_a");
    assert_eq!(guard_a.granted(), 1);
    assert!(!task_b.is_finished(), "FIFO should grant A before B");
    drop(guard1);
    let guard_b = tokio::time::timeout(Duration::from_secs(2), task_b)
        .await
        .expect("task_b")
        .expect("join")
        .expect("guard_b");
    assert_eq!(guard_b.granted(), 1);
    drop(guard_b);
    drop(guard_a);

    let budget_cap = UploadBudget::new(2, 1024);
    let held = budget_cap.reserve(2, 32, None, None).await.expect("held");
    let cancel = CancelFlag::new();
    let cancel_clone = cancel.clone();
    let waiting_budget = budget_cap.clone();
    let waiting = tokio::spawn(async move {
        waiting_budget
            .reserve(2, 32, Some(cancel_clone), None)
            .await
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(!waiting.is_finished());
    cancel.cancel();
    let cancelled = tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .expect("cancel wait")
        .expect("join");
    assert_eq!(cancelled.err(), Some(UploadBudgetError::Cancelled));
    drop(held);
    let _ = (
        build_remote_dir(
            &upload_settings("gd1", Path::new("rclone")),
            "alice",
            "pornhub",
        )
        .unwrap(),
        build_rclone_copy_opts(
            &upload_settings("gd1", Path::new("rclone")),
            Some("drive"),
            false,
            false,
        ),
    );
    let mut settings_s3 = upload_settings("fixture", Path::new("rclone"));
    settings_s3.rclone_extra_flags = "--s3-chunk-size 32Mi --transfers=6".to_owned();
    let opts = build_rclone_copy_opts(&settings_s3, Some("s3"), false, false);
    let mut cmd = vec![
        "rclone".to_owned(),
        "copy".to_owned(),
        "source".to_owned(),
        "fixture:dest".to_owned(),
    ];
    cmd.extend(opts);
    let mib = 1024 * 1024u64;
    let request = copy_budget_request(&cmd, Some("s3"), &HashMap::new(), 10, 100 * mib, 256 * mib);
    assert_eq!(request.0, 6);
    let _ = resolve_upload_buffer_budget(Some("16"), Some(4 * 1024 * mib));
}

#[tokio::test]
async fn uploader_http_endpoints_and_cooldown_hook() {
    let root = temp_dir("ul-api");
    let script = write_mock_rclone(&root);
    let data_dir = root.join("data");
    let env = EnvSettings {
        data_dir,
        admin_password: PASSWORD.to_owned(),
        secret_key: "s".repeat(48),
        host: "127.0.0.1".to_owned(),
        port: 0,
        rclone_bin: script.to_string_lossy().into_owned(),
        ..EnvSettings::default()
    };
    env.ensure_dirs().expect("dirs");
    let db = Database::new(env.db_path());
    db.connect().await.expect("connect");
    let repo = Repository::with_rclone_bin(db.clone(), &env.rclone_bin);
    let _ = repo.get_settings().await.expect("warm");
    let generation = repo.get_auth_generation().await.expect("gen");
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
    let cleared: Arc<Mutex<Vec<Option<Vec<String>>>>> = Arc::new(Mutex::new(Vec::new()));
    let cleared_clone = cleared.clone();
    state.set_clear_remote_cooldowns_hook(Arc::new(move |remotes| {
        cleared_clone
            .lock()
            .unwrap()
            .push(remotes.map(|items| items.to_vec()));
    }));
    let app = build_router(state);

    let login_request = Request::builder()
        .method("POST")
        .uri("/api/auth/login")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"password": PASSWORD}).to_string()))
        .unwrap();
    let login_response = app.clone().oneshot(login_request).await.unwrap();
    assert_eq!(login_response.status(), StatusCode::OK);
    let cookie = login_response
        .headers()
        .get(header::SET_COOKIE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(str::to_owned)
        .expect("session cookie");

    let remotes_request = Request::builder()
        .method("GET")
        .uri("/api/settings/rclone/remotes")
        .header(header::COOKIE, cookie.clone())
        .body(Body::empty())
        .unwrap();
    let remotes_response = app.clone().oneshot(remotes_request).await.unwrap();
    assert_eq!(remotes_response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(remotes_response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert!(payload["remotes"].as_array().is_some_and(|items| {
        items
            .iter()
            .any(|item| item["name"] == json!("pikpak") && item["type"] == json!("pikpak"))
    }));

    let test_request = Request::builder()
        .method("POST")
        .uri("/api/settings/rclone/test")
        .header(header::COOKIE, cookie.clone())
        .body(Body::empty())
        .unwrap();
    let test_response = app.clone().oneshot(test_request).await.unwrap();
    assert_eq!(test_response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(test_response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["ok"], json!(true));
    assert_eq!(payload["results"][0]["remote"], json!("pikpak"));
    assert_eq!(payload["results"][0]["ok"], json!(true));
    assert_eq!(
        cleared.lock().unwrap().last().cloned(),
        Some(Some(vec!["pikpak".to_owned()]))
    );

    let update_request = Request::builder()
        .method("PUT")
        .uri("/api/settings")
        .header(header::COOKIE, cookie.clone())
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"rclone_remote": "gdrive"}).to_string()))
        .unwrap();
    let update_response = app.clone().oneshot(update_request).await.unwrap();
    assert_eq!(update_response.status(), StatusCode::OK);
    assert_eq!(cleared.lock().unwrap().last().cloned(), Some(None));
}

// ---------------------------------------------------------------------------
// 5. Disk scheduler & update scheduler
// ---------------------------------------------------------------------------

fn scheduler_with_free(
    dir: &Path,
    free: Arc<AtomicU64>,
    keep_free_bytes: u64,
    max_downloads: i64,
    max_uploads: i64,
    min_free_disk_gb: f64,
) -> AdaptiveDiskScheduler {
    let budget = DownloadDiskBudget::with_disk_usage_fn(
        dir,
        keep_free_bytes,
        Arc::new(move |_path| (free.load(Ordering::SeqCst), 0)),
    );
    AdaptiveDiskScheduler::new(
        dir,
        budget,
        AdaptiveDiskSchedulerOptions {
            max_downloads,
            max_uploads,
            min_free_disk_gb,
            max_pending_upload_files: 20,
            telemetry_ttl: 0.0,
        },
    )
}

#[tokio::test]
async fn disk_scheduler_waterlines_hysteresis_and_live_probe() {
    let dir = temp_dir("sched-water");
    let gib = 1024.0 * 1024.0 * 1024.0;
    let free = Arc::new(AtomicU64::new((11.0 * gib) as u64));
    let scheduler = scheduler_with_free(&dir, free.clone(), 2 * 1024 * 1024 * 1024, 8, 2, 2.0);
    let (level, allowed, _, _) = scheduler.compute_waterline(None);
    assert_eq!((level.as_str(), allowed), ("green", 8));
    free.store((9.9 * gib) as u64, Ordering::SeqCst);
    let (level, allowed, _, _) = scheduler.compute_waterline(None);
    assert_eq!((level.as_str(), allowed), ("yellow", 4));
    free.store((10.2 * gib) as u64, Ordering::SeqCst);
    let (level, allowed, _, _) = scheduler.compute_waterline(None);
    assert_eq!((level.as_str(), allowed), ("yellow", 4));
    free.store(
        (10.0 * gib + 600.0 * 1024.0 * 1024.0) as u64,
        Ordering::SeqCst,
    );
    let (level, allowed, _, _) = scheduler.compute_waterline(None);
    assert_eq!((level.as_str(), allowed), ("green", 8));
    free.store((4.9 * gib) as u64, Ordering::SeqCst);
    let (level, allowed, _, _) = scheduler.compute_waterline(None);
    assert_eq!((level.as_str(), allowed), ("orange", 1));
    free.store((1.9 * gib) as u64, Ordering::SeqCst);
    let (level, allowed, _, _) = scheduler.compute_waterline(None);
    assert_eq!((level.as_str(), allowed), ("red", 0));
    free.store((2.2 * gib) as u64, Ordering::SeqCst);
    let (level, allowed, _, _) = scheduler.compute_waterline(None);
    assert_eq!((level.as_str(), allowed), ("red", 0));

    // Live probe refreshes sampled_free; status broadcasts reuse cache within TTL.
    let probes = Arc::new(AtomicUsize::new(0));
    let free2 = Arc::new(AtomicU64::new((11.0 * gib) as u64));
    let emitted = Arc::new(Mutex::new(Vec::new()));
    let probes_clone = probes.clone();
    let free_clone = free2.clone();
    let emitted_clone = emitted.clone();
    let budget = DownloadDiskBudget::with_disk_usage_fn(
        &dir,
        2 * 1024 * 1024 * 1024,
        Arc::new(move |_path| {
            probes_clone.fetch_add(1, Ordering::SeqCst);
            (free_clone.load(Ordering::SeqCst), 0)
        }),
    );
    let scheduler2 = AdaptiveDiskScheduler::new(
        &dir,
        budget,
        AdaptiveDiskSchedulerOptions {
            max_downloads: 3,
            max_uploads: 1,
            min_free_disk_gb: 1.0,
            telemetry_ttl: 60.0,
            ..AdaptiveDiskSchedulerOptions::default()
        },
    )
    .with_status_callback(Arc::new(move |value| {
        emitted_clone.lock().unwrap().push(value);
    }));
    let snap = scheduler2.snapshot();
    assert_eq!(probes.load(Ordering::SeqCst), 1);
    assert_eq!(snap["free_bytes"], json!((11.0 * gib) as u64));
    free2.store((10.5 * gib) as u64, Ordering::SeqCst);
    scheduler2.emit_status(true);
    assert_eq!(
        probes.load(Ordering::SeqCst),
        1,
        "status reuses cached sample"
    );
    assert_eq!(
        emitted.lock().unwrap().last().unwrap()["free_bytes"],
        json!((11.0 * gib) as u64)
    );
    let (_, _, probed_free, _) = scheduler2.compute_waterline(None);
    assert_eq!(probed_free, (10.5 * gib) as u64);
    assert_eq!(probes.load(Ordering::SeqCst), 2);
    scheduler2.emit_status(true);
    assert_eq!(
        emitted.lock().unwrap().last().unwrap()["free_bytes"],
        json!((10.5 * gib) as u64)
    );
}

#[tokio::test]
async fn disk_scheduler_distinguishes_upload_only_from_unknown_size_space_waits() {
    let dir = temp_dir("sched-upload-only");
    let gib = 1024u64 * 1024 * 1024;
    let free = Arc::new(AtomicU64::new(gib));
    let scheduler = scheduler_with_free(&dir, free.clone(), 2 * gib, 4, 1, 2.0);
    scheduler.on_upload_queued(gib).await;
    scheduler.on_upload_started().await;
    let snap = scheduler.snapshot();
    assert_eq!(snap["level"], "red");
    assert_eq!(snap["active_downloads"], 0);
    assert_eq!(snap["waiting_for_space"], 0);
    assert_eq!(snap["active_uploads"], 1);

    for cancel_wait in [true, false] {
        let cancel = CancelFlag::new();
        let token = cancel.clone();
        let worker = scheduler.clone();
        let waiter = tokio::spawn(async move {
            worker
                .acquire_download_slot(true, 0, true, &token, None, None)
                .await
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            while scheduler.snapshot()["waiting_for_space"] != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("unknown-size download should be reported while disk blocked");
        assert_eq!(scheduler.snapshot()["active_downloads"], 0);
        if cancel_wait {
            cancel.cancel();
        } else {
            free.store(15 * gib, Ordering::SeqCst);
            scheduler.notify_changed(true).await;
        }
        let (ok, _) = tokio::time::timeout(Duration::from_secs(3), waiter)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ok, !cancel_wait);
        assert_eq!(scheduler.snapshot()["waiting_for_space"], 0);
    }
    scheduler.release_download_slot().await;
    assert_eq!(scheduler.snapshot()["active_downloads"], 0);
    scheduler.on_upload_finished(1, gib).await;
}

#[tokio::test]
async fn disk_scheduler_large_fairness_physical_limit_and_pool_batching() {
    let dir = temp_dir("sched-fair");
    let gib = 1024u64 * 1024 * 1024;
    let free = Arc::new(AtomicU64::new(3 * gib)); // headroom = 1 GiB with 2 GiB floor
    let scheduler = scheduler_with_free(&dir, free.clone(), 2 * gib, 4, 1, 2.0);
    let cancel = CancelFlag::new();
    assert!(scheduler.acquire_pending_capacity(&cancel, None, 100).await);
    let budget_work = scheduler.snapshot();
    assert_eq!(budget_work["pending_uploads"], json!(1));

    let large_cancel = CancelFlag::new();
    let large_cancel_clone = large_cancel.clone();
    let scheduler_large = scheduler.clone();
    let large_waiter = tokio::spawn(async move {
        scheduler_large
            .acquire_download_slot(true, 2 * gib, false, &large_cancel_clone, None, None)
            .await
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while scheduler.snapshot()["waiting_for_space"] != json!(1) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let snap = scheduler.snapshot();
    assert_eq!(snap["waiting_for_space"], json!(1));
    assert_eq!(snap["prefer_largest_upload"], json!(true));

    let small_cancel = CancelFlag::new();
    let small_cancel_clone = small_cancel.clone();
    let scheduler_small = scheduler.clone();
    let small_waiter = tokio::spawn(async move {
        scheduler_small
            .acquire_download_slot(true, 0, false, &small_cancel_clone, None, None)
            .await
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!small_waiter.is_finished());
    assert_eq!(scheduler.snapshot()["active_downloads"], json!(0));

    free.store(6 * gib, Ordering::SeqCst);
    scheduler.notify_changed(true).await;
    let large_result = tokio::time::timeout(Duration::from_secs(3), large_waiter)
        .await
        .expect("large acquire")
        .expect("join");
    assert_eq!(large_result, (true, String::new()));
    let small_result = tokio::time::timeout(Duration::from_secs(3), small_waiter)
        .await
        .expect("small acquire")
        .expect("join");
    assert!(small_result.0);
    assert_eq!(scheduler.snapshot()["waiting_for_space"], json!(0));
    scheduler.release_download_slot().await;
    scheduler.release_download_slot().await;

    // Physical exhaustion error when nothing can release space.
    let full_free = Arc::new(AtomicU64::new(gib)); // below 2 GiB floor
    let full_scheduler = scheduler_with_free(&dir, full_free, 2 * gib, 4, 1, 2.0);
    let cancel2 = CancelFlag::new();
    let (ok, message) = full_scheduler
        .acquire_download_slot(true, gib, false, &cancel2, None, None)
        .await;
    assert!(!ok);
    assert!(message.contains("单文件体积"), "message={message}");
    let (ok2, message2) = full_scheduler
        .acquire_download_slot(true, 0, false, &cancel2, None, None)
        .await;
    assert!(!ok2);
    assert!(message2.contains("磁盘可用空间不足"), "message2={message2}");

    // SmartUploadPool FIFO, micro-batching, and largest-first.
    let free_high = Arc::new(AtomicU64::new(20 * gib));
    let pool_scheduler = scheduler_with_free(&dir, free_high, 2 * gib, 4, 1, 2.0);
    let pool = SmartUploadPool::new(pool_scheduler.clone(), 1, 1, true);
    let cancel_pool = CancelFlag::new();
    for (id, size) in [(1, 10), (2, 20), (3, 30)] {
        let item = UploadQueuedItem {
            item_id: id,
            viewkey: format!("v{id}"),
            uploader_folder: "alice".to_owned(),
            download_dir: dir.clone(),
            local_path: dir.join(format!("f{id}.mp4")),
            file_size: size,
            enqueued_at: monotonic_seconds() - 1.0,
            ..UploadQueuedItem::default()
        };
        assert!(pool.put(item, None).await);
    }
    let chunk = pool.take_next_chunk(&cancel_pool).await.expect("chunk");
    let ids: Vec<i64> = chunk.iter().map(|item| item.item_id).collect();
    assert_eq!(ids, vec![1, 2, 3]);

    let free_low = Arc::new(AtomicU64::new(2 * gib + 4 * gib));
    let large_pool = SmartUploadPool::new(
        scheduler_with_free(&dir, free_low, 2 * gib, 4, 1, 2.0),
        1,
        1,
        true,
    );
    for (id, size) in [(11, 50), (12, 500)] {
        let item = UploadQueuedItem {
            item_id: id,
            viewkey: format!("l{id}"),
            uploader_folder: "alice".to_owned(),
            download_dir: dir.clone(),
            local_path: dir.join(format!("l{id}.mp4")),
            file_size: size,
            enqueued_at: monotonic_seconds() - 1.0,
            ..UploadQueuedItem::default()
        };
        assert!(large_pool.put(item, None).await);
    }
    let first = large_pool
        .take_next_chunk(&cancel_pool)
        .await
        .expect("first largest");
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].item_id, 12);
    let second = large_pool
        .take_next_chunk(&cancel_pool)
        .await
        .expect("second");
    assert_eq!(second[0].item_id, 11);
    let _ = RemoteVerification::default();
}

async fn memory_repo() -> Repository {
    let db = Database::new(":memory:");
    db.connect().await.expect("connect memory db");
    Repository::new(db)
}

#[tokio::test]
async fn update_scheduler_next_run_and_daily_trigger() {
    let repo = memory_repo().await;
    let _settings = repo.get_settings().await.expect("settings");
    let mut patch = Map::new();
    patch.insert("schedule_enabled".to_owned(), json!(true));
    patch.insert("schedule_time".to_owned(), json!("00:00"));
    let (_, settings) = repo.patch_settings(&patch).await.expect("patch");
    assert_eq!(settings.schedule_time, "00:00");
    repo.set_scheduler_last_run_date("2000-01-01")
        .await
        .expect("persist last run");

    let events = EventBus::new(500, |text| text.to_owned());
    let triggered = Arc::new(Mutex::new(Vec::new()));
    let triggered_clone = triggered.clone();
    let trigger = Arc::new(move |date: String| {
        let triggered = triggered_clone.clone();
        Box::pin(async move {
            let mut attempts = triggered.lock().unwrap();
            attempts.push(date);
            if attempts.len() == 1 {
                anyhow::bail!("injected storage failure");
            }
            Ok(Some(42i64))
        }) as phdl_backend::engine::scheduler::AutoUpdateTriggerFuture
    });
    let scheduler = UpdateScheduler::new(repo.clone(), events.clone(), trigger)
        .with_poll_interval(Duration::from_millis(20));
    let next = scheduler.next_run_iso().await.expect("next run");
    let parsed = chrono::DateTime::parse_from_rfc3339(&next).expect("iso");
    let today = chrono::Local::now().date_naive();
    assert_eq!(parsed.date_naive(), today);

    scheduler.start();
    let deadline = Instant::now() + Duration::from_secs(2);
    while triggered.lock().unwrap().len() < 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(120)).await;
    scheduler.stop().await;
    let dates = triggered.lock().unwrap().clone();
    assert_eq!(dates.len(), 2, "retry the failed enqueue exactly once");
    assert_eq!(dates[0], dates[1]);
    assert_eq!(dates[0], today.format("%Y-%m-%d").to_string());
    let logs = events.recent_logs(10);
    assert!(
        logs.iter().any(|entry| entry["message"]
            .as_str()
            .is_some_and(|message| message.contains("定时追更触发（00:00），已创建任务 #42"))),
        "logs={logs:?}"
    );

    // Persisted today's run moves the next run to tomorrow at 00:00.
    repo.set_scheduler_last_run_date(&today.format("%Y-%m-%d").to_string())
        .await
        .expect("persist today");
    let scheduler2 = UpdateScheduler::new(
        repo.clone(),
        events.clone(),
        Arc::new(|_| Box::pin(async { Ok(None) })),
    );
    let following = scheduler2.next_run_iso().await.expect("tomorrow");
    let parsed = chrono::DateTime::parse_from_rfc3339(&following).expect("iso");
    assert_eq!(parsed.date_naive(), today + chrono::Duration::days(1));
    assert_eq!(
        (parsed.time().format("%H:%M").to_string()),
        "00:00".to_owned()
    );
}

#[tokio::test]
async fn uploader_unit_helpers_and_downloader_checkpoint_helpers() {
    assert_eq!(classify_rclone_limit_kind(""), "");
    assert_eq!(
        classify_rclone_limit_kind("storageQuotaExceeded"),
        "storage_full"
    );
    assert_eq!(classify_rclone_limit_kind("750GB"), "upload_limit");
    let mut ranges: Vec<[u64; 2]> = vec![[0, 10]];
    add_completed_range(&mut ranges, 5, 20);
    assert_eq!(ranges, vec![[0, 20]]);
    let missing = missing_ranges(RANGE_BYTES * 4, &[[RANGE_BYTES, RANGE_BYTES * 2]]);
    assert_eq!(
        missing,
        vec![
            (0, RANGE_BYTES),
            (RANGE_BYTES * 2, RANGE_BYTES * 3),
            (RANGE_BYTES * 3, RANGE_BYTES * 4),
        ]
    );
    let dir = temp_dir("checkpoint-helper");
    let part = dir.join("clip.mp4.tmp");
    let checkpoint = DownloadCheckpoint {
        viewkey: "vk".to_owned(),
        quality: "720p".to_owned(),
        request_fingerprint: fingerprint("https://cdn.example/a.mp4"),
        response_fingerprint: fingerprint("https://cdn.example/a.mp4"),
        etag: "\"v1\"".to_owned(),
        last_modified: "Tue, 22 Dec 2026 08:00:00 GMT".to_owned(),
        total: 100,
        completed_ranges: Some(vec![[0, 20], [60, 100]]),
    };
    phdl_backend::services::downloader::write_atomic_json(
        &part.with_file_name("clip.mp4.tmp.json"),
        &json!({
            "version": 2,
            "viewkey": checkpoint.viewkey,
            "quality": checkpoint.quality,
            "request_fingerprint": checkpoint.request_fingerprint,
            "response_fingerprint": checkpoint.response_fingerprint,
            "etag": checkpoint.etag,
            "last_modified": checkpoint.last_modified,
            "total": checkpoint.total,
            "completed_ranges": checkpoint.completed_ranges,
        }),
    )
    .unwrap();
    assert_eq!(read_download_checkpoint(&part), Some(checkpoint));
    let _ = std::fs::remove_dir_all(&dir);
    let _ = UploadSessionCache::new();
    let _ = test_rclone_remotes(&upload_settings("gd1", Path::new("missing-rclone"))).await;
    let _ = RawHttpRequest {
        method: "GET".to_owned(),
        url: String::new(),
        cookies: Default::default(),
        headers: Vec::new(),
        body: None,
        timeout: Duration::from_secs(1),
    };
    let _ = SelectorSettings::default();
    let _ = DownloadOutcome::default();
    let _ = Response::new(Body::empty());
    let _ = internal_error("unused helper");
    let _ = SocketAddr::from(([127, 0, 0, 1], 0));
}

#[tokio::test]
async fn stalled_body_flushes_before_timeout_then_resumes_exactly() {
    use futures_util::StreamExt;

    let media = Arc::new(large_mp4(1024 * 1024));
    let bytes = media.clone();
    let prefix = 256 * 1024;
    let offset = Arc::new(AtomicUsize::new(0));
    let resumed = offset.clone();
    let server = spawn_handler(move |req| {
        let bytes = bytes.clone();
        let resumed = resumed.clone();
        Box::pin(async move {
            if let Some(range) = header_value(&req, "range") {
                let (start, end) = parse_range_bounds(&range, bytes.len());
                resumed.store(start, Ordering::SeqCst);
                return response(
                    206,
                    &[
                        ("ETag", "\"idle\"".to_owned()),
                        (
                            "Content-Range",
                            format!("bytes {start}-{}/{}", end - 1, bytes.len()),
                        ),
                    ],
                    bytes[start..end].to_vec(),
                );
            }
            let chunks = bytes[..prefix]
                .chunks(8192)
                .map(|b| Ok::<_, std::io::Error>(b.to_vec()))
                .collect::<Vec<_>>();
            let stream = futures_util::stream::iter(chunks).chain(futures_util::stream::pending());
            axum::http::Response::builder()
                .header(header::CONTENT_LENGTH, bytes.len().to_string())
                .header(header::ETAG, "\"idle\"")
                .body(Body::from_stream(stream))
                .unwrap()
        })
    })
    .await;
    let dir = temp_dir("idle-timeout");
    let url = format!("{}/stall.mp4", server.base_url);
    let mut opts = mp4_options(&dir, "vkidle", "Idle", &url, "720p");
    opts.max_attempts = 2;
    opts.range_connections = 1;
    opts.request_timeout = Some(2.0);
    let task = tokio::spawn(download_mp4_with_resume(opts));
    tokio::time::timeout(Duration::from_millis(1500), async {
        loop {
            let flushed = std::fs::read_dir(dir.join("temp")).is_ok_and(|entries| {
                entries.flatten().any(|entry| {
                    entry
                        .metadata()
                        .is_ok_and(|meta| meta.len() == prefix as u64)
                })
            });
            if flushed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the short batch must reach disk while the connection is idle");
    assert_eq!(offset.load(Ordering::SeqCst), 0);
    let result = tokio::time::timeout(Duration::from_secs(6), task)
        .await
        .unwrap()
        .unwrap();
    assert!(result.success, "{}", result.error);
    assert_eq!(offset.load(Ordering::SeqCst), prefix);
    assert_eq!(std::fs::read(result.local_path.unwrap()).unwrap(), *media);
}

#[tokio::test]
async fn hls_spilled_init_does_not_release_another_downloads_memory() {
    use futures_util::StreamExt;

    let dir = temp_dir("shared-hls");
    let good = dir.join("good.mp4");
    std::fs::write(&good, mp4_payload(0xab)).unwrap();
    let ffmpeg = write_mock_ffmpeg(&dir, &good, &dir.join("bad"), &dir.join("log"));
    let server = spawn_handler(|req| {
        Box::pin(async move {
            match req.uri().path() {
                "/a.m3u8" => response(
                    200,
                    &[],
                    b"#EXTM3U\n#EXTINF:2,\nhold.ts\n#EXT-X-ENDLIST\n".to_vec(),
                ),
                "/hold.ts" => {
                    let stream = futures_util::stream::once(async {
                        Ok::<_, std::io::Error>(vec![0x47u8; 188])
                    })
                    .chain(futures_util::stream::pending());
                    axum::http::Response::builder()
                        .header(header::CONTENT_LENGTH, "376")
                        .body(Body::from_stream(stream))
                        .unwrap()
                }
                "/b.m3u8" => response(
                    200,
                    &[],
                    b"#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:2,\nseg.m4s\n#EXT-X-ENDLIST\n"
                        .to_vec(),
                ),
                "/init.mp4" => response(200, &[], vec![1; 32]),
                _ => response(200, &[], vec![2; 256]),
            }
        })
    })
    .await;
    let budget = HlsMemoryBudget::with_limit(376);
    let options = |key: &str, name: &str| {
        let url = format!("{}/{name}.m3u8", server.base_url);
        let mut options = hls_options(&dir, key, name, &url, "720p", &ffmpeg);
        options.memory_budget = Some(budget.clone());
        options.spill_to_disk = true;
        options
    };
    let stop = CancelFlag::new();
    let mut first = options("xhHold1", "a");
    first.cancel_event = Some(stop.clone());
    let task = tokio::spawn(download_hls_to_mp4(first));
    tokio::time::timeout(Duration::from_secs(3), async {
        while budget.used_bytes() != 376 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let other = download_hls_to_mp4(options("xhSpill2", "b")).await;
    assert!(other.success, "{}", other.error);
    assert_eq!(budget.used_bytes(), 376);
    stop.cancel();
    let cancelled = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap();
    assert!(cancelled.cancelled);
    assert_eq!(budget.used_bytes(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn competing_writers_and_pending_uploads_respect_the_last_slot() {
    let dir = temp_dir("capacity-race");
    let budget = DownloadDiskBudget::with_disk_usage_fn(
        &dir,
        900,
        Arc::new(|_| {
            std::thread::sleep(Duration::from_millis(5));
            (1000, 0)
        }),
    );
    let gate = Arc::new(std::sync::Barrier::new(2));
    let mut writers = Vec::new();
    for _ in 0..2 {
        let gate = gate.clone();
        let guard = budget.reserve(0).unwrap();
        writers.push(std::thread::spawn(move || {
            gate.wait();
            guard.write_guard(75).ok()
        }));
    }
    let tickets: Vec<_> = writers
        .into_iter()
        .filter_map(|t| t.join().unwrap())
        .collect();
    assert_eq!(tickets.len(), 1);
    assert_eq!(budget.reserved_bytes(), 75);
    drop(tickets);
    assert_eq!(budget.reserved_bytes(), 0);

    let scheduler = AdaptiveDiskScheduler::new(
        &dir,
        budget,
        AdaptiveDiskSchedulerOptions {
            max_pending_upload_files: 1,
            ..AdaptiveDiskSchedulerOptions::default()
        },
    );
    let cancel = CancelFlag::new();
    let gate = Arc::new(tokio::sync::Barrier::new(32));
    let mut contenders = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let gate = gate.clone();
        let scheduler = scheduler.clone();
        let cancel = cancel.clone();
        contenders.spawn(async move {
            gate.wait().await;
            scheduler.acquire_pending_capacity(&cancel, None, 99).await
        });
    }
    let winner = tokio::time::timeout(Duration::from_secs(2), contenders.join_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(winner);
    cancel.cancel();
    while let Some(result) = contenders.join_next().await {
        assert!(!result.unwrap(), "more than one upload acquired capacity");
    }
    let snapshot = scheduler.snapshot();
    assert_eq!(snapshot["pending_uploads"], 1);
    assert_eq!(snapshot["pending_upload_bytes"], 99);
    scheduler.on_upload_item_released(99).await;
    assert_eq!(scheduler.snapshot()["pending_uploads"], 0);
}

#[tokio::test]
async fn range_checkpoint_coalesces_and_flushes_dirty_ranges_on_cancel() {
    let pending = Arc::new(AtomicUsize::new(0));
    let waiting = pending.clone();
    let server = spawn_handler(move |req| {
        let waiting = waiting.clone();
        Box::pin(async move {
            let total = 5 * RANGE_BYTES as usize;
            let range = header_value(&req, "range").unwrap();
            let (start, end) = parse_range_bounds(&range, total);
            if start >= 3 * RANGE_BYTES as usize {
                waiting.fetch_add(1, Ordering::SeqCst);
                return std::future::pending().await;
            }
            if start == RANGE_BYTES as usize {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            response(
                206,
                &[
                    ("ETag", "\"ranges\"".to_owned()),
                    (
                        "Content-Range",
                        format!("bytes {start}-{}/{total}", end - 1),
                    ),
                ],
                vec![0x66; end - start],
            )
        })
    })
    .await;
    let dir = temp_dir("range-dirty");
    let url = format!("{}/media.mp4", server.base_url);
    let cancel = CancelFlag::new();
    let mut opts = mp4_options(&dir, "vkdirty", "Dirty", &url, "1080p");
    opts.min_multi_range_bytes = RANGE_BYTES;
    opts.range_connections = 2;
    opts.checkpoint_write_interval = 60.0;
    opts.cancel_event = Some(cancel.clone());
    let task = tokio::spawn(download_mp4_with_resume(opts));
    tokio::time::timeout(Duration::from_secs(8), async {
        while pending.load(Ordering::SeqCst) != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("both workers should have completed one range each");
    let part = std::fs::read_dir(dir.join("temp"))
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.to_string_lossy().ends_with(".mp4.tmp"))
        .unwrap();
    assert_eq!(
        read_download_checkpoint(&part).unwrap().completed_ranges,
        Some(vec![[0, RANGE_BYTES]])
    );
    cancel.cancel();
    let outcome = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap();
    assert!(outcome.cancelled);
    assert_eq!(outcome.file_size, 3 * RANGE_BYTES);
    assert_eq!(
        read_download_checkpoint(&part).unwrap().completed_ranges,
        Some(vec![[0, 3 * RANGE_BYTES]])
    );
}

#[tokio::test]
async fn hls_playlist_deadline_and_segment_read_timeout_release_resources() {
    use futures_util::StreamExt;

    let attempts = Arc::new(AtomicUsize::new(0));
    let count = attempts.clone();
    let server = spawn_handler(move |req| {
        let count = count.clone();
        Box::pin(async move {
            if req.uri().path() == "/ok.m3u8" {
                return response(
                    200,
                    &[],
                    b"#EXTM3U\n#EXTINF:2,\nseg.ts\n#EXT-X-ENDLIST\n".to_vec(),
                );
            }
            if req.uri().path() == "/seg.ts" && count.fetch_add(1, Ordering::SeqCst) > 0 {
                return response(200, &[], vec![0x47; 188 * 4]);
            }
            let stream =
                futures_util::stream::once(async { Ok::<_, std::io::Error>(vec![0x47; 188]) })
                    .chain(futures_util::stream::pending());
            axum::http::Response::builder()
                .header(header::CONTENT_LENGTH, "752")
                .body(Body::from_stream(stream))
                .unwrap()
        })
    })
    .await;
    let dir = temp_dir("hls-timeout");
    let good = dir.join("ok.mp4");
    std::fs::write(&good, mp4_payload(0xed)).unwrap();
    let ffmpeg = write_mock_ffmpeg(&dir, &good, &dir.join("bad"), &dir.join("log"));
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let budget = HlsMemoryBudget::with_limit(1024);
    for (key, path, success) in [("xhWait1", "stall", false), ("xhWait2", "ok", true)] {
        let url = format!("{}/{path}.m3u8", server.base_url);
        let mut opts = hls_options(&dir, key, path, &url, "720p", &ffmpeg);
        opts.request_timeout = Some(1.0);
        opts.segment_semaphore = Some(slots.clone());
        opts.memory_budget = Some(budget.clone());
        opts.spill_to_disk = true;
        let outcome = tokio::time::timeout(Duration::from_secs(6), download_hls_to_mp4(opts))
            .await
            .expect("HLS body stalled indefinitely");
        assert_eq!(outcome.success, success, "{}", outcome.error);
        assert_eq!(slots.available_permits(), 1);
        assert_eq!(budget.used_bytes(), 0);
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

// ---------------------------------------------------------------------------
// Wave 1: MP4 resume validator integrity (#03)
// ---------------------------------------------------------------------------

fn write_resume_fixture(
    dir: &Path,
    viewkey: &str,
    title: &str,
    url: &str,
    part_bytes: &[u8],
    total: u64,
    etag: &str,
    last_modified: &str,
) -> PathBuf {
    let temp_dir = dir.join("temp");
    std::fs::create_dir_all(&temp_dir).unwrap();
    let base_name = video_filename_base(title, viewkey);
    let part = temp_dir.join(format!("{base_name}.mp4.tmp"));
    std::fs::write(&part, part_bytes).unwrap();
    let checkpoint = json!({
        "version": 2,
        "viewkey": viewkey,
        "quality": "1080p",
        "request_fingerprint": fingerprint(url),
        "response_fingerprint": fingerprint(url),
        "etag": etag,
        "last_modified": last_modified,
        "total": total,
    });
    std::fs::write(part.with_extension("tmp.json"), checkpoint.to_string()).unwrap();
    part
}

const TEST_LAST_MODIFIED: &str = "Tue, 22 Dec 2026 08:00:00 GMT";

async fn run_etag_redownload_scenario(
    label: &str,
    saved_etag: &str,
    saved_last_modified: &str,
    response_etag: &str,
    response_last_modified: &str,
) {
    let old_media = mp4_payload(0x31);
    let new_media = mp4_payload(0x32);
    assert_eq!(old_media.len(), new_media.len());
    let state_media = new_media.clone();
    let state_etag = response_etag.to_owned();
    let state_last_modified = response_last_modified.to_owned();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let request_log = requests.clone();
    let server = spawn_handler(move |request| {
        let media = state_media.clone();
        let etag = state_etag.clone();
        let last_modified = state_last_modified.clone();
        let request_log = request_log.clone();
        Box::pin(async move {
            let range = header_value(&request, "range");
            let if_range = header_value(&request, "if-range");
            request_log.lock().unwrap().push((range.clone(), if_range));
            if let Some(range) = range {
                let (start, end) = parse_range_bounds(&range, media.len());
                return response(
                    206,
                    &[
                        ("ETag", etag),
                        ("Last-Modified", last_modified),
                        (
                            "Content-Range",
                            format!("bytes {start}-{}/{}", end - 1, media.len()),
                        ),
                        ("Content-Length", (end - start).to_string()),
                    ],
                    media[start..end].to_vec(),
                );
            }
            response(
                200,
                &[
                    ("ETag", etag),
                    ("Last-Modified", last_modified),
                    ("Content-Length", media.len().to_string()),
                ],
                media,
            )
        })
    })
    .await;
    let dir = temp_dir(label);
    let url = format!("{}/video.mp4", server.base_url);
    let part = write_resume_fixture(
        &dir,
        "vkEtagResume",
        "Etag Resume",
        &url,
        &old_media[..64],
        old_media.len() as u64,
        saved_etag,
        saved_last_modified,
    );
    let mut options = mp4_options(&dir, "vkEtagResume", "Etag Resume", &url, "1080p");
    options.partial_path = Some(part.clone());
    options.max_attempts = 1;
    let outcome = download_mp4_with_resume(options).await;
    assert!(outcome.success, "label={label} error={}", outcome.error);
    assert_eq!(
        std::fs::read(outcome.local_path.unwrap()).unwrap(),
        new_media,
        "label={label}"
    );
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1, "label={label}");
    assert_eq!(
        requests[0].0, None,
        "weak/unknown validators must not range: {label}"
    );
    assert_eq!(requests[0].1, None, "{label}");
}

#[tokio::test]
async fn mp4_weak_etag_change_with_same_last_modified_redownloads_full() {
    run_etag_redownload_scenario(
        "etag-weak-changed",
        "W/\"one\"",
        TEST_LAST_MODIFIED,
        "W/\"two\"",
        TEST_LAST_MODIFIED,
    )
    .await;
}

#[tokio::test]
async fn mp4_weak_to_strong_etag_switch_redownloads_full() {
    run_etag_redownload_scenario(
        "etag-weak-to-strong",
        "W/\"same\"",
        TEST_LAST_MODIFIED,
        "\"same\"",
        TEST_LAST_MODIFIED,
    )
    .await;
}

#[tokio::test]
async fn mp4_strong_etag_stable_resume_keeps_checkpoint() {
    let media = mp4_payload(0x41);
    let state_media = media.clone();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let request_log = requests.clone();
    let server = spawn_handler(move |request| {
        let media = state_media.clone();
        let request_log = request_log.clone();
        Box::pin(async move {
            let range = header_value(&request, "range");
            let if_range = header_value(&request, "if-range");
            request_log.lock().unwrap().push((range.clone(), if_range));
            if let Some(range) = range {
                let (start, end) = parse_range_bounds(&range, media.len());
                return response(
                    206,
                    &[
                        ("ETag", "\"strong-stable\"".to_owned()),
                        ("Last-Modified", TEST_LAST_MODIFIED.to_owned()),
                        (
                            "Content-Range",
                            format!("bytes {start}-{}/{}", end - 1, media.len()),
                        ),
                        ("Content-Length", (end - start).to_string()),
                    ],
                    media[start..end].to_vec(),
                );
            }
            response(
                200,
                &[
                    ("ETag", "\"strong-stable\"".to_owned()),
                    ("Last-Modified", TEST_LAST_MODIFIED.to_owned()),
                    ("Content-Length", media.len().to_string()),
                ],
                media,
            )
        })
    })
    .await;
    let dir = temp_dir("etag-strong-stable");
    let url = format!("{}/video.mp4", server.base_url);
    let part = write_resume_fixture(
        &dir,
        "vkStrongStable",
        "Strong Stable",
        &url,
        &media[..64],
        media.len() as u64,
        "\"strong-stable\"",
        TEST_LAST_MODIFIED,
    );
    let mut options = mp4_options(&dir, "vkStrongStable", "Strong Stable", &url, "1080p");
    options.partial_path = Some(part);
    options.max_attempts = 1;
    let outcome = download_mp4_with_resume(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    assert_eq!(std::fs::read(outcome.local_path.unwrap()).unwrap(), media);
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].0.as_deref(), Some("bytes=64-"));
    assert_eq!(requests[0].1.as_deref(), Some("\"strong-stable\""));
}

#[tokio::test]
async fn mp4_range_mismatch_recovers_with_full_redownload() {
    let media = mp4_payload(0x51);
    let state_media = media.clone();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let request_log = requests.clone();
    let server = spawn_handler(move |request| {
        let media = state_media.clone();
        let request_log = request_log.clone();
        Box::pin(async move {
            let range = header_value(&request, "range");
            let if_range = header_value(&request, "if-range");
            request_log.lock().unwrap().push((range.clone(), if_range));
            if let Some(range) = range {
                let (start, end) = parse_range_bounds(&range, media.len());
                let wrong_start = if start > 16 { 16 } else { start };
                let wrong_end = (wrong_start + (end - start)).min(media.len());
                return response(
                    206,
                    &[
                        ("ETag", "\"range-guard\"".to_owned()),
                        ("Last-Modified", TEST_LAST_MODIFIED.to_owned()),
                        (
                            "Content-Range",
                            format!("bytes {wrong_start}-{}/{}", wrong_end - 1, media.len()),
                        ),
                        ("Content-Length", (wrong_end - wrong_start).to_string()),
                    ],
                    media[wrong_start..wrong_end].to_vec(),
                );
            }
            response(
                200,
                &[
                    ("ETag", "\"range-guard\"".to_owned()),
                    ("Last-Modified", TEST_LAST_MODIFIED.to_owned()),
                    ("Content-Length", media.len().to_string()),
                ],
                media,
            )
        })
    })
    .await;
    let dir = temp_dir("etag-range-mismatch");
    let url = format!("{}/video.mp4", server.base_url);
    let part = write_resume_fixture(
        &dir,
        "vkRangeMismatch",
        "Range Mismatch",
        &url,
        &media[..64],
        media.len() as u64,
        "\"range-guard\"",
        TEST_LAST_MODIFIED,
    );
    let mut options = mp4_options(&dir, "vkRangeMismatch", "Range Mismatch", &url, "1080p");
    options.partial_path = Some(part);
    options.max_attempts = 2;
    options.retry_delay_base = 0.0;
    options.retry_delay_max = 0.0;
    let outcome = download_mp4_with_resume(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    assert_eq!(std::fs::read(outcome.local_path.unwrap()).unwrap(), media);
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].0.as_deref(), Some("bytes=64-"));
    assert_eq!(requests[0].1.as_deref(), Some("\"range-guard\""));
    assert_eq!(requests[1].0, None, "second attempt must restart from zero");
}

#[tokio::test]
async fn mp4_unsatisfied_range_completed_file_is_accepted() {
    let media = mp4_payload(0x61);
    let state_media = media.clone();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let request_log = requests.clone();
    let server = spawn_handler(move |request| {
        let media = state_media.clone();
        let request_log = request_log.clone();
        Box::pin(async move {
            let range = header_value(&request, "range");
            let if_range = header_value(&request, "if-range");
            request_log.lock().unwrap().push((range.clone(), if_range));
            if range.is_some() {
                return response(
                    416,
                    &[
                        ("ETag", "\"done\"".to_owned()),
                        ("Last-Modified", TEST_LAST_MODIFIED.to_owned()),
                        ("Content-Range", format!("bytes */{}", media.len())),
                    ],
                    Vec::new(),
                );
            }
            response(
                200,
                &[
                    ("ETag", "\"done\"".to_owned()),
                    ("Last-Modified", TEST_LAST_MODIFIED.to_owned()),
                    ("Content-Length", media.len().to_string()),
                ],
                media,
            )
        })
    })
    .await;
    let dir = temp_dir("etag-416-complete");
    let url = format!("{}/video.mp4", server.base_url);
    let part = write_resume_fixture(
        &dir,
        "vkDoneCheck",
        "Done Check",
        &url,
        &media,
        media.len() as u64,
        "\"done\"",
        TEST_LAST_MODIFIED,
    );
    let mut options = mp4_options(&dir, "vkDoneCheck", "Done Check", &url, "1080p");
    options.partial_path = Some(part);
    options.max_attempts = 1;
    let outcome = download_mp4_with_resume(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    assert_eq!(std::fs::read(outcome.local_path.unwrap()).unwrap(), media);
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let expected_range = format!("bytes={}-", media.len());
    assert_eq!(requests[0].0.as_deref(), Some(expected_range.as_str()));
    assert_eq!(requests[0].1.as_deref(), Some("\"done\""));
}

#[tokio::test]
async fn mp4_legacy_or_incomplete_checkpoint_redownloads_full() {
    let old_media = mp4_payload(0x71);
    let new_media = mp4_payload(0x72);
    let state_media = new_media.clone();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let request_log = requests.clone();
    let server = spawn_handler(move |request| {
        let media = state_media.clone();
        let request_log = request_log.clone();
        Box::pin(async move {
            let range = header_value(&request, "range");
            let if_range = header_value(&request, "if-range");
            request_log.lock().unwrap().push((range, if_range));
            response(
                200,
                &[
                    ("ETag", "\"legacy-new\"".to_owned()),
                    ("Last-Modified", TEST_LAST_MODIFIED.to_owned()),
                    ("Content-Length", media.len().to_string()),
                ],
                media,
            )
        })
    })
    .await;
    let variants = [
        json!({
            "version": 1,
            "viewkey": "vkLegacyOld",
            "quality": "1080p",
            "request_fingerprint": fingerprint(&format!("{}/video.mp4", server.base_url)),
            "response_fingerprint": fingerprint(&format!("{}/video.mp4", server.base_url)),
            "etag": TEST_LAST_MODIFIED,
            "total": old_media.len(),
        }),
        json!({
            "version": 2,
            "viewkey": "vkLegacyOld",
            "quality": "1080p",
            "request_fingerprint": fingerprint(&format!("{}/video.mp4", server.base_url)),
            "response_fingerprint": fingerprint(&format!("{}/video.mp4", server.base_url)),
            "etag": "\"legacy-old\"",
            "total": old_media.len(),
        }),
    ];
    for (index, sidecar) in variants.into_iter().enumerate() {
        let dir = temp_dir(&format!("etag-legacy-{index}"));
        let url = format!("{}/video.mp4", server.base_url);
        let temp_dir = dir.join("temp");
        std::fs::create_dir_all(&temp_dir).unwrap();
        let base_name = video_filename_base("Legacy Old", "vkLegacyOld");
        let part = temp_dir.join(format!("{base_name}.mp4.tmp"));
        std::fs::write(&part, &old_media[..64]).unwrap();
        std::fs::write(part.with_extension("tmp.json"), sidecar.to_string()).unwrap();
        let mut options = mp4_options(&dir, "vkLegacyOld", "Legacy Old", &url, "1080p");
        options.partial_path = Some(part);
        options.max_attempts = 1;
        let outcome = download_mp4_with_resume(options).await;
        assert!(outcome.success, "error={}", outcome.error);
        assert_eq!(
            std::fs::read(outcome.local_path.unwrap()).unwrap(),
            new_media
        );
    }
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for (range, if_range) in requests.iter() {
        assert_eq!(
            range, &None,
            "old/incomplete checkpoints must not send Range"
        );
        assert_eq!(if_range, &None);
    }
}

#[tokio::test]
async fn uploader_batch_rejects_case_folded_remote_path_collision() {
    let root = temp_dir("ul-conflict");
    let script = write_mock_rclone(&root);
    let state = rclone_state(&root);
    let downloads = root.join("downloads");
    std::fs::create_dir_all(&downloads).unwrap();
    let file_a = downloads.join("Same [VKConflictA].mp4");
    let file_b = downloads.join("Same [vkconflicta].mp4");
    std::fs::write(&file_a, mp4_payload(0xaa)).unwrap();
    std::fs::write(&file_b, mp4_payload(0xbb)).unwrap();
    let settings = upload_settings("pikpak", &script);
    let options = UploadBatchOptions {
        remote_names_by_viewkey: Some(HashMap::from([
            (
                "VKConflictA".to_owned(),
                "2026-10-01_Same [VKConflictA].mp4".to_owned(),
            ),
            (
                "vkconflicta".to_owned(),
                "2026-10-01_Same [vkconflicta].mp4".to_owned(),
            ),
        ])),
        ..UploadBatchOptions::default()
    };
    let result = upload_file_batch(
        &downloads,
        "alice",
        &[
            ("VKConflictA".to_owned(), file_a.clone()),
            ("vkconflicta".to_owned(), file_b.clone()),
        ],
        &settings,
        None,
        &options,
    )
    .await;
    assert!(result.uploaded_viewkeys.is_empty(), "{result:?}");
    let mut failed = result.failed_viewkeys.clone();
    failed.sort();
    assert_eq!(failed, vec!["VKConflictA", "vkconflicta"]);
    assert!(
        result.error.contains("远端路径冲突"),
        "error={}",
        result.error
    );
    assert!(file_a.exists() && file_b.exists());
    let remote_dir = state.join("remote").join("Pornhub").join("alice");
    let remote_count = std::fs::read_dir(&remote_dir)
        .map(|entries| entries.count())
        .unwrap_or(0);
    assert_eq!(remote_count, 0, "conflicting entries must not be uploaded");
    let commands = std::fs::read_to_string(state.join("commands.log")).unwrap_or_default();
    assert!(
        !commands.lines().any(|line| line.starts_with("copy")),
        "commands={commands}"
    );
}

fn budget_plan_command(settings: &RuntimeSettings, remote_type: &str) -> Vec<String> {
    let mut cmd = vec![
        "rclone".to_owned(),
        "copy".to_owned(),
        "/tmp/downloads".to_owned(),
        format!("{remote_type}:Pornhub/alice"),
    ];
    cmd.extend(build_rclone_copy_opts(
        settings,
        Some(remote_type),
        false,
        false,
    ));
    cmd
}

fn last_recorded_copy_command(state: &Path) -> String {
    let commands = std::fs::read_to_string(state.join("commands.log")).unwrap_or_default();
    commands
        .lines()
        .rfind(|line| line.split_whitespace().next() == Some("copy"))
        .map(str::to_owned)
        .unwrap_or_else(|| panic!("no copy command recorded; commands={commands}"))
}

fn last_recorded_flag(line: &str, flag: &str) -> Option<String> {
    let prefix = format!("{flag}=");
    line.split_whitespace()
        .filter_map(|token| token.strip_prefix(&prefix))
        .next_back()
        .map(str::to_owned)
}

fn count_recorded_flag(line: &str, flag: &str) -> usize {
    let prefix = format!("{flag}=");
    line.split_whitespace()
        .filter(|token| token.starts_with(&prefix))
        .count()
}

#[test]
fn uploader_budget_plan_caps_chunk_concurrency_for_large_files() {
    let mib = 1024 * 1024u64;
    let large_file = 2 * 1024 * mib;
    let mut settings = upload_settings("pikpak", Path::new("rclone"));
    settings.rclone_pikpak_upload_concurrency = 32;
    settings.rclone_pikpak_chunk_size = "32Mi".to_owned();
    settings.rclone_transfers = 4;
    let cmd = budget_plan_command(&settings, "pikpak");
    for (budget_mib, expected) in [(64u64, 2usize), (256, 8), (512, 16)] {
        let budget = budget_mib * mib;
        let plan = plan_copy_budget(&cmd, Some("pikpak"), &HashMap::new(), 2, large_file, budget);
        assert_eq!(plan.chunk_bytes, 32 * mib, "budget={budget_mib}");
        assert_eq!(plan.configured_chunk_concurrency, 32);
        assert_eq!(
            plan.effective_chunk_concurrency, expected,
            "budget={budget_mib}"
        );
        assert_eq!(plan.estimated_bytes_per_file, budget);
        assert!(plan.bytes_per_file <= budget);
        assert!(plan.downgraded);
        assert!(!plan.over_budget);
        assert!(!plan.chunk_exceeds_budget);
        assert_eq!(plan.concurrency_flag, Some("--pikpak-upload-concurrency"));
        let message = plan.adjustment_message().expect("downgrade log line");
        assert!(message.contains("[上传预算]"), "message={message}");
        assert!(
            message.contains(&format!("配置 32 → 生效 {expected}")),
            "message={message}"
        );
        assert!(
            message.contains(&format!("预算 {budget_mib} MiB")),
            "message={message}"
        );
        assert!(message.contains("分块 32 MiB"), "message={message}");
        assert!(
            message.contains(&format!("估算单文件内存 {budget_mib} MiB")),
            "message={message}"
        );
        // The charged weight handed to the budget derives from the effective
        // concurrency and never exceeds the budget.
        let (transfers, weight) =
            copy_budget_request(&cmd, Some("pikpak"), &HashMap::new(), 2, large_file, budget);
        assert_eq!(transfers, 2);
        assert_eq!(weight, budget);
        assert!(weight <= budget);
    }

    // S3 uses its own upload concurrency flag and also honours the same cap.
    let mut s3_settings = upload_settings("fixture", Path::new("rclone"));
    s3_settings.rclone_extra_flags =
        "--s3-chunk-size=32Mi --s3-upload-concurrency=32 --transfers=4".to_owned();
    let s3_cmd = budget_plan_command(&s3_settings, "s3");
    let s3_plan = plan_copy_budget(
        &s3_cmd,
        Some("s3"),
        &HashMap::new(),
        2,
        large_file,
        64 * mib,
    );
    assert_eq!(s3_plan.chunk_bytes, 32 * mib);
    assert_eq!(s3_plan.configured_chunk_concurrency, 32);
    assert_eq!(s3_plan.effective_chunk_concurrency, 2);
    assert_eq!(s3_plan.concurrency_flag, Some("--s3-upload-concurrency"));
    assert!(s3_plan.estimated_bytes_per_file <= 64 * mib);
}

#[test]
fn uploader_budget_plan_defaults_and_over_budget_configs() {
    let mib = 1024 * 1024u64;
    let large_file = 2 * 1024 * mib;
    let default_settings = upload_settings("pikpak", Path::new("rclone"));
    assert_eq!(default_settings.rclone_pikpak_upload_concurrency, 4);
    assert_eq!(default_settings.rclone_pikpak_chunk_size, "32Mi");
    let cmd = budget_plan_command(&default_settings, "pikpak");

    let at_64 = plan_copy_budget(
        &cmd,
        Some("pikpak"),
        &HashMap::new(),
        1,
        large_file,
        64 * mib,
    );
    assert_eq!(at_64.configured_chunk_concurrency, 4);
    assert_eq!(at_64.effective_chunk_concurrency, 2);
    assert_eq!(at_64.estimated_bytes_per_file, 64 * mib);
    assert!(at_64.downgraded);
    assert!(at_64.adjustment_message().is_some());

    for budget_mib in [256u64, 512] {
        let plan = plan_copy_budget(
            &cmd,
            Some("pikpak"),
            &HashMap::new(),
            1,
            large_file,
            budget_mib * mib,
        );
        assert_eq!(plan.effective_chunk_concurrency, 4);
        assert!(
            !plan.downgraded,
            "default concurrency fits {budget_mib} MiB"
        );
        assert_eq!(plan.estimated_bytes_per_file, 128 * mib);
        assert!(plan.estimated_bytes_per_file <= budget_mib * mib);
        assert!(plan.adjustment_message().is_none());
    }

    // A single PikPak chunk larger than the whole budget cannot be satisfied:
    // pin both file transfers and chunk concurrency to one and warn.
    let mut oversized_settings = upload_settings("pikpak", Path::new("rclone"));
    oversized_settings.rclone_pikpak_upload_concurrency = 32;
    oversized_settings.rclone_pikpak_chunk_size = "128Mi".to_owned();
    oversized_settings.rclone_transfers = 4;
    let oversized_cmd = budget_plan_command(&oversized_settings, "pikpak");
    let oversized = plan_copy_budget(
        &oversized_cmd,
        Some("pikpak"),
        &HashMap::new(),
        3,
        large_file,
        64 * mib,
    );
    assert_eq!(oversized.chunk_bytes, 128 * mib);
    assert!(oversized.chunk_exceeds_budget);
    assert!(oversized.over_budget);
    assert_eq!(oversized.configured_chunk_concurrency, 32);
    assert_eq!(oversized.effective_chunk_concurrency, 1);
    assert_eq!(oversized.transfers, 1);
    assert_eq!(oversized.bytes_per_file, 64 * mib);
    assert_eq!(oversized.estimated_bytes_per_file, 128 * mib);
    let message = oversized.adjustment_message().expect("over-budget warning");
    assert!(message.contains("配置超出内存预算"), "message={message}");
    assert!(message.contains("预算 64 MiB"), "message={message}");
    assert!(message.contains("分块 128 MiB"), "message={message}");
    assert!(
        message.contains("配置分块并发 32 → 生效 1"),
        "message={message}"
    );
    assert!(
        message.contains("--pikpak-upload-concurrency=1"),
        "message={message}"
    );
    assert!(
        message.contains("--transfers 限制为 1"),
        "message={message}"
    );

    // Drive has no per-file chunk concurrency flag; its chunk size is charged
    // through --transfers, which the budget caps per granted file.
    let mut drive_settings = upload_settings("gdrive", Path::new("rclone"));
    drive_settings.rclone_drive_chunk_size = "64Mi".to_owned();
    drive_settings.rclone_transfers = 8;
    let drive_cmd = budget_plan_command(&drive_settings, "drive");
    let drive = plan_copy_budget(
        &drive_cmd,
        Some("drive"),
        &HashMap::new(),
        8,
        large_file,
        64 * mib,
    );
    assert_eq!(drive.chunk_bytes, 64 * mib);
    assert_eq!(drive.configured_chunk_concurrency, 1);
    assert_eq!(drive.effective_chunk_concurrency, 1);
    assert_eq!(drive.estimated_bytes_per_file, 64 * mib);
    assert_eq!(drive.transfers, 8);
    assert!(!drive.over_budget);
    assert!(!drive.downgraded);
    assert_eq!(drive.concurrency_flag, None);
    assert!(drive.adjustment_message().is_none());

    drive_settings.rclone_drive_chunk_size = "128Mi".to_owned();
    let oversized_drive_cmd = budget_plan_command(&drive_settings, "drive");
    let oversized_drive = plan_copy_budget(
        &oversized_drive_cmd,
        Some("drive"),
        &HashMap::new(),
        8,
        large_file,
        64 * mib,
    );
    assert!(oversized_drive.chunk_exceeds_budget);
    assert!(oversized_drive.over_budget);
    assert_eq!(oversized_drive.effective_chunk_concurrency, 1);
    assert_eq!(oversized_drive.transfers, 1);
    assert_eq!(oversized_drive.bytes_per_file, 64 * mib);
    let drive_message = oversized_drive
        .adjustment_message()
        .expect("drive over-budget warning");
    assert!(
        drive_message.contains("配置超出内存预算"),
        "message={drive_message}"
    );
    assert!(
        drive_message.contains("--transfers 限制为 1"),
        "message={drive_message}"
    );
}

#[tokio::test]
async fn uploader_mock_applies_budget_chunk_concurrency_without_deadlock() {
    let mib = 1024 * 1024u64;
    let root = temp_dir("ul-budget-high");
    let script = write_mock_rclone(&root);
    let state = rclone_state(&root);
    let downloads = root.join("downloads");
    std::fs::create_dir_all(&downloads).unwrap();
    let file1 = downloads.join("High [vh1].mp4");
    let file2 = downloads.join("High [vh2].mp4");
    let payload = mp4_payload(0xac);
    std::fs::write(&file1, &payload).unwrap();
    std::fs::write(&file2, &payload).unwrap();
    let mut settings = upload_settings("pikpak", &script);
    settings.rclone_pikpak_upload_concurrency = 32;
    settings.rclone_pikpak_chunk_size = "32Mi".to_owned();
    settings.rclone_transfers = 4;
    let entries = vec![
        ("vh1".to_owned(), file1.clone()),
        ("vh2".to_owned(), file2.clone()),
    ];
    for (budget_mib, expected_concurrency, expected_flag) in
        [(64u64, 2usize, "2"), (256, 8, "8"), (512, 16, "16")]
    {
        let _ = std::fs::remove_file(state.join("commands.log"));
        let cache = UploadSessionCache::with_cancel_event(None);
        cache.set_budget(UploadBudget::new(4, budget_mib * mib));
        let options = UploadBatchOptions {
            session_cache: Some(cache.clone()),
            ..UploadBatchOptions::default()
        };
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            upload_file_batch(&downloads, "alice", &entries, &settings, None, &options),
        )
        .await
        .unwrap_or_else(|_| panic!("upload under {budget_mib} MiB budget deadlocked"));
        assert!(
            result.error.is_empty(),
            "budget={budget_mib} error={}",
            result.error
        );
        assert_eq!(result.uploaded_viewkeys.len(), 2);
        let copy_line = last_recorded_copy_command(&state);
        assert_eq!(
            last_recorded_flag(&copy_line, "--pikpak-upload-concurrency").as_deref(),
            Some(expected_flag),
            "budget={budget_mib} line={copy_line}"
        );
        assert_eq!(
            last_recorded_flag(&copy_line, "--transfers").as_deref(),
            Some("1"),
            "budget={budget_mib} line={copy_line}"
        );
        assert_eq!(
            count_recorded_flag(&copy_line, "--pikpak-upload-concurrency"),
            2,
            "downgraded command must override the configured flag; line={copy_line}"
        );
        assert!(
            expected_concurrency as u64 * 32 * mib <= budget_mib * mib,
            "effective concurrency must fit the budget"
        );
        // A second upload on the same cache proves the single-file guard was
        // released and the next reservation does not deadlock.
        let follow_up = tokio::time::timeout(
            Duration::from_secs(30),
            upload_file_batch(
                &downloads,
                "alice",
                &[("vh1".to_owned(), file1.clone())],
                &settings,
                None,
                &options,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("follow-up upload under {budget_mib} MiB deadlocked"));
        assert!(
            follow_up.error.is_empty(),
            "budget={budget_mib} follow-up error={}",
            follow_up.error
        );
        assert_eq!(follow_up.uploaded_viewkeys, vec!["vh1".to_owned()]);
    }
}

#[tokio::test]
async fn uploader_mock_over_budget_chunk_pins_single_transfer() {
    let mib = 1024 * 1024u64;
    let root = temp_dir("ul-budget-over");
    let script = write_mock_rclone(&root);
    let state = rclone_state(&root);
    let downloads = root.join("downloads");
    std::fs::create_dir_all(&downloads).unwrap();
    let file1 = downloads.join("Over [vo1].mp4");
    let file2 = downloads.join("Over [vo2].mp4");
    let payload = mp4_payload(0xad);
    std::fs::write(&file1, &payload).unwrap();
    std::fs::write(&file2, &payload).unwrap();
    let mut settings = upload_settings("pikpak", &script);
    settings.rclone_pikpak_upload_concurrency = 32;
    settings.rclone_pikpak_chunk_size = "128Mi".to_owned();
    settings.rclone_transfers = 4;
    let cache = UploadSessionCache::with_cancel_event(None);
    cache.set_budget(UploadBudget::new(4, 64 * mib));
    let options = UploadBatchOptions {
        session_cache: Some(cache.clone()),
        ..UploadBatchOptions::default()
    };
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        upload_file_batch(
            &downloads,
            "alice",
            &[
                ("vo1".to_owned(), file1.clone()),
                ("vo2".to_owned(), file2.clone()),
            ],
            &settings,
            None,
            &options,
        ),
    )
    .await
    .expect("over-budget upload must not deadlock");
    assert!(result.error.is_empty(), "error={}", result.error);
    assert_eq!(result.uploaded_viewkeys.len(), 2);
    let copy_line = last_recorded_copy_command(&state);
    assert_eq!(
        last_recorded_flag(&copy_line, "--pikpak-upload-concurrency").as_deref(),
        Some("1"),
        "line={copy_line}"
    );
    assert_eq!(
        last_recorded_flag(&copy_line, "--transfers").as_deref(),
        Some("1"),
        "line={copy_line}"
    );
    assert_eq!(
        last_recorded_flag(&copy_line, "--pikpak-chunk-size").as_deref(),
        Some("128Mi"),
        "line={copy_line}"
    );
    // The guard must be released after the over-budget copy; a reservation
    // whose weight is above the budget still resolves instead of hanging.
    let budget = cache.budget().expect("budget installed");
    let guard = tokio::time::timeout(
        Duration::from_secs(2),
        budget.reserve(1, 128 * mib, None, None),
    )
    .await
    .expect("budget guard was not released")
    .expect("reserve");
    assert_eq!(guard.granted(), 1);
    drop(guard);
}

#[tokio::test]
async fn uploader_mock_default_pikpak_config_scales_with_budget() {
    let mib = 1024 * 1024u64;
    let root = temp_dir("ul-budget-default");
    let script = write_mock_rclone(&root);
    let state = rclone_state(&root);
    let downloads = root.join("downloads");
    std::fs::create_dir_all(&downloads).unwrap();
    let mut entries = Vec::new();
    for index in 0..3 {
        let path = downloads.join(format!("Default {index} [vd{index}].mp4"));
        std::fs::write(&path, mp4_payload(0xae)).unwrap();
        entries.push((format!("vd{index}"), path));
    }
    let mut settings = upload_settings("pikpak", &script);
    assert_eq!(settings.rclone_pikpak_upload_concurrency, 4);
    assert_eq!(settings.rclone_pikpak_chunk_size, "32Mi");
    settings.rclone_transfers = 4;
    for (budget_mib, expected_concurrency, expected_transfers) in
        [(64u64, "2", "1"), (256, "4", "2"), (512, "4", "3")]
    {
        let _ = std::fs::remove_file(state.join("commands.log"));
        let cache = UploadSessionCache::with_cancel_event(None);
        cache.set_budget(UploadBudget::new(4, budget_mib * mib));
        let options = UploadBatchOptions {
            session_cache: Some(cache),
            ..UploadBatchOptions::default()
        };
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            upload_file_batch(&downloads, "alice", &entries, &settings, None, &options),
        )
        .await
        .unwrap_or_else(|_| panic!("default upload under {budget_mib} MiB deadlocked"));
        assert!(
            result.error.is_empty(),
            "budget={budget_mib} error={}",
            result.error
        );
        assert_eq!(result.uploaded_viewkeys.len(), 3);
        let copy_line = last_recorded_copy_command(&state);
        assert_eq!(
            last_recorded_flag(&copy_line, "--pikpak-upload-concurrency").as_deref(),
            Some(expected_concurrency),
            "budget={budget_mib} line={copy_line}"
        );
        assert_eq!(
            last_recorded_flag(&copy_line, "--transfers").as_deref(),
            Some(expected_transfers),
            "budget={budget_mib} line={copy_line}"
        );
        let expected_occurrences = if expected_concurrency == "4" { 1 } else { 2 };
        assert_eq!(
            count_recorded_flag(&copy_line, "--pikpak-upload-concurrency"),
            expected_occurrences,
            "budget={budget_mib} line={copy_line}"
        );
    }
}

#[tokio::test]
async fn uploader_mock_drive_transfers_are_capped_by_budget() {
    let mib = 1024 * 1024u64;
    let root = temp_dir("ul-budget-drive");
    let script = write_mock_rclone(&root);
    let state = rclone_state(&root);
    let downloads = root.join("downloads");
    std::fs::create_dir_all(&downloads).unwrap();
    let mut entries = Vec::new();
    for index in 0..4 {
        let path = downloads.join(format!("Drive {index} [vg{index}].mp4"));
        std::fs::write(&path, mp4_payload(0xaf)).unwrap();
        entries.push((format!("vg{index}"), path));
    }
    let mut settings = upload_settings("gdrive", &script);
    settings.rclone_drive_chunk_size = "64Mi".to_owned();
    settings.rclone_transfers = 8;
    for (budget_mib, expected_transfers) in [(64u64, "1"), (256, "4")] {
        let _ = std::fs::remove_file(state.join("commands.log"));
        let cache = UploadSessionCache::with_cancel_event(None);
        cache.set_budget(UploadBudget::new(8, budget_mib * mib));
        let options = UploadBatchOptions {
            session_cache: Some(cache),
            ..UploadBatchOptions::default()
        };
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            upload_file_batch(&downloads, "alice", &entries, &settings, None, &options),
        )
        .await
        .unwrap_or_else(|_| panic!("drive upload under {budget_mib} MiB deadlocked"));
        assert!(
            result.error.is_empty(),
            "budget={budget_mib} error={}",
            result.error
        );
        assert_eq!(result.uploaded_viewkeys.len(), 4);
        let copy_line = last_recorded_copy_command(&state);
        assert_eq!(
            last_recorded_flag(&copy_line, "--drive-chunk-size").as_deref(),
            Some("64Mi"),
            "line={copy_line}"
        );
        assert_eq!(
            last_recorded_flag(&copy_line, "--transfers").as_deref(),
            Some(expected_transfers),
            "budget={budget_mib} line={copy_line}"
        );
        assert_eq!(
            last_recorded_flag(&copy_line, "--pikpak-upload-concurrency"),
            None,
            "line={copy_line}"
        );
    }
}

#[tokio::test]
async fn mp4_redirect_target_change_with_same_strong_etag_redownloads_full() {
    let old_media = mp4_payload(0x61);
    let new_media = mp4_payload(0x62);
    assert_eq!(old_media.len(), new_media.len());
    let state_media = new_media.clone();
    let seen_ranges = Arc::new(Mutex::new(Vec::<(String, Option<String>)>::new()));
    let seen_log = seen_ranges.clone();
    let server = spawn_handler(move |request| {
        let media = state_media.clone();
        let seen_log = seen_log.clone();
        Box::pin(async move {
            let path = request.uri().path().to_owned();
            let range = header_value(&request, "range");
            seen_log.lock().unwrap().push((path.clone(), range.clone()));
            if path == "/video.mp4" {
                return response(
                    302,
                    &[("Location", "/video-rehosted.mp4".to_owned())],
                    Vec::new(),
                );
            }
            if let Some(range) = range {
                let (start, end) = parse_range_bounds(&range, media.len());
                return response(
                    206,
                    &[
                        ("ETag", "\"same-strong-etag\"".to_owned()),
                        ("Last-Modified", TEST_LAST_MODIFIED.to_owned()),
                        (
                            "Content-Range",
                            format!("bytes {start}-{}/{}", end - 1, media.len()),
                        ),
                        ("Content-Length", (end - start).to_string()),
                    ],
                    media[start..end].to_vec(),
                );
            }
            response(
                200,
                &[
                    ("ETag", "\"same-strong-etag\"".to_owned()),
                    ("Last-Modified", TEST_LAST_MODIFIED.to_owned()),
                    ("Content-Length", media.len().to_string()),
                ],
                media,
            )
        })
    })
    .await;

    let dir = temp_dir("mp4-redirect-change");
    let url = format!("{}/video.mp4", server.base_url);
    let part = write_resume_fixture(
        &dir,
        "vkRedirectSameEtag",
        "Redirect Same Etag",
        &url,
        &old_media[..64],
        old_media.len() as u64,
        "\"same-strong-etag\"",
        TEST_LAST_MODIFIED,
    );
    let mut options = mp4_options(
        &dir,
        "vkRedirectSameEtag",
        "Redirect Same Etag",
        &url,
        "1080p",
    );
    options.partial_path = Some(part);
    options.max_attempts = 2;
    let outcome = download_mp4_with_resume(options).await;
    assert!(outcome.success, "error={}", outcome.error);
    let saved = std::fs::read(outcome.local_path.unwrap()).unwrap();
    assert_eq!(
        saved, new_media,
        "must reject 206 from changed final URL and redownload full new media without mixing"
    );
    let log = seen_ranges.lock().unwrap();
    assert!(
        log.iter()
            .any(|(path, range)| path == "/video-rehosted.mp4" && range.is_some()),
        "initial ranged attempt should have followed redirect: {log:?}"
    );
    assert!(
        log.iter()
            .any(|(path, range)| path == "/video-rehosted.mp4" && range.is_none()),
        "stale checkpoint must fall back to full 200 download: {log:?}"
    );
}
