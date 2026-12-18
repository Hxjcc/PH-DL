//! Exercise real Unix signal delivery in an isolated test process.

use super::*;
use axum::body::Body;
use axum::routing::get;
use futures_util::StreamExt;
use phdl_backend::db::repo::JobItemInput;
use phdl_backend::parsers::client::RawHttpResponse;
use phdl_backend::services::downloader::DownloadOutcome;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::Notify;

#[tokio::test]
async fn sigterm_cancels_download_and_stalled_playback_before_drain() {
    const CHILD: &str = "PHDL_SIGTERM_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let status = tokio::time::timeout(
            Duration::from_secs(20),
            tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "shutdown_tests::sigterm_cancels_download_and_stalled_playback_before_drain",
                ])
                .env(CHILD, "1")
                .kill_on_drop(true)
                .status(),
        )
        .await
        .expect("shutdown test child hung")
        .unwrap();
        assert!(status.success(), "shutdown child exited with {status}");
        return;
    }

    let dir = std::env::temp_dir().join(format!("phdl-term-{}", std::process::id()));
    let env = EnvSettings {
        data_dir: dir.clone(),
        ..EnvSettings::default()
    };
    env.ensure_dirs().unwrap();
    let state = AppState::lightweight(env);
    state.db.connect().await.unwrap();
    let patch = json!({"min_free_disk_gb": 0.0, "uploader_enabled": false});
    state
        .repo
        .patch_settings(patch.as_object().unwrap())
        .await
        .unwrap();
    let settings = state.repo.get_settings().await.unwrap();
    let media = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = format!("http://{}/stall.mp4", media.local_addr().unwrap());
    let upstream = tokio::spawn(async move {
        let router = axum::Router::new().route(
            "/stall.mp4",
            get(|| async {
                let stream =
                    futures_util::stream::once(async { Ok::<_, std::io::Error>(vec![1u8; 4096]) })
                        .chain(futures_util::stream::pending());
                axum::http::Response::builder()
                    .header("content-type", "video/mp4")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }),
        );
        axum::serve(media, router).await.unwrap();
    });
    let definitions = json!({
        "video_title": "Fixture",
        "mediaDefinitions": [{"format": "mp4", "videoUrl": source, "quality": "720"}]
    });
    state.playback.set_media_url_matcher(Arc::new(|url| {
        url.starts_with("http://127.0.0.1:") || url.starts_with("https://www.pornhub.com/")
    }));
    state.set_parser_transport(Some(Arc::new(move |request| {
        let text = format!("<script>var flashvars_123 = {definitions};</script>");
        Box::pin(async move {
            Ok(RawHttpResponse {
                status_code: 200,
                final_url: request.url,
                text,
                ..RawHttpResponse::default()
            })
        })
    })));
    let record = json!({"viewkey": "fixture", "site": "pornhub"});
    let resolved = state
        .playback
        .resolve(record.as_object().unwrap(), &settings)
        .await
        .unwrap();
    let ticket = resolved["sources"][0]["relay_url"]
        .as_str()
        .unwrap()
        .split('/')
        .nth_back(1)
        .unwrap()
        .to_owned();
    let playback = state.playback.clone();
    let app = axum::Router::new().route(
        "/relay",
        get(move || {
            let playback = playback.clone();
            let ticket = ticket.clone();
            async move { playback.stream("fixture", &ticket, 0, None).await }
        }),
    );

    let started = Arc::new(Notify::new());
    let cancelled = Arc::new(Notify::new());
    let entered = started.clone();
    let stopped = cancelled.clone();
    state
        .tasks
        .set_download_override(Some(Arc::new(move |opts| {
            let entered = entered.clone();
            let stopped = stopped.clone();
            Box::pin(async move {
                entered.notify_one();
                opts.cancel_event.unwrap().cancelled().await;
                stopped.notify_one();
                DownloadOutcome {
                    cancelled: true,
                    ..DownloadOutcome::default()
                }
            })
        })));
    let params = json!({"resume_mode": "items", "auto_upload": false});
    let job = state
        .tasks
        .enqueue_job(
            "manual_urls",
            "shutdown",
            params.as_object().unwrap().clone(),
            "manual",
        )
        .await
        .unwrap();
    let item = JobItemInput {
        site: "xhamster".to_owned(),
        viewkey: "xhQueue1".to_owned(),
        title: "Active".to_owned(),
        uploader: "fixture".to_owned(),
        download_url: source,
        ..JobItemInput::default()
    };
    state
        .repo
        .add_job_items_batch(job["id"].as_i64().unwrap(), &[item])
        .await
        .unwrap();
    state.tasks.start();
    state.scheduler.start();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/relay", listener.local_addr().unwrap());
    let server = tokio::spawn(serve_until(listener, app, state.clone(), shutdown_signal()));
    let client = wreq::Client::builder().no_proxy().build().unwrap();
    let response = client
        .request(wreq::Method::GET, &url)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let mut stream = response.bytes_stream();
    assert!(!stream.next().await.unwrap().unwrap().is_empty());
    started.notified().await;
    let pid = std::process::id().to_string();
    let status = tokio::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .await
        .unwrap();
    assert!(status.success());
    tokio::time::timeout(Duration::from_secs(2), cancelled.notified())
        .await
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result, ExitCode::SUCCESS);
    assert_eq!(state.tasks.current_job_id(), None);
    assert_eq!(state.playback.pooled_client_count(), 0);
    assert!(state.db.schema_version().await.is_err());
    upstream.abort();
    std::fs::remove_dir_all(dir).unwrap();
}
