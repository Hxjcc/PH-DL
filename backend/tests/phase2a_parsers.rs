//! Phase 2A parser, filename, challenge, HTTP context, PornHub and xHamster tests.

#![allow(
    clippy::field_reassign_with_default,
    clippy::await_holding_lock,
    clippy::type_complexity
)]

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Map, Value, json};

use phdl_backend::config::SelectorSettings;
use phdl_backend::parsers::challenge;
use phdl_backend::parsers::client::{
    CancelFlag, FetchOptions, RawHttpRequest, RawHttpResponse, SiteHttpError, TaskHttpClientConfig,
    TaskHttpContext, TaskHttpError, TaskTransportFn,
};
use phdl_backend::parsers::pornhub::list_scanner::{
    ScanListOptions, build_target_list_url, extract_target_avatar, extract_target_display_name,
    extract_video_cards_from_list_page, extract_video_links_from_list_page, scan_list_pages,
};
use phdl_backend::parsers::pornhub::target::{
    SubscribeAction, extract_subscribe_action, extract_unsubscribe_action, fetch_subscriptions,
    parse_target_type_from_url, perform_subscribe, perform_unsubscribe, resolve_target_type,
    subscribe_from_action, unsubscribe_pornhub_target,
};
use phdl_backend::parsers::pornhub::video::{
    DetailFetchOptions, collect_video_urls, detect_pornhub_unavailable_reason,
    extract_detail_published_and_duration, extract_flashvars, extract_viewkey_from_url,
    fetch_single_video_detail, is_mp4_media_option, is_video_url, parse_duration_seconds,
    select_best_mp4_option,
};
use phdl_backend::parsers::xhamster::list_scanner::{
    extract_user_shorts_url_from_html, extract_xhamster_video_cards, scan_xhamster_list_pages,
};
use phdl_backend::parsers::xhamster::profile::{
    XhFirstPages, resolve_xhamster_linked_creator_with_profile, resolve_xhamster_target,
    resolve_xhamster_target_with_profile,
};
use phdl_backend::parsers::xhamster::subscriptions::{
    XhSubscribeEntity, check_xhamster_cookie_valid, check_xhamster_cookie_valid_with_context,
    extract_xhamster_subscribe_action, fetch_xhamster_subscriptions,
    fetch_xhamster_subscriptions_detailed, subscribe_xhamster_from_action,
    unsubscribe_xhamster_target,
};
use phdl_backend::parsers::xhamster::url::{
    detect_site_from_url, extract_xhamster_viewkey, is_xhamster_short_url, is_xhamster_url,
    normalize_xhamster_profile_url, parse_xhamster_target_from_url,
};
use phdl_backend::parsers::xhamster::video::{
    XH_SEPARATE_AUDIO_DOWNLOAD_UNSUPPORTED, XhCipherConfig, build_xh_v2_config,
    decode_js_obfuscator_b64, decode_xhamster_hex, decode_xhamster_rev, decode_xhamster_sources,
    decode_xhamster_url, decode_xhamster_v2, default_xh_v2_config,
    extract_profile_meta_from_initials, extract_xhamster_uploader,
    extract_xhamster_uploader_profile, extract_xhamster_v2_config_from_js,
    fetch_xhamster_video_detail, parse_hls_master_variants, prng_bytes, prng_v2_step,
    refresh_xhamster_v2_config_from_html, set_active_xh_v2_config, xh_script_config_cache_clear,
    xh_script_config_cache_contains,
};
use phdl_backend::services::filename::{
    build_temp_filename, build_video_filename, extract_date_from_cdn_url,
    format_remote_video_filename, has_date_prefix, is_valid_video_file, is_within_directory,
    normalize_published_date, normalized_quality, safe_folder_name, sanitize_filename,
    sanitize_filename_component, video_filename_base,
};

static XH_GLOBAL_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn mock_context<F>(mut config: TaskHttpClientConfig, handler: F) -> TaskHttpContext
where
    F: Fn(&RawHttpRequest) -> Result<RawHttpResponse, SiteHttpError> + Send + Sync + 'static,
{
    let handler = Arc::new(handler);
    let transport: TaskTransportFn = Arc::new(move |req| {
        let result = handler(&req);
        Box::pin(async move { result }) as Pin<Box<dyn Future<Output = _> + Send>>
    });
    config = config.transport(transport);
    TaskHttpContext::new(config).expect("mock context")
}

fn test_ctx<F>(site: Option<&str>, handler: F) -> TaskHttpContext
where
    F: Fn(&RawHttpRequest) -> Result<RawHttpResponse, SiteHttpError> + Send + Sync + 'static,
{
    let mut config = TaskHttpClientConfig::default()
        .retry_delay_base(0.0)
        .retry_delay_max(0.0)
        .min_request_interval(0.0);
    if let Some(site) = site {
        config = config.site(site);
    }
    mock_context(config, handler)
}

fn ok_for(req: &RawHttpRequest, text: impl Into<String>) -> RawHttpResponse {
    RawHttpResponse {
        status_code: 200,
        text: text.into(),
        final_url: req.url.clone(),
        location: None,
        set_cookies: Vec::new(),
    }
}

fn empty_context() -> TaskHttpContext {
    test_ctx(None, |req| Ok(ok_for(req, "<html>ok</html>")))
}

const SAMPLE_POW_HTML: &str = r#"<html><body><script>
var p=100;
var s=5;
/* noise */
if ((s>>0)&1) p+=2*3; else p-=1*1;
if ((s>>1)&1) p+=10; else p-=4;
p+=8; n=leastFactor(p);
document.cookie="KEY="+n+"*"+(p/n)+":"+s+":424242:1";
location.reload(true);
</script></body></html>"#;

// ---------------------------------------------------------------------------
// Filename helpers
// ---------------------------------------------------------------------------

#[test]
fn filename_date_and_remote_name_helpers_match_python() {
    assert_eq!(
        normalize_published_date(Some("2026-10-05T10:35:49+00:00")),
        "2026-10-05"
    );
    assert_eq!(normalize_published_date(Some("2026-10-05")), "2026-10-05");
    assert_eq!(normalize_published_date(Some("10/05/2026")), "2026-10-05");
    assert_eq!(normalize_published_date(Some("invalid")), "");
    assert_eq!(normalize_published_date(Some("2026-02-31")), "");

    assert_eq!(
        extract_date_from_cdn_url(Some(
            "https://ew.phncdn.com/c6541/videos/202611/18/69678175/180P_225K_69678175.webm"
        )),
        "2026-11-18"
    );
    assert_eq!(
        extract_date_from_cdn_url(Some("https://example.com/no-date.jpg")),
        ""
    );

    assert!(!has_date_prefix(Some("Clip Title [6ac37ac96f248].mp4")));
    assert!(has_date_prefix(Some(
        "2026-10-05_Clip Title [6ac37ac96f248].mp4"
    )));
    assert!(has_date_prefix(Some(
        "pikpak:Pornhub/alice/2026-10-05_Clip Title [6ac37ac96f248].mp4"
    )));
    assert!(has_date_prefix(Some(
        "[2026-10-05] Clip Title [6ac37ac96f248].mp4"
    )));

    assert_eq!(
        format_remote_video_filename(
            "Clip Title [vk1].mp4",
            Some("2026-10-05T10:35:49+00:00"),
            240
        ),
        "2026-10-05_Clip Title [vk1].mp4"
    );
    assert_eq!(
        format_remote_video_filename("2026-10-05_Clip Title [vk1].mp4", Some("2026-10-05"), 240),
        "2026-10-05_Clip Title [vk1].mp4"
    );
    let long_name = format!("{} [vk_long].mp4", "超长标题".repeat(25));
    let capped = format_remote_video_filename(&long_name, Some("2026-10-05"), 120);
    assert!(capped.starts_with("2026-10-05_"));
    assert!(capped.ends_with(" [vk_long].mp4"));
    assert!(capped.len() <= 120);
}

#[test]
fn filename_sanitization_quality_folder_and_video_validation() {
    assert_eq!(sanitize_filename("CON.txt", 200), "_CON.txt");
    assert_eq!(sanitize_filename("com1", 200), "_com1");
    assert_eq!(sanitize_filename("COM1.mp4", 200), "_COM1.mp4");
    assert_eq!(
        sanitize_filename("a/b\\c:d*e?f\"g<h>i|j", 200),
        "abcdefghij"
    );
    assert_eq!(sanitize_filename("ctrl\u{01}chars", 200), "ctrlchars");
    assert_eq!(sanitize_filename_component("  hello.  "), "hello");
    assert_eq!(sanitize_filename("....", 200), "downloaded_video.mp4");
    assert!(sanitize_filename(&"测".repeat(100), 50).len() <= 50);

    assert_eq!(video_filename_base("Title", "vk1"), "Title [vk1]");
    assert_eq!(build_video_filename("Title", "vk1"), "Title [vk1].mp4");
    assert_eq!(build_temp_filename("Title", "vk1"), "Title [vk1].mp4.tmp");
    assert_eq!(normalized_quality("1080p"), "1080");
    assert_eq!(normalized_quality(" 720P "), "720");
    assert_eq!(normalized_quality("0p"), "");
    assert_eq!(normalized_quality("auto"), "");

    assert_eq!(
        safe_folder_name(
            Some("miuzxc"),
            "creator",
            "xhamster",
            Some("https://xhamster.com/videos/a-xhY5dHH")
        ),
        "miuzxc"
    );
    assert_eq!(
        safe_folder_name(
            Some("miuzxc"),
            "creator",
            "xhamster",
            Some("https://xhamster.com/shorts/a-xhWCM4Ob")
        ),
        "miuzxc/shorts"
    );
    assert_eq!(
        safe_folder_name(Some("alice"), "favorites", "pornhub", None),
        "alice_favorites"
    );
    assert_eq!(
        safe_folder_name(None, "liked", "pornhub", None),
        "My_Liked_Videos"
    );
    assert_eq!(
        safe_folder_name(None, "favorites", "xhamster", None),
        "My_Favorites"
    );

    let base = std::env::temp_dir().join(format!(
        "phdl-phase2a-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&base).unwrap();
    let valid_mp4 = base.join("clip.mp4");
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&16u32.to_be_bytes());
    bytes.extend_from_slice(b"ftypisom\x00\x00\x02\x00");
    bytes.extend_from_slice(&12u32.to_be_bytes());
    bytes.extend_from_slice(b"moov\x00\x00\x00\x00");
    bytes.extend_from_slice(&16u32.to_be_bytes());
    bytes.extend_from_slice(b"mdat01234567");
    std::fs::write(&valid_mp4, &bytes).unwrap();
    assert!(is_valid_video_file(
        &valid_mp4,
        10,
        Some(bytes.len() as u64)
    ));
    assert!(!is_valid_video_file(&valid_mp4, 10, Some(1)));
    assert!(is_within_directory(&valid_mp4, &base));
    assert!(!is_within_directory(&base, &valid_mp4));
    let incomplete = base.join("incomplete.mp4");
    std::fs::write(&incomplete, &bytes[..20]).unwrap();
    assert!(!is_valid_video_file(&incomplete, 1, None));
    let _ = std::fs::remove_dir_all(&base);
}

// ---------------------------------------------------------------------------
// PoW challenge
// ---------------------------------------------------------------------------

#[test]
fn pow_challenge_detection_solving_and_cookie_extraction() {
    assert!(challenge::is_challenge(SAMPLE_POW_HTML));
    assert!(!challenge::is_challenge(
        "<html><body>normal page</body></html>"
    ));
    assert_eq!(
        challenge::solve_challenge(SAMPLE_POW_HTML).unwrap(),
        "2*55:5:424242:1"
    );
    let unsafe_html = r#"<script>var p=9007199254740992;
        var s=1;
        p+=0; n=leastFactor(p);
        document.cookie="KEY="+n+"*"+(p/n)+":"+s+":1:1";</script>"#;
    let err = challenge::solve_challenge(unsafe_html).unwrap_err();
    assert!(err.contains("安全整数范围"));
    let headers = vec![
        "htjschalref=abc123; Path=/".to_owned(),
        "KEY=1*2:3:4:1; HttpOnly".to_owned(),
    ];
    assert_eq!(
        challenge::extract_set_cookie(&headers, "htjschalref").as_deref(),
        Some("abc123")
    );
    assert_eq!(challenge::extract_set_cookie(&headers, "missing"), None);
}

// ---------------------------------------------------------------------------
// TaskHttpContext
// ---------------------------------------------------------------------------

#[tokio::test]
async fn task_http_context_pins_and_shares_pow_and_session_cookies() {
    let calls: Arc<Mutex<Vec<BTreeMap<String, String>>>> = Arc::new(Mutex::new(Vec::new()));
    let responses: Arc<Mutex<Vec<RawHttpResponse>>> = Arc::new(Mutex::new(vec![
        RawHttpResponse {
            status_code: 200,
            text: SAMPLE_POW_HTML.to_owned(),
            final_url: "https://www.pornhub.com/page1".to_owned(),
            location: None,
            set_cookies: vec!["htjschalref=abc123; Path=/".to_owned()],
        },
        RawHttpResponse {
            status_code: 200,
            text: "<html>ok1</html>".to_owned(),
            final_url: "https://www.pornhub.com/page1".to_owned(),
            location: None,
            set_cookies: Vec::new(),
        },
        RawHttpResponse {
            status_code: 200,
            text: "<html>ok2</html>".to_owned(),
            final_url: "https://www.pornhub.com/page2".to_owned(),
            location: None,
            set_cookies: Vec::new(),
        },
    ]));
    let calls_clone = calls.clone();
    let responses_clone = responses.clone();
    let ctx = mock_context(
        TaskHttpClientConfig::default()
            .cookie_str("sess=base1")
            .retry_delay_base(0.0)
            .retry_delay_max(0.0)
            .min_request_interval(0.0),
        move |req| {
            calls_clone.lock().unwrap().push(req.cookies.clone());
            let mut queue = responses_clone.lock().unwrap();
            Ok(queue.remove(0))
        },
    );

    let res1 = ctx
        .fetch_with_pow("https://www.pornhub.com/page1", FetchOptions::get())
        .await
        .unwrap();
    assert_eq!(res1.text, "<html>ok1</html>");
    assert_eq!(res1.challenge_solves, 1);
    let res2 = ctx
        .fetch_with_pow("https://www.pornhub.com/page2", FetchOptions::get())
        .await
        .unwrap();
    assert_eq!(res2.text, "<html>ok2</html>");
    assert_eq!(res2.challenge_solves, 0);

    let recorded = calls.lock().unwrap();
    assert_eq!(recorded.len(), 3);
    assert_eq!(recorded[0].get("sess").map(String::as_str), Some("base1"));
    assert_eq!(recorded[0].get("KEY"), None);
    assert_eq!(
        recorded[1].get("KEY").map(String::as_str),
        Some("2*55:5:424242:1")
    );
    assert_eq!(
        recorded[1].get("htjschalref").map(String::as_str),
        Some("abc123")
    );
    assert_eq!(
        recorded[2].get("KEY").map(String::as_str),
        Some("2*55:5:424242:1")
    );
    assert_eq!(
        recorded[2].get("htjschalref").map(String::as_str),
        Some("abc123")
    );
}

#[tokio::test]
async fn task_http_context_absorbs_response_cookies_and_deletions() {
    let ctx = empty_context();
    ctx.absorb_set_cookies(&[
        "sessid=session-123; Path=/; HttpOnly".to_owned(),
        "platform=desktop; Path=/".to_owned(),
    ]);
    let seen: Arc<Mutex<Vec<BTreeMap<String, String>>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_clone = seen.clone();
    let ctx = mock_context(
        TaskHttpClientConfig::default()
            .cookie_str("sess=base")
            .retry_delay_base(0.0)
            .retry_delay_max(0.0)
            .min_request_interval(0.0),
        move |req| {
            seen_clone.lock().unwrap().push(req.cookies.clone());
            Ok(ok_for(req, "<html>ok</html>"))
        },
    );
    ctx.absorb_set_cookies(&[
        "sessid=session-123; Path=/; HttpOnly".to_owned(),
        "platform=desktop; Path=/".to_owned(),
    ]);
    let res = ctx
        .get("https://www.pornhub.com/model/alice/videos")
        .await
        .unwrap();
    assert_eq!(res.status_code, 200);
    let first = seen.lock().unwrap()[0].clone();
    assert_eq!(first.get("sess").map(String::as_str), Some("base"));
    assert_eq!(first.get("sessid").map(String::as_str), Some("session-123"));
    assert_eq!(first.get("platform").map(String::as_str), Some("desktop"));
    assert!(ctx.cookie_string(true).contains("sessid=session-123"));

    let ctx = mock_context(
        TaskHttpClientConfig::default()
            .cookie_str("session=base; KEY=base-key; other=keep")
            .retry_delay_base(0.0)
            .retry_delay_max(0.0)
            .min_request_interval(0.0),
        |req| Ok(ok_for(req, "ok")),
    );
    ctx.set_pow_cookie("KEY", "old-pow");
    ctx.absorb_set_cookies(&["session=from-session".to_owned()]);
    ctx.absorb_set_cookies(&[
        "session=gone; Max-Age=-2".to_owned(),
        "KEY=gone; Expires=Thu, 01 Jan 1970 00:00:00 GMT".to_owned(),
    ]);
    assert_eq!(ctx.merged_cookies(None, true).len(), 1);
    assert_eq!(
        ctx.merged_cookies(None, true)
            .get("other")
            .map(String::as_str),
        Some("keep")
    );
    assert_eq!(ctx.cookie_string(false), "other=keep");
    assert_eq!(
        ctx.deleted_cookies_snapshot(),
        BTreeSet::from(["KEY".to_owned(), "session".to_owned()])
    );
    assert!(ctx.pow_cookies_snapshot().is_empty());
    assert!(ctx.session_cookies_snapshot().is_empty());
    ctx.absorb_set_cookies(&["session=reissued; Max-Age=100".to_owned()]);
    let merged = ctx.merged_cookies(None, true);
    assert_eq!(merged.get("other").map(String::as_str), Some("keep"));
    assert_eq!(merged.get("session").map(String::as_str), Some("reissued"));
    assert_eq!(
        ctx.deleted_cookies_snapshot(),
        BTreeSet::from(["KEY".to_owned()])
    );
}

#[tokio::test]
async fn concurrent_pow_challenges_use_single_flight_solver() {
    let challenged: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let challenged_clone = challenged.clone();
    let ctx = Arc::new(test_ctx(None, move |req| {
        let mut state = challenged_clone.lock().unwrap();
        let first = state.insert(req.url.clone());
        drop(state);
        if first {
            let mut response = ok_for(req, SAMPLE_POW_HTML);
            response.set_cookies = vec!["htjschalref=abc123; Path=/".to_owned()];
            Ok(response)
        } else {
            Ok(ok_for(req, "<html>ok</html>"))
        }
    }));
    let futures = (0..5).map(|idx| {
        let ctx = ctx.clone();
        async move {
            ctx.fetch_with_pow(
                &format!("https://www.pornhub.com/video/{idx}"),
                FetchOptions::get().max_retries(0),
            )
            .await
        }
    });
    let results = futures_util::future::join_all(futures).await;
    assert!(results.iter().all(|result| result.is_ok()));
    assert_eq!(ctx.challenge_solve_count(), 1);
    assert_eq!(ctx.challenge_reuse_count(), 4);
    assert_eq!(
        ctx.get_pow_cookie("KEY").as_deref(),
        Some("2*55:5:424242:1")
    );
}

#[tokio::test]
async fn task_http_context_retries_403_and_reports_connection_detail() {
    let logs: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let logs_clone = logs.clone();
    let attempts = Arc::new(Mutex::new(0usize));
    let attempts_clone = attempts.clone();
    let ctx = mock_context(
        TaskHttpClientConfig::default()
            .cookie_str("sess=base")
            .max_retries(2)
            .retry_delay_base(0.0)
            .retry_delay_max(0.0)
            .min_request_interval(0.0)
            .on_log(move |level, message| {
                logs_clone
                    .lock()
                    .unwrap()
                    .push((level.to_owned(), message.to_owned()));
            }),
        move |req| {
            let mut count = attempts_clone.lock().unwrap();
            *count += 1;
            if *count <= 2 {
                let mut response = ok_for(req, "<html>forbidden</html>");
                response.status_code = 403;
                Ok(response)
            } else {
                Ok(ok_for(req, "<html>recovered</html>"))
            }
        },
    );
    ctx.set_pow_cookie("KEY", "stale-key");
    let res = ctx
        .fetch_with_pow(
            "https://www.pornhub.com/model/alice/videos",
            FetchOptions::get().log_label("列表第 1 页"),
        )
        .await
        .unwrap();
    assert_eq!(res.status_code, 200);
    assert!(res.retried);
    assert_eq!(*attempts.lock().unwrap(), 3);
    assert!(!ctx.has_pow_cookie("KEY"));
    assert!(
        logs.lock()
            .unwrap()
            .iter()
            .any(|(_, message)| message.contains("HTTP 403"))
    );

    let ctx = test_ctx(None, |_req| {
        Err(SiteHttpError::Request(
            "curl: (56) Recv failure: Connection reset by peer".to_owned(),
        ))
    });
    let err = ctx
        .fetch_with_pow(
            "https://www.pornhub.com/view_video.php?viewkey=vk1",
            FetchOptions::get().max_retries(0),
        )
        .await
        .unwrap_err();
    assert!(err.message().contains("Connection reset by peer"));
}

#[tokio::test]
async fn task_http_context_honors_cancellation_flag() {
    let cancel = CancelFlag::new();
    cancel.cancel();
    let ctx = mock_context(
        TaskHttpClientConfig::default()
            .cancel(cancel.clone())
            .retry_delay_base(0.0)
            .retry_delay_max(0.0)
            .min_request_interval(0.0),
        |_req| Err(SiteHttpError::Request("must not be called".to_owned())),
    );
    let err = ctx
        .get("https://www.pornhub.com/model/alice/videos")
        .await
        .unwrap_err();
    assert!(err.is_cancelled());
    assert_eq!(err.message(), "操作已取消");
}

#[tokio::test]
async fn task_http_context_supports_post_form_json_headers_referer_and_redirect_control() {
    let seen: Arc<Mutex<Vec<(String, String, Option<String>, BTreeMap<String, String>)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let seen_clone = seen.clone();
    let ctx = test_ctx(Some("pornhub"), move |req| {
        let mut headers = BTreeMap::new();
        for (key, value) in &req.headers {
            headers.insert(key.clone(), value.clone());
        }
        seen_clone.lock().unwrap().push((
            req.method.clone(),
            req.url.clone(),
            req.body
                .as_ref()
                .map(|body| String::from_utf8_lossy(body).into_owned()),
            headers,
        ));
        if req.url.ends_with("/redirect") {
            let mut response = ok_for(req, "redirecting");
            response.status_code = 302;
            response.location = Some("/target".to_owned());
            return Ok(response);
        }
        Ok(ok_for(req, "ok"))
    });
    let form = ctx
        .fetch_with_pow(
            "https://www.pornhub.com/api/form",
            FetchOptions::post()
                .header("Content-Type", "application/x-www-form-urlencoded")
                .header("X-Test", "yes")
                .referer("https://www.pornhub.com/model/alice/videos")
                .body_text("a=1&b=two"),
        )
        .await
        .unwrap();
    assert_eq!(form.status_code, 200);
    let json = ctx
        .post_json(
            "https://www.pornhub.com/api/json",
            &json!({"hello": "世界", "n": 2}),
        )
        .await
        .unwrap();
    assert_eq!(json.status_code, 200);
    let no_follow = ctx
        .fetch_with_pow(
            "https://www.pornhub.com/redirect",
            FetchOptions::get().follow_redirects(false),
        )
        .await
        .unwrap();
    assert_eq!(no_follow.status_code, 302);
    assert_eq!(no_follow.final_url, "https://www.pornhub.com/redirect");
    let followed = ctx.get("https://www.pornhub.com/redirect").await.unwrap();
    assert_eq!(followed.status_code, 200);
    assert_eq!(followed.final_url, "https://www.pornhub.com/target");

    let recorded = seen.lock().unwrap();
    assert_eq!(recorded[0].0, "POST");
    assert_eq!(recorded[0].2.as_deref(), Some("a=1&b=two"));
    assert_eq!(
        recorded[0].3.get("Referer").map(String::as_str),
        Some("https://www.pornhub.com/model/alice/videos")
    );
    assert_eq!(recorded[0].3.get("X-Test").map(String::as_str), Some("yes"));
    assert_eq!(
        recorded[0].3.get("Content-Type").map(String::as_str),
        Some("application/x-www-form-urlencoded")
    );
    assert_eq!(recorded[1].0, "POST");
    assert_eq!(
        recorded[1].3.get("Content-Type").map(String::as_str),
        Some("application/json")
    );
    let parsed: Value = serde_json::from_str(recorded[1].2.as_deref().unwrap()).unwrap();
    assert_eq!(parsed["hello"], "世界");
}

// ---------------------------------------------------------------------------
// Video helpers and detail parsing
// ---------------------------------------------------------------------------

#[test]
fn collect_video_urls_handles_mixed_sites_embeds_comments_and_duplicates() {
    let xh_modern = "https://xhamster.com/videos/some-great-video-title-xhOwQIZ";
    let xh_dup = "https://zh.xhamster.com/videos/other-slug-xhOwQIZ?foo=1";
    let xh_legacy = "https://xhamster42.desi/videos/old-video-12345678";
    let ph_vid = "https://www.pornhub.com/view_video.php?viewkey=ph64abcdef1234";
    let invalid = "https://example.com/videos/foo-xhOwQIZ";
    assert!(is_xhamster_url(Some(xh_modern)));
    assert!(is_video_url(xh_modern));
    assert!(is_video_url(xh_legacy));
    assert_eq!(
        extract_xhamster_viewkey(Some(xh_modern)),
        Some("xhOwQIZ".to_owned())
    );
    assert_eq!(
        extract_viewkey_from_url(Some(xh_modern)),
        Some("xhOwQIZ".to_owned())
    );
    assert_eq!(
        extract_xhamster_viewkey(Some(xh_legacy)),
        Some("xh_12345678".to_owned())
    );
    let (urls, ignored) = collect_video_urls([
        xh_modern,
        xh_dup,
        xh_legacy,
        ph_vid,
        invalid,
        "# comment",
        "",
    ]);
    assert_eq!(ignored, 1);
    assert_eq!(urls, vec![xh_modern, xh_legacy, ph_vid]);

    assert!(is_video_url(
        "https://www.pornhub.com/view_video.php?viewkey=vk1"
    ));
    assert!(is_video_url("https://pornhub.com/embed/vk2"));
    assert!(is_video_url("https://de.pornhub.com/shorties/vk3"));
    assert!(!is_video_url(
        "https://evil.example/view_video.php?viewkey=vk4"
    ));
    assert!(!is_video_url(
        "https://pornhub.com.evil.example/view_video.php?viewkey=vk5"
    ));
    assert!(detect_site_from_url(Some(xh_modern)) == "xhamster");
    assert!(detect_site_from_url(Some(ph_vid)) == "pornhub");
    let (short_urls, ignored) = collect_video_urls([
        "https://xhamster.com/shorts/wet-fucked-parking-lot-xhWCM4Ob",
        "https://xhamster.com/videos/full-clip-xhY5dHH",
    ]);
    assert_eq!(ignored, 0);
    assert_eq!(short_urls.len(), 2);
    assert!(is_xhamster_short_url(Some(
        "https://xhamster.com/shorts/wet-fucked-parking-lot-xhWCM4Ob"
    )));
    assert!(!is_xhamster_short_url(Some(
        "https://xhamster.com/videos/full-clip-xhY5dHH"
    )));
}

#[test]
fn duration_parsing_supports_all_documented_formats() {
    assert_eq!(parse_duration_seconds("12:39"), 759);
    assert_eq!(parse_duration_seconds("1:05:20"), 3920);
    assert_eq!(parse_duration_seconds("PT00H20M15S"), 1215);
    assert_eq!(parse_duration_seconds("PT1H02M05S"), 3725);
    assert_eq!(parse_duration_seconds("900"), 900);
    assert_eq!(parse_duration_seconds(""), 0);
    assert_eq!(parse_duration_seconds(&json!(460)), 460);
    assert_eq!(parse_duration_seconds(&json!(-5)), 0);
    assert_eq!(parse_duration_seconds(&json!(true)), 0);
    assert_eq!(parse_duration_seconds(&json!("PT15S")), 15);
}

#[test]
fn flashvars_balanced_brackets_and_mp4_quality_selection() {
    let payload = json!({
        "video_title": "Part 1; Part 2; Best!",
        "mediaDefinitions": [{"remote": true, "videoUrl": "https://www.pornhub.com/get_media"}]
    });
    let html = format!("<script>var flashvars_12345 = {payload}; var next = 1;</script>");
    let parsed = extract_flashvars(&html, "", None).unwrap();
    assert_eq!(parsed["video_title"], "Part 1; Part 2; Best!");

    let opts: Vec<Map<String, Value>> = vec![
        json!({"videoUrl": "https://cdn.example/fake.mp4/master.m3u8", "quality": "2160", "format": "mp4"}).as_object().unwrap().clone(),
        json!({"videoUrl": "https://cdn.example/master.m3u8", "quality": "2160", "format": "hls"}).as_object().unwrap().clone(),
        json!({"videoUrl": "https://cdn.example/clip.webm", "quality": "1440", "format": "webm"}).as_object().unwrap().clone(),
        json!({"videoUrl": "https://cdn.example/clip_1080.mp4?t=1", "quality": "1080", "format": "mp4"}).as_object().unwrap().clone(),
        json!({"videoUrl": "https://cdn.example/clip_720.mp4?t=1", "quality": "720", "format": "mp4"}).as_object().unwrap().clone(),
    ];
    assert!(!is_mp4_media_option(&opts[0]));
    assert!(is_mp4_media_option(&opts[3]));

    let (url, quality, err) = select_best_mp4_option(&opts, None);
    assert!(err.is_none());
    assert_eq!(
        url.as_deref(),
        Some("https://cdn.example/clip_1080.mp4?t=1")
    );
    assert_eq!(quality.as_deref(), Some("1080p"));

    let preferred_720 = BTreeSet::from(["720".to_owned()]);
    let (url2, quality2, err2) = select_best_mp4_option(&opts, Some(&preferred_720));
    assert!(err2.is_none());
    assert_eq!(
        url2.as_deref(),
        Some("https://cdn.example/clip_720.mp4?t=1")
    );
    assert_eq!(quality2.as_deref(), Some("720p"));

    // Multiple preferences fall back to the next available requested quality.
    let preferred_multi = BTreeSet::from(["2160".to_owned(), "1080".to_owned()]);
    let (url3, quality3, err3) = select_best_mp4_option(&opts, Some(&preferred_multi));
    assert!(err3.is_none());
    assert_eq!(
        url3.as_deref(),
        Some("https://cdn.example/clip_1080.mp4?t=1")
    );
    assert_eq!(quality3.as_deref(), Some("1080p"));

    let preferred_4k = BTreeSet::from(["2160".to_owned()]);
    let (url4, _, err4) = select_best_mp4_option(&opts, Some(&preferred_4k));
    assert!(url4.is_none());
    assert!(err4.unwrap().contains("2160p"));
}

#[test]
fn detail_date_duration_and_unavailable_reason_detection() {
    let list_html = r#"
    <ul id="mostRecentVideosSection" class="videos">
      <li class="pcVideoListItem videoBox" data-video-vkey="vkMedia1">
        <a href="/view_video.php?viewkey=vkMedia1" title="Mediabook Priority">
          <img
            src="https://pix-cdn77.phncdn.com/c6531/videos/202611/25/999/thumb.jpg"
            data-mediabook="https://ew.phncdn.com/c6541/videos/202610/05/64738365/180P_225K.webm"
          />
          <var class="duration">20:15</var>
        </a>
      </li>
      <li class="pcVideoListItem videoBox" data-video-vkey="vkImg2">
        <a href="/view_video.php?viewkey=vkImg2" title="Image Fallback">
          <img src="https://ei.phncdn.com/videos/202311/05/442477291/original/0.jpg" />
          <var class="duration">1:02:03</var>
        </a>
      </li>
    </ul>
    "#;
    let cards = extract_video_cards_from_list_page(list_html, &SelectorSettings::default(), None);
    assert_eq!(
        cards,
        vec![
            (
                "vkMedia1".to_owned(),
                "https://www.pornhub.com/view_video.php?viewkey=vkMedia1".to_owned(),
                "Mediabook Priority".to_owned(),
                "2026-10-05".to_owned(),
                1215
            ),
            (
                "vkImg2".to_owned(),
                "https://www.pornhub.com/view_video.php?viewkey=vkImg2".to_owned(),
                "Image Fallback".to_owned(),
                "2023-11-05".to_owned(),
                3723
            ),
        ]
    );

    let detail_ld = r#"
    <html><head>
      <script type="application/ld+json">
        {"@type":"VideoObject","uploadDate":"2026-10-05T10:35:49+00:00","duration":"PT00H20M15S"}
      </script>
    </head><body></body></html>
    "#;
    assert_eq!(
        extract_detail_published_and_duration(detail_ld, None),
        ("2026-10-05".to_owned(), 1215)
    );
    let fallback = r#"<span class="trustSignalsDate">Submitted: 11/18/2026</span>"#;
    let vdata = json!({"video_duration": "633"})
        .as_object()
        .unwrap()
        .clone();
    assert_eq!(
        extract_detail_published_and_duration(fallback, Some(&vdata)),
        ("2026-11-18".to_owned(), 633)
    );

    let disabled_html = r#"<html><head><title>Video Disabled - Pornhub.com</title></head><body>
        <div class="removed"><div class="notice video-notice"><p><span>This video has been disabled</span></p></div></div>
        </body></html>"#;
    assert_eq!(
        detect_pornhub_unavailable_reason(disabled_html, None),
        Some(("视频已被禁用/下架".to_owned(), true))
    );
    let removed = r#"<div class="video-notice">This video has been removed</div>"#;
    assert_eq!(
        detect_pornhub_unavailable_reason(removed, None),
        Some(("视频已下架/删除".to_owned(), true))
    );
    let pending = r#"<div class="video-notice">This video is pending review</div>"#;
    assert_eq!(
        detect_pornhub_unavailable_reason(pending, None),
        Some(("视频审核中，暂不可用".to_owned(), true))
    );
    let private = r#"<div class="video-notice">This video is private</div>"#;
    assert_eq!(
        detect_pornhub_unavailable_reason(private, None),
        Some(("私密视频，无权访问".to_owned(), true))
    );
    let geo = r#"<div class="geoBlocked">This video is not available in your country</div>"#;
    assert_eq!(
        detect_pornhub_unavailable_reason(geo, None),
        Some(("当前地区不可用 (地区限制)".to_owned(), false))
    );
    let geo_flag = json!({"video_unavailable_country": true})
        .as_object()
        .unwrap()
        .clone();
    assert_eq!(
        detect_pornhub_unavailable_reason("", Some(&geo_flag)),
        Some(("当前地区不可用 (地区限制)".to_owned(), false))
    );
    let unavailable = r#"<div class="videoUnavailable">Video unavailable here</div>"#;
    assert_eq!(
        detect_pornhub_unavailable_reason(unavailable, None),
        Some(("视频不可用/已下架".to_owned(), true))
    );
    let title_only = "<html><head><title>Video Removed - Pornhub.com</title></head></html>";
    assert_eq!(
        detect_pornhub_unavailable_reason(title_only, None),
        Some(("视频已下架/删除".to_owned(), true))
    );
}

#[tokio::test]
async fn fetch_pornhub_detail_uses_flashvars_get_media_and_quality_preferences() {
    let page_url = "https://www.pornhub.com/view_video.php?viewkey=fastpath";
    let media_url = "https://www.pornhub.com/video/get_media?v=fastpath";
    let payload = json!({
        "video_title": "Fast &amp; Clean; Title",
        "mediaDefinitions": [
            {"remote": true, "format": "mp4", "videoUrl": media_url}
        ]
    });
    let html = format!("<script>var flashvars_1 = {payload};</script>");
    let html_clone = html.clone();
    let ctx = test_ctx(Some("pornhub"), move |req| {
        if req.url == page_url {
            return Ok(ok_for(req, html_clone.clone()));
        }
        if req.url == media_url {
            let body = json!([
                {"format": "mp4", "quality": "1080", "videoUrl": "https://cdn.example/fast1080.mp4"},
                {"format": "mp4", "quality": "720", "videoUrl": "https://cdn.example/fast720.mp4"}
            ])
            .to_string();
            return Ok(ok_for(req, body));
        }
        Err(SiteHttpError::InvalidUrl(format!(
            "unexpected url: {}",
            req.url
        )))
    });
    let options = DetailFetchOptions::default()
        .uploader_hint("alice", "model")
        .preferred_qualities_strs(["2160", "1080"])
        .include_mp4_sources(true);
    let detail =
        fetch_single_video_detail(&ctx, page_url, &SelectorSettings::default(), &options).await;
    assert!(detail.error.is_none());
    assert_eq!(detail.title, "Fast & Clean; Title");
    assert_eq!(detail.uploader_username, "alice");
    assert_eq!(detail.uploader_type, "model");
    assert_eq!(detail.quality, "1080p");
    assert_eq!(
        detail.download_url.as_deref(),
        Some("https://cdn.example/fast1080.mp4")
    );
    assert_eq!(detail.mp4_sources.len(), 2);
    assert_eq!(detail.mp4_sources[0].quality, "1080p");
    assert_eq!(detail.video_format, "mp4");

    let ctx_dom = test_ctx(Some("pornhub"), move |req| {
        if req.url == "https://www.pornhub.com/view_video.php?viewkey=domfallback" {
            let html = r#"<script>var flashvars_1 = {"mediaDefinitions":[{"remote":true,"format":"mp4","videoUrl":"https://www.pornhub.com/video/get_media?v=domfallback"}]};</script>
                <h1 class="title"><span class="inlineFree">DOM Title</span></h1>
                <div class="userInfo"><a href="/model/alice">Alice</a></div>"#;
            return Ok(ok_for(req, html));
        }
        if req.url == "https://www.pornhub.com/video/get_media?v=domfallback" {
            return Ok(ok_for(
                req,
                json!([{"format":"mp4","quality":"1080","videoUrl":"https://cdn.example/domfallback.mp4"}]).to_string(),
            ));
        }
        Err(SiteHttpError::InvalidUrl("unexpected".to_owned()))
    });
    let detail = fetch_single_video_detail(
        &ctx_dom,
        "https://www.pornhub.com/view_video.php?viewkey=domfallback",
        &SelectorSettings::default(),
        &DetailFetchOptions::default(),
    )
    .await;
    assert!(detail.error.is_none());
    assert_eq!(detail.title, "DOM Title");
    assert_eq!(detail.uploader_username, "alice");
    assert_eq!(detail.uploader_type, "model");
    assert_eq!(detail.quality, "1080p");

    let ctx_skip = test_ctx(Some("pornhub"), |req| {
        if req.url.ends_with("viewkey=nodom") {
            return Ok(ok_for(
                req,
                r#"<script>var flashvars_1 = {"mediaDefinitions":[{"remote":true,"format":"mp4","videoUrl":"https://www.pornhub.com/video/get_media?v=nodom"}]};</script>"#,
            ));
        }
        Ok(ok_for(
            req,
            json!([{"format":"mp4","quality":"1440","videoUrl":"https://cdn.example/nodom.mp4"}])
                .to_string(),
        ))
    });
    let detail = fetch_single_video_detail(
        &ctx_skip,
        "https://www.pornhub.com/view_video.php?viewkey=nodom",
        &SelectorSettings::default(),
        &DetailFetchOptions::default().skip_dom(true),
    )
    .await;
    assert!(detail.error.is_none());
    assert_eq!(detail.title, "未知标题_nodom");
    assert_eq!(detail.uploader_username, "");
    assert_eq!(detail.quality, "1440p");
    assert_eq!(
        detail.download_url.as_deref(),
        Some("https://cdn.example/nodom.mp4")
    );
}

#[tokio::test]
async fn fetch_pornhub_detail_404_disabled_and_geoblocked_fast_paths() {
    let ctx404 = test_ctx(None, |req| {
        let mut response = ok_for(req, "<html>404 page</html>");
        response.status_code = 404;
        Ok(response)
    });
    let detail = fetch_single_video_detail(
        &ctx404,
        "https://www.pornhub.com/view_video.php?viewkey=deadbeef",
        &SelectorSettings::default(),
        &DetailFetchOptions::default(),
    )
    .await;
    assert!(detail.download_url.is_none());
    assert!(detail.error.unwrap().contains("404"));

    let calls = Arc::new(Mutex::new(0usize));
    let calls_clone = calls.clone();
    let disabled_html = r#"<html><head><title>Video Disabled - Pornhub.com</title></head><body>
        <div class="removed"><div class="notice video-notice"><p><span>This video has been disabled</span></p></div></div>
        </body></html>"#;
    let ctx = test_ctx(None, move |req| {
        *calls_clone.lock().unwrap() += 1;
        Ok(ok_for(req, disabled_html))
    });
    let detail = fetch_single_video_detail(
        &ctx,
        "https://www.pornhub.com/view_video.php?viewkey=disabled01",
        &SelectorSettings::default(),
        &DetailFetchOptions::default(),
    )
    .await;
    assert_eq!(*calls.lock().unwrap(), 1);
    assert!(detail.download_url.is_none());
    assert!(detail.filtered_out);
    assert_eq!(detail.error.as_deref(), Some("视频已被禁用/下架"));

    let geo_calls = Arc::new(Mutex::new(0usize));
    let geo_calls_clone = geo_calls.clone();
    let geo_html = r#"<html><head><title>Clip - Pornhub.com</title></head><body>
        <script>var flashvars_1 = {"video_title": "Clip", "video_unavailable_country": true, "mediaDefinitions": []};</script>
        </body></html>"#;
    let ctx = test_ctx(None, move |req| {
        *geo_calls_clone.lock().unwrap() += 1;
        Ok(ok_for(req, geo_html))
    });
    let detail = fetch_single_video_detail(
        &ctx,
        "https://www.pornhub.com/view_video.php?viewkey=geo01",
        &SelectorSettings::default(),
        &DetailFetchOptions::default(),
    )
    .await;
    assert_eq!(*geo_calls.lock().unwrap(), 1);
    assert!(detail.download_url.is_none());
    assert!(!detail.filtered_out);
    assert_eq!(detail.error.as_deref(), Some("当前地区不可用 (地区限制)"));
}

// ---------------------------------------------------------------------------
// PornHub list scanner, target resolution, subscriptions & subscribe actions
// ---------------------------------------------------------------------------

fn header_dropdown_html() -> &'static str {
    r#"
    <header id="header">
      <div id="headerMenuContainer">
        <ul id="headerMainMenu">
          <li id="menuItem2" class="menu item-2 videos">
            <div class="wideDropdown videos js-dropdown">
              <div id="dropdownHeaderSubMenu" class="headerSubMenu">
                <div class="innerHeaderSubMenu langTextSubMenu">
                  <ul id="hottestMenuSection" class="dropdownHottestVideos videos">
                    <li class="pcVideoListItem videoBox" data-video-vkey="hdrhot1">
                      <a href="/view_video.php?viewkey=hdrhot1" title="Header Hot 1"></a>
                    </li>
                    <li class="pcVideoListItem videoBox" data-video-vkey="hdrhot2">
                      <a href="/view_video.php?viewkey=hdrhot2" title="Header Hot 2"></a>
                    </li>
                  </ul>
                  <ul id="recommMenuSection" class="dropdownReccomendedVideos videos">
                    <li class="pcVideoListItem videoBox" data-video-vkey="hdrrec1">
                      <a href="/view_video.php?viewkey=hdrrec1" title="Header Rec 1"></a>
                    </li>
                    <li class="pcVideoListItem videoBox" data-video-vkey="hdrrec2">
                      <a href="/view_video.php?viewkey=hdrrec2" title="Header Rec 2"></a>
                    </li>
                  </ul>
                </div>
              </div>
            </div>
          </li>
        </ul>
      </div>
    </header>
    "#
}

#[test]
fn pornhub_list_extraction_handles_chrome_fallback_dedup_and_empty_states() {
    let selectors = SelectorSettings::default();
    let items_html: String = (0..40)
        .map(|i| {
            format!(
                r#"<li class="pcVideoListItem videoBox" data-video-vkey="vk{i:03}"><a href="/view_video.php?viewkey=vk{i:03}" title="Title {i}"></a></li>"#
            )
        })
        .collect();
    let chrome_html = format!(
        r#"<ul class="videos row-5-thumbs" id="mostRecentVideosSection">{items_html}</ul>"#
    );
    let extracted = extract_video_links_from_list_page(&chrome_html, &selectors, None);
    assert_eq!(extracted.len(), 40);
    assert_eq!(extracted[0].0, "vk000");
    assert_eq!(extracted[39].0, "vk039");

    let bare_html = r#"<ul class="custom">
        <li data-video-vkey="dup1"><a href="/view_video.php?viewkey=dup1" title="A"></a></li>
        <li data-video-vkey="dup1"><a href="/view_video.php?viewkey=dup1" title="A2"></a></li>
        <li data-video-vkey="uni2"><a href="/view_video.php?viewkey=uni2" title="B"></a></li>
    </ul>"#;
    let bare_res = extract_video_links_from_list_page(bare_html, &selectors, None);
    assert_eq!(
        bare_res
            .iter()
            .map(|item| item.0.as_str())
            .collect::<Vec<_>>(),
        vec!["dup1", "uni2"]
    );

    let untrusted = r#"<li data-video-vkey="fixture"><a href="https://example.test/view_video.php?viewkey=fixture">Video</a></li>"#;
    assert_eq!(
        extract_video_links_from_list_page(untrusted, &selectors, None)[0].1,
        "https://www.pornhub.com/view_video.php?viewkey=fixture"
    );

    let empty_model_html = format!(
        r#"<html><body>{}{}
          <div class="container amateur-videos-page">
            <div id="profileContent" class="claimed profileVideos">
              <div class="profileContentLeft">
                <section id="videosTab" class="clear-both">
                  <div class="sectionWrapper">
                    <div class="profileVids">
                      <div class="nf-wrapper"></div>
                      <div class="emptyBoxWrapper">
                        <span class="emptyIcon video"></span>
                        <p>There are no videos...</p>
                      </div>
                    </div>
                  </div>
                </section>
              </div>
            </div>
            <div class="recommendedVideos">
              <ul class="videos">
                <li class="videoBox" data-video-vkey="recbottom1">
                  <a href="/view_video.php?viewkey=recbottom1" title="Recommended Bottom"></a>
                </li>
              </ul>
            </div>
          </div>
        </body></html>"#,
        header_dropdown_html(),
        ""
    );
    for target_type in [Some("model"), Some("pornstar"), None] {
        assert!(
            extract_video_links_from_list_page(&empty_model_html, &selectors, target_type)
                .is_empty()
        );
    }

    let empty_liked_html = format!(
        r#"<html><body>{}
          <ul id="likedVideosSection" class="videos"></ul>
          <div class="promo"><li data-video-vkey="stray1"><a href="/view_video.php?viewkey=stray1" title="Stray"></a></li></div>
        </body></html>"#,
        header_dropdown_html()
    );
    assert!(
        extract_video_links_from_list_page(&empty_liked_html, &selectors, Some("liked")).is_empty()
    );

    let header_only = format!("<html><body>{}</body></html>", header_dropdown_html());
    assert!(
        extract_video_links_from_list_page(&header_only, &selectors, Some("favorites")).is_empty()
    );

    let populated = format!(
        r#"<html><body>{}
          <div id="profileContent" class="claimed profileVideos">
            <div class="profileVids">
              <div class="videoUList">
                <ul id="mostRecentVideosSection" class="full-row-thumbs videos row-5-thumbs">
                  <li class="pcVideoListItem videoBox" data-video-vkey="realvk1">
                    <a href="/view_video.php?viewkey=realvk1" title="Real Upload 1"></a>
                  </li>
                  <li class="pcVideoListItem videoBox" data-video-vkey="realvk2">
                    <a href="/view_video.php?viewkey=realvk2" title="Real Upload 2"></a>
                  </li>
                </ul>
              </div>
            </div>
          </div>
        </body></html>"#,
        header_dropdown_html()
    );
    let populated_res = extract_video_links_from_list_page(&populated, &selectors, Some("model"));
    assert_eq!(
        populated_res
            .iter()
            .map(|item| item.0.as_str())
            .collect::<Vec<_>>(),
        vec!["realvk1", "realvk2"]
    );

    let title_fallback = r#"
    <ul id="mostRecentVideosSection" class="full-row-thumbs videos row-5-thumbs">
      <li class="pcVideoListItem videoBox" data-video-vkey="6afadbe041ccb">
        <a href="/view_video.php?viewkey=6afadbe041ccb" title=""><img src="x.jpg" /></a>
        <span class="title"><a href="/view_video.php?viewkey=6afadbe041ccb">Forest Title</a></span>
      </li>
    </ul>
    "#;
    assert_eq!(
        extract_video_links_from_list_page(title_fallback, &selectors, None),
        vec![(
            "6afadbe041ccb".to_owned(),
            "https://www.pornhub.com/view_video.php?viewkey=6afadbe041ccb".to_owned(),
            "Forest Title".to_owned()
        )]
    );
}

#[test]
fn pornhub_target_avatar_and_display_name_extraction() {
    let html = r#"
    <div class="nav"><img class="smallAvatar" src="https://ei.phncdn.com/pics/users/default/pornhub/male.jpg" alt="Avatar"></div>
    <div class="previewAvatarPicture">
      <img id="getAvatar" class="jcrop-preview" alt="KKFox baby"
           src="https://ei.phncdn.com/pics/users/0034/0859/9091/avatar97164805/(m=ewILGCjadOf)(mh=feUnLdPGRnpZcjPi)200x200.jpg">
    </div>
    "#;
    assert_eq!(
        extract_target_avatar(html, Some("kkfox-baby")),
        "https://ei.phncdn.com/pics/users/0034/0859/9091/avatar97164805/(m=ewILGCjadOf)(mh=feUnLdPGRnpZcjPi)200x200.jpg"
    );
    assert_eq!(
        extract_target_display_name(html, Some("kkfox-baby")),
        "KKFox baby"
    );
    let only_default = r#"
        <img class="smallAvatar" src="https://ei.phncdn.com/pics/users/default/pornhub/(m=x)(mh=y)male.jpg" alt="Avatar">
        <img class="avatarTrigger" src="https://ei.phncdn.com/pics/users/default/pornhub/(m=x)(mh=y)male.jpg" alt="Nobody">
    "#;
    assert_eq!(extract_target_avatar(only_default, Some("nobody")), "");
    let favorites_default = r#"
        <img id="getAvatar" class="jcrop-preview" alt="User avatar"
             src="https://ei.phncdn.com/pics/users/default/pornhub/(m=x)(mh=y)male.jpg">
        <div class="profileUserName">Hxiay</div>
    "#;
    assert_eq!(extract_target_avatar(favorites_default, Some("hxiay")), "");
    assert_eq!(
        extract_target_display_name(favorites_default, Some("hxiay")),
        "Hxiay"
    );
}

#[tokio::test]
async fn pornhub_scan_distinguishes_unrecognized_200_from_recognized_empty_page() {
    for recognized in [false, true] {
        // A recognized empty listing must carry explicit empty-state evidence
        // (empty-list text or an empty video list container), not just the
        // profile shell.
        let empty_html = r#"<div id="profileContent"><div class="profileVids">
            <div class="emptyBoxWrapper"><p>There are no videos...</p></div>
        </div></div>"#;
        let maintenance =
            r#"<header id="headerMainMenu"><div id="logo"></div></header>Maintenance"#;
        let html = if recognized { empty_html } else { maintenance }.to_owned();
        let html_clone = html.clone();
        let ctx = test_ctx(None, move |req| Ok(ok_for(req, html_clone.clone())));
        let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let errors_clone = errors.clone();
        let mut options = ScanListOptions::default();
        options.pages_spec = Some("1".to_owned());
        options.delay_min = 0.0;
        options.delay_max = 0.0;
        options.on_error = Some(Arc::new(move |message| {
            errors_clone.lock().unwrap().push(message);
        }));
        let listed = scan_list_pages(
            &ctx,
            "https://www.pornhub.com/model/user/videos",
            &SelectorSettings::default(),
            options,
        )
        .await;
        assert!(listed.is_empty());
        let expected_errors = if recognized {
            Vec::<String>::new()
        } else {
            vec!["[PornHub 扫描] 列表第 1 页: 页面结构异常或未识别".to_owned()]
        };
        assert_eq!(*errors.lock().unwrap(), expected_errors);
    }

    // A bare profile shell is neither a valid empty list nor a recognizable
    // list page: it must report an incomplete page instead of silently ending.
    {
        let shell_only = r#"<div id="profileContent"></div>"#;
        let ctx = test_ctx(None, move |req| Ok(ok_for(req, shell_only)));
        let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let errors_clone = errors.clone();
        let mut options = ScanListOptions::default();
        options.pages_spec = Some("1".to_owned());
        options.delay_min = 0.0;
        options.delay_max = 0.0;
        options.on_error = Some(Arc::new(move |message| {
            errors_clone.lock().unwrap().push(message);
        }));
        let listed = scan_list_pages(
            &ctx,
            "https://www.pornhub.com/model/user/videos",
            &SelectorSettings::default(),
            options,
        )
        .await;
        assert!(listed.is_empty());
        assert_eq!(
            *errors.lock().unwrap(),
            vec!["[PornHub 扫描] 列表第 1 页: 列表容器缺失或页面不完整".to_owned()]
        );
    }

    // xHamster side
    for recognized in [false, true] {
        let empty_html = r#"<script>window.initials={"videoThumbs":[]};</script>"#;
        let maintenance =
            r#"<header id="headerMainMenu"><div id="logo"></div></header>Maintenance"#;
        let html = if recognized { empty_html } else { maintenance }.to_owned();
        let html_clone = html.clone();
        let ctx = test_ctx(None, move |req| Ok(ok_for(req, html_clone.clone())));
        let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let errors_clone = errors.clone();
        let mut options = ScanListOptions::default();
        options.pages_spec = Some("1".to_owned());
        options.delay_min = 0.0;
        options.delay_max = 0.0;
        options.include_bound_user = false;
        options.include_shorts = false;
        options.on_error = Some(Arc::new(move |message| {
            errors_clone.lock().unwrap().push(message);
        }));
        let listed = scan_list_pages(
            &ctx,
            "https://xhamster.com/creators/user/videos",
            &SelectorSettings::default(),
            options,
        )
        .await;
        assert!(listed.is_empty());
        let expected_errors = if recognized {
            Vec::<String>::new()
        } else {
            vec!["[xHamster 扫描] 列表第 1 页: 页面结构异常或未识别".to_owned()]
        };
        assert_eq!(*errors.lock().unwrap(), expected_errors);
    }
}

#[tokio::test]
async fn pornhub_scan_redirects_canonical_target_and_404_stop() {
    // Off-target redirect to directory aborts scan with error; no profile callback.
    let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let profile_calls: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let requested = Arc::new(Mutex::new(Vec::new()));
    let errors_clone = errors.clone();
    let profile_clone = profile_calls.clone();
    let requested_clone = requested.clone();
    let ctx = test_ctx(None, move |req| {
        requested_clone.lock().unwrap().push(req.url.clone());
        let html = format!(
            r#"<html><body>{}{}
            <img id="getAvatar" alt="Wrong Person" src="https://cdn.example/wrong.jpg" />
            <ul class="videos"><li data-video-vkey="dirvk1"><a href="/view_video.php?viewkey=dirvk1" title="Dir"></a></li></ul>
            </body></html>"#,
            header_dropdown_html(),
            ""
        );
        Ok(RawHttpResponse {
            status_code: 200,
            text: html,
            final_url: "https://www.pornhub.com/pornstars".to_owned(),
            location: None,
            set_cookies: Vec::new(),
        })
    });
    let mut options = ScanListOptions::default();
    options.target_type = Some("model".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    options.on_profile = Some(Arc::new(move |avatar, name| {
        let profile_calls = profile_clone.clone();
        Box::pin(async move {
            profile_calls.lock().unwrap().push((avatar, name));
        })
    }));
    options.on_error = Some(Arc::new(move |message| {
        errors_clone.lock().unwrap().push(message);
    }));
    let listed = scan_list_pages(
        &ctx,
        "https://www.pornhub.com/model/ghost-user/videos",
        &SelectorSettings::default(),
        options,
    )
    .await;
    assert!(listed.is_empty());
    assert_eq!(requested.lock().unwrap().len(), 1);
    assert!(profile_calls.lock().unwrap().is_empty());
    let errors_snapshot = errors.lock().unwrap();
    assert_eq!(errors_snapshot.len(), 1);
    assert!(errors_snapshot[0].contains("/pornstars"));

    // Valid model->pornstar promotion scans page 1, page 2 off-target ends silently.
    let promo_errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let promo_errors_clone = promo_errors.clone();
    let ctx = test_ctx(None, move |req| {
        if req.url.contains("page=2") {
            return Ok(RawHttpResponse {
                status_code: 200,
                text: header_dropdown_html().to_owned(),
                final_url: "https://www.pornhub.com/pornstars".to_owned(),
                location: None,
                set_cookies: Vec::new(),
            });
        }
        let html = format!(
            r#"{}{}
            <div class="profileVids"><ul id="moreData" class="videos">
            <li class="videoBox" data-video-vkey="promovk1">
            <a href="/view_video.php?viewkey=promovk1" title="Promoted"></a></li></ul></div>"#,
            header_dropdown_html(),
            ""
        );
        Ok(RawHttpResponse {
            status_code: 200,
            text: html,
            final_url: "https://www.pornhub.com/pornstar/alice/videos/upload".to_owned(),
            location: None,
            set_cookies: Vec::new(),
        })
    });
    let mut options = ScanListOptions::default();
    options.target_type = Some("model".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    options.on_error = Some(Arc::new(move |message| {
        promo_errors_clone.lock().unwrap().push(message);
    }));
    let promoted = scan_list_pages(
        &ctx,
        "https://www.pornhub.com/model/alice/videos",
        &SelectorSettings::default(),
        options,
    )
    .await;
    assert_eq!(
        promoted
            .iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["promovk1"]
    );
    assert!(promo_errors.lock().unwrap().is_empty());

    // Canonical target replacement uses renamed URL for next pages.
    let canonical_events: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let canonical_clone = canonical_events.clone();
    let requested_urls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let requested_urls_clone = requested_urls.clone();
    let ctx = test_ctx(None, move |req| {
        requested_urls_clone.lock().unwrap().push(req.url.clone());
        if req.url.contains("page=2") {
            let html = r#"<div class="profileVids"><ul id="mostRecentVideosSection" class="videos">
                <li class="videoBox" data-video-vkey="vkpage2"><a href="/view_video.php?viewkey=vkpage2" title="Page 2"></a></li>
            </ul></div>"#;
            return Ok(RawHttpResponse {
                status_code: 200,
                text: html.to_owned(),
                final_url: "https://www.pornhub.com/model/fragile-tempt/videos?page=2".to_owned(),
                location: None,
                set_cookies: Vec::new(),
            });
        }
        if req.url.contains("page=3") {
            let mut response = ok_for(req, "");
            response.status_code = 404;
            return Ok(response);
        }
        let html = r#"<div class="profileVids"><ul id="mostRecentVideosSection" class="videos">
            <li class="videoBox" data-video-vkey="vkpage1"><a href="/view_video.php?viewkey=vkpage1" title="Page 1"></a></li>
        </ul></div>"#;
        Ok(RawHttpResponse {
            status_code: 200,
            text: html.to_owned(),
            final_url: "https://www.pornhub.com/model/fragile-tempt/videos".to_owned(),
            location: None,
            set_cookies: Vec::new(),
        })
    });
    let mut options = ScanListOptions::default();
    options.target_type = Some("model".to_owned());
    options.profile_username = Some("webtolove".to_owned());
    options.page_concurrency = 1;
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    options.on_canonical_target = Some(Arc::new(move |target_type, username| {
        let canonical = canonical_clone.clone();
        Box::pin(async move {
            canonical.lock().unwrap().push((target_type, username));
        })
    }));
    let items = scan_list_pages(
        &ctx,
        "https://www.pornhub.com/model/webtolove/videos",
        &SelectorSettings::default(),
        options,
    )
    .await;
    assert_eq!(
        items
            .iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["vkpage1", "vkpage2"]
    );
    assert_eq!(
        *canonical_events.lock().unwrap(),
        vec![("model".to_owned(), "fragile-tempt".to_owned())]
    );
    let urls = requested_urls.lock().unwrap();
    assert_eq!(urls[0], "https://www.pornhub.com/model/webtolove/videos");
    assert_eq!(
        urls[1],
        "https://www.pornhub.com/model/fragile-tempt/videos?page=2"
    );

    // 404 on page 2 ends natural scan; selected video position works.
    let pages_fetched = Arc::new(Mutex::new(Vec::new()));
    let pages_clone = pages_fetched.clone();
    let ctx = test_ctx(None, move |req| {
        pages_clone.lock().unwrap().push(req.url.clone());
        if req.url.contains("page=2") {
            let mut response = ok_for(req, "<html>recommended videos</html>");
            response.status_code = 404;
            return Ok(response);
        }
        Ok(ok_for(
            req,
            r#"<ul class="videos" id="mostRecentVideosSection">
              <li class="videoBox" data-video-vkey="vk001"><a href="/view_video.php?viewkey=vk001" title="First"></a></li>
            </ul>"#,
        ))
    });
    let mut options = ScanListOptions::default();
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    let listed = scan_list_pages(
        &ctx,
        "https://www.pornhub.com/model/alice/videos",
        &SelectorSettings::default(),
        options,
    )
    .await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].viewkey, "vk001");
    assert_eq!(pages_fetched.lock().unwrap().len(), 2);

    let ctx = test_ctx(None, |req| {
        Ok(ok_for(
            req,
            r#"<ul class="videos" id="mostRecentVideosSection">
              <li class="videoBox" data-video-vkey="vk1"><a href="/view_video.php?viewkey=vk1" title="One"></a></li>
              <li class="videoBox" data-video-vkey="vk2"><a href="/view_video.php?viewkey=vk2" title="Two"></a></li>
            </ul>"#,
        ))
    });
    let mut options = ScanListOptions::default();
    options.videos_spec = Some("1-2".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    let selected = scan_list_pages(
        &ctx,
        "https://www.pornhub.com/model/alice/videos",
        &SelectorSettings::default(),
        options,
    )
    .await;
    assert_eq!(
        selected
            .iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["vk2"]
    );
}

#[tokio::test]
async fn pornhub_scan_page_two_unrecognized_reports_error_while_empty_page_ends_cleanly() {
    for empty_page in [false, true] {
        let page1_html = r#"<div class="profileVids"><ul id="mostRecentVideosSection" class="videos">
            <li class="videoBox" data-video-vkey="vk1"><a href="/view_video.php?viewkey=vk1" title="One"></a></li>
        </ul></div>"#;
        let ctx = test_ctx(None, move |req| {
            if req.url.contains("page=2") {
                let body = if empty_page {
                    // Explicit empty video list container: ends the natural
                    // scan cleanly. (A bare profile shell now reports an
                    // incomplete page.)
                    r#"<ul id="mostRecentVideosSection" class="videos"></ul>"#
                } else {
                    r#"<header id="headerMainMenu"><div id="logo"></div></header>Maintenance"#
                };
                return Ok(ok_for(req, body));
            }
            Ok(ok_for(req, page1_html))
        });
        let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let errors_clone = errors.clone();
        let mut options = ScanListOptions::default();
        options.target_type = Some("model".to_owned());
        options.profile_username = Some("alice".to_owned());
        options.delay_min = 0.0;
        options.delay_max = 0.0;
        options.on_error = Some(Arc::new(move |message| {
            errors_clone.lock().unwrap().push(message);
        }));
        let listed = scan_list_pages(
            &ctx,
            "https://www.pornhub.com/model/alice/videos",
            &SelectorSettings::default(),
            options,
        )
        .await;
        assert_eq!(
            listed
                .iter()
                .map(|video| video.viewkey.as_str())
                .collect::<Vec<_>>(),
            vec!["vk1"]
        );
        let errors_snapshot = errors.lock().unwrap();
        if empty_page {
            assert!(errors_snapshot.is_empty());
        } else {
            assert_eq!(
                *errors_snapshot,
                vec!["[PornHub 扫描] 列表第 2 页: 页面结构异常或未识别".to_owned()]
            );
        }
    }
}

#[tokio::test]
async fn pornhub_scan_prefetches_pages_concurrently_and_streams_in_order() {
    let active = Arc::new(Mutex::new(0usize));
    let max_active = Arc::new(Mutex::new(0usize));
    let requested_pages = Arc::new(Mutex::new(Vec::new()));
    let active_clone = active.clone();
    let max_clone = max_active.clone();
    let requested_for_transport = requested_pages.clone();
    let active_for_transport = active_clone.clone();
    let max_for_transport = max_clone.clone();
    let transport: TaskTransportFn = Arc::new(move |req| {
        let active = active_for_transport.clone();
        let max_active = max_for_transport.clone();
        let requested = requested_for_transport.clone();
        Box::pin(async move {
            let page_num = req
                .url
                .split("page=")
                .nth(1)
                .and_then(|part| part.parse::<i64>().ok())
                .unwrap_or(1);
            requested.lock().unwrap().push(page_num);
            {
                let mut current = active.lock().unwrap();
                *current += 1;
                let mut max = max_active.lock().unwrap();
                if *current > *max {
                    *max = *current;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            let html = format!(
                r#"<ul class="videos" id="mostRecentVideosSection">
                  <li class="videoBox" data-video-vkey="vk{page_num:03}">
                    <a href="/view_video.php?viewkey=vk{page_num:03}" title="Page {page_num}"></a>
                  </li></ul>"#
            );
            *active.lock().unwrap() -= 1;
            Ok(ok_for(&req, html))
        }) as Pin<Box<dyn Future<Output = _> + Send>>
    });
    let config = TaskHttpClientConfig::default()
        .retry_delay_base(0.0)
        .retry_delay_max(0.0)
        .min_request_interval(0.0)
        .transport(transport);
    let ctx = TaskHttpContext::new(config).unwrap();
    let callback_pages: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
    let callback_clone = callback_pages.clone();
    let mut options = ScanListOptions::default();
    options.pages_spec = Some("1-6".to_owned());
    options.page_concurrency = 4;
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    options.on_page = Some(Arc::new(move |items| {
        let callback = callback_clone.clone();
        Box::pin(async move {
            callback.lock().unwrap().push(items[0].page_num);
            tokio::task::yield_now().await;
            Ok(())
        })
    }));
    let listed = scan_list_pages(
        &ctx,
        "https://www.pornhub.com/model/alice/videos",
        &SelectorSettings::default(),
        options,
    )
    .await;
    assert_eq!(*max_active.lock().unwrap(), 4);
    let mut requested = requested_pages.lock().unwrap().clone();
    requested.sort();
    assert_eq!(requested, vec![1, 2, 3, 4, 5, 6]);
    assert_eq!(*callback_pages.lock().unwrap(), vec![1, 2, 3, 4, 5, 6]);
    assert_eq!(
        listed
            .iter()
            .map(|video| video.page_num)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5, 6]
    );
}

#[tokio::test]
async fn pornhub_target_resolution_and_subscriptions_parsing_and_errors() {
    assert_eq!(
        parse_target_type_from_url("https://www.pornhub.com/users/slutyou9"),
        Some("users".to_owned())
    );
    assert_eq!(
        build_target_list_url(None, "liked", "pornhub", false),
        "https://www.pornhub.com/likedvideos"
    );
    assert_eq!(
        build_target_list_url(Some("Hxiay"), "favorites", "pornhub", false),
        "https://www.pornhub.com/users/hxiay/videos/favorites"
    );
    assert_eq!(
        build_target_list_url(Some("amatemure"), "model", "pornhub", false),
        "https://www.pornhub.com/model/amatemure/videos"
    );
    assert_eq!(
        build_target_list_url(Some("miuzxc"), "creator", "xhamster", true),
        "https://xhamster.com/creators/miuzxc/shorts"
    );
    assert_eq!(
        build_target_list_url(Some("eva-elfie"), "pornstar", "xhamster", true),
        "https://xhamster.com/pornstars/eva-elfie/shorts"
    );

    let ctx = test_ctx(None, |req| {
        if req.url.ends_with("/model/user") {
            Ok(RawHttpResponse {
                status_code: 200,
                text: "<html>profile</html>".to_owned(),
                final_url: "https://www.pornhub.com/pornstar/user/videos".to_owned(),
                location: None,
                set_cookies: Vec::new(),
            })
        } else {
            let mut response = ok_for(req, "");
            response.status_code = 404;
            Ok(response)
        }
    });
    assert_eq!(
        resolve_target_type(&ctx, "user", None, 15.0).await,
        Some("pornstar".to_owned())
    );
    assert_eq!(
        resolve_target_type(&ctx, "_currentUser_", None, 15.0).await,
        None
    );

    let requested_urls = Arc::new(Mutex::new(Vec::new()));
    let requested_headers = Arc::new(Mutex::new(Vec::new()));
    let requested_urls_clone = requested_urls.clone();
    let requested_headers_clone = requested_headers.clone();
    let ctx = test_ctx(None, move |req| {
        requested_urls_clone.lock().unwrap().push(req.url.clone());
        let headers: BTreeMap<String, String> = req
            .headers
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        requested_headers_clone.lock().unwrap().push(headers);
        if req.url.contains("page=1") {
            let html = r#"
            <ul id="moreData" class="userWidgetWrapperGrid">
              <li><div class="user-flag"><a class="userLink" href="/model/aquari"><img alt="AquaRi" data-src="//cdn.example/aquari.jpg" src="data:image/gif;base64,empty"></a></div></li>
              <li><img src="/avatars/user.jpg"><div class="user-flag"><a class="userLink" href="https://www.pornhub.com/users/slutyou9">slutyou9</a></div></li>
              <li><div class="user-flag"><a class="userLink" href="/pornstar/eva-elfie"><img src="/pics/users/default/male.jpg">Eva</a></div></li>
              <li><div class="user-flag"><a class="userLink" href="/model/aquari?duplicate=1">Duplicate</a></div></li>
            </ul>
            "#;
            return Ok(ok_for(req, html));
        }
        Ok(ok_for(req, r#"<ul id="moreData"></ul>"#))
    });
    let subs = fetch_subscriptions(&ctx, "Hxiay", &SelectorSettings::default(), 20.0)
        .await
        .unwrap();
    assert_eq!(
        requested_urls.lock().unwrap()[0],
        "https://www.pornhub.com/users/hxiay/subscriptions?page=1"
    );
    let first_headers = requested_headers.lock().unwrap()[0].clone();
    assert_eq!(
        first_headers.get("Cache-Control").map(String::as_str),
        Some("no-cache")
    );
    assert_eq!(
        first_headers.get("Pragma").map(String::as_str),
        Some("no-cache")
    );
    assert_eq!(
        subs.items,
        vec![
            (
                "model".to_owned(),
                "aquari".to_owned(),
                "AquaRi".to_owned(),
                "https://cdn.example/aquari.jpg".to_owned()
            ),
            (
                "pornstar".to_owned(),
                "eva-elfie".to_owned(),
                "Eva".to_owned(),
                String::new()
            ),
        ]
    );

    // Login redirect on page 1 raises SubscriptionFetchError.
    let ctx = test_ctx(None, |_req| {
        Ok(RawHttpResponse {
            status_code: 200,
            text: "<html>login</html>".to_owned(),
            final_url: "https://www.pornhub.com/login?next=/users/x/subscriptions".to_owned(),
            location: None,
            set_cookies: Vec::new(),
        })
    });
    let err = fetch_subscriptions(&ctx, "x", &SelectorSettings::default(), 20.0)
        .await
        .unwrap_err();
    assert!(err.0.contains("重定向异常"));

    // Page 2 failure becomes a partial-result warning.
    let ctx = test_ctx(None, |req| {
        if req.url.contains("page=1") {
            return Ok(ok_for(
                req,
                r#"<ul id="moreData"><li><div class="user-flag"><a class="userLink" href="/model/alice"><img alt="Alice" src="/a.jpg"></a></div></li></ul>"#,
            ));
        }
        let mut response = ok_for(req, "error");
        response.status_code = 500;
        Ok(response)
    });
    let subs = fetch_subscriptions(&ctx, "x", &SelectorSettings::default(), 20.0)
        .await
        .unwrap();
    assert_eq!(subs.items.len(), 1);
    assert!(subs.warning.contains("第 2 页"));
}

#[tokio::test]
async fn pornhub_subscribe_action_extraction_and_execution() {
    let model_html = r#"
    <button class="buttonBase" data-id="1495232871" data-login="0"
      data-subscribe-url="/user/subscribe_add_json?id=1495232871&amp;token=tok123"
      data-subscribed="0" type="button">Subscribe</button>
    "#;
    let action = extract_subscribe_action(model_html).unwrap();
    assert_eq!(
        action,
        SubscribeAction {
            subscribe_url: "/user/subscribe_add_json?id=1495232871&token=tok123".to_owned(),
            unsubscribe_url: String::new(),
            already_subscribed: false,
            login_required: false,
            creator_id: "1495232871".to_owned(),
            site: "pornhub".to_owned(),
            entity_model: String::new(),
            entity_id: 0,
        }
    );
    let pornstar_html = r#"
    <button data-id="319282" data-login="0"
      data-subscribe-url="/api/v1/pornstar/319282/subscribe_add_json?token=pstok"
      data-subscribed="1" type="button">Subscribed</button>
    "#;
    let ps = extract_subscribe_action(pornstar_html).unwrap();
    assert_eq!(
        ps.subscribe_url,
        "/api/v1/pornstar/319282/subscribe_add_json?token=pstok"
    );
    assert!(ps.already_subscribed);
    assert!(!ps.login_required);
    let channel_html = r#"
    <button data-id="30571" data-login="1"
      data-subscribe-url="/channel/subscribe_add_json?id=30571&token=chtok"
      data-subscribed="0" type="button">Subscribe</button>
    "#;
    let channel = extract_subscribe_action(channel_html).unwrap();
    assert!(channel.login_required);
    assert_eq!(channel.creator_id, "30571");
    assert!(extract_subscribe_action("<div>no button here</div>").is_none());

    let calls = Arc::new(Mutex::new(Vec::<(RawHttpRequest, RawHttpResponse)>::new()));
    let calls_clone = calls.clone();
    let ctx = test_ctx(None, move |req| {
        calls_clone
            .lock()
            .unwrap()
            .push((req.clone(), ok_for(req, "")));
        let body = json!({
            "success": "PASS",
            "message": "Subscription added.",
            "user": {
                "avatar": "https://ei.phncdn.com/pics/users/0014/9523/2871/avatar.jpg",
                "profile": "/model/julie-jess"
            }
        })
        .to_string();
        Ok(ok_for(req, body))
    });
    let already = perform_subscribe(
        &ctx,
        Some(&SubscribeAction {
            subscribe_url: "/user/subscribe_add_json?id=1&token=t".to_owned(),
            already_subscribed: true,
            ..SubscribeAction::default()
        }),
        "",
        "",
        15.0,
    )
    .await;
    assert!(already.ok && already.status == "already_subscribed");
    assert!(calls.lock().unwrap().is_empty());
    let unlogged = subscribe_from_action(
        &ctx,
        Some(&SubscribeAction {
            subscribe_url: "/user/subscribe_add_json?id=1&token=t".to_owned(),
            login_required: true,
            ..SubscribeAction::default()
        }),
        "",
        "",
        15.0,
    )
    .await;
    assert!(!unlogged.ok && unlogged.status == "login_required");
    assert!(calls.lock().unwrap().is_empty());

    let action = SubscribeAction {
        subscribe_url: "/user/subscribe_add_json?id=1495232871&token=tok".to_owned(),
        creator_id: "1495232871".to_owned(),
        ..SubscribeAction::default()
    };
    let ok_result = perform_subscribe(
        &ctx,
        Some(&action),
        "https://www.pornhub.com/model/julie-jess/videos",
        "julie-jess",
        15.0,
    )
    .await;
    assert!(ok_result.ok && ok_result.status == "subscribed");
    assert!(ok_result.avatar_url.ends_with("/avatar.jpg"));
    assert_eq!(ok_result.profile_path, "/model/julie-jess");
    let recorded = calls.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(
        recorded[0].0.url,
        "https://www.pornhub.com/user/subscribe_add_json?id=1495232871&token=tok"
    );
    assert_eq!(recorded[0].0.method, "POST");
    assert!(recorded[0].0.body.is_none());
    let header_map: BTreeMap<String, String> = recorded[0]
        .0
        .headers
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(
        header_map.get("X-Requested-With").map(String::as_str),
        Some("XMLHttpRequest")
    );
    assert_eq!(
        header_map.get("Origin").map(String::as_str),
        Some("https://www.pornhub.com")
    );
    assert_eq!(
        header_map.get("Referer").map(String::as_str),
        Some("https://www.pornhub.com/model/julie-jess/videos")
    );

    let untrusted = perform_subscribe(
        &ctx,
        Some(&SubscribeAction {
            subscribe_url: "https://evil.example/subscribe_add_json".to_owned(),
            ..SubscribeAction::default()
        }),
        "",
        "",
        15.0,
    )
    .await;
    assert!(!untrusted.ok && untrusted.status == "failed");
}

// ---------------------------------------------------------------------------
// xHamster test encoding helpers
// ---------------------------------------------------------------------------

fn encode_xhamster_hex(plaintext: &str, algo: u8, seed: u32) -> String {
    let mut raw = Vec::new();
    raw.push(algo);
    raw.extend_from_slice(&seed.to_le_bytes());
    let generator = prng_bytes(algo, seed).unwrap();
    raw.extend(
        plaintext
            .as_bytes()
            .iter()
            .zip(generator)
            .map(|(byte, key)| byte ^ key),
    );
    raw.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn encode_xhamster_v2(plaintext: &str, seed_a: u32, cfg: &XhCipherConfig) -> String {
    let payload = plaintext.as_bytes();
    let mut checksum = cfg.key;
    for &byte in payload {
        checksum = (checksum ^ u32::from(byte)).wrapping_mul(0x7B18_FB91);
    }
    let mut body = payload.to_vec();
    body.push((checksum >> 24) as u8);
    let a = seed_a;
    let algo = cfg.order[(((a.wrapping_mul(0xE898_0BA3)) >> 16) % 6) as usize];
    let mut state = a.wrapping_add(cfg.key);
    let mut enc = Vec::with_capacity(body.len());
    for &byte in &body {
        let (next, key_byte) = prng_v2_step(algo, state);
        state = next;
        enc.push(byte ^ key_byte);
    }
    let footer = a ^ cfg.key;
    let mut raw = enc;
    raw.extend_from_slice(&footer.to_le_bytes());
    let table: Vec<char> = cfg.table.chars().collect();
    let mut out = String::new();
    for chunk in raw.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        let acc = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(table[((acc >> 18) & 63) as usize]);
        out.push(table[((acc >> 12) & 63) as usize]);
        if chunk.len() > 1 {
            out.push(table[((acc >> 6) & 63) as usize]);
        }
        if chunk.len() > 2 {
            out.push(table[(acc & 63) as usize]);
        }
    }
    out
}

fn encode_js_obf_b64(text: &str) -> String {
    let alpha = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+/";
    let bytes = text.as_bytes();
    let chars: Vec<char> = alpha.chars().collect();
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        let acc = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        out.push(chars[((acc >> 18) & 63) as usize]);
        out.push(chars[((acc >> 12) & 63) as usize]);
        if chunk.len() > 1 {
            out.push(chars[((acc >> 6) & 63) as usize]);
        }
        if chunk.len() > 2 {
            out.push(chars[(acc & 63) as usize]);
        }
    }
    out
}

#[test]
fn xhamster_prng_hex_url_roundtrip_and_embedded_segment_decoding() {
    let url = "https://video-nss.xhcdn.com/VdCXnXqq0K6S0B1MUB6X9w==,1795683600/031/415/628/2160p.h264.mp4.m3u8";
    for algo in 1..=7u8 {
        for seed in [
            0x0000_0001u32,
            0x1234_5678,
            0x8000_0000,
            0xDEAD_BEEF,
            0xFFFF_FFFF,
        ] {
            let encoded = encode_xhamster_hex(url, algo, seed);
            assert_eq!(decode_xhamster_hex(&encoded).as_deref(), Some(url));
            assert_eq!(decode_xhamster_url(&encoded, None), url);
        }
    }
    let secret_token = "key=SEdQ7j5RPz73D84fZz4WGg";
    let enc_seg = encode_xhamster_hex(secret_token, 6, 0x91A2_B3C4);
    let embedded = format!("//video7.xhcdn.com/{enc_seg},end=1795683600/031/415/628/720p.h264.mp4");
    assert_eq!(
        decode_xhamster_url(&embedded, None),
        "https://video7.xhcdn.com/key=SEdQ7j5RPz73D84fZz4WGg,end=1795683600/031/415/628/720p.h264.mp4"
    );
    let nested = json!({
        "hls": {"h264": {"url": encode_xhamster_hex("https://cdn.xhcdn.com/master.m3u8", 3, 42)}},
        "standard": {"h264": [{"quality": "720p", "url": embedded, "fallback": ""}]}
    });
    let decoded = decode_xhamster_sources(&nested, None, None);
    assert_eq!(
        decoded["hls"]["h264"]["url"],
        "https://cdn.xhcdn.com/master.m3u8"
    );
    assert!(
        decoded["standard"]["h264"][0]["url"]
            .as_str()
            .unwrap()
            .starts_with("https://video7.xhcdn.com/key=SEdQ7j5RPz73D84fZz4WGg")
    );
}

#[test]
fn xhamster_v2_all_six_prng_algos_rev_rewrite_and_js_config_extraction() {
    let cfg = default_xh_v2_config();
    let mut seeds_by_algo: BTreeMap<usize, u32> = BTreeMap::new();
    let mut candidate: u32 = 1;
    while seeds_by_algo.len() < 6 {
        let algo = cfg.order[(((candidate.wrapping_mul(0xE898_0BA3)) >> 16) % 6) as usize];
        seeds_by_algo.entry(algo).or_insert(candidate);
        candidate = candidate.wrapping_add(0x10101);
    }
    let sample_url = "https://video-h.xhcdn.com/key=eF0tZriKk534fiFQOsXCZg,end=1797008400/031/611/706/_TPL_.h264.mp4.m3u8";
    for algo in 0..6usize {
        let encoded = encode_xhamster_v2(sample_url, seeds_by_algo[&algo], &cfg);
        assert_eq!(
            decode_xhamster_v2(&encoded, Some(&cfg)).as_deref(),
            Some(sample_url)
        );
        assert_eq!(decode_xhamster_url(&encoded, Some(&cfg)), sample_url);
        let replacement = if encoded.ends_with(cfg.table.chars().next().unwrap()) {
            cfg.table.chars().nth(1).unwrap()
        } else {
            cfg.table.chars().next().unwrap()
        };
        let mut bad = encoded.clone();
        bad.pop();
        bad.push(replacement);
        assert_eq!(decode_xhamster_v2(&bad, Some(&cfg)), None);
    }
    let rev_payload = json!({
        "hls.h264": "video7",
        "hls.h264.fallback": "video-nss",
        "standard.h264.1080p.prime": "video7",
        "standard.h264.720p.prime": "evil.com/path"
    });
    let encoded_rev = encode_xhamster_v2(&rev_payload.to_string(), 0x1234_5678, &cfg);
    let rev_map = decode_xhamster_rev(&Value::String(encoded_rev), Some(&cfg));
    assert_eq!(rev_map.get("hls.h264").map(String::as_str), Some("video7"));
    assert_eq!(
        rev_map.get("hls.h264.fallback").map(String::as_str),
        Some("video-nss")
    );
    assert_eq!(
        rev_map.get("standard.h264.1080p.prime").map(String::as_str),
        Some("video7")
    );

    let raw_sources = json!({
        "hls": {
            "h264": {
                "url": encode_xhamster_v2("https://video-h.xhcdn.com/tok/master.m3u8", 0x1111, &cfg),
                "fallback": encode_xhamster_v2("https://video-h.xhcdn.com/tok/fb.m3u8", 0x2222, &cfg)
            }
        },
        "standard": {
            "h264": [
                {
                    "quality": "1080p",
                    "url": encode_xhamster_v2("https://video-h.xhcdn.com/tok/1080p.mp4", 0x3333, &cfg)
                },
                {
                    "quality": "720p",
                    "url": encode_xhamster_v2("https://video-h.xhcdn.com/tok/720p.mp4", 0x4444, &cfg)
                }
            ]
        }
    });
    let decoded = decode_xhamster_sources(&raw_sources, Some(&rev_map), Some(&cfg));
    assert_eq!(
        decoded["hls"]["h264"]["url"],
        "https://video7.xhcdn.com/tok/master.m3u8"
    );
    assert_eq!(
        decoded["hls"]["h264"]["fallback"],
        "https://video-nss.xhcdn.com/tok/fb.m3u8"
    );
    assert_eq!(
        decoded["standard"]["h264"][0]["url"],
        "https://video7.xhcdn.com/tok/1080p.mp4"
    );
    assert_eq!(
        decoded["standard"]["h264"][1]["url"],
        "https://video-h.xhcdn.com/tok/720p.mp4"
    );

    let rotated_cfg = build_xh_v2_config(
        2,
        0x4455_6677,
        "zyxwvutsrqponmlkjihgfedcbaZYXWVUTSRQPONMLKJIHGFEDCBA9876543210_-",
        [2, 0, 5, 3, 1, 4],
    );
    let rotated_json = json!({
        "id": 2,
        "key": rotated_cfg.key,
        "table": rotated_cfg.table,
        "order": rotated_cfg.order
    })
    .to_string();
    let encoded_config = encode_js_obf_b64(&rotated_json);
    let fake_js =
        format!(r#"function u(){{return["dummy","{encoded_config}","0xe8980ba3","0x7b18fb91"]}}"#);
    assert_eq!(
        extract_xhamster_v2_config_from_js(&fake_js),
        Some(rotated_cfg)
    );
    assert_eq!(
        decode_js_obfuscator_b64(&encoded_config).as_deref(),
        Some(rotated_json.as_str())
    );
}

#[test]
fn xhamster_extract_video_cards_profiles_and_untrusted_page_urls() {
    let sample_thumb = json!({
        "id": 31415628,
        "title": "Sample &amp; Clip",
        "pageURL": "https://xhamster.com/videos/sample-clip-xhOwQIZ",
        "duration": 460,
        "created": 1767225600
    });
    let html_user = format!(
        "<script>window.initials={};</script>",
        json!({
            "profile": {"name": "WebToLove", "thumbURL": "https://ic-nss.xhcdn.com/u.jpg"},
            "maxVideoPages": 3,
            "videoListComponent": {"videoThumbProps": [sample_thumb]}
        })
    );
    let (cards, avatar, name, max_p) =
        extract_xhamster_video_cards(&html_user, Some("users"), false);
    assert_eq!(cards.len(), 1);
    assert_eq!(
        cards[0],
        (
            "xhOwQIZ".to_owned(),
            "https://xhamster.com/videos/sample-clip-xhOwQIZ".to_owned(),
            "Sample & Clip".to_owned(),
            "2026-01-01".to_owned(),
            460
        )
    );
    assert_eq!(avatar, "https://ic-nss.xhcdn.com/u.jpg");
    assert_eq!(name, "WebToLove");
    assert_eq!(max_p, Some(3));

    let html_creator = format!(
        "<script>window.initials={};</script>",
        json!({
            "infoComponent": {"pageTitle": "Fragile Tempt Porn Videos", "avatarURL": "https://ic-nss.xhcdn.com/c.jpg"},
            "paginationComponent": {"lastPageNumber": 5},
            "trendingVideoSectionComponent": {"videoListProps": {"videoThumbProps": [sample_thumb]}}
        })
    );
    let (cards2, avatar2, name2, max_p2) =
        extract_xhamster_video_cards(&html_creator, Some("creator"), false);
    assert_eq!(cards2.len(), 1);
    assert_eq!(cards2[0].0, "xhOwQIZ");
    assert_eq!(name2, "Fragile Tempt");
    assert_eq!(avatar2, "https://ic-nss.xhcdn.com/c.jpg");
    assert_eq!(max_p2, Some(5));

    let html_fav = format!(
        "<script>window.initials={};</script>",
        json!({
            "profile": {"name": "OrderlyPaw690"},
            "favoritesVideoPaging": {"maxPages": 2},
            "favoritesVideoCollection": [sample_thumb]
        })
    );
    let (cards3, _, name3, max_p3) =
        extract_xhamster_video_cards(&html_fav, Some("favorites"), false);
    assert_eq!(cards3.len(), 1);
    assert_eq!(cards3[0].0, "xhOwQIZ");
    assert_eq!(name3, "OrderlyPaw690");
    assert_eq!(max_p3, Some(2));

    let untrusted = r#"<script>window.initials={"videoListComponent":{"videos":[{"id":1234,"pageURL":"javascript:void(0)","title":"Fixture"}]}};</script>"#;
    let (items, _, _, _) = extract_xhamster_video_cards(untrusted, None, false);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].0, "xh_1234");
    assert_eq!(items[0].1, "https://xhamster.com/videos/video-1234");

    let profile_meta_channel = json!({
        "layoutPage": {
            "channelLandingInfoProps": {
                "sponsorChannel": {
                    "channelName": "VIXEN",
                    "siteLogoURL": "https://thumb-v-nss.xhcdn.com/site/000/007/179/logo.jpg"
                }
            }
        }
    });
    let (av_ch, dn_ch) = extract_profile_meta_from_initials(
        profile_meta_channel.as_object().unwrap(),
        Some("channel"),
    );
    assert_eq!(dn_ch, "VIXEN");
    assert_eq!(
        av_ch,
        "https://thumb-v-nss.xhcdn.com/site/000/007/179/logo.jpg"
    );
    let profile_meta_creator = json!({
        "infoComponent": {
            "pornstarTop": {
                "name": "SweetGirl69",
                "thumbUrl": "https://ic-tt-nss.xhcdn.com/a/xxx/avatar1.jpg"
            },
            "displayUserModel": {
                "name": "SweetHot69",
                "thumbURL": "https://ic-ut-nss.xhcdn.com/a/yyy/avatar_150.jpg"
            }
        }
    });
    let (av_cr, dn_cr) = extract_profile_meta_from_initials(
        profile_meta_creator.as_object().unwrap(),
        Some("creator"),
    );
    assert_eq!(dn_cr, "SweetGirl69");
    assert_eq!(av_cr, "https://ic-tt-nss.xhcdn.com/a/xxx/avatar1.jpg");
    assert_eq!(
        parse_xhamster_target_from_url("https://xhamster.com/users/profiles/nativepea222"),
        Some(("users".to_owned(), "nativepea222".to_owned()))
    );
    assert_eq!(
        parse_xhamster_target_from_url("https://xhamster.com/users/profiles"),
        None
    );
    assert_eq!(
        normalize_xhamster_profile_url(Some(
            "https://xhamster.com/creators/some-slug/newest?page=2"
        )),
        "https://xhamster.com/creators/some-slug"
    );
    assert_eq!(
        normalize_xhamster_profile_url(Some("https://example.com/creators/slug")),
        ""
    );
    let uploader_creator = json!({
        "author": {"name": "SweetHot69", "pageURL": "https://xhamster.com/users/sweethot69"},
        "landing": {"type": "person", "name": "SweetGirl69", "link": "https://xhamster.com/creators/sweetgirl69"}
    });
    assert_eq!(
        extract_xhamster_uploader(uploader_creator.as_object().unwrap(), None),
        ("sweetgirl69".to_owned(), "creator".to_owned())
    );
    let uploader_channel = json!({
        "author": {"name": "BLACKED", "pageURL": "https://xhamster.com/users/blacked"},
        "landing": {"type": "channel", "name": "VIXEN", "link": "https://xhamster.com/channels/vixen"},
        "channelModel": {"id": 42846, "channelURL": "https://xhamster.com/channels/vixen"}
    });
    assert_eq!(
        extract_xhamster_uploader(uploader_channel.as_object().unwrap(), None),
        ("vixen".to_owned(), "channel".to_owned())
    );
    let uploader_plain = json!({
        "author": {"name": "PlainUser", "pageURL": "https://xhamster.com/users/plainuser"},
        "landing": null
    });
    assert_eq!(
        extract_xhamster_uploader(uploader_plain.as_object().unwrap(), None),
        ("plainuser".to_owned(), "users".to_owned())
    );
    let uploader_profile = json!({
        "landing": {
            "type": "person",
            "name": "SweetGirl69",
            "logo": "https://ic-ut-nss.xhcdn.com/a/sweet/avatar_80.jpg",
            "link": "https://xhamster.com/creators/sweetgirl69"
        }
    });
    assert_eq!(
        extract_xhamster_uploader_profile(uploader_profile.as_object().unwrap()),
        (
            "SweetGirl69".to_owned(),
            "https://ic-ut-nss.xhcdn.com/a/sweet/avatar_80.jpg".to_owned()
        )
    );
}

// ---------------------------------------------------------------------------
// xHamster video detail, HLS parsing and codec preference
// ---------------------------------------------------------------------------

#[tokio::test]
async fn xhamster_video_detail_codec_preference_and_mp4_sources() {
    let _guard = XH_GLOBAL_LOCK.lock().await;
    set_active_xh_v2_config(default_xh_v2_config());
    let h264_master_url = "https://video-nss.xhcdn.com/tok/h264.m3u8";
    let av1_master_url = "https://video-nss.xhcdn.com/tok/av1.m3u8";
    let mp4_720_url = "https://video7.xhcdn.com/tok/720p.h264.mp4";
    let page_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {
                "id": 31415628,
                "idHashSlug": "xhOwQIZ",
                "title": "Test 4K Video",
                "duration": 460,
                "created": 1767225600,
                "author": {"name": "Fragile Tempt", "pageURL": "https://xhamster.com/creators/fragile-tempt"}
            },
            "xplayerSettings": {
                "sources": {
                    "hls": {
                        "h264": {"url": encode_xhamster_hex(h264_master_url, 2, 1001)},
                        "av1": {"url": encode_xhamster_hex(av1_master_url, 5, 2002)}
                    },
                    "standard": {
                        "h264": [
                            {"quality": "720p", "url": encode_xhamster_hex(mp4_720_url, 4, 3003)},
                            {"quality": "auto", "url": encode_xhamster_hex(h264_master_url, 1, 4004)}
                        ]
                    }
                }
            }
        })
    );
    let h264_m3u8 = "#EXTM3U\n\
        #EXT-X-STREAM-INF:BANDWIDTH=2371122,RESOLUTION=1280x720,CODECS=\"mp4a.40.2,avc1.4d4015\"\n\
        720p.h264.mp4.m3u8\n\
        #EXT-X-STREAM-INF:BANDWIDTH=26106121,RESOLUTION=3840x2160,CODECS=\"mp4a.40.2,avc1.4d4015\"\n\
        2160p.h264.mp4.m3u8\n";
    let av1_m3u8 = "#EXTM3U\n\
        #EXT-X-STREAM-INF:BANDWIDTH=12000000,RESOLUTION=3840x2160,CODECS=\"mp4a.40.2,av01.0.12M.08\"\n\
        2160p.av1.mp4.m3u8\n";
    let page_html_clone = page_html.clone();
    let ctx = test_ctx(None, move |req| {
        if req.url == "https://xhamster.com/videos/test-4k-video-xhOwQIZ" {
            return Ok(ok_for(req, page_html_clone.clone()));
        }
        if req.url == h264_master_url {
            return Ok(ok_for(req, h264_m3u8));
        }
        if req.url == av1_master_url {
            return Ok(ok_for(req, av1_m3u8));
        }
        Err(SiteHttpError::InvalidUrl(format!("unexpected {}", req.url)))
    });
    let vid_url = "https://xhamster.com/videos/test-4k-video-xhOwQIZ";
    let detail_h264 = fetch_single_video_detail(
        &ctx,
        vid_url,
        &SelectorSettings::default(),
        &DetailFetchOptions::default()
            .include_mp4_sources(true)
            .xh_preferred_codec("h264"),
    )
    .await;
    assert!(detail_h264.error.is_none());
    assert_eq!(detail_h264.viewkey, "xhOwQIZ");
    assert_eq!(detail_h264.quality, "2160p");
    assert_eq!(detail_h264.video_format, "hls");
    assert_eq!(
        detail_h264.download_url.as_deref(),
        Some("https://video-nss.xhcdn.com/tok/2160p.h264.mp4.m3u8")
    );
    assert_eq!(detail_h264.uploader_username, "fragile-tempt");
    assert_eq!(detail_h264.uploader_type, "creator");
    assert_eq!(detail_h264.published_at, "2026-01-01");
    assert_eq!(detail_h264.duration_seconds, 460);
    assert_eq!(detail_h264.mp4_sources.len(), 1);
    assert_eq!(detail_h264.mp4_sources[0].url, mp4_720_url);
    assert_eq!(
        detail_h264
            .hls_sources
            .iter()
            .map(|source| (source.quality.clone(), source.url.clone()))
            .collect::<Vec<_>>(),
        vec![
            (
                "2160p".to_owned(),
                "https://video-nss.xhcdn.com/tok/2160p.h264.mp4.m3u8".to_owned()
            ),
            (
                "720p".to_owned(),
                "https://video-nss.xhcdn.com/tok/720p.h264.mp4.m3u8".to_owned()
            ),
        ]
    );

    let detail_av1 = fetch_xhamster_video_detail(
        &ctx,
        vid_url,
        &DetailFetchOptions::default().xh_preferred_codec("av1"),
    )
    .await;
    assert!(detail_av1.error.is_none());
    assert_eq!(detail_av1.quality, "2160p");
    assert_eq!(
        detail_av1.download_url.as_deref(),
        Some("https://video-nss.xhcdn.com/tok/2160p.av1.mp4.m3u8")
    );

    let detail_720 = fetch_xhamster_video_detail(
        &ctx,
        vid_url,
        &DetailFetchOptions::default()
            .preferred_qualities_strs(["720"])
            .xh_preferred_codec("h264"),
    )
    .await;
    assert!(detail_720.error.is_none());
    assert_eq!(detail_720.quality, "720p");
    assert_eq!(detail_720.video_format, "hls");
    assert_eq!(
        detail_720.download_url.as_deref(),
        Some("https://video-nss.xhcdn.com/tok/720p.h264.mp4.m3u8")
    );
}

#[tokio::test]
async fn xhamster_separate_audio_fallback_and_mp4_preference() {
    let _guard = XH_GLOBAL_LOCK.lock().await;
    set_active_xh_v2_config(default_xh_v2_config());
    let page_url = "https://xhamster.com/videos/fixture-xhClip01";
    let master = "https://media.xhcdn.com/clip/master.m3u8";
    let direct = "https://media.xhcdn.com/clip/720p/video.mp4";
    let html = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {"title": "Fixture"},
            "xplayerSettings": {"sources": {
                "hls": {"h264": {"url": master}},
                "standard": {"h264": [{"url": direct}]}
            }}
        })
    );
    let playlist = "#EXTM3U\n\
        #EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"Other\",URI=\"other.m3u8\"\n\
        #EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"Default\",DEFAULT=YES,URI=\"audio.m3u8\"\n\
        #EXT-X-STREAM-INF:BANDWIDTH=100,RESOLUTION=1920x1080,AUDIO=\"a\"\n1080p.m3u8\n";
    let html_clone = html.clone();
    let ctx = test_ctx(None, move |req| {
        if req.url == page_url {
            return Ok(ok_for(req, html_clone.clone()));
        }
        Ok(ok_for(req, playlist))
    });
    let hls = fetch_xhamster_video_detail(
        &ctx,
        page_url,
        &DetailFetchOptions::default()
            .preferred_qualities_strs(["1080"])
            .include_mp4_sources(true),
    )
    .await;
    assert_eq!(hls.quality, "1080p");
    assert_eq!(hls.download_url.as_deref(), Some(master));
    assert_eq!(
        hls.hls_sources[0].audio_url,
        "https://media.xhcdn.com/clip/audio.m3u8"
    );
    let variants = parse_hls_master_variants(playlist, master);
    assert!(variants[0].has_separate_audio());
    assert_eq!(
        variants[0].audio_url,
        "https://media.xhcdn.com/clip/audio.m3u8"
    );

    let mp4 = fetch_xhamster_video_detail(
        &ctx,
        page_url,
        &DetailFetchOptions::default().preferred_qualities_strs(["720"]),
    )
    .await;
    assert!(!mp4.filtered_out);
    assert_eq!(mp4.download_url.as_deref(), Some(direct));
    assert_eq!(mp4.quality, "720p");
    assert_eq!(mp4.video_format, "mp4");

    let filtered = fetch_xhamster_video_detail(
        &ctx,
        page_url,
        &DetailFetchOptions::default().preferred_qualities_strs(["480"]),
    )
    .await;
    assert!(filtered.filtered_out);
    assert!(filtered.download_url.is_none());

    // Download prefers same-height progressive MP4 over separate-audio HLS;
    // playback keeps the HLS master + audio.
    let playlist_720 = "#EXTM3U\n\
        #EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"Default\",DEFAULT=YES,URI=\"audio.m3u8\"\n\
        #EXT-X-STREAM-INF:BANDWIDTH=1000,RESOLUTION=1280x720,AUDIO=\"a\"\n720p.m3u8\n";
    let html_clone = html.clone();
    let ctx = test_ctx(None, move |req| {
        if req.url == page_url {
            return Ok(ok_for(req, html_clone.clone()));
        }
        Ok(ok_for(req, playlist_720))
    });
    let download = fetch_xhamster_video_detail(
        &ctx,
        page_url,
        &DetailFetchOptions::default().preferred_qualities_strs(["720"]),
    )
    .await;
    assert_eq!(download.download_url.as_deref(), Some(direct));
    assert_eq!(download.video_format, "mp4");
    let playback = fetch_xhamster_video_detail(
        &ctx,
        page_url,
        &DetailFetchOptions::default()
            .preferred_qualities_strs(["720"])
            .include_mp4_sources(true),
    )
    .await;
    assert_eq!(playback.download_url.as_deref(), Some(master));
    assert!(playback.hls_sources[0].audio_url.ends_with("/audio.m3u8"));

    // Separate-audio AV1 falls back to muxed H264, or progressive MP4 if unavailable.
    let page_two = "https://xhamster.com/videos/fixture-xhClip02";
    let av1_master = "https://media.xhcdn.com/clip/av1-master.m3u8";
    let h264_master = "https://media.xhcdn.com/clip/h264-master.m3u8";
    let av1_playlist = "#EXTM3U\n\
        #EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"Default\",DEFAULT=YES,URI=\"audio.m3u8\"\n\
        #EXT-X-STREAM-INF:BANDWIDTH=2000,RESOLUTION=1920x1080,AUDIO=\"a\"\n1080p-av1.m3u8\n";
    let h264_playlist =
        "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1800,RESOLUTION=1920x1080\n1080p-h264.m3u8\n";
    let html_two = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {"title": "Fixture"},
            "xplayerSettings": {"sources": {
                "hls": {"av1": {"url": av1_master}, "h264": {"url": h264_master}},
                "standard": {"h264": [{"url": direct}]}
            }}
        })
    );
    let ctx = test_ctx(None, move |req| {
        if req.url == page_two {
            return Ok(ok_for(req, html_two.clone()));
        }
        if req.url == av1_master {
            return Ok(ok_for(req, av1_playlist));
        }
        Ok(ok_for(req, h264_playlist))
    });
    let muxed = fetch_xhamster_video_detail(
        &ctx,
        page_two,
        &DetailFetchOptions::default().xh_preferred_codec("av1"),
    )
    .await;
    assert_eq!(muxed.video_format, "hls");
    assert!(
        muxed
            .download_url
            .as_deref()
            .unwrap()
            .ends_with("/1080p-h264.m3u8")
    );

    let html_only_av1 = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {"title": "Fixture"},
            "xplayerSettings": {"sources": {
                "hls": {"av1": {"url": av1_master}},
                "standard": {"h264": [{"url": direct}]}
            }}
        })
    );
    let ctx = test_ctx(None, move |req| {
        if req.url == page_two {
            return Ok(ok_for(req, html_only_av1.clone()));
        }
        Ok(ok_for(req, av1_playlist))
    });
    let mp4_fallback = fetch_xhamster_video_detail(
        &ctx,
        page_two,
        &DetailFetchOptions::default().xh_preferred_codec("av1"),
    )
    .await;
    assert_eq!(mp4_fallback.video_format, "mp4");
    assert_eq!(mp4_fallback.download_url.as_deref(), Some(direct));
}

#[tokio::test]
async fn xhamster_fallback_master_and_mp4_fallback_promotion() {
    let _guard = XH_GLOBAL_LOCK.lock().await;
    set_active_xh_v2_config(default_xh_v2_config());
    let page_url = "https://xhamster.com/videos/fallback-fixture-xhDJqTn";
    let primary_master = "https://video-nss.xhcdn.com/tok/multi/master.m3u8";
    let fallback_master = "https://video7.xhcdn.com/tok/multi/master.m3u8";
    let broken_720 = "https://video-nss.xhcdn.com/tok/multi/720p.h264.mp4.m3u8";
    let ok_480_primary = "https://video-nss.xhcdn.com/tok/multi/480p.h264.mp4.m3u8";
    let ok_720_fallback = "https://ip396442588.ahcdn.com/tok/720p/index.m3u8";
    let mp4_720_fallback = "https://video7.xhcdn.com/tok/720p.h264.mp4";
    let html = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {"idHashSlug": "xhDJqTn", "title": "Fallback Fixture"},
            "xplayerSettings": {"sources": {
                "hls": {
                    "h264": {"url": primary_master, "fallback": fallback_master}
                },
                "standard": {
                    "h264": [
                        {"quality": "auto", "url": primary_master, "fallback": fallback_master},
                        {"quality": "720p", "url": broken_720, "fallback": mp4_720_fallback}
                    ]
                }
            }}
        })
    );
    let primary_m3u8 = "#EXTM3U\n\
        #EXT-X-STREAM-INF:BANDWIDTH=2000000,RESOLUTION=1280x720\n\
        720p.h264.mp4.m3u8\n\
        #EXT-X-STREAM-INF:BANDWIDTH=1000000,RESOLUTION=854x480\n\
        480p.h264.mp4.m3u8\n";
    let fallback_m3u8 = format!(
        "#EXTM3U\n\
        #EXT-X-STREAM-INF:BANDWIDTH=2000000,RESOLUTION=1280x720\n\
        {ok_720_fallback}\n"
    );
    let broken_html = "720p.h264.mp4<html>\r\n720p.h264.mp4/head>\r\n<body></body>\r\n";
    let valid_media = "#EXTM3U\n#EXTINF:4,\nseg0.ts\n#EXT-X-ENDLIST\n";

    let html_clone = html.clone();
    let fallback_m3u8_clone = fallback_m3u8.clone();
    let ctx = test_ctx(None, move |req| {
        if req.url == page_url {
            return Ok(ok_for(req, html_clone.clone()));
        }
        if req.url == primary_master {
            return Ok(ok_for(req, primary_m3u8));
        }
        if req.url == fallback_master {
            return Ok(ok_for(req, fallback_m3u8_clone.clone()));
        }
        if req.url == broken_720 {
            return Ok(ok_for(req, broken_html));
        }
        if req.url == ok_720_fallback || req.url == ok_480_primary {
            return Ok(ok_for(req, valid_media));
        }
        Err(SiteHttpError::InvalidUrl(format!("unexpected {}", req.url)))
    });

    // Normal parse promotes direct MP4 from standard.h264.fallback even when primary url is .m3u8.
    let initial = fetch_xhamster_video_detail(
        &ctx,
        page_url,
        &DetailFetchOptions::default().include_mp4_sources(true),
    )
    .await;
    assert_eq!(initial.download_url.as_deref(), Some(broken_720));
    assert_eq!(initial.mp4_sources.len(), 1);
    assert_eq!(initial.mp4_sources[0].url, mp4_720_fallback);
    assert_eq!(initial.mp4_sources[0].quality, "720p");

    // Recovery parse with excluded primary host/url picks working fallback CDN 720p.
    let recovered = fetch_xhamster_video_detail(
        &ctx,
        page_url,
        &DetailFetchOptions::default()
            .excluded_hls_hosts(BTreeSet::from(["video-nss.xhcdn.com".to_owned()]))
            .excluded_hls_urls(BTreeSet::from([broken_720.to_owned()])),
    )
    .await;
    assert_eq!(recovered.video_format, "hls");
    assert_eq!(recovered.quality, "720p");
    assert_eq!(recovered.download_url.as_deref(), Some(ok_720_fallback));

    // When only primary master exists and top variant is broken, recovery probes and falls back to 480p.
    let html_single = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {"idHashSlug": "xhDJqTn", "title": "Single Master"},
            "xplayerSettings": {"sources": {
                "hls": {"h264": {"url": primary_master}}
            }}
        })
    );
    let ctx_single = test_ctx(None, move |req| {
        if req.url == page_url {
            return Ok(ok_for(req, html_single.clone()));
        }
        if req.url == primary_master {
            return Ok(ok_for(req, primary_m3u8));
        }
        if req.url == broken_720 {
            return Ok(ok_for(req, broken_html));
        }
        if req.url == ok_480_primary {
            return Ok(ok_for(req, valid_media));
        }
        Err(SiteHttpError::InvalidUrl(format!("unexpected {}", req.url)))
    });
    let lowered = fetch_xhamster_video_detail(
        &ctx_single,
        page_url,
        &DetailFetchOptions::default()
            .excluded_hls_hosts(BTreeSet::from(["video-nss.xhcdn.com".to_owned()]))
            .excluded_hls_urls(BTreeSet::from([broken_720.to_owned()])),
    )
    .await;
    assert_eq!(lowered.video_format, "hls");
    assert_eq!(lowered.quality, "480p");
    assert_eq!(lowered.download_url.as_deref(), Some(ok_480_primary));
}

#[tokio::test]
async fn xhamster_locked_listing_thumbs_and_http_423_are_skipped() {
    let page1_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "maxVideoPages": 3,
            "videoListComponent": {"videoThumbProps": [
                {"id": 1, "title": "Public One", "pageURL": "https://xhamster.com/videos/public-one-xhPub01", "duration": 60, "created": 1700000100, "icon": null},
                {"id": 2, "title": "Locked One", "pageURL": "https://xhamster.com/videos/locked-one-xhLck02", "duration": 90, "created": 1700000090, "icon": "lock"}
            ]}
        })
    );
    let page2_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "maxVideoPages": 3,
            "videoListComponent": {"videoThumbProps": [
                {"id": 3, "title": "Locked Only", "pageURL": "https://xhamster.com/videos/locked-only-xhLck03", "duration": 75, "created": 1700000080, "icon": "lock"}
            ]}
        })
    );
    let page3_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "maxVideoPages": 3,
            "videoListComponent": {"videoThumbProps": [
                {"id": 4, "title": "Public Three", "pageURL": "https://xhamster.com/videos/public-three-xhPub04", "duration": 80, "created": 1700000070, "icon": null}
            ]}
        })
    );
    let ctx = test_ctx(None, move |req| {
        if req.url.ends_with("/videos") {
            return Ok(ok_for(req, page1_html.clone()));
        }
        if req.url.ends_with("/videos/2") {
            return Ok(ok_for(req, page2_html.clone()));
        }
        if req.url.ends_with("/videos/3") {
            return Ok(ok_for(req, page3_html.clone()));
        }
        let mut response = ok_for(req, "");
        response.status_code = 404;
        Ok(response)
    });
    let mut options = ScanListOptions::default();
    options.target_type = Some("users".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    options.include_bound_user = false;
    options.include_shorts = false;
    let listed = scan_xhamster_list_pages(
        &ctx,
        "https://xhamster.com/users/sampleuser/videos",
        &options,
    )
    .await;
    assert_eq!(
        listed
            .iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["xhPub01", "xhPub04"]
    );

    let ctx_423 = test_ctx(None, |req| {
        let mut response = ok_for(req, "<title>Video only shown to uploader</title>");
        response.status_code = 423;
        Ok(response)
    });
    let detail = fetch_xhamster_video_detail(
        &ctx_423,
        "https://xhamster.com/videos/private-clip-xhLck99",
        &DetailFetchOptions::default(),
    )
    .await;
    assert!(detail.filtered_out);
    assert!(detail.error.unwrap().contains("423"));

    let ctx_404 = test_ctx(None, |req| {
        let mut response = ok_for(req, "<html>removed</html>");
        response.status_code = 404;
        Ok(response)
    });
    let removed = fetch_xhamster_video_detail(
        &ctx_404,
        "https://xhamster.com/videos/removed-clip-xhRem48",
        &DetailFetchOptions::default(),
    )
    .await;
    assert!(!removed.filtered_out);
    assert!(removed.error.unwrap().contains("404"));

    let private_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "maxVideoPages": 1,
            "videoListComponent": {"videoThumbProps": [
                {"idHashSlug": "xhPub01"},
                {"idHashSlug": "xhPriv02", "isPrivate": true},
                {"idHashSlug": "xhLckd03", "isLocked": true},
                {"idHashSlug": "xhIcon04", "icon": "private"},
                {"idHashSlug": "xhPub05"}
            ]}
        })
    );
    let ctx = test_ctx(None, move |req| Ok(ok_for(req, private_html.clone())));
    let mut options = ScanListOptions::default();
    options.target_type = Some("users".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    options.include_bound_user = false;
    options.include_shorts = false;
    let listed = scan_xhamster_list_pages(
        &ctx,
        "https://xhamster.com/users/sampleuser/videos",
        &options,
    )
    .await;
    assert_eq!(
        listed
            .iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["xhPub01", "xhPub05"]
    );

    // Explicit positions preserve original locked slots.
    let html = format!(
        "<script>window.initials={};</script>",
        json!({
            "maxVideoPages": 1,
            "videoListComponent": {"videoThumbProps": [
                {"idHashSlug": "xhPub01"},
                {"idHashSlug": "xhLock2", "icon": "lock"},
                {"idHashSlug": "xhPub03"}
            ]}
        })
    );
    for (spec, expected) in [
        ("1-2", Vec::<&str>::new()),
        ("1-3", vec!["xhPub03"]),
        ("", vec!["xhPub01", "xhPub03"]),
    ] {
        let html_clone = html.clone();
        let ctx = test_ctx(None, move |req| Ok(ok_for(req, html_clone.clone())));
        let mut options = ScanListOptions::default();
        options.target_type = Some("users".to_owned());
        if !spec.is_empty() {
            options.videos_spec = Some(spec.to_owned());
        }
        options.delay_max = 0.0;
        options.include_bound_user = false;
        options.include_shorts = false;
        let rows = scan_xhamster_list_pages(
            &ctx,
            "https://xhamster.com/users/sampleuser/videos",
            &options,
        )
        .await;
        assert_eq!(
            rows.iter()
                .map(|row| row.viewkey.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        if spec == "1-3" {
            assert_eq!(rows[0].item_num, 3);
            assert_eq!(rows[0].total_on_page, 3);
        }
    }
}

#[tokio::test]
async fn xhamster_creator_union_scan_shorts_and_progress() {
    let short_url = "https://xhamster.com/shorts/wet-fucked-parking-lot-xhWCM4Ob";
    let video_url = "https://xhamster.com/videos/full-clip-xhY5dHH";
    let shorts_list_url = "https://xhamster.com/creators/miuzxc/shorts";
    let regular_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "infoComponent": {"pageTitle": "Miuzxc Porn Videos"},
            "paginationComponent": {"lastPageNumber": 1},
            "trendingVideoSectionComponent": {
                "videoListProps": {"videoThumbProps": [
                    {"id": 1, "title": "Regular Clip", "pageURL": video_url, "duration": 600, "created": 1796900000}
                ]}
            },
            "momentsListComponent": {
                "listingUrl": shorts_list_url,
                "videoThumbProps": [{"id": 2, "title": "Short Clip", "pageURL": short_url}]
            }
        })
    );
    let shorts_page_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "momentsComponent": {
                "pagination": null,
                "videoListProps": {"videoThumbProps": [
                    {"id": 2, "title": "Short Clip", "pageURL": short_url},
                    {"id": 3, "title": "Second Short", "pageURL": "https://xhamster.com/shorts/second-xhGwqdm"}
                ]}
            }
        })
    );
    let fetched_pages: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let fetched_clone = fetched_pages.clone();
    let shorts_page_clone = shorts_page_html.clone();
    let ctx = test_ctx(None, move |req| {
        fetched_clone.lock().unwrap().push(req.url.clone());
        if req.url == "https://xhamster.com/creators/miuzxc/newest" {
            return Ok(ok_for(req, regular_html.clone()));
        }
        if req.url == shorts_list_url {
            return Ok(ok_for(req, shorts_page_clone.clone()));
        }
        Err(SiteHttpError::InvalidUrl(format!("unexpected {}", req.url)))
    });
    let mut options = ScanListOptions::default();
    options.target_type = Some("creator".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    let listed = scan_xhamster_list_pages(
        &ctx,
        "https://xhamster.com/creators/miuzxc/newest",
        &options,
    )
    .await;
    assert_eq!(
        listed
            .iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["xhY5dHH", "xhWCM4Ob", "xhGwqdm"]
    );
    assert_eq!(
        *fetched_pages.lock().unwrap(),
        vec![
            "https://xhamster.com/creators/miuzxc/newest".to_owned(),
            shorts_list_url.to_owned()
        ]
    );

    // Single /shorts/ detail page: videoModel is null, metadata in momentProps.
    let _guard = XH_GLOBAL_LOCK.lock().await;
    set_active_xh_v2_config(default_xh_v2_config());
    let master_url = "https://video-ep.xhcdn.com/tok/_TPL_.h264.mp4.m3u8";
    let short_detail_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": null,
            "layoutPage": {
                "momentProps": {
                    "id": 31865318,
                    "title": "Short Vertical Clip",
                    "pageURL": short_url,
                    "created": 1796918954,
                    "landing": {
                        "name": "Miuzxc",
                        "logo": "https://ic-tt-nss.xhcdn.com/a/miuzxc/avatar1.png",
                        "link": shorts_list_url
                    }
                }
            },
            "xplayerSettings": {
                "duration": 39,
                "sources": {"hls": {"h264": {"url": encode_xhamster_v2(master_url, 0x1234, &default_xh_v2_config())}}}
            }
        })
    );
    let short_master_m3u8 = "#EXTM3U\n\
        #EXT-X-STREAM-INF:BANDWIDTH=1200000,RESOLUTION=1280x720,CODECS=\"avc1.4d4015,mp4a.40.2\"\n\
        720p.h264.mp4.m3u8\n\
        #EXT-X-STREAM-INF:BANDWIDTH=2500000,RESOLUTION=1920x1080,CODECS=\"avc1.4d4015,mp4a.40.2\"\n\
        1080p.h264.mp4.m3u8\n";
    let ctx = test_ctx(None, move |req| {
        if req.url == short_url {
            return Ok(ok_for(req, short_detail_html.clone()));
        }
        if req.url == master_url {
            return Ok(ok_for(req, short_master_m3u8));
        }
        Err(SiteHttpError::InvalidUrl(format!("unexpected {}", req.url)))
    });
    let detail = fetch_xhamster_video_detail(&ctx, short_url, &DetailFetchOptions::default()).await;
    assert!(detail.error.is_none());
    assert!(!detail.filtered_out);
    assert_eq!(detail.viewkey, "xhWCM4Ob");
    assert_eq!(detail.title, "Short Vertical Clip");
    assert_eq!(detail.duration_seconds, 39);
    assert_eq!(detail.uploader_username, "miuzxc");
    assert_eq!(detail.uploader_type, "creator");
    assert_eq!(detail.uploader_display_name, "Miuzxc");
    assert_eq!(detail.quality, "1080p");
    assert_eq!(
        detail.download_url.as_deref(),
        Some("https://video-ep.xhcdn.com/tok/1080p.h264.mp4.m3u8")
    );
    let filtered_4k = fetch_xhamster_video_detail(
        &ctx,
        short_url,
        &DetailFetchOptions::default().preferred_qualities_strs(["2160"]),
    )
    .await;
    assert!(filtered_4k.filtered_out);
    assert!(filtered_4k.download_url.is_none());
    assert!(filtered_4k.error.unwrap().contains("2160p"));

    // User shorts nav discovery and zero-count suppression.
    let user_videos_html = format!(
        r#"<a class="followable moments" href="https://xhamster.com/users/miuzxc_official/shorts">Short videos<span class="value">2</span></a><script>window.initials={};</script>"#,
        json!({
            "profile": {"name": "miuzxc_official"},
            "maxVideoPages": 1,
            "videoListComponent": {"videoThumbProps": [
                {"id": 10, "title": "User Video", "pageURL": "https://xhamster.com/videos/u-vid-xhUser1"}
            ]}
        })
    );
    let user_shorts_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "profile": {"name": "miuzxc_official"},
            "maxVideoPages": 1,
            "videoListComponent": {"videoThumbProps": [
                {"id": 11, "title": "User Short", "pageURL": "https://xhamster.com/shorts/u-short-xhUShrt1"}
            ]}
        })
    );
    let user_zero_shorts_html = r#"<a class="followable moments" href="https://xhamster.com/users/zero_user/shorts">Short videos<span class="value">0</span></a>"#;
    assert_eq!(
        extract_user_shorts_url_from_html(user_zero_shorts_html),
        None
    );
    let ctx = test_ctx(None, move |req| {
        if req.url == "https://xhamster.com/users/miuzxc_official/videos" {
            return Ok(ok_for(req, user_videos_html.clone()));
        }
        if req.url == "https://xhamster.com/users/miuzxc_official/shorts" {
            return Ok(ok_for(req, user_shorts_html.clone()));
        }
        Err(SiteHttpError::InvalidUrl(format!("unexpected {}", req.url)))
    });
    let mut options = ScanListOptions::default();
    options.target_type = Some("users".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    options.include_bound_user = false;
    let user_listed = scan_xhamster_list_pages(
        &ctx,
        "https://xhamster.com/users/miuzxc_official/videos",
        &options,
    )
    .await;
    assert_eq!(
        user_listed
            .iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["xhUser1", "xhUShrt1"]
    );
}

#[tokio::test]
async fn xhamster_creator_bound_user_and_progress_and_user_creator_union() {
    let creator_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "infoComponent": {
                "pageTitle": "SweetGirl69 Porn Videos",
                "displayUserModel": {
                    "id": 136694167,
                    "name": "SweetHot69",
                    "pageURL": "https://xhamster.com/users/sweethot69"
                }
            },
            "paginationComponent": {"lastPageNumber": 1},
            "trendingVideoSectionComponent": {
                "videoListProps": {"videoThumbProps": [
                    {"id": 1, "title": "Shared Clip", "pageURL": "https://xhamster.com/videos/shared-xhAAA11", "duration": 100, "created": 1767225600},
                    {"id": 2, "title": "Creator Collab", "pageURL": "https://xhamster.com/videos/collab-xhBBB22", "duration": 200, "created": 1767225600}
                ]}
            }
        })
    );
    let bound_user_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "maxVideoPages": 1,
            "videoListComponent": {"videoThumbProps": [
                {"id": 1, "title": "Shared Clip", "pageURL": "https://xhamster.com/videos/shared-xhAAA11", "duration": 100, "created": 1767225600},
                {"id": 3, "title": "Untagged User Upload", "pageURL": "https://xhamster.com/videos/untagged-xhCCC33", "duration": 300, "created": 1767225600}
            ]}
        })
    );
    let fetched: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let fetched_clone = fetched.clone();
    let ctx = test_ctx(None, move |req| {
        fetched_clone.lock().unwrap().push(req.url.clone());
        if req.url.contains("/creators/sweetgirl69/newest") {
            return Ok(ok_for(req, creator_html.clone()));
        }
        if req.url.contains("/users/sweethot69/videos") {
            return Ok(ok_for(req, bound_user_html.clone()));
        }
        let mut response = ok_for(req, "");
        response.status_code = 404;
        Ok(response)
    });
    let mut options = ScanListOptions::default();
    options.target_type = Some("creator".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    let full = scan_xhamster_list_pages(
        &ctx,
        "https://xhamster.com/creators/sweetgirl69/newest",
        &options,
    )
    .await;
    assert_eq!(
        full.iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["xhAAA11", "xhBBB22", "xhCCC33"]
    );
    assert!(
        fetched
            .lock()
            .unwrap()
            .iter()
            .any(|url| url.contains("/users/sweethot69/videos"))
    );

    fetched.lock().unwrap().clear();
    let mut options = ScanListOptions::default();
    options.target_type = Some("creator".to_owned());
    options.pages_spec = Some("1".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    let paged = scan_xhamster_list_pages(
        &ctx,
        "https://xhamster.com/creators/sweetgirl69/newest",
        &options,
    )
    .await;
    assert_eq!(
        paged
            .iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["xhAAA11", "xhBBB22"]
    );
    assert!(
        !fetched
            .lock()
            .unwrap()
            .iter()
            .any(|url| url.contains("/users/sweethot69/videos"))
    );

    // Progress forwarding through bound-user and shorts sub-scans.
    let progress_creator = format!(
        "<script>window.initials={};</script>",
        json!({
            "maxVideoPages": 1,
            "infoComponent": {"displayUserModel": {"pageURL": "https://xhamster.com/users/alice"}},
            "trendingVideoSectionComponent": {"videoListProps": {"videoThumbProps": [
                {"id": 1, "title": "Creator One", "pageURL": "https://xhamster.com/videos/c1-xhC0101", "duration": 60, "created": 1700000100}
            ]}}
        })
    );
    let progress_user = format!(
        r#"<a href="/users/alice/shorts"><span>Shorts</span><span>2</span></a><script>window.initials={};</script>"#,
        json!({
            "maxVideoPages": 1,
            "videoListComponent": {"videoThumbProps": [
                {"id": 1, "title": "Creator One", "pageURL": "https://xhamster.com/videos/c1-xhC0101", "duration": 60, "created": 1700000100},
                {"id": 2, "title": "User Extra", "pageURL": "https://xhamster.com/videos/u2-xhU0202", "duration": 70, "created": 1700000090}
            ]}
        })
    );
    let progress_shorts = format!(
        "<script>window.initials={};</script>",
        json!({
            "momentsComponent": {
                "pagination": {"lastPageNumber": 1},
                "videoListProps": {"videoThumbProps": [
                    {"id": 3, "title": "Short One", "pageURL": "https://xhamster.com/shorts/s1-xhS0303", "duration": 15, "created": 1700000080},
                    {"id": 4, "title": "Short Two", "pageURL": "https://xhamster.com/shorts/s2-xhS0404", "duration": 20, "created": 1700000070}
                ]}
            }
        })
    );
    let ctx = test_ctx(None, move |req| {
        if req.url.contains("/creators/alice/newest") {
            return Ok(ok_for(req, progress_creator.clone()));
        }
        if req.url.contains("/users/alice/videos") {
            return Ok(ok_for(req, progress_user.clone()));
        }
        if req.url.contains("/users/alice/shorts") {
            return Ok(ok_for(req, progress_shorts.clone()));
        }
        let mut response = ok_for(req, "");
        response.status_code = 404;
        Ok(response)
    });
    let progress: Arc<Mutex<Vec<(i64, i64, i64)>>> = Arc::new(Mutex::new(Vec::new()));
    let progress_clone = progress.clone();
    let mut options = ScanListOptions::default();
    options.target_type = Some("creator".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    options.on_page_progress = Some(Arc::new(move |page, total, found| {
        progress_clone.lock().unwrap().push((page, total, found));
    }));
    let listed =
        scan_xhamster_list_pages(&ctx, "https://xhamster.com/creators/alice/newest", &options)
            .await;
    assert_eq!(
        listed
            .iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["xhC0101", "xhU0202", "xhS0303", "xhS0404"]
    );
    assert_eq!(
        *progress.lock().unwrap(),
        vec![(1, 1, 1), (2, 2, 2), (3, 2, 4)]
    );

    // Resolving bound user upgrades to linked creator; user scan unions creator.
    let user_profile_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "pornstarSectionComponent": {"pornstar": {
                "id": 405427,
                "name": "Fragile Tempt",
                "type": "creator",
                "pageURL": "https://xhamster.com/creators/fragile-tempt"
            }}
        })
    );
    let user_videos_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "maxVideoPages": 1,
            "videoListComponent": {"videoThumbProps": [
                {"id": 1, "title": "Own Clip", "pageURL": "https://xhamster.com/videos/own-xhAAA11", "duration": 100, "created": 1767225600}
            ]}
        })
    );
    let creator_videos_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "paginationComponent": {"lastPageNumber": 1},
            "trendingVideoSectionComponent": {"videoListProps": {"videoThumbProps": [
                {"id": 1, "title": "Own Clip", "pageURL": "https://xhamster.com/videos/own-xhAAA11", "duration": 100, "created": 1767225600},
                {"id": 2, "title": "Collab Clip", "pageURL": "https://xhamster.com/videos/collab-xhBBB22", "duration": 200, "created": 1767225600}
            ]}}
        })
    );
    let plain_user_html =
        r#"<script>window.initials={"profile":{"modelName":"userModel","id":123}};</script>"#;
    let ctx = test_ctx(None, move |req| {
        if req.url.ends_with("/users/webtolove/videos") {
            return Ok(ok_for(req, user_videos_html.clone()));
        }
        if req.url.ends_with("/users/webtolove") {
            return Ok(ok_for(req, user_profile_html.clone()));
        }
        if req.url.ends_with("/creators/fragile-tempt/newest") {
            return Ok(ok_for(req, creator_videos_html.clone()));
        }
        if req.url.ends_with("/users/plainuser/videos") {
            return Ok(ok_for(req, user_videos_html.clone()));
        }
        if req.url.ends_with("/users/plainuser") {
            return Ok(ok_for(req, plain_user_html));
        }
        let mut response = ok_for(req, "");
        response.status_code = 404;
        Ok(response)
    });
    assert_eq!(
        resolve_xhamster_target(&ctx, "webtolove", None, 15.0).await,
        Some(("creator".to_owned(), "fragile-tempt".to_owned()))
    );
    assert_eq!(
        resolve_xhamster_target(&ctx, "plainuser", None, 15.0).await,
        Some(("users".to_owned(), "plainuser".to_owned()))
    );
    let mut options = ScanListOptions::default();
    options.target_type = Some("users".to_owned());
    options.profile_username = Some("webtolove".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    let full_user = scan_xhamster_list_pages(
        &ctx,
        "https://xhamster.com/users/webtolove/videos",
        &options,
    )
    .await;
    assert_eq!(
        full_user
            .iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["xhAAA11", "xhBBB22"]
    );
    let mut options = ScanListOptions::default();
    options.target_type = Some("users".to_owned());
    options.profile_username = Some("webtolove".to_owned());
    options.pages_spec = Some("1".to_owned());
    options.delay_min = 0.0;
    options.delay_max = 0.0;
    let scoped_user = scan_xhamster_list_pages(
        &ctx,
        "https://xhamster.com/users/webtolove/videos",
        &options,
    )
    .await;
    assert_eq!(
        scoped_user
            .iter()
            .map(|video| video.viewkey.as_str())
            .collect::<Vec<_>>(),
        vec!["xhAAA11"]
    );
}

#[tokio::test]
async fn xhamster_subscription_filtering_detailed_alias_and_partial_warning() {
    let pornstars_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "paginationProps": {"lastPageNumber": 1},
            "layoutPage": {
                "pornstars": [
                    {
                        "name": "SweetGirl69",
                        "pageURL": "https://xhamster.com/creators/sweetgirl69",
                        "imageUserAvatarUrl": "https://ic-ut-nss.xhcdn.com/a/xxx/webp/136/694/167/avatar_150.jpg",
                        "subscriptionModel": {"subscribed": true}
                    },
                    {
                        "name": "Recommended Creator",
                        "pageURL": "https://xhamster.com/creators/rec-creator",
                        "subscriptionModel": {"subscribed": false}
                    }
                ]
            }
        })
    );
    let channels_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "paginationProps": {"lastPageNumber": 1},
            "layoutPage": {
                "channels": [
                    {
                        "name": "Subscribed Channel",
                        "pageURL": "https://xhamster.com/channels/sub-ch",
                        "logoThumbUrl": "https://ic-nss.xhcdn.com/ch.jpg",
                        "subscriptionModel": {"subscribed": true}
                    },
                    {
                        "name": "Recommended Non-Sub",
                        "pageURL": "https://xhamster.com/channels/rec-ch",
                        "subscriptionModel": {"subscribed": false}
                    }
                ]
            }
        })
    );
    let users_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "subscriptionsUsersPaging": {"maxPages": 1},
            "subscriptionsUsersCollection": [
                {
                    "id": 136694167,
                    "name": "SweetHot69",
                    "pageURL": "https://xhamster.com/users/sweethot69",
                    "thumbURL": "https://ic-ut-nss.xhcdn.com/a/yyy/webp/136/694/167/avatar_80.jpg"
                },
                {
                    "id": 78837540,
                    "name": "WebToLove",
                    "pageURL": "https://xhamster.com/users/webtolove",
                    "thumbURL": "https://ic-ut-nss.xhcdn.com/a/zzz/webp/078/837/540/avatar_80.jpg"
                }
            ]
        })
    );
    let ctx = test_ctx(None, move |req| {
        let headers: BTreeMap<String, String> = req
            .headers
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(
            headers.get("Cache-Control").map(String::as_str),
            Some("no-cache")
        );
        assert_eq!(headers.get("Pragma").map(String::as_str), Some("no-cache"));
        if req.url.ends_with("/my/subscriptions/pornstars") {
            return Ok(ok_for(req, pornstars_html.clone()));
        }
        if req.url.ends_with("/my/subscriptions/channels") {
            return Ok(ok_for(req, channels_html.clone()));
        }
        if req.url.ends_with("/my/subscriptions/users") {
            return Ok(ok_for(req, users_html.clone()));
        }
        Err(SiteHttpError::InvalidUrl(format!(
            "Unexpected subscription URL: {}",
            req.url
        )))
    });
    let subs = fetch_xhamster_subscriptions(&ctx, 20.0).await.unwrap();
    assert_eq!(
        subs,
        vec![
            (
                "creator".to_owned(),
                "sweetgirl69".to_owned(),
                "SweetGirl69".to_owned(),
                "https://ic-ut-nss.xhcdn.com/a/xxx/webp/136/694/167/avatar_150.jpg".to_owned()
            ),
            (
                "channel".to_owned(),
                "sub-ch".to_owned(),
                "Subscribed Channel".to_owned(),
                "https://ic-nss.xhcdn.com/ch.jpg".to_owned()
            ),
            (
                "users".to_owned(),
                "webtolove".to_owned(),
                "WebToLove".to_owned(),
                "https://ic-ut-nss.xhcdn.com/a/zzz/webp/078/837/540/avatar_80.jpg".to_owned()
            ),
        ]
    );

    let detailed_pornstars = format!(
        "<script>window.initials={};</script>",
        json!({
            "paginationProps": {"lastPageNumber": 1},
            "layoutPage": {
                "pornstars": [
                    {
                        "name": "Fragile Tempt",
                        "pageURL": "https://xhamster.com/creators/fragile-tempt",
                        "imageUserAvatarUrl": "https://ic-ut-nss.xhcdn.com/a/xxx/webp/078/837/540/avatar_150.jpg",
                        "subscriptionModel": {"subscribed": true}
                    }
                ]
            }
        })
    );
    let detailed_users = format!(
        "<script>window.initials={};</script>",
        json!({
            "subscriptionsUsersPaging": {"maxPages": 1},
            "subscriptionsUsersCollection": [
                {
                    "id": 78837540,
                    "name": "webtolove",
                    "pageURL": "https://xhamster.com/users/webtolove",
                    "thumbURL": "https://ic-ut-nss.xhcdn.com/a/zzz/webp/078/837/540/avatar_80.jpg"
                },
                {
                    "id": 99900011,
                    "name": "SoloUser",
                    "pageURL": "https://xhamster.com/users/solouser",
                    "thumbURL": "https://ic-ut-nss.xhcdn.com/a/aaa/webp/099/900/011/avatar_80.jpg"
                }
            ]
        })
    );
    let detailed_pornstars_for_ctx = detailed_pornstars.clone();
    let ctx = test_ctx(None, move |req| {
        if req.url.ends_with("/my/subscriptions/pornstars") {
            return Ok(ok_for(req, detailed_pornstars_for_ctx.clone()));
        }
        if req.url.ends_with("/my/subscriptions/channels") {
            return Ok(ok_for(
                req,
                r#"<script>window.initials={"layoutPage":{"channels":[]}};</script>"#,
            ));
        }
        if req.url.ends_with("/my/subscriptions/users") {
            return Ok(ok_for(req, detailed_users.clone()));
        }
        Err(SiteHttpError::InvalidUrl(format!(
            "Unexpected URL: {}",
            req.url
        )))
    });
    let items = fetch_xhamster_subscriptions_detailed(&ctx, 20.0)
        .await
        .unwrap();
    assert_eq!(items.items.len(), 2);
    assert_eq!(items.items[0].target_type, "creator");
    assert_eq!(items.items[0].username, "fragile-tempt");
    assert_eq!(items.items[0].display_name, "Fragile Tempt");
    assert_eq!(items.items[0].bound_username, "webtolove");
    assert_eq!(items.items[0].bound_display_name, "webtolove");
    assert_eq!(items.items[1].target_type, "users");
    assert_eq!(items.items[1].username, "solouser");
    assert!(items.items[1].bound_username.is_empty());

    // Partial section failure returns warning; total failure errors.
    let ctx = test_ctx(None, move |req| {
        if req.url.ends_with("/my/subscriptions/pornstars") {
            return Ok(ok_for(req, detailed_pornstars.clone()));
        }
        let mut response = ok_for(req, "error");
        response.status_code = 500;
        Ok(response)
    });
    let partial = fetch_xhamster_subscriptions_detailed(&ctx, 20.0)
        .await
        .unwrap();
    assert_eq!(partial.items.len(), 1);
    assert!(partial.warning.contains("频道订阅第 1 页获取失败"));
    let ctx = test_ctx(None, |req| {
        let mut response = ok_for(req, "error");
        response.status_code = 500;
        Ok(response)
    });
    assert!(
        fetch_xhamster_subscriptions_detailed(&ctx, 20.0)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn xhamster_cookie_validation_and_subscribe_execution() {
    let (valid, message, username) = check_xhamster_cookie_valid("", None, 20.0).await;
    assert!(!valid);
    assert_eq!(message, "未配置 Cookie");
    assert!(username.is_empty());

    let ctx = test_ctx(None, |req| {
        Ok(ok_for(
            req,
            r#"<script>window.initials={"userId":411169334,"profile":{"name":"OrderlyPaw690"}};</script>"#,
        ))
    });
    let (valid, message, username) = check_xhamster_cookie_valid_with_context(&ctx, 20.0).await;
    assert!(valid);
    assert!(message.contains("OrderlyPaw690"));
    assert_eq!(username, "OrderlyPaw690");

    let ctx = test_ctx(None, |_req| {
        Ok(RawHttpResponse {
            status_code: 200,
            text: "<html>login</html>".to_owned(),
            final_url: "https://xhamster.com/login".to_owned(),
            location: None,
            set_cookies: Vec::new(),
        })
    });
    let (valid, message, _) = check_xhamster_cookie_valid_with_context(&ctx, 20.0).await;
    assert!(!valid);
    assert!(message.contains("重定向到登录页"));

    let ctx = test_ctx(None, |req| {
        let mut response = ok_for(req, "error");
        response.status_code = 500;
        Ok(response)
    });
    let (valid, message, _) = check_xhamster_cookie_valid_with_context(&ctx, 20.0).await;
    assert!(!valid);
    assert_eq!(message, "校验请求返回 HTTP 500");

    let ctx = test_ctx(None, |req| Ok(ok_for(req, "<html>no initials</html>")));
    let (valid, message, _) = check_xhamster_cookie_valid_with_context(&ctx, 20.0).await;
    assert!(!valid);
    assert_eq!(message, "无法解析页面登录态");

    let ctx = test_ctx(None, |req| {
        Ok(ok_for(
            req,
            r#"<script>window.initials={"userId":0};</script>"#,
        ))
    });
    let (valid, message, _) = check_xhamster_cookie_valid_with_context(&ctx, 20.0).await;
    assert!(!valid);
    assert_eq!(message, "Cookie 未登录或已失效");

    let creator_initials = json!({
        "infoComponent": {
            "subscribeButtonsProps": {
                "subscribeButtonProps": {
                    "modelName": "pornstarModel",
                    "id": 227768,
                    "subscribed": false
                }
            }
        }
    });
    let creator_action = extract_xhamster_subscribe_action(creator_initials.as_object()).unwrap();
    assert_eq!(creator_action.site, "xhamster");
    assert_eq!(creator_action.entity_model, "pornstarModel");
    assert_eq!(creator_action.entity_id, 227768);
    assert!(!creator_action.already_subscribed);
    let channel_initials = json!({
        "layoutPage": {
            "channelLandingInfoProps": {
                "subscribeButtonsProps": {
                    "subscribeButtonProps": {"modelName": "channelModel", "id": 42846, "subscribed": true}
                }
            }
        }
    });
    let channel_action = extract_xhamster_subscribe_action(channel_initials.as_object()).unwrap();
    assert_eq!(channel_action.entity_model, "channelModel");
    assert_eq!(channel_action.entity_id, 42846);
    assert!(channel_action.already_subscribed);
    let user_initials = json!({"profile": {"modelName": "userModel", "id": 78837540}});
    let user_action = extract_xhamster_subscribe_action(user_initials.as_object()).unwrap();
    assert_eq!(user_action.entity_model, "userModel");
    assert_eq!(user_action.entity_id, 78837540);

    // Missing configured cookie returns login_required without network.
    let ctx_anon = test_ctx(None, |_req| {
        Err(SiteHttpError::Request("unexpected".to_owned()))
    });
    ctx_anon.set_session_cookie("prs", "guest-session-cookie");
    let res_anon =
        subscribe_xhamster_from_action(&ctx_anon, Some(&creator_action), "", "", 15.0).await;
    assert!(!res_anon.ok && res_anon.status == "login_required");
    let res_already =
        subscribe_xhamster_from_action(&ctx_anon, Some(&channel_action), "", "", 15.0).await;
    assert!(res_already.ok && res_already.status == "already_subscribed");

    let captured: Arc<Mutex<Vec<RawHttpRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = captured.clone();
    let ctx_auth = mock_context(
        TaskHttpClientConfig::default()
            .cookie_str("UID=411169334; _id=tok")
            .retry_delay_base(0.0)
            .retry_delay_max(0.0)
            .min_request_interval(0.0),
        move |req| {
            captured_clone.lock().unwrap().push(req.clone());
            Ok(ok_for(
                req,
                json!({"message": "Subscribed! All updates will appear in My Subscriptions section."}).to_string(),
            ))
        },
    );
    let res_ok = subscribe_xhamster_from_action(
        &ctx_auth,
        Some(&creator_action),
        "https://xhamster.com/creators/sweetgirl69/newest",
        "SweetGirl69",
        15.0,
    )
    .await;
    assert!(res_ok.ok && res_ok.status == "subscribed");
    let recorded = captured.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(
        recorded[0].url,
        "https://xhamster.com/api/front/subscribe/entity"
    );
    assert_eq!(recorded[0].method, "POST");
    let headers: BTreeMap<String, String> = recorded[0]
        .headers
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(headers.get("X-CSRF-Token").map(String::as_str), Some("1"));
    assert_eq!(
        recorded[0].cookies.get("x_csrf_token").map(String::as_str),
        Some("1")
    );
    assert!(ctx_auth.cookie_string(true).contains("x_csrf_token=1"));
    let sent_payload: Value =
        serde_json::from_str(std::str::from_utf8(recorded[0].body.as_deref().unwrap()).unwrap())
            .unwrap();
    assert_eq!(
        sent_payload,
        json!({"entityModel": "pornstarModel", "entityID": 227768, "state": true})
    );
    drop(recorded);

    let ctx_captcha = mock_context(
        TaskHttpClientConfig::default()
            .cookie_str("UID=411169334; _id=tok")
            .retry_delay_base(0.0)
            .retry_delay_max(0.0)
            .min_request_interval(0.0),
        |req| {
            let mut response = ok_for(req, json!({"extras": {"showCaptcha": true}}).to_string());
            response.status_code = 403;
            Ok(response)
        },
    );
    let res_captcha =
        subscribe_xhamster_from_action(&ctx_captcha, Some(&creator_action), "", "", 15.0).await;
    assert!(!res_captcha.ok);
    assert_eq!(res_captcha.status, "failed");
    assert!(res_captcha.message.contains("人机验证"));
}

#[tokio::test]
async fn xhamster_v2_auto_refresh_broken_cipher_and_transient_cache_guard() {
    let _guard = XH_GLOBAL_LOCK.lock().await;
    set_active_xh_v2_config(default_xh_v2_config());
    xh_script_config_cache_clear();
    let rotated_cfg = build_xh_v2_config(
        2,
        0x4455_6677,
        "zyxwvutsrqponmlkjihgfedcbaZYXWVUTSRQPONMLKJIHGFEDCBA9876543210_-",
        [2, 0, 5, 3, 1, 4],
    );
    let rotated_json = json!({
        "id": 2,
        "key": rotated_cfg.key,
        "table": rotated_cfg.table,
        "order": rotated_cfg.order
    })
    .to_string();
    let fake_xplayer_js = format!(
        r#"function u(){{return["dummy","{}","0xe8980ba3","0x7b18fb91"]}}"#,
        encode_js_obf_b64(&rotated_json)
    );
    let master_raw = "https://video-h.xhcdn.com/tok/_TPL_.h264.mp4.m3u8";
    let master_rewritten = "https://video7.xhcdn.com/tok/_TPL_.h264.mp4.m3u8";
    let variant_url = "https://ip230613647.ahcdn.com/key=abc/1080p/index.m3u8";
    let script_url = "https://static-ah.xhcdn.com/xh-shared/js/vrotated99.xplayer.js";
    let page_html = format!(
        r#"<script src="{script_url}"></script><script>window.initials={};</script>"#,
        json!({
            "videoModel": {"id": 99, "idHashSlug": "xhRot01", "title": "Rotated V2 Clip", "duration": 120},
            "xplayerRev": encode_xhamster_v2(&json!({"hls.h264": "video7"}).to_string(), 0x55AA, &rotated_cfg),
            "xplayerSettings": {
                "sources": {
                    "hls": {"h264": {"url": encode_xhamster_v2(master_raw, 0x66BB, &rotated_cfg)}},
                    "standard": {"h264": [{
                        "quality": "1080p",
                        "url": encode_xhamster_v2("https://video-h.xhcdn.com/tok/1080p.mp4", 0x77CC, &rotated_cfg)
                    }]}
                }
            }
        })
    );
    let master_m3u8 = "#EXTM3U\n\
        #EXT-X-STREAM-INF:BANDWIDTH=3500000,RESOLUTION=1920x1080,CODECS=\"avc1.640028,mp4a.40.2\"\n\
        //ip230613647.ahcdn.com/key=abc/1080p/index.m3u8\n";
    let ctx = test_ctx(None, move |req| {
        if req.url == "https://xhamster.com/videos/rotated-v2-xhRot01" {
            return Ok(ok_for(req, page_html.clone()));
        }
        if req.url == script_url {
            return Ok(ok_for(req, fake_xplayer_js.clone()));
        }
        if req.url == master_rewritten {
            return Ok(ok_for(req, master_m3u8));
        }
        Err(SiteHttpError::InvalidUrl(format!(
            "unexpected url: {}",
            req.url
        )))
    });
    let detail = fetch_xhamster_video_detail(
        &ctx,
        "https://xhamster.com/videos/rotated-v2-xhRot01",
        &DetailFetchOptions::default(),
    )
    .await;
    assert!(detail.error.is_none(), "error: {:?}", detail.error);
    assert_eq!(detail.video_format, "hls");
    assert_eq!(detail.quality, "1080p");
    assert_eq!(detail.download_url.as_deref(), Some(variant_url));

    let broken_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {"id": 100, "idHashSlug": "xhBad02", "title": "Broken Cipher"},
            "xplayerSettings": {"sources": {
                "standard": {"h264": [{"quality": "1080p", "url": "NOT_A_VALID_URL_CIPHERTEXT_123456"}]}
            }}
        })
    );
    let ctx = test_ctx(None, move |req| Ok(ok_for(req, broken_html.clone())));
    let broken = fetch_xhamster_video_detail(
        &ctx,
        "https://xhamster.com/videos/broken-xhBad02",
        &DetailFetchOptions::default(),
    )
    .await;
    assert!(broken.download_url.is_none());
    assert!(broken.error.as_deref().unwrap().contains("解密失败"));

    // Transient fetch failure must not be cached; a successful fetch without
    // config caches `None` so it is not fetched again.
    let transient_script = "https://static-ah.xhcdn.com/xh-shared/js/vtransient99.xplayer.js";
    let transient_html = format!(r#"<script src="{transient_script}"></script>"#);
    xh_script_config_cache_clear();
    let calls = Arc::new(Mutex::new(0usize));
    let calls_clone = calls.clone();
    let ctx = test_ctx(None, move |req| {
        let mut count = calls_clone.lock().unwrap();
        *count += 1;
        if *count <= 2 {
            return Err(SiteHttpError::Timeout(Duration::from_secs(5)));
        }
        Ok(ok_for(req, r#"function f(){return "no-config"}"#))
    });
    let first =
        refresh_xhamster_v2_config_from_html(&ctx, &transient_html, "https://xhamster.com/", 5.0)
            .await;
    assert!(first.is_none());
    assert!(!xh_script_config_cache_contains(transient_script));
    let second =
        refresh_xhamster_v2_config_from_html(&ctx, &transient_html, "https://xhamster.com/", 5.0)
            .await;
    assert!(second.is_none());
    assert_eq!(*calls.lock().unwrap(), 3);
    assert!(xh_script_config_cache_contains(transient_script));
    xh_script_config_cache_clear();
    set_active_xh_v2_config(default_xh_v2_config());
}

#[tokio::test]
async fn xhamster_resolve_target_with_profile_remembers_first_page_and_linked_creator() {
    let creator_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "infoComponent": {"pageTitle": "SweetGirl69 Porn Videos"},
            "profile": {"name": "SweetGirl69", "thumbURL": "https://ic-nss.xhcdn.com/avatar.jpg"},
            "paginationComponent": {"lastPageNumber": 1},
            "trendingVideoSectionComponent": {"videoListProps": {"videoThumbProps": [
                {"id": 1, "title": "Clip", "pageURL": "https://xhamster.com/videos/clip-xhAAA11", "duration": 100, "created": 1767225600}
            ]}}
        })
    );
    let ctx = test_ctx(None, move |req| Ok(ok_for(req, creator_html.clone())));
    let first_pages = XhFirstPages::new();
    let resolved = resolve_xhamster_target_with_profile(
        &ctx,
        "sweetgirl69",
        Some("creator"),
        15.0,
        Some(&first_pages),
    )
    .await
    .unwrap();
    assert_eq!(resolved.0, "creator");
    assert_eq!(resolved.1, "sweetgirl69");
    let url = "https://xhamster.com/creators/sweetgirl69/newest";
    let cached = first_pages.take(url).unwrap();
    assert_eq!(cached.status_code, 200);
    assert!(first_pages.take(url).is_none());

    let user_profile = format!(
        "<script>window.initials={};</script>",
        json!({
            "pornstarSectionComponent": {"pornstar": {
                "id": 405427,
                "name": "Fragile Tempt",
                "type": "creator",
                "pageURL": "https://xhamster.com/creators/fragile-tempt",
                "imageUserAvatarUrl": "https://ic-tt-nss.xhcdn.com/a/fragile.jpg"
            }}
        })
    );
    let ctx = test_ctx(None, move |req| Ok(ok_for(req, user_profile.clone())));
    let linked = resolve_xhamster_linked_creator_with_profile(&ctx, "webtolove", 15.0)
        .await
        .unwrap();
    assert_eq!(linked.0, "creator");
    assert_eq!(linked.1, "fragile-tempt");
    assert_eq!(
        linked.2,
        "https://xhamster.com/creators/fragile-tempt/newest"
    );
    assert_eq!(linked.3, "Fragile Tempt");
    assert_eq!(linked.4, "https://ic-tt-nss.xhcdn.com/a/fragile.jpg");
}

#[tokio::test]
async fn adaptive_pacing_backs_off_on_403_and_recovers_after_healthy_requests() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = calls.clone();
    let transport: TaskTransportFn = Arc::new(move |req| {
        let n = calls_c.fetch_add(1, Ordering::SeqCst);
        let status = if n == 0 { 403 } else { 200 };
        Box::pin(async move {
            Ok(RawHttpResponse {
                status_code: status,
                text: "ok".to_owned(),
                final_url: req.url,
                location: None,
                set_cookies: Vec::new(),
            })
        })
    });
    let ctx = TaskHttpContext::new(
        TaskHttpClientConfig::default()
            .site("pornhub")
            .concurrency(4)
            .max_retries(0)
            .retry_delay_base(0.01)
            .retry_delay_max(0.05)
            .transport(transport),
    )
    .expect("ctx");
    assert!((ctx.current_pacing_interval() - 0.04).abs() < 1e-6);

    // First call hits 403 -> interval doubles to 0.08s even with max_retries = 0.
    let res = ctx
        .get("https://www.pornhub.com/model/a/videos")
        .await
        .unwrap();
    assert_eq!(res.status_code, 403);
    assert!((ctx.current_pacing_interval() - 0.08).abs() < 1e-6);

    // 20 consecutive healthy calls -> interval decays by 0.85x toward 0.04s.
    for i in 0..20 {
        let ok = ctx
            .get(&format!("https://www.pornhub.com/model/a/videos?page={i}"))
            .await
            .unwrap();
        assert_eq!(ok.status_code, 200);
    }
    assert!(ctx.current_pacing_interval() < 0.08);
    assert!(ctx.current_pacing_interval() >= 0.04);
}

#[tokio::test]
async fn pornhub_pagination3_and_known_pages_hint_eliminate_waste_requests() {
    // 1. Reliable single-page PornHub model (`Showing 1-1 of 1`, no pager)
    //    stops in 1 request and reports the confirmed page count.
    let fetched_single = Arc::new(Mutex::new(Vec::<String>::new()));
    let fetched_single_c = fetched_single.clone();
    let ctx_single = test_ctx(None, move |req| {
        fetched_single_c.lock().unwrap().push(req.url.clone());
        Ok(ok_for(
            req,
            r#"<div class="showingInfo">Showing 1-1 of 1</div>
            <ul id="mostRecentVideosSection" class="videos">
              <li class="videoBox" data-video-vkey="vkOne"><a href="/view_video.php?viewkey=vkOne" title="One"></a></li>
            </ul>"#,
        ))
    });
    let discovered_single = Arc::new(Mutex::new(Vec::<i64>::new()));
    let disc_single_c = discovered_single.clone();
    let mut opts = ScanListOptions::default();
    opts.page_concurrency = 16;
    opts.delay_min = 0.0;
    opts.delay_max = 0.0;
    opts.on_pages_discovered = Some(Arc::new(move |pages| {
        let out = disc_single_c.clone();
        Box::pin(async move { out.lock().unwrap().push(pages) })
    }));
    let listed = scan_list_pages(
        &ctx_single,
        "https://www.pornhub.com/model/small/videos",
        &SelectorSettings::default(),
        opts,
    )
    .await;
    assert_eq!(listed.len(), 1);
    assert_eq!(fetched_single.lock().unwrap().len(), 1);
    assert_eq!(*discovered_single.lock().unwrap(), vec![1]);

    // 2. Multi-page PornHub model (13 pages, page 1 only displays up to page 5, hint=12):
    //    Fetches exact 13 pages with zero 404s and discovers growth to 13 pages.
    let fetched_multi = Arc::new(Mutex::new(Vec::<i64>::new()));
    let fetched_multi_c = fetched_multi.clone();
    let ctx_multi = test_ctx(None, move |req| {
        let page: i64 = url::Url::parse(&req.url)
            .ok()
            .and_then(|u| {
                u.query_pairs()
                    .find(|(k, _)| k == "page")
                    .and_then(|(_, v)| v.parse::<i64>().ok())
            })
            .unwrap_or(1);
        fetched_multi_c.lock().unwrap().push(page);
        if page > 13 {
            return Ok(RawHttpResponse {
                status_code: 404,
                text: String::new(),
                final_url: req.url.clone(),
                location: None,
                set_cookies: Vec::new(),
            });
        }
        let max_shown = if page == 1 { 5 } else { 13 };
        let next_li = if page < 13 {
            format!(
                r#"<li class="page_next"><a href="/model/big/videos?page={}">Next</a></li>"#,
                page + 1
            )
        } else {
            r#"<li class="page_next disabled"><a href="">Next</a></li>"#.to_owned()
        };
        let html = format!(
            r#"<ul id="mostRecentVideosSection" class="videos">
              <li class="videoBox" data-video-vkey="vkP{page}"><a href="/view_video.php?viewkey=vkP{page}" title="P{page}"></a></li>
            </ul>
            <div class="pagination3"><ul>
              <li class="page_current"><span>{page}</span></li>
              <li class="page_number"><a href="/model/big/videos?page={max_shown}">{max_shown}</a></li>
              {next_li}
            </ul></div>"#
        );
        Ok(ok_for(req, html))
    });
    let discovered_multi = Arc::new(Mutex::new(Vec::<i64>::new()));
    let disc_multi_c = discovered_multi.clone();
    let mut opts_multi = ScanListOptions::default();
    opts_multi.page_concurrency = 16;
    opts_multi.known_pages_hint = Some(12);
    opts_multi.delay_min = 0.0;
    opts_multi.delay_max = 0.0;
    opts_multi.on_pages_discovered = Some(Arc::new(move |pages| {
        let out = disc_multi_c.clone();
        Box::pin(async move { out.lock().unwrap().push(pages) })
    }));
    let listed_multi = scan_list_pages(
        &ctx_multi,
        "https://www.pornhub.com/model/big/videos",
        &SelectorSettings::default(),
        opts_multi,
    )
    .await;
    assert_eq!(listed_multi.len(), 13);
    let mut pages_hit = fetched_multi.lock().unwrap().clone();
    assert_eq!(pages_hit.first().copied(), Some(1));
    pages_hit.sort_unstable();
    assert_eq!(pages_hit, (1..=13).collect::<Vec<_>>());
    assert_eq!(*discovered_multi.lock().unwrap(), vec![13]);
}

#[tokio::test]
async fn xhamster_full_scan_probes_page_one_first_for_zero_waste() {
    let fetched = Arc::new(Mutex::new(Vec::<String>::new()));
    let fetched_c = fetched.clone();
    let ctx = test_ctx(None, move |req| {
        fetched_c.lock().unwrap().push(req.url.clone());
        let html = format!(
            "<script>window.initials={};</script>",
            json!({
                "paginationComponent": {"lastPageNumber": 1},
                "layoutPage": {"videoListProps": {"videoThumbProps": [
                    {"idHashSlug": "xhSingle1", "title": "Single", "pageURL": "https://xhamster.com/videos/single-xhSingle1"}
                ]}}
            })
        );
        Ok(ok_for(req, html))
    });
    let discovered = Arc::new(Mutex::new(Vec::<i64>::new()));
    let disc_c = discovered.clone();
    let mut opts = ScanListOptions::default();
    opts.target_type = Some("creator".to_owned());
    opts.catch_up = false;
    opts.page_concurrency = 16;
    opts.delay_min = 0.0;
    opts.delay_max = 0.0;
    opts.include_bound_user = false;
    opts.include_shorts = false;
    opts.on_pages_discovered = Some(Arc::new(move |pages| {
        let out = disc_c.clone();
        Box::pin(async move { out.lock().unwrap().push(pages) })
    }));
    let listed =
        scan_xhamster_list_pages(&ctx, "https://xhamster.com/creators/one/newest", &opts).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(fetched.lock().unwrap().len(), 1);
    assert_eq!(*discovered.lock().unwrap(), vec![1]);
}

// ---------------------------------------------------------------------------
// R3: site-level in-flight request semaphore
// ---------------------------------------------------------------------------

struct R3SlowHttpServer {
    base_url: String,
    peak_in_flight: Arc<AtomicUsize>,
    total_requests: Arc<AtomicUsize>,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for R3SlowHttpServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// Minimal loopback HTTP/1.1 server that holds every request for `delay` and
/// records how many requests it is handling at the same time.
async fn r3_spawn_slow_http_server(delay: Duration) -> R3SlowHttpServer {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let peak_in_flight = Arc::new(AtomicUsize::new(0));
    let total_requests = Arc::new(AtomicUsize::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let peak = peak_in_flight.clone();
    let total = total_requests.clone();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let active = active.clone();
            let peak = peak.clone();
            let total = total.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(1024);
                let mut chunk = [0u8; 1024];
                loop {
                    match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => buf.extend_from_slice(&chunk[..read]),
                    }
                    if buf.windows(4).any(|window| window == b"\r\n\r\n") || buf.len() > 64 * 1024 {
                        break;
                    }
                }
                total.fetch_add(1, Ordering::SeqCst);
                let in_flight = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(in_flight, Ordering::SeqCst);
                tokio::time::sleep(delay).await;
                let body = b"ok";
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(body).await;
                let _ = stream.flush().await;
                let _ = stream.shutdown().await;
                active.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    R3SlowHttpServer {
        base_url: format!("http://127.0.0.1:{port}"),
        peak_in_flight,
        total_requests,
        handle,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r3_task_http_context_caps_site_in_flight_requests_at_configured_concurrency() {
    let server = r3_spawn_slow_http_server(Duration::from_millis(200)).await;
    let ctx = Arc::new(
        TaskHttpContext::new(
            TaskHttpClientConfig::default()
                .concurrency(2)
                .timeout_secs(5.0)
                .max_retries(0)
                .retry_delay_base(0.0)
                .retry_delay_max(0.0)
                .min_request_interval(0.0),
        )
        .expect("ctx"),
    );
    let mut handles = Vec::new();
    let started = std::time::Instant::now();
    for idx in 0..12 {
        let ctx = ctx.clone();
        let url = format!("{}/in-flight/{idx}", server.base_url);
        handles.push(tokio::spawn(async move {
            ctx.fetch_with_pow(&url, FetchOptions::get()).await
        }));
    }
    let results = tokio::time::timeout(Duration::from_secs(10), async {
        let mut results = Vec::new();
        for handle in handles {
            results.push(handle.await.expect("join"));
        }
        results
    })
    .await
    .expect("12 slow requests should finish well within 10s");
    for result in results {
        let response = result.expect("request should succeed");
        assert_eq!(response.status_code, 200);
        assert_eq!(response.text, "ok");
    }
    let peak = server.peak_in_flight.load(Ordering::SeqCst);
    let elapsed = started.elapsed();
    println!("R3 semaphore peak in-flight = {peak}, 12 requests took {elapsed:?}");
    assert_eq!(server.total_requests.load(Ordering::SeqCst), 12);
    assert!(
        peak <= 2,
        "site in-flight peak {peak} exceeded configured concurrency 2"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r3_task_http_context_cancel_interrupts_semaphore_queue_wait() {
    let server = r3_spawn_slow_http_server(Duration::from_millis(1500)).await;
    let cancel = CancelFlag::new();
    let ctx = Arc::new(
        TaskHttpContext::new(
            TaskHttpClientConfig::default()
                .concurrency(1)
                .timeout_secs(10.0)
                .max_retries(0)
                .retry_delay_base(0.0)
                .retry_delay_max(0.0)
                .min_request_interval(0.0)
                .cancel(cancel.clone()),
        )
        .expect("ctx"),
    );
    let mut handles = Vec::new();
    for idx in 0..4 {
        let ctx = ctx.clone();
        let url = format!("{}/queued/{idx}", server.base_url);
        handles.push(tokio::spawn(async move {
            ctx.fetch_with_pow(&url, FetchOptions::get()).await
        }));
    }
    // Wait until the single permit is held by the first request, then give the
    // remaining three tasks time to block while waiting for the semaphore.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while server.total_requests.load(Ordering::SeqCst) < 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "first request never reached the slow server"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        server.total_requests.load(Ordering::SeqCst),
        1,
        "only one request may reach the server with concurrency 1"
    );

    let cancel_started = std::time::Instant::now();
    cancel.cancel();
    let outcomes = tokio::time::timeout(Duration::from_secs(1), async {
        let mut outcomes = Vec::new();
        for handle in handles {
            outcomes.push(handle.await.expect("join"));
        }
        outcomes
    })
    .await
    .expect("cancellation must interrupt queued semaphore waiters within 1s");
    let cancel_elapsed = cancel_started.elapsed();
    println!(
        "R3 cancellation released {} waiters in {cancel_elapsed:?} (requests reaching server: {})",
        outcomes.len(),
        server.total_requests.load(Ordering::SeqCst)
    );
    assert!(
        cancel_elapsed < Duration::from_secs(1),
        "cancellation took {cancel_elapsed:?} to release queued waiters"
    );
    for outcome in outcomes {
        assert_eq!(outcome.unwrap_err(), TaskHttpError::Cancelled);
    }
    assert_eq!(
        server.total_requests.load(Ordering::SeqCst),
        1,
        "queued requests must not reach the server after cancellation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r3_task_http_context_releases_semaphore_permit_during_retry_backoff() {
    let order: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let order_c = order.clone();
    let slow_attempts = Arc::new(AtomicUsize::new(0));
    let slow_attempts_c = slow_attempts.clone();
    let slow_started = Arc::new(tokio::sync::Notify::new());
    let slow_started_c = slow_started.clone();
    let transport: TaskTransportFn = Arc::new(move |req| {
        let order = order_c.clone();
        let slow_attempts = slow_attempts_c.clone();
        let slow_started = slow_started_c.clone();
        Box::pin(async move {
            if req.url.ends_with("/slow-retry") {
                let attempt = slow_attempts.fetch_add(1, Ordering::SeqCst);
                if attempt == 0 {
                    order.lock().unwrap().push("slow-first-503");
                    // Hold the permit briefly, then fail with a retryable status.
                    // The other request starts while this one is still in flight
                    // and must be allowed to run during the later retry backoff.
                    slow_started.notify_one();
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    return Ok(RawHttpResponse {
                        status_code: 503,
                        text: "unavailable".to_owned(),
                        final_url: req.url.clone(),
                        location: None,
                        set_cookies: Vec::new(),
                    });
                }
                order.lock().unwrap().push("slow-retry-200");
            } else {
                order.lock().unwrap().push("healthy-200");
            }
            Ok(RawHttpResponse {
                status_code: 200,
                text: "ok".to_owned(),
                final_url: req.url,
                location: None,
                set_cookies: Vec::new(),
            })
        })
    });
    let ctx = Arc::new(
        TaskHttpContext::new(
            TaskHttpClientConfig::default()
                .concurrency(1)
                .max_retries(1)
                .retry_delay_base(0.6)
                .retry_delay_max(0.6)
                .min_request_interval(0.0)
                .transport(transport),
        )
        .expect("ctx"),
    );
    let started = std::time::Instant::now();
    let slow = tokio::spawn({
        let ctx = ctx.clone();
        async move { ctx.get("https://www.pornhub.com/slow-retry").await }
    });
    // Wait until the slow request holds the only permit before queueing the
    // healthy request behind it.
    slow_started.notified().await;
    let healthy = tokio::spawn({
        let ctx = ctx.clone();
        async move { ctx.get("https://www.pornhub.com/healthy").await }
    });
    let healthy_result = tokio::time::timeout(Duration::from_secs(1), healthy)
        .await
        .expect("queued request must not wait out the retry backoff")
        .expect("join")
        .expect("healthy request should succeed");
    let healthy_elapsed = started.elapsed();
    assert_eq!(healthy_result.status_code, 200);
    assert!(
        healthy_elapsed < Duration::from_millis(500),
        "queued request waited {healthy_elapsed:?}; permit was probably held during retry backoff"
    );
    let slow_result = tokio::time::timeout(Duration::from_secs(8), slow)
        .await
        .expect("slow request should retry well within 8s")
        .expect("join")
        .expect("slow request should recover on retry");
    let slow_elapsed = started.elapsed();
    println!(
        "R3 healthy request finished in {healthy_elapsed:?} while retried request took {slow_elapsed:?}"
    );
    assert_eq!(slow_result.status_code, 200);
    assert_eq!(slow_result.challenge_solves, 0);
    assert!(slow_result.retried, "503 should trigger one retry");
    assert!(
        slow_elapsed >= Duration::from_millis(500),
        "retry backoff should still be applied"
    );
    assert_eq!(
        *order.lock().unwrap(),
        vec!["slow-first-503", "healthy-200", "slow-retry-200"]
    );
    assert_eq!(slow_attempts.load(Ordering::SeqCst), 2);
}

// ---------------------------------------------------------------------------
// #36: xHamster separate-audio-only masters are playable but not downloadable.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn xhamster_separate_audio_only_download_context_unsupported_playback_kept() {
    let _guard = XH_GLOBAL_LOCK.lock().await;
    set_active_xh_v2_config(default_xh_v2_config());
    let page_url = "https://xhamster.com/videos/audio-only-xhAudio01";
    let master = "https://media.xhcdn.com/audio-only/master.m3u8";
    let playlist = "#EXTM3U\n\
        #EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"Default\",DEFAULT=YES,URI=\"audio.m3u8\"\n\
        #EXT-X-STREAM-INF:BANDWIDTH=1200,RESOLUTION=1920x1080,AUDIO=\"a\"\n1080p.m3u8\n";
    let html = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {
                "id": 880001,
                "idHashSlug": "xhAudio01",
                "title": "Audio Only Fixture",
                "author": {"name": "Fragile Tempt", "pageURL": "https://xhamster.com/creators/fragile-tempt"}
            },
            "xplayerSettings": {"sources": {"hls": {"h264": {"url": master}}}}
        })
    );
    let html_clone = html.clone();
    let ctx = test_ctx(None, move |req| {
        if req.url == page_url {
            return Ok(ok_for(req, html_clone.clone()));
        }
        if req.url == master {
            return Ok(ok_for(req, playlist));
        }
        Err(SiteHttpError::InvalidUrl(format!("unexpected {}", req.url)))
    });

    // Download context: explicit unsupported explanation, never a download URL.
    let download = fetch_xhamster_video_detail(
        &ctx,
        page_url,
        &DetailFetchOptions::default()
            .preferred_qualities_strs(["1080"])
            .download_context(true),
    )
    .await;
    assert!(download.filtered_out);
    assert!(download.download_unsupported);
    assert_eq!(download.download_url, None);
    assert_eq!(
        download.error.as_deref(),
        Some(XH_SEPARATE_AUDIO_DOWNLOAD_UNSUPPORTED)
    );
    assert_eq!(download.quality, "1080p");
    assert_eq!(download.video_format, "hls");
    assert_eq!(download.viewkey, "xhAudio01");
    assert_eq!(download.title, "Audio Only Fixture");
    assert_eq!(download.uploader_username, "fragile-tempt");
    assert_eq!(download.uploader_type, "creator");

    // Even without an explicit quality preference the same source stays
    // unsupported in download context.
    let download_auto = fetch_xhamster_video_detail(
        &ctx,
        page_url,
        &DetailFetchOptions::default().download_context(true),
    )
    .await;
    assert!(download_auto.filtered_out);
    assert!(download_auto.download_unsupported);
    assert_eq!(download_auto.download_url, None);
    assert_eq!(download_auto.quality, "1080p");

    // Playback (site proxy) keeps the master + audio mapping.
    let playback = fetch_xhamster_video_detail(
        &ctx,
        page_url,
        &DetailFetchOptions::default()
            .preferred_qualities_strs(["1080"])
            .include_mp4_sources(true),
    )
    .await;
    assert!(!playback.filtered_out);
    assert!(!playback.download_unsupported);
    assert_eq!(playback.error, None);
    assert_eq!(playback.download_url.as_deref(), Some(master));
    assert_eq!(playback.hls_sources.len(), 1);
    assert!(playback.hls_sources[0].audio_url.ends_with("/audio.m3u8"));

    // Same-height muxed HLS still wins over the separate-audio candidate.
    let muxed_page = "https://xhamster.com/videos/muxed-fixture-xhAudio02";
    let muxed_master = "https://media.xhcdn.com/muxed/master.m3u8";
    let mixed_playlist = "#EXTM3U\n\
        #EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"Default\",DEFAULT=YES,URI=\"audio.m3u8\"\n\
        #EXT-X-STREAM-INF:BANDWIDTH=1200,RESOLUTION=1920x1080,AUDIO=\"a\"\n1080p-separate.m3u8\n\
        #EXT-X-STREAM-INF:BANDWIDTH=1300,RESOLUTION=1920x1080\n1080p-muxed.m3u8\n";
    let muxed_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {
                "id": 880002,
                "idHashSlug": "xhAudio02",
                "title": "Muxed Fixture"
            },
            "xplayerSettings": {"sources": {"hls": {"h264": {"url": muxed_master}}}}
        })
    );
    let muxed_html_clone = muxed_html.clone();
    let muxed_ctx = test_ctx(None, move |req| {
        if req.url == muxed_page {
            return Ok(ok_for(req, muxed_html_clone.clone()));
        }
        if req.url == muxed_master {
            return Ok(ok_for(req, mixed_playlist));
        }
        Err(SiteHttpError::InvalidUrl(format!("unexpected {}", req.url)))
    });
    let muxed = fetch_xhamster_video_detail(
        &muxed_ctx,
        muxed_page,
        &DetailFetchOptions::default()
            .preferred_qualities_strs(["1080"])
            .download_context(true),
    )
    .await;
    assert!(!muxed.filtered_out);
    assert!(!muxed.download_unsupported);
    assert_eq!(muxed.error, None);
    assert_eq!(muxed.quality, "1080p");
    assert_eq!(
        muxed.download_url.as_deref(),
        Some("https://media.xhcdn.com/muxed/1080p-muxed.m3u8")
    );

    // Progressive MP4 takes priority over a separate-audio HLS master.
    let mp4_page = "https://xhamster.com/videos/mp4-fixture-xhAudio03";
    let mp4_master = "https://media.xhcdn.com/mp4/master.m3u8";
    let direct = "https://media.xhcdn.com/mp4/1080p/video.mp4";
    let mp4_html = format!(
        "<script>window.initials={};</script>",
        json!({
            "videoModel": {
                "id": 880003,
                "idHashSlug": "xhAudio03",
                "title": "MP4 Fixture"
            },
            "xplayerSettings": {"sources": {
                "hls": {"h264": {"url": mp4_master}},
                "standard": {"h264": [{"quality": "1080p", "url": direct}]}
            }}
        })
    );
    let mp4_html_clone = mp4_html.clone();
    let mp4_ctx = test_ctx(None, move |req| {
        if req.url == mp4_page {
            return Ok(ok_for(req, mp4_html_clone.clone()));
        }
        if req.url == mp4_master {
            return Ok(ok_for(req, playlist));
        }
        Err(SiteHttpError::InvalidUrl(format!("unexpected {}", req.url)))
    });
    let mp4 = fetch_xhamster_video_detail(
        &mp4_ctx,
        mp4_page,
        &DetailFetchOptions::default()
            .preferred_qualities_strs(["1080"])
            .download_context(true),
    )
    .await;
    assert!(!mp4.filtered_out);
    assert!(!mp4.download_unsupported);
    assert_eq!(mp4.error, None);
    assert_eq!(mp4.video_format, "mp4");
    assert_eq!(mp4.quality, "1080p");
    assert_eq!(mp4.download_url.as_deref(), Some(direct));
}

#[tokio::test]
async fn pornhub_empty_list_ignores_script_i18n_restricted_strings_and_catches_visible_wall() {
    // 1. Live PornHub pages embed "permission denied" / "verify your age" inside
    //    inline <script> i18n dictionaries. A valid empty list with emptyBoxWrapper
    //    must NOT be flagged as restricted.
    let ctx_empty = test_ctx(None, |req| {
        Ok(ok_for(
            req,
            r#"<html><body>
              <script>
                window.I18N = {
                  "permissionDenied": "Permission denied. Please try again.",
                  "ageVerifyError": "We couldn't verify your age, please try again."
                };
              </script>
              <div class="emptyBoxWrapper"><p>There are no videos...</p></div>
            </body></html>"#,
        ))
    });
    let errors_empty = Arc::new(Mutex::new(Vec::<String>::new()));
    let errs_c = errors_empty.clone();
    let mut opts = ScanListOptions::default();
    opts.page_concurrency = 4;
    opts.delay_min = 0.0;
    opts.delay_max = 0.0;
    opts.on_error = Some(Arc::new(move |msg| {
        errs_c.lock().unwrap().push(msg);
    }));
    let listed = scan_list_pages(
        &ctx_empty,
        "https://www.pornhub.com/pornstar/empty-star/videos",
        &SelectorSettings::default(),
        opts,
    )
    .await;
    assert!(listed.is_empty());
    assert!(
        errors_empty.lock().unwrap().is_empty(),
        "script i18n strings must not trigger restricted error: {:?}",
        *errors_empty.lock().unwrap()
    );

    // 2. Genuine visible restricted copy in body text is still reported as an error.
    let ctx_wall = test_ctx(None, |req| {
        Ok(ok_for(
            req,
            r#"<html><body><div class="notice">You must be logged in to view this profile.</div></body></html>"#,
        ))
    });
    let errors_wall = Arc::new(Mutex::new(Vec::<String>::new()));
    let errs_w = errors_wall.clone();
    let mut opts_wall = ScanListOptions::default();
    opts_wall.page_concurrency = 4;
    opts_wall.delay_min = 0.0;
    opts_wall.delay_max = 0.0;
    opts_wall.on_error = Some(Arc::new(move |msg| {
        errs_w.lock().unwrap().push(msg);
    }));
    let listed_wall = scan_list_pages(
        &ctx_wall,
        "https://www.pornhub.com/model/private-wall/videos",
        &SelectorSettings::default(),
        opts_wall,
    )
    .await;
    assert!(listed_wall.is_empty());
    assert_eq!(errors_wall.lock().unwrap().len(), 1);
    assert!(errors_wall.lock().unwrap()[0].contains("权限受限"));
}

#[tokio::test]
async fn pornhub_real_single_page_empty_showing_info_stops_in_one_request() {
    let fetched = Arc::new(Mutex::new(Vec::<String>::new()));
    let fetched_c = fetched.clone();
    let ctx = test_ctx(None, move |req| {
        fetched_c.lock().unwrap().push(req.url.clone());
        Ok(ok_for(
            req,
            r#"<html><body>
              <div class="showingInfo"> </div>
              <ul id="mostRecentVideosSection" class="videos">
                <li class="videoBox" data-video-vkey="vkSingleA"><a href="/view_video.php?viewkey=vkSingleA" title="A"></a></li>
                <li class="videoBox" data-video-vkey="vkSingleB"><a href="/view_video.php?viewkey=vkSingleB" title="B"></a></li>
              </ul>
            </body></html>"#,
        ))
    });
    let discovered = Arc::new(Mutex::new(Vec::<i64>::new()));
    let disc_c = discovered.clone();
    let mut opts = ScanListOptions::default();
    opts.page_concurrency = 12;
    opts.delay_min = 0.0;
    opts.delay_max = 0.0;
    opts.on_pages_discovered = Some(Arc::new(move |pages| {
        let out = disc_c.clone();
        Box::pin(async move { out.lock().unwrap().push(pages) })
    }));
    let listed = scan_list_pages(
        &ctx,
        "https://www.pornhub.com/model/single-real/videos",
        &SelectorSettings::default(),
        opts,
    )
    .await;
    assert_eq!(listed.len(), 2);
    assert_eq!(fetched.lock().unwrap().len(), 1);
    assert_eq!(*discovered.lock().unwrap(), vec![1]);
}

#[tokio::test]
async fn pornhub_middle_duplicate_page_continues_within_known_pages() {
    let ctx = test_ctx(None, |req| {
        let page: i64 = url::Url::parse(&req.url)
            .ok()
            .and_then(|u| {
                u.query_pairs()
                    .find(|(k, _)| k == "page")
                    .and_then(|(_, v)| v.parse::<i64>().ok())
            })
            .unwrap_or(1);
        let (vkey, title, next_li) = match page {
            1 => (
                "vkDupA",
                "Video A",
                r#"<li class="page_next"><a href="/model/dup/videos?page=2">Next</a></li>"#,
            ),
            2 => (
                "vkDupA",
                "Video A",
                r#"<li class="page_next"><a href="/model/dup/videos?page=3">Next</a></li>"#,
            ),
            3 => (
                "vkDupB",
                "Video B",
                r#"<li class="page_next disabled"><a href="">Next</a></li>"#,
            ),
            _ => {
                return Ok(RawHttpResponse {
                    status_code: 404,
                    text: String::new(),
                    final_url: req.url.clone(),
                    location: None,
                    set_cookies: Vec::new(),
                });
            }
        };
        let html = format!(
            r#"<html><body>
              <ul id="mostRecentVideosSection" class="videos">
                <li class="videoBox" data-video-vkey="{vkey}"><a href="/view_video.php?viewkey={vkey}" title="{title}"></a></li>
              </ul>
              <div class="pagination3"><ul>
                <li class="page_current"><span>{page}</span></li>
                <li class="page_number"><a href="/model/dup/videos?page=3">3</a></li>
                {next_li}
              </ul></div>
            </body></html>"#
        );
        Ok(ok_for(req, html))
    });
    let discovered = Arc::new(Mutex::new(Vec::<i64>::new()));
    let disc_c = discovered.clone();
    let errors = Arc::new(Mutex::new(Vec::<String>::new()));
    let errs_c = errors.clone();
    let mut opts = ScanListOptions::default();
    opts.page_concurrency = 4;
    opts.delay_min = 0.0;
    opts.delay_max = 0.0;
    opts.on_pages_discovered = Some(Arc::new(move |pages| {
        let out = disc_c.clone();
        Box::pin(async move { out.lock().unwrap().push(pages) })
    }));
    opts.on_error = Some(Arc::new(move |err| {
        errs_c.lock().unwrap().push(err);
    }));

    let listed = scan_list_pages(
        &ctx,
        "https://www.pornhub.com/model/dup/videos",
        &SelectorSettings::default(),
        opts,
    )
    .await;
    let vkeys: Vec<String> = listed.into_iter().map(|v| v.viewkey).collect();
    assert_eq!(vkeys, vec!["vkDupA".to_owned(), "vkDupB".to_owned()]);
    assert!(
        errors.lock().unwrap().is_empty(),
        "errors={:?}",
        *errors.lock().unwrap()
    );
    assert_eq!(*discovered.lock().unwrap(), vec![3]);
}

#[tokio::test]
async fn http_429_cooldown_blocks_requests_already_waiting_on_semaphore() {
    let t0 = tokio::time::Instant::now();
    let calls = Arc::new(AtomicUsize::new(0));
    let dispatch_ms = Arc::new(Mutex::new(Vec::<(usize, u128)>::new()));
    let calls_c = calls.clone();
    let dispatch_c = dispatch_ms.clone();

    let transport: TaskTransportFn = Arc::new(move |req| {
        let idx = calls_c.fetch_add(1, Ordering::SeqCst);
        let elapsed = t0.elapsed().as_millis();
        dispatch_c.lock().unwrap().push((idx, elapsed));
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            let status_code = if idx == 0 { 429 } else { 200 };
            Ok(RawHttpResponse {
                status_code,
                text: "ok".to_owned(),
                final_url: req.url,
                location: None,
                set_cookies: Vec::new(),
            })
        })
    });

    let ctx = Arc::new(
        TaskHttpContext::new(
            TaskHttpClientConfig::default()
                .site("pornhub")
                .concurrency(2)
                .max_retries(1)
                .retry_delay_base(0.2)
                .retry_delay_max(0.5)
                .transport(transport),
        )
        .expect("ctx"),
    );

    let mut handles = Vec::new();
    for i in 0..6 {
        let ctx_c = ctx.clone();
        handles.push(tokio::spawn(async move {
            ctx_c
                .get(&format!("https://www.pornhub.com/model/cd/videos?page={i}"))
                .await
                .unwrap()
        }));
    }
    for h in handles {
        let resp = h.await.unwrap();
        assert_eq!(resp.status_code, 200);
    }

    let times = dispatch_ms.lock().unwrap().clone();
    // Request #0 returns 429 at ~80ms and installs a >=200ms site cooldown
    // (plus 50-450ms stagger). Requests #2..#5 waiting behind in_flight_sem(2)
    // must NOT burst immediately at ~80ms when permit #0 releases.
    assert!(times.len() >= 7, "expected 6 calls + 1 retry: {times:?}");
    let queued_times: Vec<u128> = times.iter().skip(2).map(|(_, ms)| *ms).collect();
    assert!(
        queued_times.iter().all(|&ms| ms >= 260),
        "queued requests burst during 429 cooldown instead of waiting: {times:?}"
    );
}

#[tokio::test]
async fn pornhub_unsubscribe_action_extraction_and_404_fallback() {
    let model_html = r#"
    <button class="buttonBase" data-id="2645214961" data-login="0"
      data-subscribe-url="/user/subscribe_add_json?id=2645214961&amp;token=tok1"
      data-unsubscribe-url="/user/subscribe_remove_json?id=2645214961&amp;token=tok1"
      data-subscribed="1" type="button">Subscribed</button>
    "#;
    let action = extract_unsubscribe_action(model_html).unwrap();
    assert_eq!(
        action.unsubscribe_url,
        "/user/subscribe_remove_json?id=2645214961&token=tok1"
    );
    assert!(action.already_subscribed);

    let posted = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let posted_c = posted.clone();
    let ctx = TaskHttpContext::new(
        TaskHttpClientConfig::default()
            .site("pornhub")
            .cookie_str("ss=valid_cookie")
            .transport(Arc::new(move |req: RawHttpRequest| {
                let posted = posted_c.clone();
                Box::pin(async move {
                    if req.method == "POST" {
                        posted.lock().unwrap().push((req.method.clone(), req.url.clone()));
                        return Ok(ok_for(
                            &req,
                            json!({"success": "PASS", "message": "Subscription removed."})
                                .to_string(),
                        ));
                    }
                    if req.url.contains("/pornstar/star-one") {
                        return Ok(ok_for(
                            &req,
                            r#"<button class="buttonBase" data-id="354831" data-login="0"
                                 data-unsubscribe-url="/api/v1/pornstar/354831/subscribe_remove_json?token=pstok"
                                 data-subscribed="1" type="button">Subscribed</button>"#,
                        ));
                    }
                    if req.url.contains("/model/gone-model") || req.url.contains("/pornstar/gone-model")
                    {
                        return Ok(RawHttpResponse {
                            status_code: 404,
                            text: "not found".to_owned(),
                            final_url: req.url,
                            ..RawHttpResponse::default()
                        });
                    }
                    if req.url.contains("/users/hxiay/subscriptions?page=1") {
                        return Ok(ok_for(
                            &req,
                            r#"<html><body>
                              <script>var u = "\/user\/subscribe_remove_json?token=fallbacktok";</script>
                              <ul id="moreData">
                                <li>
                                  <div class="user-flag">
                                    <a class="userLink" href="/model/gone-model" data-userid="99887766">
                                      <img alt="Gone Model" src="/a.jpg">
                                    </a>
                                  </div>
                                </li>
                              </ul>
                            </body></html>"#,
                        ));
                    }
                    Ok(ok_for(&req, "<html><body></body></html>"))
                })
            })),
    )
    .unwrap();

    // Direct perform_unsubscribe
    let direct = perform_unsubscribe(
        &ctx,
        Some(&action),
        "https://www.pornhub.com/model/test",
        "test",
        10.0,
    )
    .await;
    assert!(direct.ok, "direct={direct:?}");
    assert_eq!(direct.status, "unsubscribed");

    // Pornstar profile -> /api/v1/pornstar/<id>/subscribe_remove_json
    let ps = unsubscribe_pornhub_target(
        &ctx,
        "pornstar",
        "star-one",
        "hxiay",
        &SelectorSettings::default(),
        10.0,
    )
    .await;
    assert!(ps.ok, "ps={ps:?}");
    assert_eq!(ps.status, "unsubscribed");

    // 404 deleted model -> falls back to /users/hxiay/subscriptions and extracts data-userid + token
    let gone = unsubscribe_pornhub_target(
        &ctx,
        "model",
        "gone-model",
        "hxiay",
        &SelectorSettings::default(),
        10.0,
    )
    .await;
    assert!(gone.ok, "gone={gone:?}");
    assert_eq!(gone.status, "unsubscribed");

    let urls: Vec<String> = posted
        .lock()
        .unwrap()
        .iter()
        .map(|(_, u)| u.clone())
        .collect();
    assert_eq!(
        urls,
        vec![
            "https://www.pornhub.com/user/subscribe_remove_json?id=2645214961&token=tok1",
            "https://www.pornhub.com/api/v1/pornstar/354831/subscribe_remove_json?token=pstok",
            "https://www.pornhub.com/user/subscribe_remove_json?id=99887766&token=fallbacktok",
        ]
    );
}

#[tokio::test]
async fn xhamster_unsubscribe_handles_creator_plus_bound_user_and_404_ghost_user() {
    let calls = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let calls_c = calls.clone();
    let ctx = TaskHttpContext::new(
        TaskHttpClientConfig::default()
            .site("xhamster")
            .cookie_str("UID=123; x_csrf_token=tok_xh")
            .transport(Arc::new(move |req: RawHttpRequest| {
                let calls = calls_c.clone();
                Box::pin(async move {
                    if req.url.contains("/api/front/subscribe/entity") {
                        let body_text = req
                            .body
                            .as_deref()
                            .map(|b| String::from_utf8_lossy(b).into_owned())
                            .unwrap_or_default();
                        let body: Value = serde_json::from_str(&body_text).unwrap_or(Value::Null);
                        let csrf = req
                            .headers
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case("X-CSRF-Token"))
                            .map(|(_, v)| v.clone())
                            .unwrap_or_default();
                        calls.lock().unwrap().push((csrf, body));
                        return Ok(ok_for(&req, json!({"message": "Unsubscribed"}).to_string()));
                    }
                    if req.url.contains("/my/subscriptions/pornstars") {
                        let initials = json!({
                            "layoutPage": {
                                "pornstars": [{
                                    "id": 376970,
                                    "type": "creator",
                                    "inurl": "darkscorpion",
                                    "name": "DarkScorpion",
                                    "pageURL": "https://xhamster.com/creators/darkscorpion",
                                    "subscriptionModel": {
                                        "modelName": "pornstarModel",
                                        "id": 376970,
                                        "subscribed": true
                                    },
                                    "displayUserModel": {
                                        "id": 550011,
                                        "name": "ScorpionDark11",
                                        "pageURL": "https://xhamster.com/users/scorpiondark11"
                                    }
                                }]
                            },
                            "paginationProps": { "lastPageNumber": 1 }
                        });
                        return Ok(ok_for(
                            &req,
                            format!("<script>window.initials={initials};</script>"),
                        ));
                    }
                    if req.url.contains("/my/subscriptions/channels") {
                        let initials = json!({
                            "layoutPage": { "channels": [] },
                            "paginationProps": { "lastPageNumber": 1 }
                        });
                        return Ok(ok_for(
                            &req,
                            format!("<script>window.initials={initials};</script>"),
                        ));
                    }
                    if req.url.contains("/my/subscriptions/users") {
                        let initials = json!({
                            "subscriptionsUsersCollection": [
                                {
                                    "modelName": "userModel",
                                    "id": 550011,
                                    "name": "ScorpionDark11",
                                    "pageURL": "https://xhamster.com/users/scorpiondark11"
                                },
                                {
                                    "modelName": "userModel",
                                    "id": 314739930,
                                    "name": "scarlettxxx1",
                                    "pageURL": "https://xhamster.com/users/scarlettxxx1"
                                }
                            ],
                            "subscriptionsUsersPaging": { "maxPages": 1 }
                        });
                        return Ok(ok_for(
                            &req,
                            format!("<script>window.initials={initials};</script>"),
                        ));
                    }
                    Ok(RawHttpResponse {
                        status_code: 404,
                        text: String::new(),
                        final_url: req.url,
                        ..RawHttpResponse::default()
                    })
                })
            })),
    )
    .unwrap();

    // 1. Detailed fetch captures both creator entity and bound user entity
    let subs = fetch_xhamster_subscriptions_detailed(&ctx, 10.0)
        .await
        .unwrap();
    assert_eq!(subs.items.len(), 2);
    let creator = subs
        .items
        .iter()
        .find(|i| i.username == "darkscorpion")
        .unwrap();
    assert_eq!(
        creator.unsubscribe_entities(),
        vec![
            XhSubscribeEntity {
                entity_model: "pornstarModel".to_owned(),
                entity_id: 376970,
            },
            XhSubscribeEntity {
                entity_model: "userModel".to_owned(),
                entity_id: 550011,
            },
        ]
    );
    let ghost = subs
        .items
        .iter()
        .find(|i| i.username == "scarlettxxx1")
        .unwrap();
    assert_eq!(
        ghost.unsubscribe_entities(),
        vec![XhSubscribeEntity {
            entity_model: "userModel".to_owned(),
            entity_id: 314739930,
        }]
    );

    // 2. Unsubscribing Creator +1 with hinted entities cancels both pornstarModel and userModel
    let stale_alias = unsubscribe_xhamster_target(
        &ctx,
        "creator",
        "darkscorpion",
        "unrelated",
        &creator.unsubscribe_entities(),
        10.0,
    )
    .await;
    assert!(!stale_alias.ok);
    assert!(calls.lock().unwrap().is_empty());
    let res1 = unsubscribe_xhamster_target(
        &ctx,
        "creator",
        "darkscorpion",
        "scorpiondark11",
        &creator.unsubscribe_entities(),
        10.0,
    )
    .await;
    assert!(res1.ok, "res1={res1:?}");
    assert_eq!(res1.status, "unsubscribed");

    // 3. Unsubscribing a 404 creator target with NO hinted entities (e.g. from TargetsView)
    //    resolves the remaining bound userModel via /my/subscriptions/users!
    let res2 = unsubscribe_xhamster_target(&ctx, "creator", "scarlettxxx1", "", &[], 10.0).await;
    assert!(res2.ok, "res2={res2:?}");
    assert_eq!(res2.status, "unsubscribed");

    let recorded = calls.lock().unwrap().clone();
    assert_eq!(recorded.len(), 3);
    assert!(recorded.iter().all(|(csrf, _)| csrf == "tok_xh"));
    assert_eq!(
        recorded[0].1,
        json!({"entityModel": "pornstarModel", "entityID": 376970, "state": false})
    );
    assert_eq!(
        recorded[1].1,
        json!({"entityModel": "userModel", "entityID": 550011, "state": false})
    );
    assert_eq!(
        recorded[2].1,
        json!({"entityModel": "userModel", "entityID": 314739930, "state": false})
    );
}
