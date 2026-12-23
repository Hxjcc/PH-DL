//! PornHub parsers (target resolution, list scanning, and video details).

pub mod list_scanner;
pub mod target;
pub mod video;

pub use list_scanner::{
    ListedVideo, OnPagesDiscoveredCallback, ScanListOptions, build_target_list_url,
    extract_canonical_target_from_url, extract_target_avatar, extract_target_display_name,
    extract_video_cards_from_list_page, extract_video_links_from_list_page, parse_page_specs,
    parse_page_video_specs, scan_list_pages,
};
pub use target::{
    PH_ORIGIN, SubscribeAction, SubscribeResult, SubscriptionFetchError, SubscriptionList,
    extract_subscribe_action, extract_unsubscribe_action, fetch_subscriptions,
    parse_target_type_from_url, perform_subscribe, perform_unsubscribe, resolve_target_type,
    subscribe_from_action, unsubscribe_pornhub_target,
};
pub use video::{
    DetailFetchOptions, MediaSource, VideoDetail, build_video_page_url, collect_video_urls,
    detect_pornhub_unavailable_reason, extract_detail_published_and_duration, extract_flashvars,
    extract_viewkey_from_url, fetch_single_video_detail, fetch_video_detail,
    fetch_video_details_batch, is_mp4_media_option, is_video_url, parse_duration_seconds,
    safe_video_page_url, select_best_mp4_option,
};
