//! Upstream parsers and HTTP helpers.

pub mod challenge;
pub mod client;
pub mod html;
pub mod list_scanner;
pub mod pornhub;
pub mod urls;
pub mod util;
pub mod xhamster;

pub use pornhub::{
    build_target_list_url, collect_video_urls, extract_flashvars, extract_subscribe_action,
    extract_viewkey_from_url, fetch_single_video_detail, fetch_subscriptions, fetch_video_detail,
    is_video_url, parse_duration_seconds, parse_page_specs, parse_page_video_specs,
    scan_list_pages, select_best_mp4_option,
};
