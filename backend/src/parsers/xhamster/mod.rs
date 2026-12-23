//! xHamster parsers (URL helpers, video details, list scanning, profiles and subscriptions).

pub mod list_scanner;
pub mod profile;
pub mod subscriptions;
pub mod url;
pub mod video;

pub use list_scanner::{
    XhPageData, extract_user_shorts_url_from_html, extract_xhamster_page_data,
    extract_xhamster_page_data_full, extract_xhamster_video_cards,
    parse_xhamster_thumb_items_with_stats, scan_xhamster_list_pages,
};
pub use profile::{
    XhFirstPages, resolve_xhamster_linked_creator, resolve_xhamster_linked_creator_with_profile,
    resolve_xhamster_target, resolve_xhamster_target_type, resolve_xhamster_target_with_profile,
};
pub use subscriptions::{
    XH_DEFAULT_CSRF_TOKEN, XH_SUBSCRIBE_API_URL, XHamsterSubscriptionItem, XhSubscribeEntity,
    check_xhamster_cookie_valid, check_xhamster_cookie_valid_with_context,
    extract_xhamster_subscribe_action, extract_xhamster_subscribe_action_from_html,
    fetch_xhamster_subscriptions, fetch_xhamster_subscriptions_detailed, normalize_xh_entity_model,
    perform_xhamster_subscribe, subscribe_xhamster_from_action, unsubscribe_xhamster_entity,
    unsubscribe_xhamster_from_action, unsubscribe_xhamster_target,
};
pub use url::{
    XH_ORIGIN, build_xhamster_list_url, build_xhamster_profile_url, build_xhamster_short_page_url,
    build_xhamster_shorts_list_url, build_xhamster_video_page_url, detect_site_from_url,
    extract_xhamster_viewkey, is_xhamster_short_url, is_xhamster_shorts_list_url, is_xhamster_url,
    normalize_xhamster_profile_url, parse_xhamster_target_from_url,
};
pub use video::{
    HlsVariant, XhCipherConfig, active_xh_v2_config, apply_xhamster_rev, build_xh_v2_config,
    decode_js_obfuscator_b64, decode_xhamster_hex, decode_xhamster_rev, decode_xhamster_sources,
    decode_xhamster_url, decode_xhamster_v2, default_xh_v2_config, extract_hls_master_candidates,
    extract_profile_meta_from_initials, extract_standard_mp4_options,
    extract_user_id_from_avatar_url, extract_xhamster_initials, extract_xhamster_uploader,
    extract_xhamster_uploader_profile, extract_xhamster_v2_config_from_js,
    fetch_xhamster_video_detail, has_any_raw_source_url, normalize_thumb_url,
    parse_hls_master_variants, prng_bytes, prng_v2_step, refresh_xhamster_v2_config_from_html,
    set_active_xh_v2_config, timestamp_to_ymd, xh_headers, xh_script_config_cache_clear,
    xh_script_config_cache_contains,
};
