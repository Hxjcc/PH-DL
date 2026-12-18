//! Shared media HTTP client helpers with redirect allowlist enforcement.
//!
//! Semantic port of `backend/app/services/http_proxy.py::open_media_response`.

use std::time::Duration;

use thiserror::Error;
use url::Url;
use wreq::redirect::Policy;
use wreq_util::{Emulation, Platform, Profile};

use crate::parsers::urls::{is_cookie_origin, is_media_url};
use crate::parsers::util::urljoin;

pub const DOWNLOAD_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36";

pub const DOWNLOAD_HEADERS: [(&str, &str); 3] = [
    ("User-Agent", DOWNLOAD_USER_AGENT),
    ("Accept-Language", "en-US,en;q=0.9"),
    ("Accept-Encoding", "identity"),
];

const REDIRECTS: [u16; 5] = [301, 302, 303, 307, 308];
const MAX_REDIRECT_HOPS: usize = 6;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum MediaHttpError {
    #[error("{0}")]
    Policy(String),
    #[error("{0}")]
    InvalidProxy(String),
    #[error("{0}")]
    Request(String),
}

impl MediaHttpError {
    pub fn message(&self) -> String {
        self.to_string()
    }
}

pub struct MediaResponse {
    pub response: wreq::Response,
    pub final_url: String,
}

/// Build the media client used for downloads and HLS requests.
pub fn build_media_client(proxy_url: Option<&str>) -> Result<wreq::Client, MediaHttpError> {
    let cleaned_proxy = proxy_url
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let emulation = Emulation::builder()
        .profile(Profile::Chrome136)
        .platform(Platform::Windows)
        .build();
    let mut builder = wreq::Client::builder()
        .emulation(emulation)
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(20))
        .pool_max_size(32)
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd();
    builder = match cleaned_proxy.as_deref() {
        Some(proxy) => {
            let parsed =
                Url::parse(proxy).map_err(|err| MediaHttpError::InvalidProxy(err.to_string()))?;
            match parsed.scheme() {
                "http" | "https" | "socks4" | "socks4a" | "socks5" | "socks5h" => {}
                scheme => {
                    return Err(MediaHttpError::InvalidProxy(format!(
                        "unsupported proxy scheme: {scheme}"
                    )));
                }
            }
            let proxy = wreq::Proxy::all(proxy)
                .map_err(|err| MediaHttpError::InvalidProxy(err.without_uri().to_string()))?;
            builder.proxy(proxy)
        }
        None => builder.no_proxy(),
    };
    builder.build().map_err(|err| {
        if cleaned_proxy.is_some() {
            MediaHttpError::InvalidProxy(err.without_uri().to_string())
        } else {
            MediaHttpError::Request(err.without_uri().to_string())
        }
    })
}

fn download_headers() -> Vec<(String, String)> {
    DOWNLOAD_HEADERS
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect()
}

async fn send_once(
    client: &wreq::Client,
    url: &str,
    headers: &[(String, String)],
    timeout: Duration,
) -> Result<wreq::Response, MediaHttpError> {
    let mut builder = client.request(wreq::Method::GET, url);
    for (name, value) in headers {
        builder = builder.header(name.as_str(), value.as_str());
    }
    match tokio::time::timeout(timeout, builder.send()).await {
        Ok(Ok(response)) => Ok(response),
        Ok(Err(err)) => Err(MediaHttpError::Request(err.without_uri().to_string())),
        Err(_) => Err(MediaHttpError::Request("TimeoutError".to_owned())),
    }
}

fn is_redirect(status: u16) -> bool {
    REDIRECTS.contains(&status)
}

fn location_of(response: &wreq::Response) -> Option<String> {
    response
        .headers()
        .get(wreq::header::LOCATION)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

/// Perform a media GET request, following redirects manually while enforcing
/// the site media allowlist and cookie-origin filtering when `site` is set.
pub async fn open_media_response(
    client: &wreq::Client,
    url: &str,
    headers: &[(String, String)],
    site: Option<&str>,
    timeout: Duration,
) -> Result<MediaResponse, MediaHttpError> {
    if let Some(site) = site {
        let public_headers: Vec<(String, String)> = headers
            .iter()
            .filter(|(name, _)| {
                let lower = name.to_ascii_lowercase();
                lower != "cookie" && lower != "authorization"
            })
            .cloned()
            .collect();
        let mut current_url = url.to_owned();
        for _ in 0..MAX_REDIRECT_HOPS {
            if !is_media_url(&current_url, site) {
                return Err(MediaHttpError::Policy(
                    "媒体源地址不在允许范围内".to_owned(),
                ));
            }
            let request_headers = if is_cookie_origin(&current_url, site) {
                headers
            } else {
                public_headers.as_slice()
            };
            let response = send_once(client, &current_url, request_headers, timeout).await?;
            let status = response.status().as_u16();
            if !is_redirect(status) {
                return Ok(MediaResponse {
                    response,
                    final_url: current_url,
                });
            }
            let Some(location) = location_of(&response) else {
                return Err(MediaHttpError::Policy(
                    "媒体源重定向缺少目标地址".to_owned(),
                ));
            };
            current_url = urljoin(&current_url, &location);
        }
        return Err(MediaHttpError::Policy("媒体源重定向次数过多".to_owned()));
    }

    let mut current_url = url.to_owned();
    for _ in 0..MAX_REDIRECT_HOPS {
        let response = send_once(client, &current_url, headers, timeout).await?;
        let status = response.status().as_u16();
        if !is_redirect(status) {
            return Ok(MediaResponse {
                response,
                final_url: current_url,
            });
        }
        let Some(location) = location_of(&response) else {
            return Err(MediaHttpError::Request(
                "媒体源重定向缺少目标地址".to_owned(),
            ));
        };
        current_url = urljoin(&current_url, &location);
    }
    Err(MediaHttpError::Request("媒体源重定向次数过多".to_owned()))
}

/// Build default download headers with optional referer/cookie and extra headers.
pub fn media_request_headers(referer: &str, cookie_str: &str) -> Vec<(String, String)> {
    let mut headers = download_headers();
    headers.push(("Referer".to_owned(), referer.to_owned()));
    if !cookie_str.is_empty() {
        headers.push(("Cookie".to_owned(), cookie_str.to_owned()));
    }
    headers
}

pub fn content_length_header(headers: &wreq::header::HeaderMap) -> Option<u64> {
    headers
        .get(wreq::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|value| value.parse::<u64>().ok())
}

pub fn identity_encoding(headers: &wreq::header::HeaderMap) -> bool {
    let encoding = headers
        .get(wreq::header::CONTENT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("identity")
        .trim()
        .to_ascii_lowercase();
    encoding.is_empty() || encoding == "identity"
}
