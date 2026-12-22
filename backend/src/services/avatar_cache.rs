//! Same-origin disk cache for tracked creator avatars.
//!
//! Semantic port of `backend/app/services/avatar_cache.py`.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use rand::RngCore;
use regex::Regex;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::sync::{Semaphore, broadcast};
use wreq::redirect::Policy;

use crate::db::repo::{Repository, normalize_site};
use crate::parsers::urls::is_media_url;

pub const MAX_TARGET_AVATAR_BYTES: usize = 2 * 1024 * 1024;
const TARGET_AVATARS_DIRNAME: &str = "target_avatars";
const DOWNLOAD_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36";

static AVATAR_VERSION_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\A[0-9a-f]{12}\z").expect("avatar version regex"));

const AVATAR_EXT_TO_MIME: [(&str, &str); 4] = [
    (".jpg", "image/jpeg"),
    (".webp", "image/webp"),
    (".png", "image/png"),
    (".gif", "image/gif"),
];

/// Return `(extension, mime)` when `raw` is a supported image format.
pub fn detect_avatar_image(raw: &[u8]) -> Option<(&'static str, &'static str)> {
    if raw.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some((".png", "image/png"));
    }
    if raw.starts_with(b"\xff\xd8\xff") {
        return Some((".jpg", "image/jpeg"));
    }
    if raw.len() >= 12 && &raw[..4] == b"RIFF" && &raw[8..12] == b"WEBP" {
        return Some((".webp", "image/webp"));
    }
    if raw.starts_with(b"GIF87a") || raw.starts_with(b"GIF89a") {
        return Some((".gif", "image/gif"));
    }
    None
}

/// Compute the 12-hex content version for an allowed media URL.
pub fn avatar_cache_version(url: &str, site: &str) -> String {
    let cleaned = url.trim();
    if cleaned.is_empty() {
        return String::new();
    }
    let norm_site = normalize_site(site);
    if !is_media_url(cleaned, &norm_site) {
        return String::new();
    }
    let digest = Sha256::digest(cleaned.as_bytes());
    hex::encode(digest)[..12].to_owned()
}

/// Same-origin avatar cache URL for a target, or empty when the URL is unsafe.
pub fn avatar_cache_url_for(target_id: i64, avatar_url: &str, site: &str) -> String {
    if target_id <= 0 {
        return String::new();
    }
    let version = avatar_cache_version(avatar_url, site);
    if version.is_empty() {
        String::new()
    } else {
        format!("/api/targets/{target_id}/avatar/{version}")
    }
}

/// Add the `avatar_cache_url` field to a target JSON row.
pub fn attach_avatar_cache_url(target: &Map<String, Value>) -> Map<String, Value> {
    let target_id = target.get("id").and_then(Value::as_i64).unwrap_or(0);
    let raw_url = target
        .get("avatar_url")
        .and_then(Value::as_str)
        .unwrap_or("");
    let site = target
        .get("site")
        .and_then(Value::as_str)
        .unwrap_or("pornhub");
    let mut result = target.clone();
    result.insert(
        "avatar_cache_url".to_owned(),
        Value::String(avatar_cache_url_for(target_id, raw_url, site)),
    );
    result
}

pub fn is_valid_avatar_version(version: &str) -> bool {
    AVATAR_VERSION_RE.is_match(version)
}

fn avatar_dir(data_dir: &Path) -> PathBuf {
    data_dir.join(TARGET_AVATARS_DIRNAME)
}

/// Locate a valid cached avatar file for `(target_id, version)`.
pub fn find_cached_target_avatar(
    data_dir: &Path,
    target_id: i64,
    version: &str,
) -> Option<(PathBuf, &'static str)> {
    if target_id <= 0 || !AVATAR_VERSION_RE.is_match(version) {
        return None;
    }
    let directory = avatar_dir(data_dir);
    let dir_meta = std::fs::symlink_metadata(&directory).ok()?;
    if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
        return None;
    }
    let prefix = format!("{target_id}_{version}");
    for (ext, mime) in AVATAR_EXT_TO_MIME {
        let candidate = directory.join(format!("{prefix}{ext}"));
        if let Ok(meta) = std::fs::symlink_metadata(&candidate)
            && !meta.file_type().is_symlink()
            && meta.is_file()
        {
            return Some((candidate, mime));
        }
    }
    None
}

fn read_cached_avatar_bytes(
    data_dir: &Path,
    target_id: i64,
    version: &str,
) -> Option<(Vec<u8>, &'static str)> {
    let (path, mime) = find_cached_target_avatar(data_dir, target_id, version)?;
    let mut file = std::fs::File::open(path).ok()?;
    let mut content = Vec::new();
    use std::io::Read;
    Read::by_ref(&mut file)
        .take((MAX_TARGET_AVATAR_BYTES + 1) as u64)
        .read_to_end(&mut content)
        .ok()?;
    if content.is_empty()
        || content.len() > MAX_TARGET_AVATAR_BYTES
        || detect_avatar_image(&content).is_none()
    {
        return None;
    }
    Some((content, mime))
}

/// Remove cached avatar files belonging to `target_id`, optionally keeping one path.
pub fn remove_target_avatar_files(data_dir: &Path, target_id: i64, keep: Option<&Path>) {
    if target_id <= 0 {
        return;
    }
    let directory = avatar_dir(data_dir);
    let Ok(dir_meta) = std::fs::symlink_metadata(&directory) else {
        return;
    };
    if dir_meta.file_type().is_symlink() || !dir_meta.is_dir() {
        return;
    }
    let prefix = format!("{target_id}_");
    let Ok(entries) = std::fs::read_dir(&directory) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !name.starts_with(&prefix) {
            continue;
        }
        let path = entry.path();
        if keep.is_some_and(|keep| path == keep) {
            continue;
        }
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || meta.is_file() {
            let _ = std::fs::remove_file(&path);
        }
    }
}

fn write_cached_avatar_bytes(
    data_dir: &Path,
    target_id: i64,
    version: &str,
    ext: &str,
    raw: &[u8],
) {
    let directory = avatar_dir(data_dir);
    if std::fs::create_dir_all(&directory).is_err() {
        return;
    }
    let target_path = directory.join(format!("{target_id}_{version}{ext}"));
    let mut random = [0_u8; 8];
    rand::thread_rng().fill_bytes(&mut random);
    let draft = directory.join(format!(".av-{target_id}-{}", hex::encode(random)));
    let write_result = (|| -> std::io::Result<()> {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&draft)?;
        file.write_all(raw)?;
        file.flush()?;
        std::fs::rename(&draft, &target_path)?;
        Ok(())
    })();
    if write_result.is_err() {
        let _ = std::fs::remove_file(&draft);
        return;
    }
    remove_target_avatar_files(data_dir, target_id, Some(&target_path));
}

pub type AvatarFetchFuture = Pin<Box<dyn Future<Output = Option<Vec<u8>>> + Send>>;
pub type AvatarFetcher =
    Arc<dyn Fn(String, String, Option<String>) -> AvatarFetchFuture + Send + Sync>;

type AvatarResult = Option<(Vec<u8>, &'static str)>;
type InflightMap = Mutex<HashMap<(i64, String), broadcast::Sender<AvatarResult>>>;
type CachedClient = Mutex<Option<(Option<String>, wreq::Client)>>;

struct AvatarCacheInner {
    semaphore: Arc<Semaphore>,
    inflight: InflightMap,
    target_locks: Mutex<HashMap<i64, Arc<tokio::sync::Mutex<()>>>>,
    fetcher: AvatarFetcher,
}

/// Fetches, validates, and caches creator avatars on local disk with request deduplication.
#[derive(Clone)]
pub struct AvatarCacheService {
    inner: Arc<AvatarCacheInner>,
}

impl Default for AvatarCacheService {
    fn default() -> Self {
        Self::new(6)
    }
}

impl AvatarCacheService {
    pub fn new(max_concurrent_fetches: usize) -> Self {
        let cached_client: Arc<CachedClient> = Arc::new(Mutex::new(None));
        Self::with_fetcher_and_limit(
            Arc::new(move |url, site, proxy| {
                let cached_client = cached_client.clone();
                Box::pin(default_fetch_media(cached_client, url, site, proxy))
            }),
            max_concurrent_fetches,
        )
    }

    /// Construct a service with a custom transport (used by integration tests to
    /// point at a local upstream server while preserving all cache semantics).
    pub fn with_fetcher(fetcher: AvatarFetcher) -> Self {
        Self::with_fetcher_and_limit(fetcher, 6)
    }

    pub fn with_fetcher_and_limit(fetcher: AvatarFetcher, max_concurrent_fetches: usize) -> Self {
        Self {
            inner: Arc::new(AvatarCacheInner {
                semaphore: Arc::new(Semaphore::new(max_concurrent_fetches.max(1))),
                inflight: Mutex::new(HashMap::new()),
                target_locks: Mutex::new(HashMap::new()),
                fetcher,
            }),
        }
    }

    fn target_lock(&self, target_id: i64) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self
            .inner
            .target_locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        locks
            .entry(target_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Serialize cached-avatar removal with in-flight cache writes for one
    /// target, so a late fetch cannot recreate files after the target is
    /// deleted or its avatar version changed.
    pub async fn remove_target_avatar_files(&self, data_dir: &Path, target_id: i64) {
        if target_id <= 0 {
            return;
        }
        let lock = self.target_lock(target_id);
        let _guard = lock.lock().await;
        let dir = data_dir.to_path_buf();
        let _ = tokio::task::spawn_blocking(move || {
            remove_target_avatar_files(&dir, target_id, None);
        })
        .await;
    }

    pub async fn get_target_avatar(
        &self,
        data_dir: &Path,
        target_id: i64,
        version: &str,
        repo: &Repository,
    ) -> Option<(Vec<u8>, &'static str)> {
        if target_id <= 0 || !AVATAR_VERSION_RE.is_match(version) {
            return None;
        }
        let dir = data_dir.to_path_buf();
        let ver = version.to_owned();
        let cached =
            tokio::task::spawn_blocking(move || read_cached_avatar_bytes(&dir, target_id, &ver))
                .await
                .ok()
                .flatten();
        if cached.is_some() {
            return cached;
        }

        let key = (target_id, version.to_owned());
        let (sender, is_leader, waiter) = {
            let mut inflight = self
                .inner
                .inflight
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(sender) = inflight.get(&key) {
                (sender.clone(), false, Some(sender.subscribe()))
            } else {
                let (sender, _receiver) = broadcast::channel(1);
                inflight.insert(key.clone(), sender.clone());
                (sender, true, None)
            }
        };

        if !is_leader {
            let mut receiver = waiter?;
            return receiver.recv().await.unwrap_or_default();
        }

        let inner = self.inner.clone();
        let dir = data_dir.to_path_buf();
        let ver = version.to_owned();
        let repo = repo.clone();
        let key_for_task = key.clone();
        let sender_for_task = sender.clone();
        let handle = tokio::spawn(async move {
            let result = fetch_and_cache(&inner, &dir, target_id, &ver, &repo).await;
            {
                let mut inflight = inner
                    .inflight
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                inflight.remove(&key_for_task);
            }
            let _ = sender_for_task.send(result.clone());
            result
        });
        handle.await.ok().flatten()
    }
}

async fn fetch_and_cache(
    inner: &AvatarCacheInner,
    data_dir: &Path,
    target_id: i64,
    version: &str,
    repo: &Repository,
) -> Option<(Vec<u8>, &'static str)> {
    let dir = data_dir.to_path_buf();
    let ver = version.to_owned();
    if let Some(cached) =
        tokio::task::spawn_blocking(move || read_cached_avatar_bytes(&dir, target_id, &ver))
            .await
            .ok()
            .flatten()
    {
        return Some(cached);
    }

    let target = repo.get_target(target_id).await.ok()??;
    let avatar_url = target
        .get("avatar_url")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let site = normalize_site(
        target
            .get("site")
            .and_then(Value::as_str)
            .unwrap_or("pornhub"),
    );
    if avatar_cache_version(&avatar_url, &site) != version {
        return None;
    }
    let settings = repo.get_settings().await.ok()?;
    let proxy_url = settings.normalized_proxy();

    let _permit = inner.semaphore.acquire().await.ok()?;
    let dir = data_dir.to_path_buf();
    let ver = version.to_owned();
    if let Some(cached) =
        tokio::task::spawn_blocking(move || read_cached_avatar_bytes(&dir, target_id, &ver))
            .await
            .ok()
            .flatten()
    {
        return Some(cached);
    }

    let raw = (inner.fetcher)(avatar_url, site, proxy_url).await?;
    if raw.is_empty() || raw.len() > MAX_TARGET_AVATAR_BYTES {
        return None;
    }
    let (ext, mime) = detect_avatar_image(&raw)?;
    // Publish under a per-target lock and re-check that the target still
    // exists with the same avatar version. Deletion and version changes use
    // the same lock, so a fetch that outlived the target cannot leave an
    // orphaned cache file behind.
    let lock = {
        let mut locks = inner
            .target_locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        locks
            .entry(target_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    };
    let _guard = lock.lock().await;
    let current = repo.get_target(target_id).await.ok().flatten()?;
    let current_url = current
        .get("avatar_url")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let current_site = normalize_site(
        current
            .get("site")
            .and_then(Value::as_str)
            .unwrap_or("pornhub"),
    );
    if avatar_cache_version(current_url, &current_site) != version {
        return None;
    }
    let dir = data_dir.to_path_buf();
    let ver = version.to_owned();
    let raw_for_write = raw.clone();
    let _ = tokio::task::spawn_blocking(move || {
        write_cached_avatar_bytes(&dir, target_id, &ver, ext, &raw_for_write);
    })
    .await;
    Some((raw, mime))
}

fn get_or_build_media_client(
    cached: &CachedClient,
    proxy_url: Option<&str>,
) -> Option<wreq::Client> {
    let cleaned_proxy = proxy_url
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let mut guard = cached
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some((existing_proxy, client)) = guard.as_ref()
        && existing_proxy == &cleaned_proxy
    {
        return Some(client.clone());
    }
    let mut builder = wreq::Client::builder()
        .redirect(Policy::none())
        .timeout(Duration::from_secs(10))
        .connect_timeout(Duration::from_secs(5))
        .pool_max_size(24);
    builder = match cleaned_proxy.as_deref() {
        Some(proxy) => match wreq::Proxy::all(proxy) {
            Ok(proxy) => builder.proxy(proxy),
            Err(_) => return None,
        },
        None => builder.no_proxy(),
    };
    let client = builder.build().ok()?;
    *guard = Some((cleaned_proxy, client.clone()));
    Some(client)
}

async fn default_fetch_media(
    cached_client: Arc<CachedClient>,
    url: String,
    site: String,
    proxy_url: Option<String>,
) -> Option<Vec<u8>> {
    let client = get_or_build_media_client(&cached_client, proxy_url.as_deref())?;

    let mut current = url;
    for _ in 0..6 {
        if !is_media_url(&current, &site) {
            return None;
        }
        let request = client
            .get(&current)
            .header("User-Agent", DOWNLOAD_USER_AGENT)
            .header(
                "Accept",
                "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
            );
        let response = tokio::time::timeout(Duration::from_secs(8), request.send())
            .await
            .ok()?
            .ok()?;
        let status = response.status().as_u16();
        if matches!(status, 301 | 302 | 303 | 307 | 308) {
            let location = response
                .headers()
                .get("location")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)?;
            let base = url::Url::parse(&current).ok()?;
            current = base.join(&location).ok()?.to_string();
            continue;
        }
        if status != 200 {
            return None;
        }
        let mut stream = response.bytes_stream();
        let mut buf: Vec<u8> = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.ok()?;
            if buf.len().saturating_add(chunk.len()) > MAX_TARGET_AVATAR_BYTES {
                return None;
            }
            buf.extend_from_slice(&chunk);
        }
        return Some(buf);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn detects_supported_avatar_magic_bytes() {
        assert_eq!(
            detect_avatar_image(b"\x89PNG\r\n\x1a\nrest"),
            Some((".png", "image/png"))
        );
        assert_eq!(
            detect_avatar_image(b"\xff\xd8\xff\xe0rest"),
            Some((".jpg", "image/jpeg"))
        );
        assert_eq!(
            detect_avatar_image(b"RIFFxxxxWEBPrest"),
            Some((".webp", "image/webp"))
        );
        assert_eq!(
            detect_avatar_image(b"GIF89arest"),
            Some((".gif", "image/gif"))
        );
        assert_eq!(detect_avatar_image(b"not an image"), None);
    }

    #[test]
    fn cache_version_requires_allowed_media_origin() {
        let version = avatar_cache_version("https://ei.phncdn.com/pics/a.jpg", "pornhub");
        assert_eq!(version.len(), 12);
        assert!(version.chars().all(|ch| ch.is_ascii_hexdigit()));
        assert_eq!(
            avatar_cache_version("https://untrusted.example/a.jpg", "pornhub"),
            ""
        );
        assert_eq!(
            avatar_cache_version("http://ei.phncdn.com/a.jpg", "pornhub"),
            ""
        );
        assert_eq!(avatar_cache_version("", "pornhub"), "");
    }

    #[test]
    fn attach_avatar_cache_url_adds_computed_field() {
        let target = json!({
            "id": 5,
            "site": "pornhub",
            "avatar_url": "https://ei.phncdn.com/pics/a.jpg"
        });
        let result = attach_avatar_cache_url(target.as_object().unwrap());
        let url = result["avatar_cache_url"].as_str().unwrap();
        assert!(url.starts_with("/api/targets/5/avatar/"));
        let bad = json!({
            "id": 6,
            "site": "pornhub",
            "avatar_url": "https://untrusted.example/a.jpg"
        });
        assert_eq!(
            attach_avatar_cache_url(bad.as_object().unwrap())["avatar_cache_url"],
            json!("")
        );
    }
}
