//! Videos repository methods (port of the videos section of `repo.py`).

use std::collections::{HashMap, HashSet};

use anyhow::anyhow;
use rusqlite::Connection;
use serde_json::{Map, Value};

use super::{
    Repository, build_video_page_url, infer_site_from_url, iso_today_utc_start_for_activity_cutoff,
    json_i64_field, json_str_field, json_str_or_empty, json_to_i64_loose, json_truthy,
    local_date_days_ago, local_today_date, normalize_site, row_str, utc_now_iso,
};
use crate::db::pool::{SqlParams, SqlValue, execute_sql, executemany_sql, query_all, query_opt};
use crate::db::schema::BASELINE_METADATA_FILTER;

const UPSERT_VIDEO_SQL: &str = r#"
        INSERT INTO videos (
            viewkey, site, title, uploader, uploader_display_name, target_type, quality, video_page_url,
            status, local_path, remote_path, file_size, downloaded_at, uploaded_at, created_at,
            upload_requested, published_at, duration_seconds
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(viewkey) DO UPDATE SET
            title = CASE WHEN excluded.title != '' THEN excluded.title ELSE videos.title END,
            uploader = CASE
                WHEN excluded.uploader = '' THEN videos.uploader
                WHEN videos.uploader = '' THEN excluded.uploader
                WHEN ? IN ('favorites', 'liked') AND videos.target_type NOT IN ('favorites', 'liked') THEN videos.uploader
                WHEN ? = 0 AND excluded.status = 'baseline' AND videos.status IN ('downloaded', 'uploaded') THEN videos.uploader
                ELSE excluded.uploader
            END,
            uploader_display_name = CASE
                WHEN excluded.uploader_display_name = '' THEN videos.uploader_display_name
                WHEN videos.uploader_display_name = '' THEN excluded.uploader_display_name
                WHEN ? IN ('favorites', 'liked') AND videos.target_type NOT IN ('favorites', 'liked') THEN videos.uploader_display_name
                WHEN ? = 0 AND excluded.status = 'baseline' AND videos.status IN ('downloaded', 'uploaded') THEN videos.uploader_display_name
                ELSE excluded.uploader_display_name
            END,
            target_type = CASE
                WHEN ? = '' THEN videos.target_type
                WHEN ? IN ('favorites', 'liked') AND videos.target_type NOT IN ('favorites', 'liked') AND videos.uploader != '' THEN videos.target_type
                WHEN ? = 0 AND excluded.status = 'baseline' AND videos.status IN ('downloaded', 'uploaded') THEN videos.target_type
                ELSE ?
            END,
            quality = CASE WHEN excluded.quality != '' THEN excluded.quality ELSE videos.quality END,
            video_page_url = CASE WHEN ? != '' THEN ? ELSE videos.video_page_url END,
            status = CASE
                WHEN ? = 1 THEN excluded.status
                WHEN (CASE excluded.status WHEN 'uploaded' THEN 3 WHEN 'downloaded' THEN 2 WHEN 'baseline' THEN 1 ELSE 0 END)
                     >= (CASE videos.status WHEN 'uploaded' THEN 3 WHEN 'downloaded' THEN 2 WHEN 'baseline' THEN 1 ELSE 0 END)
                THEN excluded.status
                ELSE videos.status
            END,
            local_path = CASE
                WHEN excluded.status = 'baseline' AND videos.local_path != '' THEN videos.local_path
                WHEN excluded.local_path != '' THEN excluded.local_path
                WHEN excluded.status = 'uploaded' THEN ''
                ELSE videos.local_path
            END,
            remote_path = CASE
                WHEN excluded.status = 'baseline' AND videos.remote_path != '' THEN videos.remote_path
                WHEN excluded.remote_path != '' THEN excluded.remote_path
                WHEN ? = 1 AND excluded.status = 'downloaded' THEN ''
                ELSE videos.remote_path
            END,
            file_size = CASE WHEN excluded.file_size > 0 THEN excluded.file_size ELSE videos.file_size END,
            downloaded_at = COALESCE(excluded.downloaded_at, videos.downloaded_at),
            uploaded_at = CASE
                WHEN ? = 1 AND excluded.status = 'downloaded' THEN NULL
                ELSE COALESCE(excluded.uploaded_at, videos.uploaded_at)
            END,
            upload_requested = COALESCE(?, videos.upload_requested),
            published_at = CASE WHEN excluded.published_at != '' THEN excluded.published_at ELSE videos.published_at END,
            duration_seconds = CASE WHEN excluded.duration_seconds > 0 THEN excluded.duration_seconds ELSE videos.duration_seconds END,
            metadata_unavailable = CASE WHEN excluded.status != 'baseline' THEN 0 ELSE videos.metadata_unavailable END
        WHERE videos.site = excluded.site AND (
           excluded.status != 'baseline'
           OR (excluded.title != '' AND excluded.title != videos.title)
           OR (excluded.uploader != '' AND excluded.uploader != videos.uploader AND
               (videos.uploader = '' OR (videos.status NOT IN ('downloaded','uploaded') AND
                (excluded.target_type NOT IN ('favorites','liked') OR videos.target_type IN ('favorites','liked')))))
           OR (excluded.uploader_display_name != '' AND excluded.uploader_display_name != videos.uploader_display_name AND
               (videos.uploader_display_name = '' OR (videos.status NOT IN ('downloaded','uploaded') AND
                (excluded.target_type NOT IN ('favorites','liked') OR videos.target_type IN ('favorites','liked')))))
           OR (? != '' AND excluded.target_type != videos.target_type AND videos.status NOT IN ('downloaded','uploaded')
               AND (excluded.target_type NOT IN ('favorites','liked') OR videos.target_type IN ('favorites','liked')
                    OR videos.uploader = ''))
           OR (excluded.quality != '' AND excluded.quality != videos.quality)
           OR (? != '' AND excluded.video_page_url != videos.video_page_url)
           OR videos.status NOT IN ('baseline','downloaded','uploaded')
           OR (videos.local_path = '' AND excluded.local_path != '')
           OR (videos.remote_path = '' AND excluded.remote_path != '')
           OR (excluded.file_size > 0 AND excluded.file_size != videos.file_size)
           OR (excluded.downloaded_at IS NOT NULL AND excluded.downloaded_at IS NOT videos.downloaded_at)
           OR (excluded.uploaded_at IS NOT NULL AND excluded.uploaded_at IS NOT videos.uploaded_at)
           OR COALESCE(?, videos.upload_requested) IS NOT videos.upload_requested
           OR (excluded.published_at != '' AND excluded.published_at != videos.published_at)
           OR (excluded.duration_seconds > 0 AND excluded.duration_seconds != videos.duration_seconds)
        )
    "#;

/// Video upsert/spec record.
#[derive(Debug, Clone)]
pub struct VideoUpsert {
    pub viewkey: String,
    pub site: String,
    pub title: String,
    pub uploader: String,
    pub uploader_display_name: String,
    pub target_type: String,
    pub quality: String,
    pub video_page_url: String,
    pub status: String,
    pub local_path: String,
    pub remote_path: String,
    pub file_size: i64,
    pub downloaded_at: Option<String>,
    pub uploaded_at: Option<String>,
    pub force_status: bool,
    pub upload_requested: Option<bool>,
    pub published_at: String,
    pub duration_seconds: i64,
}

impl Default for VideoUpsert {
    fn default() -> Self {
        Self {
            viewkey: String::new(),
            site: String::new(),
            title: String::new(),
            uploader: String::new(),
            uploader_display_name: String::new(),
            target_type: String::new(),
            quality: String::new(),
            video_page_url: String::new(),
            status: "baseline".to_owned(),
            local_path: String::new(),
            remote_path: String::new(),
            file_size: 0,
            downloaded_at: None,
            uploaded_at: None,
            force_status: false,
            upload_requested: None,
            published_at: String::new(),
            duration_seconds: 0,
        }
    }
}

impl VideoUpsert {
    pub fn new(viewkey: impl Into<String>) -> Self {
        Self {
            viewkey: viewkey.into(),
            ..Self::default()
        }
    }

    pub fn with_site(mut self, site: impl Into<String>) -> Self {
        self.site = site.into();
        self
    }

    pub fn with_title(mut self, title: impl Into<String>) -> Self {
        self.title = title.into();
        self
    }

    pub fn with_uploader(mut self, uploader: impl Into<String>) -> Self {
        self.uploader = uploader.into();
        self
    }

    pub fn with_uploader_display_name(mut self, name: impl Into<String>) -> Self {
        self.uploader_display_name = name.into();
        self
    }

    pub fn with_target_type(mut self, target_type: impl Into<String>) -> Self {
        self.target_type = target_type.into();
        self
    }

    pub fn with_quality(mut self, quality: impl Into<String>) -> Self {
        self.quality = quality.into();
        self
    }

    pub fn with_video_page_url(mut self, url: impl Into<String>) -> Self {
        self.video_page_url = url.into();
        self
    }

    pub fn with_status(mut self, status: impl Into<String>) -> Self {
        self.status = status.into();
        self
    }

    pub fn with_local_path(mut self, path: impl Into<String>) -> Self {
        self.local_path = path.into();
        self
    }

    pub fn with_remote_path(mut self, path: impl Into<String>) -> Self {
        self.remote_path = path.into();
        self
    }

    pub fn with_file_size(mut self, size: i64) -> Self {
        self.file_size = size;
        self
    }

    pub fn with_downloaded_at(mut self, value: Option<String>) -> Self {
        self.downloaded_at = value;
        self
    }

    pub fn with_uploaded_at(mut self, value: Option<String>) -> Self {
        self.uploaded_at = value;
        self
    }

    pub fn with_force_status(mut self, force: bool) -> Self {
        self.force_status = force;
        self
    }

    pub fn with_upload_requested(mut self, value: Option<bool>) -> Self {
        self.upload_requested = value;
        self
    }

    pub fn with_published_at(mut self, value: impl Into<String>) -> Self {
        self.published_at = value.into();
        self
    }

    pub fn with_duration_seconds(mut self, seconds: i64) -> Self {
        self.duration_seconds = seconds;
        self
    }

    pub fn from_json_value(value: &Value) -> Option<Self> {
        let object = value.as_object()?;
        let string = |key: &str, default: &str| -> String {
            object
                .get(key)
                .map(json_str_or_empty)
                .unwrap_or_else(|| default.to_owned())
        };
        let opt_string = |key: &str| -> Option<String> {
            match object.get(key) {
                None | Some(Value::Null) => None,
                Some(Value::String(text)) => Some(text.clone()),
                Some(value) => Some(json_str_or_empty(value)),
            }
        };
        let int = |key: &str| -> i64 {
            object
                .get(key)
                .map(|value| json_to_i64_loose(value).unwrap_or(0))
                .unwrap_or(0)
        };
        let boolean = |key: &str| -> bool { object.get(key).map(json_truthy).unwrap_or(false) };
        let upload_requested = match object.get("upload_requested") {
            None | Some(Value::Null) => None,
            Some(value) => Some(json_truthy(value)),
        };
        Some(Self {
            viewkey: string("viewkey", ""),
            site: string("site", ""),
            title: string("title", ""),
            uploader: string("uploader", ""),
            uploader_display_name: string("uploader_display_name", ""),
            target_type: string("target_type", ""),
            quality: string("quality", ""),
            video_page_url: string("video_page_url", ""),
            status: string("status", "baseline"),
            local_path: string("local_path", ""),
            remote_path: string("remote_path", ""),
            file_size: int("file_size"),
            downloaded_at: opt_string("downloaded_at"),
            uploaded_at: opt_string("uploaded_at"),
            force_status: boolean("force_status"),
            upload_requested,
            published_at: string("published_at", ""),
            duration_seconds: int("duration_seconds"),
        })
    }
}

/// Query options for `query_videos`.
#[derive(Debug, Clone)]
pub struct VideoQuery {
    pub site: String,
    pub search: String,
    pub uploader: String,
    pub status: String,
    pub quality: String,
    pub time_range: String,
    pub sort_by: String,
    pub page: i64,
    pub page_size: i64,
    pub known_total: Option<i64>,
    pub clamp_page: bool,
}

impl Default for VideoQuery {
    fn default() -> Self {
        Self {
            site: String::new(),
            search: String::new(),
            uploader: String::new(),
            status: String::new(),
            quality: String::new(),
            time_range: String::new(),
            sort_by: "activity".to_owned(),
            page: 1,
            page_size: 30,
            known_total: None,
            clamp_page: false,
        }
    }
}

/// Fields patch for `update_video_metadata`.
#[derive(Debug, Clone, Default)]
pub struct VideoMetadataUpdate {
    pub quality: String,
    pub file_size: i64,
    pub published_at: String,
    pub duration_seconds: i64,
}

/// One update record for `apply_baseline_metadata_batch`.
#[derive(Debug, Clone)]
pub struct BaselineMetadataUpdate {
    pub item_id: i64,
    pub viewkey: String,
    pub status: String,
    pub quality: Option<String>,
    pub file_size: Option<i64>,
    pub published_at: Option<String>,
    pub duration_seconds: Option<i64>,
    pub mark_unavailable: bool,
    pub error_message: String,
}

/// Query options for `list_baseline_metadata_candidates`.
#[derive(Debug, Clone, Default)]
pub struct BaselineCandidateQuery {
    pub limit: i64,
    pub site: String,
    pub resume_job_id: Option<i64>,
    pub site_only: bool,
    pub after: Option<(String, String)>,
    pub existing_only: Option<bool>,
}

fn build_upsert_video_params(
    viewkey: &str,
    spec: &VideoUpsert,
    now_iso: &str,
) -> (SqlParams, String, String) {
    let explicit_url = spec.video_page_url.trim().to_owned();
    let explicit_site = if spec.site.trim().is_empty() {
        infer_site_from_url(&explicit_url)
    } else {
        normalize_site(&spec.site)
    };
    let insert_site = if explicit_site.is_empty() {
        "pornhub".to_owned()
    } else {
        explicit_site
    };
    let explicit_type = spec.target_type.trim().to_lowercase();
    let insert_type = if explicit_type.is_empty() {
        if insert_site == "xhamster" {
            "creator".to_owned()
        } else {
            "model".to_owned()
        }
    } else {
        explicit_type.clone()
    };
    let insert_url = if explicit_url.is_empty() {
        build_video_page_url(&insert_site, viewkey)
    } else {
        explicit_url.clone()
    };
    let force_flag = i64::from(spec.force_status && spec.status != "baseline");
    let upload_req_conflict = match spec.upload_requested {
        Some(value) => SqlValue::Integer(i64::from(value)),
        None => SqlValue::Null,
    };
    let params = SqlParams::new(vec![
        SqlValue::Text(viewkey.to_owned()),
        SqlValue::Text(insert_site.clone()),
        SqlValue::Text(spec.title.clone()),
        SqlValue::Text(spec.uploader.clone()),
        SqlValue::Text(spec.uploader_display_name.trim().to_owned()),
        SqlValue::Text(insert_type),
        SqlValue::Text(spec.quality.clone()),
        SqlValue::Text(insert_url),
        SqlValue::Text(spec.status.clone()),
        SqlValue::Text(spec.local_path.clone()),
        SqlValue::Text(spec.remote_path.clone()),
        SqlValue::Integer(spec.file_size),
        spec.downloaded_at
            .as_ref()
            .map(|value| SqlValue::Text(value.clone()))
            .unwrap_or(SqlValue::Null),
        spec.uploaded_at
            .as_ref()
            .map(|value| SqlValue::Text(value.clone()))
            .unwrap_or(SqlValue::Null),
        SqlValue::Text(now_iso.to_owned()),
        SqlValue::Integer(i64::from(spec.upload_requested.unwrap_or(false))),
        SqlValue::Text(spec.published_at.trim().to_owned()),
        SqlValue::Integer(spec.duration_seconds.max(0)),
        SqlValue::Text(explicit_type.clone()),
        SqlValue::Integer(force_flag),
        SqlValue::Text(explicit_type.clone()),
        SqlValue::Integer(force_flag),
        SqlValue::Text(explicit_type.clone()),
        SqlValue::Text(explicit_type.clone()),
        SqlValue::Integer(force_flag),
        SqlValue::Text(explicit_type.clone()),
        SqlValue::Text(explicit_url.clone()),
        SqlValue::Text(explicit_url.clone()),
        SqlValue::Integer(force_flag),
        SqlValue::Integer(force_flag),
        SqlValue::Integer(force_flag),
        upload_req_conflict.clone(),
        SqlValue::Text(explicit_type),
        SqlValue::Text(explicit_url),
        upload_req_conflict,
    ]);
    (params, viewkey.to_owned(), insert_site)
}

fn build_display_map(rows: Vec<Map<String, Value>>) -> HashMap<(String, String), String> {
    let mut mapping: HashMap<(String, String), String> = HashMap::new();
    for row in rows {
        let site_low = normalize_site(&json_str_field(&row, "site_low"));
        let uname = json_str_field(&row, "uname");
        if !uname.is_empty() && !mapping.contains_key(&(site_low.clone(), uname.clone())) {
            mapping.insert((site_low, uname), json_str_field(&row, "display_name"));
        }
    }
    mapping
}

type DisplayMap = HashMap<(String, String), String>;
type HistoryQueryResult = (Vec<Map<String, Value>>, i64, Option<DisplayMap>);

pub(crate) struct HistoryPage {
    pub items: Vec<Map<String, Value>>,
    pub total: i64,
    pub facets: Option<Map<String, Value>>,
    pub stats: Option<Map<String, Value>>,
}

const DISPLAY_MAP_SQL: &str = "
    SELECT LOWER(site) AS site_low, LOWER(TRIM(username)) AS uname, display_name
    FROM targets
    WHERE display_name != ''
    ORDER BY id ASC
";

fn video_cleanup_blocked_rows(
    conn: &Connection,
    viewkeys: &[String],
    include_ledger: bool,
) -> anyhow::Result<HashSet<String>> {
    if viewkeys.is_empty() {
        return Ok(HashSet::new());
    }
    let placeholders = vec!["?"; viewkeys.len()].join(",");
    let sql = format!(
        "
        SELECT viewkey FROM videos WHERE ? AND viewkey IN ({placeholders})
        UNION
        SELECT i.viewkey FROM job_items i JOIN jobs j ON j.id = i.job_id
        WHERE i.viewkey IN ({placeholders})
          AND (i.status IN ('downloading', 'remuxing', 'uploading') OR
               (i.status = 'downloaded' AND i.upload_requested = 1 AND i.local_path != ''))
          AND j.status IN ('scanning', 'running')
        "
    );
    let mut params: Vec<SqlValue> = Vec::new();
    params.push(SqlValue::Integer(i64::from(include_ledger)));
    params.extend(viewkeys.iter().cloned().map(SqlValue::Text));
    params.extend(viewkeys.iter().cloned().map(SqlValue::Text));
    let rows = query_all(conn, &sql, params)?;
    Ok(rows
        .into_iter()
        .map(|row| row_str(&row, "viewkey"))
        .filter(|key| !key.is_empty())
        .collect())
}

/// Sync variant usable inside an existing transaction closure.
pub fn video_cleanup_blocked_in(
    conn: &Connection,
    viewkeys: &[String],
    include_ledger: bool,
) -> anyhow::Result<HashSet<String>> {
    video_cleanup_blocked_rows(conn, viewkeys, include_ledger)
}

impl Repository {
    pub async fn get_known_viewkeys(
        &self,
        viewkeys: Option<&[String]>,
        uploaded_only: bool,
    ) -> anyhow::Result<HashSet<String>> {
        let Some(viewkeys) = viewkeys else {
            let rows = self.db.fetch_all("SELECT viewkey FROM videos", ()).await?;
            return Ok(rows
                .into_iter()
                .map(|row| row_str(&row, "viewkey"))
                .filter(|key| !key.is_empty())
                .collect());
        };
        let mut seen = HashSet::new();
        let mut unique: Vec<String> = Vec::new();
        for value in viewkeys {
            if !value.is_empty() && seen.insert(value.clone()) {
                unique.push(value.clone());
            }
        }
        let mut found = HashSet::new();
        let status_filter = if uploaded_only {
            " AND status = 'uploaded'"
        } else {
            ""
        };
        for chunk in unique.chunks(400) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!(
                "SELECT viewkey FROM videos WHERE viewkey IN ({placeholders}){status_filter}"
            );
            let rows = self.db.fetch_all(&sql, chunk.to_vec()).await?;
            for row in rows {
                let key = row_str(&row, "viewkey");
                if !key.is_empty() {
                    found.insert(key);
                }
            }
        }
        Ok(found)
    }

    pub async fn get_uploaded_viewkeys(&self) -> anyhow::Result<HashSet<String>> {
        let rows = self
            .db
            .fetch_all("SELECT viewkey FROM videos WHERE status = 'uploaded'", ())
            .await?;
        Ok(rows
            .into_iter()
            .map(|row| row_str(&row, "viewkey"))
            .filter(|key| !key.is_empty())
            .collect())
    }

    pub async fn get_completed_viewkeys(&self) -> anyhow::Result<HashSet<String>> {
        let rows = self
            .db
            .fetch_all(
                "SELECT viewkey FROM videos WHERE status IN ('downloaded', 'uploaded')",
                (),
            )
            .await?;
        Ok(rows
            .into_iter()
            .map(|row| row_str(&row, "viewkey"))
            .filter(|key| !key.is_empty())
            .collect())
    }

    /// Return `(viewkey, remote_path)` for every ledger row that has been
    /// uploaded somewhere. Used to detect remote filename collisions before an
    /// upload can overwrite another video's file.
    pub async fn list_video_remote_paths(&self) -> anyhow::Result<Vec<(String, String)>> {
        let rows = self
            .db
            .fetch_all(
                "SELECT viewkey, remote_path FROM videos WHERE remote_path != ''",
                (),
            )
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| {
                let viewkey = row_str(&row, "viewkey");
                let remote_path = row_str(&row, "remote_path");
                if viewkey.is_empty() || remote_path.is_empty() {
                    None
                } else {
                    Some((viewkey, remote_path))
                }
            })
            .collect())
    }

    pub async fn list_pending_upload_videos(
        &self,
        limit: i64,
        after: Option<(&str, &str)>,
    ) -> anyhow::Result<Vec<Map<String, Value>>> {
        let mut sql = String::from(
            "
            SELECT viewkey, site, title, uploader, target_type, quality, local_path,
                   file_size, video_page_url, downloaded_at, published_at, duration_seconds,
                   COALESCE(downloaded_at, created_at) AS queued_at
            FROM videos
            WHERE status = 'downloaded'
              AND upload_requested = 1
              AND local_path != ''
            ",
        );
        let mut params: Vec<SqlValue> = Vec::new();
        if let Some((queued_at, viewkey)) = after {
            sql.push_str(" AND (COALESCE(downloaded_at, created_at), viewkey) > (?, ?)");
            params.push(SqlValue::Text(queued_at.to_owned()));
            params.push(SqlValue::Text(viewkey.to_owned()));
        }
        sql.push_str(" ORDER BY COALESCE(downloaded_at, created_at), viewkey");
        if limit > 0 {
            sql.push_str(" LIMIT ?");
            params.push(SqlValue::Integer(limit));
        }
        self.db.fetch_all(&sql, params).await
    }

    pub async fn get_video(&self, viewkey: &str) -> anyhow::Result<Option<Map<String, Value>>> {
        self.db
            .fetch_one("SELECT * FROM videos WHERE viewkey = ?", (viewkey,))
            .await
    }

    pub async fn get_videos_by_viewkeys<I, S>(
        &self,
        viewkeys: I,
    ) -> anyhow::Result<Vec<Map<String, Value>>>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut seen = HashSet::new();
        let mut unique: Vec<String> = Vec::new();
        for value in viewkeys {
            let key = value.as_ref().trim().to_owned();
            if !key.is_empty() && seen.insert(key.clone()) {
                unique.push(key);
            }
        }
        if unique.is_empty() {
            return Ok(Vec::new());
        }
        let mut rows = Vec::new();
        for chunk in unique.chunks(400) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let sql = format!("SELECT * FROM videos WHERE viewkey IN ({placeholders})");
            rows.extend(self.db.fetch_all(&sql, chunk.to_vec()).await?);
        }
        Ok(rows)
    }

    pub(crate) async fn clear_missing_upload_paths(
        &self,
        paths: &[(String, String)],
    ) -> anyhow::Result<usize> {
        let paths = paths.to_vec();
        self.db
            .with_write_tx(move |conn| {
                let mut count = 0;
                for (key, path) in paths {
                    count += execute_sql(
                        conn,
                        "UPDATE videos SET upload_requested=0, local_path=''
                         WHERE status='downloaded' AND upload_requested=1
                           AND viewkey=? AND local_path=?",
                        (key, path),
                    )?
                    .0;
                }
                Ok(count)
            })
            .await
    }

    pub async fn clear_missing_pending_uploads(
        &self,
        viewkeys: &[String],
    ) -> anyhow::Result<usize> {
        let mut seen = HashSet::new();
        let mut unique: Vec<String> = Vec::new();
        for value in viewkeys {
            let key = value.trim().to_owned();
            if !key.is_empty() && seen.insert(key.clone()) {
                unique.push(key);
            }
        }
        if unique.is_empty() {
            return Ok(0);
        }
        let placeholders = vec!["?"; unique.len()].join(",");
        let sql = format!(
            "
            UPDATE videos
            SET upload_requested = 0, local_path = ''
            WHERE status = 'downloaded' AND viewkey IN ({placeholders})
            "
        );
        self.db
            .execute_with_options(&sql, unique.clone(), Some(false), false)
            .await?;
        Ok(unique.len())
    }

    pub async fn count_baseline_metadata_candidates(
        &self,
        site: &str,
        resume_job_id: Option<i64>,
    ) -> anyhow::Result<i64> {
        let site_filter = if site.trim().is_empty() {
            String::new()
        } else {
            normalize_site(site)
        };
        let mut where_site = String::new();
        let mut params: Vec<SqlValue> = Vec::new();
        if !site_filter.is_empty() {
            where_site.push_str(" AND LOWER(COALESCE(site, 'pornhub')) = ?");
            params.push(SqlValue::Text(site_filter));
        }
        if let Some(job_id) = resume_job_id {
            where_site.push_str(
                " AND NOT EXISTS (
                    SELECT 1 FROM job_items WHERE job_id=? AND viewkey=videos.viewkey AND status IN ('done','skipped')
                )",
            );
            params.push(SqlValue::Integer(job_id));
        }
        let row = self
            .db
            .fetch_one(
                &format!(
                    "SELECT COUNT(*) AS cnt FROM videos WHERE {BASELINE_METADATA_FILTER} {where_site}"
                ),
                params,
            )
            .await?;
        Ok(row.map(|row| json_i64_field(&row, "cnt")).unwrap_or(0))
    }

    pub async fn list_baseline_metadata_candidates(
        &self,
        query: &BaselineCandidateQuery,
    ) -> anyhow::Result<Vec<Map<String, Value>>> {
        let site_filter = if query.site.trim().is_empty() {
            String::new()
        } else {
            normalize_site(&query.site)
        };
        let where_site = if site_filter.is_empty() {
            String::new()
        } else {
            " AND LOWER(COALESCE(site, 'pornhub')) = ?".to_owned()
        };
        let mut params: Vec<SqlValue> = Vec::new();
        let mut columns = if query.site_only {
            "site".to_owned()
        } else {
            "viewkey, site, title, uploader, target_type, quality, file_size, video_page_url, created_at"
                .to_owned()
        };
        if let Some(job_id) = query.resume_job_id
            && query.existing_only == Some(true)
        {
            columns.push_str(
                ", (SELECT id FROM job_items WHERE job_id=? AND viewkey=videos.viewkey \
                 AND status='pending' LIMIT 1) AS item_id",
            );
            params.push(SqlValue::Integer(job_id));
        }
        let mut sql =
            format!("SELECT {columns} FROM videos WHERE {BASELINE_METADATA_FILTER} {where_site}");
        if !site_filter.is_empty() {
            params.push(SqlValue::Text(site_filter));
        }
        if let Some((created_at, viewkey)) = &query.after {
            sql.push_str(" AND (created_at, viewkey) > (?, ?)");
            params.push(SqlValue::Text(created_at.clone()));
            params.push(SqlValue::Text(viewkey.clone()));
        }
        let mut order = "created_at ASC, viewkey ASC".to_owned();
        if let Some(job_id) = query.resume_job_id {
            match query.existing_only {
                Some(true) => {
                    sql.push_str(" AND item_id IS NOT NULL");
                }
                Some(false) => {
                    sql.push_str(
                        " AND NOT EXISTS (SELECT 1 FROM job_items WHERE job_id=? AND viewkey=videos.viewkey)",
                    );
                    params.push(SqlValue::Integer(job_id));
                }
                None => {
                    sql.push_str(
                        " AND NOT EXISTS (
                            SELECT 1 FROM job_items WHERE job_id=? AND viewkey=videos.viewkey AND status IN ('done','skipped')
                        )",
                    );
                    order = format!(
                        "EXISTS (SELECT 1 FROM job_items WHERE job_id=? AND viewkey=videos.viewkey) DESC, {order}"
                    );
                    params.push(SqlValue::Integer(job_id));
                    if !query.site_only || query.limit > 0 {
                        params.push(SqlValue::Integer(job_id));
                    }
                }
            }
        }
        if !query.site_only || query.limit > 0 {
            sql.push_str(" ORDER BY ");
            sql.push_str(&order);
        }
        if query.limit > 0 {
            if let Some(job_id) = query.resume_job_id
                && query.existing_only.is_none()
            {
                sql.push_str(
                    " LIMIT MAX(0, ? - (SELECT COUNT(*) FROM job_items WHERE job_id = ? AND status IN ('done', 'skipped')))",
                );
                params.push(SqlValue::Integer(query.limit));
                params.push(SqlValue::Integer(job_id));
            } else {
                sql.push_str(" LIMIT ?");
                params.push(SqlValue::Integer(query.limit));
            }
        }
        if query.site_only {
            sql = format!("SELECT DISTINCT site FROM ({sql})");
        }
        self.db.fetch_all(&sql, params).await
    }

    pub async fn update_video_metadata(
        &self,
        viewkey: &str,
        patch: &VideoMetadataUpdate,
    ) -> anyhow::Result<bool> {
        let mut sets: Vec<&str> = Vec::new();
        let mut params: Vec<SqlValue> = Vec::new();
        if !patch.quality.trim().is_empty() {
            sets.push("quality = ?");
            params.push(SqlValue::Text(patch.quality.trim().to_owned()));
        }
        if patch.file_size > 0 {
            sets.push("file_size = ?");
            params.push(SqlValue::Integer(patch.file_size));
        }
        if !patch.published_at.trim().is_empty() {
            sets.push("published_at = ?");
            params.push(SqlValue::Text(patch.published_at.trim().to_owned()));
        }
        if patch.duration_seconds > 0 {
            sets.push("duration_seconds = ?");
            params.push(SqlValue::Integer(patch.duration_seconds));
        }
        if sets.is_empty() {
            return Ok(false);
        }
        params.push(SqlValue::Text(viewkey.to_owned()));
        self.db
            .execute(
                &format!("UPDATE videos SET {} WHERE viewkey = ?", sets.join(", ")),
                params,
            )
            .await?;
        Ok(true)
    }

    pub async fn apply_baseline_metadata_batch(
        &self,
        updates: &[BaselineMetadataUpdate],
    ) -> anyhow::Result<()> {
        if updates.is_empty() {
            return Ok(());
        }
        let now = utc_now_iso();
        let mut videos: Vec<SqlParams> = Vec::new();
        let mut items: Vec<SqlParams> = Vec::new();
        for update in updates {
            let quality_clean = update
                .quality
                .as_ref()
                .filter(|value| !value.is_empty())
                .cloned();
            let size_clean = update.file_size.filter(|value| *value != 0);
            let published_clean = update
                .published_at
                .as_ref()
                .filter(|value| !value.is_empty())
                .cloned();
            let duration_clean = update.duration_seconds.filter(|value| *value != 0);
            let unavailable = if update.mark_unavailable {
                Some(1_i64)
            } else if update.status == "done" {
                Some(0_i64)
            } else {
                None
            };
            if quality_clean.is_some()
                || size_clean.is_some()
                || published_clean.is_some()
                || duration_clean.is_some()
                || unavailable.is_some()
            {
                videos.push(SqlParams::new(vec![
                    quality_clean.map(SqlValue::Text).unwrap_or(SqlValue::Null),
                    size_clean.map(SqlValue::Integer).unwrap_or(SqlValue::Null),
                    published_clean
                        .map(SqlValue::Text)
                        .unwrap_or(SqlValue::Null),
                    duration_clean
                        .map(SqlValue::Integer)
                        .unwrap_or(SqlValue::Null),
                    unavailable.map(SqlValue::Integer).unwrap_or(SqlValue::Null),
                    SqlValue::Text(update.viewkey.clone()),
                ]));
            }
            items.push(SqlParams::new(vec![
                SqlValue::Text(update.status.clone()),
                update
                    .quality
                    .clone()
                    .map(SqlValue::Text)
                    .unwrap_or(SqlValue::Null),
                update
                    .file_size
                    .map(SqlValue::Integer)
                    .unwrap_or(SqlValue::Null),
                SqlValue::Text(self.redact_diagnostic(&update.error_message)),
                SqlValue::Text(now.clone()),
                SqlValue::Integer(update.item_id),
                SqlValue::Text(update.viewkey.clone()),
            ]));
        }
        let touches_meta = !videos.is_empty();
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<()> {
                    if !videos.is_empty() {
                        executemany_sql(
                            conn,
                            "UPDATE videos SET quality=COALESCE(?, quality), file_size=COALESCE(?, file_size),
                                   published_at=COALESCE(?, published_at), duration_seconds=COALESCE(?, duration_seconds),
                                   metadata_unavailable=COALESCE(?, metadata_unavailable)
                               WHERE viewkey=? AND status='baseline'",
                            &videos,
                        )?;
                    }
                    executemany_sql(
                        conn,
                        "UPDATE job_items SET status=?, quality=COALESCE(?, quality), bytes_total=COALESCE(?, bytes_total),
                               error_message=?, updated_at=?, revision=revision+1 WHERE id=? AND viewkey=?",
                        &items,
                    )?;
                    Ok(())
                },
                touches_meta,
                false,
            )
            .await
    }

    async fn warn_video_site_conflicts(&self, rows: &[(String, String)]) {
        for chunk in rows.chunks(400) {
            let keys: Vec<String> = chunk.iter().map(|(key, _)| key.clone()).collect();
            let placeholders = vec!["?"; keys.len()].join(",");
            let sql = format!("SELECT viewkey, site FROM videos WHERE viewkey IN ({placeholders})");
            let current = match self.db.fetch_all(&sql, keys).await {
                Ok(rows) => rows,
                Err(_) => return,
            };
            let mut sites: HashMap<String, String> = HashMap::new();
            for row in current {
                sites.insert(row_str(&row, "viewkey"), row_str(&row, "site"));
            }
            for (key, site) in chunk {
                if let Some(existing) = sites.get(key)
                    && existing != site
                {
                    tracing::warn!(
                        "视频标识跨站冲突，保留原记录 {} ({})，跳过 {}",
                        key,
                        existing,
                        site
                    );
                }
            }
        }
    }

    pub(crate) async fn record_download(
        &self,
        item_id: i64,
        spec: &VideoUpsert,
        patch: &Map<String, Value>,
        reused: bool,
    ) -> anyhow::Result<Map<String, Value>> {
        let (params, key, _) = build_upsert_video_params(&spec.viewkey, spec, &utc_now_iso());
        let (sql, fields) = self.job_item_update(item_id, patch);
        let size = spec.file_size;
        self.db
            .with_write_tx(move |conn| {
                if key.is_empty() {
                    return Err(anyhow!("视频标识为空"));
                }
                if reused
                    && query_opt(
                        conn,
                        "SELECT 1 FROM videos WHERE viewkey=? AND file_size>0 AND file_size<>?",
                        (key.clone(), size),
                    )?
                    .is_some()
                {
                    return Err(anyhow!("本地文件大小与账本不符"));
                }
                if execute_sql(conn, UPSERT_VIDEO_SQL, params)?.0 != 1 {
                    return Err(anyhow!("视频账本写入冲突"));
                }
                let item =
                    query_opt(conn, &sql, fields)?.ok_or_else(|| anyhow!("下载条目不存在"))?;
                if json_str_field(&item, "viewkey") != key {
                    return Err(anyhow!("下载条目标识已变化"));
                }
                Ok(item)
            })
            .await
    }

    pub async fn upsert_video(&self, viewkey: &str, spec: &VideoUpsert) -> anyhow::Result<()> {
        if viewkey.is_empty() {
            return Ok(());
        }
        let now = utc_now_iso();
        let (params, key, site) = build_upsert_video_params(viewkey, spec, &now);
        let changed = self
            .db
            .execute_with_options(UPSERT_VIDEO_SQL, params, None, true)
            .await?;
        if changed == 0 {
            self.warn_video_site_conflicts(&[(key, site)]).await;
        }
        Ok(())
    }

    /// One page is atomic. An unchanged row on the same site is already persisted.
    pub(crate) async fn save_baseline_page(
        &self,
        records: Vec<VideoUpsert>,
    ) -> anyhow::Result<usize> {
        self.db
            .with_write_tx(move |conn| {
                let now = utc_now_iso();
                let mut saved = 0;
                for record in records {
                    let key = record.viewkey.trim();
                    if key.is_empty() {
                        return Err(anyhow!("基线视频标识为空"));
                    }
                    let (params, _, site) = build_upsert_video_params(key, &record, &now);
                    let (changed, _) = execute_sql(conn, UPSERT_VIDEO_SQL, params)?;
                    if changed == 0
                        && query_opt(
                            conn,
                            "SELECT 1 FROM videos WHERE viewkey=? AND site=?",
                            (key, site),
                        )?
                        .is_none()
                    {
                        return Err(anyhow!("基线视频未保存: {key}"));
                    }
                    saved += 1;
                }
                Ok(saved)
            })
            .await
    }

    pub async fn upsert_videos_batch(&self, records: &[VideoUpsert]) -> anyhow::Result<usize> {
        self.upsert_videos_batch_chunked(records, 200).await
    }

    pub async fn upsert_videos_batch_chunked(
        &self,
        records: &[VideoUpsert],
        chunk_size: usize,
    ) -> anyhow::Result<usize> {
        if records.is_empty() {
            return Ok(0);
        }
        let now = utc_now_iso();
        let mut param_rows: Vec<(String, String, SqlParams)> = Vec::new();
        for record in records {
            let vk = record.viewkey.trim();
            if vk.is_empty() {
                continue;
            }
            let (params, key, site) = build_upsert_video_params(vk, record, &now);
            param_rows.push((key, site, params));
        }
        if param_rows.is_empty() {
            return Ok(0);
        }
        let step = chunk_size.max(1);
        let total = param_rows.len();
        for chunk in param_rows.chunks(step) {
            let batch: Vec<SqlParams> = chunk.iter().map(|(_, _, params)| params.clone()).collect();
            let changed = self.db.executemany(UPSERT_VIDEO_SQL, batch).await?;
            if changed < chunk.len() as i64 {
                let info: Vec<(String, String)> = chunk
                    .iter()
                    .map(|(key, site, _)| (key.clone(), site.clone()))
                    .collect();
                self.warn_video_site_conflicts(&info).await;
            }
        }
        Ok(total)
    }

    pub async fn upsert_videos_batch_json(&self, records: &[Value]) -> anyhow::Result<usize> {
        let specs: Vec<VideoUpsert> = records
            .iter()
            .filter_map(VideoUpsert::from_json_value)
            .collect();
        self.upsert_videos_batch(&specs).await
    }

    pub async fn upsert_baseline_videos(&self, records: &[VideoUpsert]) -> anyhow::Result<usize> {
        self.upsert_videos_batch(records).await
    }

    pub async fn update_videos_uploader_display_name(
        &self,
        site: &str,
        uploader: &str,
        display_name: &str,
    ) -> anyhow::Result<()> {
        let clean_u = uploader.trim();
        let clean_name = display_name.trim();
        if clean_u.is_empty() || clean_name.is_empty() {
            return Ok(());
        }
        self.db
            .execute(
                "
                UPDATE videos
                SET uploader_display_name = ?
                WHERE LOWER(site) = ? AND LOWER(uploader) = LOWER(?) AND uploader_display_name = ''
                ",
                (clean_name, normalize_site(site), clean_u),
            )
            .await?;
        Ok(())
    }

    pub async fn mark_video_uploaded(
        &self,
        viewkey: &str,
        remote_path: &str,
    ) -> anyhow::Result<()> {
        if viewkey.is_empty() {
            return Ok(());
        }
        let now = utc_now_iso();
        let existing = self.get_video(viewkey).await?;
        let site = existing
            .as_ref()
            .map(|row| json_str_field(row, "site"))
            .unwrap_or_default();
        let spec = VideoUpsert {
            site,
            status: "uploaded".to_owned(),
            remote_path: remote_path.to_owned(),
            uploaded_at: Some(now),
            force_status: true,
            ..VideoUpsert::default()
        };
        self.upsert_video(viewkey, &spec).await
    }

    /// Force a video into the downloaded state, defaulting `downloaded_at`.
    pub async fn mark_video_downloaded(
        &self,
        viewkey: &str,
        spec: &VideoUpsert,
    ) -> anyhow::Result<()> {
        let mut updated = spec.clone();
        updated.status = "downloaded".to_owned();
        if updated.downloaded_at.is_none() {
            updated.downloaded_at = Some(utc_now_iso());
        }
        self.upsert_video(viewkey, &updated).await
    }

    pub async fn mark_video_metadata_unavailable(&self, viewkey: &str) -> anyhow::Result<()> {
        self.db
            .execute(
                "UPDATE videos SET metadata_unavailable = 1 WHERE viewkey = ?",
                (viewkey,),
            )
            .await?;
        Ok(())
    }

    pub async fn record_verified_upload(
        &self,
        viewkey: &str,
        local_path: &str,
        remote_path: &str,
        item_id: Option<i64>,
    ) -> anyhow::Result<bool> {
        self.record_verified_upload_checked(viewkey, local_path, remote_path, item_id, None)
            .await
    }

    pub(crate) async fn record_verified_upload_checked(
        &self,
        viewkey: &str,
        local_path: &str,
        remote_path: &str,
        item_id: Option<i64>,
        expected_size: Option<i64>,
    ) -> anyhow::Result<bool> {
        let viewkey = viewkey.to_owned();
        let local_path = local_path.to_owned();
        let remote_path = remote_path.to_owned();
        self.db
            .with_write_tx(move |conn| -> anyhow::Result<bool> {
                let now = utc_now_iso();
                let (rowcount, _) = execute_sql(
                    conn,
                    "
                    UPDATE videos SET status='uploaded', remote_path=?, uploaded_at=?, upload_requested=0
                    WHERE viewkey=? AND local_path=?
                      AND (? IS NULL OR file_size=?)
                      AND NOT EXISTS (
                        SELECT 1 FROM job_items i WHERE i.id=?
                          AND i.bytes_total>0 AND videos.file_size>0
                          AND i.bytes_total<>videos.file_size
                      )
                    ",
                    (
                        remote_path,
                        now,
                        viewkey.clone(),
                        local_path.clone(),
                        expected_size,
                        expected_size,
                        item_id,
                    ),
                )?;
                if rowcount == 0 {
                    return Ok(false);
                }
                if let Some(item_id) = item_id {
                    let now = utc_now_iso();
                    let (item_rowcount, _) = execute_sql(
                        conn,
                        "
                        UPDATE job_items SET status='done', local_path=?, upload_requested=0, error_message='', updated_at=?
                        WHERE id=? AND job_items.viewkey=? AND status='uploading'
                        ",
                        (local_path, now, item_id, viewkey.clone()),
                    )?;
                    if item_rowcount == 0 {
                        return Err(anyhow!("上传条目状态已变更"));
                    }
                }
                Ok(true)
            })
            .await
    }

    pub async fn clear_uploaded_local_path(
        &self,
        viewkey: &str,
        local_path: &str,
    ) -> anyhow::Result<()> {
        self.db
            .execute_with_options(
                "UPDATE videos SET local_path='' WHERE viewkey=? AND local_path=? AND status='uploaded'",
                (viewkey, local_path),
                Some(false),
                false,
            )
            .await?;
        Ok(())
    }

    pub async fn delete_video(&self, viewkey: &str) -> anyhow::Result<bool> {
        Ok(!self.delete_videos(&[viewkey]).await?.is_empty())
    }

    pub async fn delete_videos<S: AsRef<str>>(
        &self,
        viewkeys: &[S],
    ) -> anyhow::Result<Vec<String>> {
        let mut seen = HashSet::new();
        let mut unique: Vec<String> = Vec::new();
        for key in viewkeys {
            let key = key.as_ref().trim().to_owned();
            if !key.is_empty() && seen.insert(key.clone()) {
                unique.push(key);
            }
        }
        if unique.is_empty() {
            return Ok(Vec::new());
        }
        let unique_for_tx = unique.clone();
        let deleted: HashSet<String> = self
            .db
            .with_write_tx(move |conn| -> anyhow::Result<HashSet<String>> {
                let mut deleted = HashSet::new();
                for chunk in unique_for_tx.chunks(400) {
                    let placeholders = vec!["?"; chunk.len()].join(",");
                    let sql = format!(
                        "DELETE FROM videos WHERE viewkey IN ({placeholders}) RETURNING viewkey"
                    );
                    let rows = query_all(conn, &sql, chunk.to_vec())?;
                    for row in rows {
                        deleted.insert(row_str(&row, "viewkey"));
                    }
                }
                Ok(deleted)
            })
            .await?;
        Ok(unique
            .into_iter()
            .filter(|key| deleted.contains(key))
            .collect())
    }

    pub async fn video_cleanup_blocked(
        &self,
        viewkeys: &[String],
        include_ledger: bool,
    ) -> anyhow::Result<HashSet<String>> {
        let keys = viewkeys.to_vec();
        self.db
            .with_read(move |conn| video_cleanup_blocked_rows(conn, &keys, include_ledger))
            .await
    }

    pub async fn query_videos(
        &self,
        query: &VideoQuery,
    ) -> anyhow::Result<(Vec<Map<String, Value>>, i64)> {
        let query = query.clone();
        let snapshot_version = self.db.video_meta_version();
        let cached_display: Option<HashMap<(String, String), String>> = {
            let guard = self
                .display_map_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard
                .as_ref()
                .filter(|(version, _)| *version == snapshot_version)
                .map(|(_, mapping)| mapping.clone())
        };
        let (rows, total, built_display) = self
            .db
            .with_history_read(move |conn| Self::page_in(conn, &query, cached_display.as_ref()))
            .await?;
        if let Some(display) = built_display
            && snapshot_version == self.db.video_meta_version()
        {
            let mut guard = self
                .display_map_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *guard = Some((snapshot_version, display));
        }
        Ok((rows, total))
    }

    /// Keep the entire response on one SQLite snapshot, including target names.
    pub(crate) async fn history_page(
        &self,
        mut query: VideoQuery,
        include_meta: bool,
    ) -> anyhow::Result<HistoryPage> {
        self.db
            .with_history_read(move |conn| {
                let site = if query.site.trim().is_empty() {
                    String::new()
                } else {
                    normalize_site(&query.site)
                };
                let mut stats = None;
                let mut facets = None;
                let mut display = None;
                query.known_total = None;
                if include_meta {
                    let counts = Self::stats_in(conn, &site)?;
                    if query.search.trim().is_empty()
                        && query.uploader.trim().is_empty()
                        && query.status.trim().is_empty()
                        && query.quality.trim().is_empty()
                        && query.time_range.trim().is_empty()
                    {
                        query.known_total = counts.get("total").and_then(Value::as_i64);
                    }
                    let names = build_display_map(query_all(conn, DISPLAY_MAP_SQL, ())?);
                    facets = Some(Self::facets_in(conn, &site, &names)?);
                    display = Some(names);
                    stats = Some(counts);
                }
                let (items, total, _) = Self::page_in(conn, &query, display.as_ref())?;
                Ok(HistoryPage {
                    items,
                    total,
                    facets,
                    stats,
                })
            })
            .await
    }

    fn page_in(
        conn: &Connection,
        query: &VideoQuery,
        cached: Option<&DisplayMap>,
    ) -> anyhow::Result<HistoryQueryResult> {
        let mut clauses: Vec<String> = Vec::new();
        let mut params: Vec<SqlValue> = Vec::new();
        let site_filter = if query.site.trim().is_empty() {
            String::new()
        } else {
            normalize_site(&query.site)
        };
        let search_clean = query.search.trim().to_owned();
        let uploader_clean = query.uploader.trim().to_owned();
        let uploader_lower = uploader_clean.to_lowercase();
        let mut site_folded_into_uploader = false;
        if !uploader_clean.is_empty() {
            if uploader_lower == "my_liked" {
                if !site_filter.is_empty() {
                    clauses.push(
                        "v.rowid IN (SELECT rowid FROM videos WHERE site = ? AND LOWER(uploader) = 'my_liked' UNION SELECT rowid FROM videos WHERE LOWER(target_type) = 'liked' AND site = ?)".to_owned(),
                    );
                    params.push(SqlValue::Text(site_filter.clone()));
                    params.push(SqlValue::Text(site_filter.clone()));
                    site_folded_into_uploader = true;
                } else {
                    clauses.push(
                        "v.rowid IN (SELECT rowid FROM videos WHERE LOWER(uploader) = 'my_liked' UNION SELECT rowid FROM videos WHERE LOWER(target_type) = 'liked')".to_owned(),
                    );
                }
            } else if uploader_lower == "my_favorites" {
                if site_filter == "xhamster" {
                    clauses.push(
                        "v.rowid IN (SELECT rowid FROM videos WHERE site = 'xhamster' AND LOWER(uploader) = 'my_favorites' UNION SELECT rowid FROM videos WHERE LOWER(target_type) = 'favorites' AND site = 'xhamster')".to_owned(),
                    );
                    site_folded_into_uploader = true;
                } else if !site_filter.is_empty() {
                    clauses.push("v.site = ?".to_owned());
                    params.push(SqlValue::Text(site_filter.clone()));
                    clauses.push("LOWER(v.uploader) = 'my_favorites'".to_owned());
                    site_folded_into_uploader = true;
                } else {
                    clauses.push(
                        "v.rowid IN (SELECT rowid FROM videos WHERE LOWER(uploader) = 'my_favorites' UNION SELECT rowid FROM videos WHERE LOWER(target_type) = 'favorites' AND site = 'xhamster')".to_owned(),
                    );
                }
            } else {
                if !site_filter.is_empty() {
                    clauses.push("v.site = ?".to_owned());
                    params.push(SqlValue::Text(site_filter.clone()));
                    site_folded_into_uploader = true;
                }
                clauses.push("LOWER(v.uploader) = LOWER(?)".to_owned());
                params.push(SqlValue::Text(uploader_clean.clone()));
            }
        }
        if !site_filter.is_empty() && !site_folded_into_uploader {
            clauses.push("v.site = ?".to_owned());
            params.push(SqlValue::Text(site_filter.clone()));
        }
        if !query.status.trim().is_empty() {
            clauses.push("v.status = ?".to_owned());
            params.push(SqlValue::Text(query.status.trim().to_owned()));
        }
        if !query.quality.trim().is_empty() {
            clauses.push("v.quality = ?".to_owned());
            params.push(SqlValue::Text(query.quality.trim().to_owned()));
        }
        let norm_time_range = query.time_range.trim().to_lowercase();
        if norm_time_range == "published_7d" {
            clauses.push("v.published_at != '' AND v.published_at >= ?".to_owned());
            params.push(SqlValue::Text(local_date_days_ago(7)));
        } else if norm_time_range == "published_30d" {
            clauses.push("v.published_at != '' AND v.published_at >= ?".to_owned());
            params.push(SqlValue::Text(local_date_days_ago(30)));
        } else if norm_time_range == "activity_7d" {
            clauses.push(
                "v.status IN ('uploaded', 'downloaded') AND COALESCE(v.downloaded_at, v.uploaded_at, v.created_at) >= ?".to_owned(),
            );
            params.push(SqlValue::Text(iso_today_utc_start_for_activity_cutoff()));
        }
        let order_sql = if query.sort_by.trim().to_lowercase() == "published" {
            "v.published_at DESC, COALESCE(v.downloaded_at, v.uploaded_at, v.created_at) DESC, v.viewkey DESC"
        } else {
            "COALESCE(v.downloaded_at, v.uploaded_at, v.created_at) DESC, v.viewkey DESC"
        };
        let query_page = if query.clamp_page
            && let Some(known_total) = query.known_total
        {
            super::video_page_for_total(query.page, query.page_size, known_total)
        } else {
            query.page
        };
        let raw_offset = (i128::from(query_page) - 1) * i128::from(query.page_size);
        let offset = raw_offset.clamp(0, i128::from(i64::MAX)) as i64;
        if !search_clean.is_empty() {
            let like = format!("%{search_clean}%");
            let (target_sql, target_params): (String, Vec<SqlValue>) = if site_filter.is_empty() {
                (
                    "SELECT DISTINCT site, LOWER(TRIM(username)) AS uname FROM targets WHERE display_name LIKE ?".to_owned(),
                    vec![SqlValue::Text(like.clone())],
                )
            } else {
                (
                    "SELECT DISTINCT site, LOWER(TRIM(username)) AS uname FROM targets WHERE display_name LIKE ? AND site = ?".to_owned(),
                    vec![
                        SqlValue::Text(like.clone()),
                        SqlValue::Text(site_filter.clone()),
                    ],
                )
            };
            let target_rows = query_all(conn, &target_sql, target_params)?;
            let mut matched_by_site: Vec<(String, Vec<String>)> = Vec::new();
            for row in target_rows {
                let uname = json_str_field(&row, "uname").trim().to_owned();
                if uname.is_empty() {
                    continue;
                }
                let site_key = normalize_site(&json_str_field(&row, "site"));
                if let Some((_, names)) = matched_by_site
                    .iter_mut()
                    .find(|(site, _)| *site == site_key)
                {
                    if !names.contains(&uname) {
                        names.push(uname);
                    }
                } else {
                    matched_by_site.push((site_key, vec![uname]));
                }
            }
            let mut search_parts = vec![
                "v.title LIKE ?".to_owned(),
                "v.viewkey LIKE ?".to_owned(),
                "v.uploader LIKE ?".to_owned(),
                "v.uploader_display_name LIKE ?".to_owned(),
            ];
            let mut search_params: Vec<SqlValue> = vec![
                SqlValue::Text(like.clone()),
                SqlValue::Text(like.clone()),
                SqlValue::Text(like.clone()),
                SqlValue::Text(like.clone()),
            ];
            for (matched_site, unames) in matched_by_site {
                let placeholders = vec!["?"; unames.len()].join(",");
                if !site_filter.is_empty() {
                    search_parts.push(format!("LOWER(TRIM(v.uploader)) IN ({placeholders})"));
                    search_params.extend(unames.into_iter().map(SqlValue::Text));
                } else {
                    search_parts.push(format!(
                        "(v.site = ? AND LOWER(TRIM(v.uploader)) IN ({placeholders}))"
                    ));
                    search_params.push(SqlValue::Text(matched_site));
                    search_params.extend(unames.into_iter().map(SqlValue::Text));
                }
            }
            clauses.push(format!("({})", search_parts.join(" OR ")));
            params.extend(search_params);
        }
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", clauses.join(" AND "))
        };
        let page_sql =
            format!("SELECT v.* FROM videos v {where_sql} ORDER BY {order_sql} LIMIT ? OFFSET ?");
        let mut page_params = params.clone();
        page_params.push(SqlValue::Integer(query.page_size));
        page_params.push(SqlValue::Integer(offset));
        let mut rows = query_all(conn, &page_sql, page_params)?;
        let total = if let Some(known) = query.known_total {
            known
        } else if (rows.len() as i64) < query.page_size && (offset == 0 || !rows.is_empty()) {
            offset + rows.len() as i64
        } else {
            let count_row = query_opt(
                conn,
                &format!("SELECT COUNT(*) AS cnt FROM videos v {where_sql}"),
                params.clone(),
            )?;
            count_row
                .map(|row| json_i64_field(&row, "cnt"))
                .unwrap_or(0)
        };
        if query.clamp_page {
            let last_page = super::video_page_for_total(query_page, query.page_size, total);
            if last_page != query_page {
                let raw_last_offset = (i128::from(last_page) - 1) * i128::from(query.page_size);
                let last_offset = raw_last_offset.clamp(0, i128::from(i64::MAX)) as i64;
                let mut last_params = params.clone();
                last_params.push(SqlValue::Integer(query.page_size));
                last_params.push(SqlValue::Integer(last_offset));
                rows = query_all(conn, &page_sql, last_params)?;
            }
        }
        if rows.is_empty() {
            return Ok((rows, total, None));
        }
        let mut built = None;
        let display_map: &DisplayMap = match cached {
            Some(names) => names,
            None => built.insert(build_display_map(query_all(conn, DISPLAY_MAP_SQL, ())?)),
        };
        for row in &mut rows {
            let s_low = normalize_site(&json_str_field(row, "site"));
            row.insert("site".to_owned(), Value::String(s_low.clone()));
            let uname = json_str_field(row, "uploader").trim().to_lowercase();
            let t_low = json_str_field(row, "target_type").trim().to_lowercase();
            let stored_dn = json_str_field(row, "uploader_display_name")
                .trim()
                .to_owned();
            let target_display_name = if uname.is_empty() {
                String::new()
            } else {
                display_map
                    .get(&(s_low.clone(), uname.clone()))
                    .cloned()
                    .unwrap_or_default()
            };
            let display_name = if uname == "my_liked" || (uname.is_empty() && t_low == "liked") {
                "Liked Videos".to_owned()
            } else if s_low == "xhamster"
                && (uname == "my_favorites" || (uname.is_empty() && t_low == "favorites"))
            {
                "xHamster Favorites".to_owned()
            } else if !target_display_name.is_empty() {
                target_display_name
            } else {
                stored_dn
            };
            row.insert(
                "uploader_display_name".to_owned(),
                Value::String(display_name),
            );
        }
        Ok((rows, total, built))
    }

    fn facets_in(
        conn: &Connection,
        site_filter: &str,
        display_map: &DisplayMap,
    ) -> anyhow::Result<Map<String, Value>> {
        let where_site = if site_filter.is_empty() {
            ""
        } else {
            " AND site = ?"
        };
        let site_params: Vec<SqlValue> = if site_filter.is_empty() {
            Vec::new()
        } else {
            vec![SqlValue::Text(site_filter.to_owned())]
        };
        let uploader_rows = query_all(
            conn,
            &format!(
                "
                SELECT COALESCE(MIN(CASE WHEN uploader != LOWER(uploader) THEN uploader END), MIN(uploader)) AS uploader,
                       site,
                       MAX(CASE WHEN uploader_display_name != '' THEN uploader_display_name ELSE '' END) AS video_display_name
                FROM videos
                WHERE uploader != ''{where_site}
                GROUP BY site, LOWER(uploader)
                ORDER BY LOWER(uploader) ASC
                "
            ),
            site_params.clone(),
        )?;
        let has_liked_row = query_opt(
            conn,
            &format!(
                "SELECT 1 AS hit FROM videos WHERE LOWER(target_type) = 'liked'{where_site} LIMIT 1"
            ),
            site_params.clone(),
        )?;
        let quality_rows = query_all(
            conn,
            &format!(
                "
                SELECT DISTINCT quality FROM videos
                WHERE quality != ''{where_site}
                ORDER BY CAST(REPLACE(REPLACE(LOWER(quality), 'p', ''), 'k', '') AS INTEGER) DESC,
                         quality DESC
                "
            ),
            site_params.clone(),
        )?;
        let site_rows = query_all(
            conn,
            "SELECT DISTINCT site FROM videos WHERE site != '' ORDER BY site ASC",
            (),
        )?;
        let mut video_display_map: HashMap<(String, String), String> = HashMap::new();
        let mut uploaders: Vec<String> = Vec::new();
        let mut seen_up: HashMap<String, usize> = HashMap::new();
        let mut uploader_sites: HashMap<String, String> = HashMap::new();
        for row in uploader_rows {
            let u = json_str_field(&row, "uploader").trim().to_owned();
            if u.is_empty() {
                continue;
            }
            let low = u.to_lowercase();
            let s_low = normalize_site(&json_str_field(&row, "site"));
            let vdn = json_str_field(&row, "video_display_name").trim().to_owned();
            if !vdn.is_empty() && !video_display_map.contains_key(&(s_low.clone(), low.clone())) {
                video_display_map.insert((s_low.clone(), low.clone()), vdn);
            }
            if let Some(&idx) = seen_up.get(&low) {
                let prev = &uploaders[idx];
                if *prev == prev.to_lowercase() && u != u.to_lowercase() {
                    uploaders[idx] = u;
                }
            } else {
                seen_up.insert(low.clone(), uploaders.len());
                uploaders.push(u);
                uploader_sites.insert(low, s_low);
            }
        }
        if has_liked_row.is_some() && !seen_up.contains_key("my_liked") {
            uploaders.push("My_Liked".to_owned());
            uploader_sites.insert("my_liked".to_owned(), "pornhub".to_owned());
            uploaders.sort_by_key(|a| a.to_lowercase());
        }
        let mut uploader_labels = Map::new();
        for u in &uploaders {
            let low = u.trim().to_lowercase();
            let label = if low == "my_liked" {
                "Liked Videos".to_owned()
            } else if low == "my_favorites" {
                "xHamster Favorites".to_owned()
            } else {
                let s_low = if !site_filter.is_empty() {
                    site_filter.to_owned()
                } else {
                    uploader_sites
                        .get(&low)
                        .cloned()
                        .unwrap_or_else(|| "pornhub".to_owned())
                };
                let candidates = [
                    display_map.get(&(s_low.clone(), low.clone())),
                    video_display_map.get(&(s_low.clone(), low.clone())),
                    display_map.get(&("pornhub".to_owned(), low.clone())),
                    video_display_map.get(&("pornhub".to_owned(), low.clone())),
                    display_map.get(&("xhamster".to_owned(), low.clone())),
                    video_display_map.get(&("xhamster".to_owned(), low.clone())),
                ];
                candidates
                    .into_iter()
                    .flatten()
                    .find(|value| !value.is_empty())
                    .cloned()
                    .unwrap_or_else(|| u.clone())
            };
            uploader_labels.insert(u.clone(), Value::String(label));
        }
        let sites: Vec<Value> = site_rows
            .iter()
            .map(|row| Value::String(normalize_site(&json_str_field(row, "site"))))
            .collect();
        let qualities: Vec<Value> = quality_rows
            .iter()
            .map(|row| Value::String(json_str_field(row, "quality")))
            .collect();
        let mut result = Map::new();
        result.insert("sites".to_owned(), Value::Array(sites));
        result.insert(
            "uploaders".to_owned(),
            Value::Array(uploaders.into_iter().map(Value::String).collect()),
        );
        result.insert("uploader_labels".to_owned(), Value::Object(uploader_labels));
        result.insert("qualities".to_owned(), Value::Array(qualities));
        Ok(result)
    }

    fn stats_in(conn: &Connection, site_filter: &str) -> anyhow::Result<Map<String, Value>> {
        let where_site = if site_filter.is_empty() {
            ""
        } else {
            " WHERE site = ?"
        };
        let cutoff_7d = local_date_days_ago(7);
        let mut params: Vec<SqlValue> = vec![SqlValue::Text(cutoff_7d)];
        if !site_filter.is_empty() {
            params.push(SqlValue::Text(site_filter.to_owned()));
        }
        let row = query_opt(
            conn,
            &format!(
                "
                SELECT
                    COUNT(*) AS total,
                    COALESCE(SUM(CASE WHEN status = 'uploaded' THEN 1 ELSE 0 END), 0) AS uploaded,
                    COALESCE(SUM(CASE WHEN status = 'downloaded' THEN 1 ELSE 0 END), 0) AS downloaded,
                    COALESCE(SUM(CASE WHEN status = 'baseline' THEN 1 ELSE 0 END), 0) AS baseline,
                    COALESCE(SUM(CASE WHEN published_at != '' AND published_at >= ? THEN 1 ELSE 0 END), 0) AS published_7d,
                    COALESCE(SUM(CASE WHEN {BASELINE_METADATA_FILTER} THEN 1 ELSE 0 END), 0) AS baseline_missing_metadata
                FROM videos
                {where_site}
                "
            ),
            params,
        )?;
        let mut counts = Map::new();
        for key in [
            "total",
            "uploaded",
            "downloaded",
            "baseline",
            "published_7d",
            "baseline_missing_metadata",
        ] {
            let value = row
                .as_ref()
                .map(|row| json_i64_field(row, key))
                .unwrap_or(0);
            counts.insert(key.to_owned(), Value::from(value));
        }
        Ok(counts)
    }

    pub async fn get_video_filter_facets(&self, site: &str) -> anyhow::Result<Map<String, Value>> {
        let site_filter = if site.trim().is_empty() {
            String::new()
        } else {
            normalize_site(site)
        };
        let version = self.db.video_meta_version();
        {
            let cache = self.facets_cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((cached_version, data)) = cache.get(&site_filter)
                && *cached_version == version
                && let Some(map) = data.as_object()
            {
                return Ok(map.clone());
            }
        }
        let filter = site_filter.clone();
        let result = self
            .db
            .with_read(move |conn| {
                let names = build_display_map(query_all(conn, DISPLAY_MAP_SQL, ())?);
                Self::facets_in(conn, &filter, &names)
            })
            .await?;
        let result_value = Value::Object(result.clone());
        if version == self.db.video_meta_version() {
            let mut cache = self.facets_cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache.len() >= 4 {
                cache.clear();
            }
            cache.insert(site_filter, (version, result_value));
        }
        Ok(result)
    }

    pub async fn get_video_stats_with_cache_info(
        &self,
        site: &str,
    ) -> anyhow::Result<(Map<String, Value>, bool)> {
        let site_filter = if site.trim().is_empty() {
            String::new()
        } else {
            normalize_site(site)
        };
        let version = self.db.video_meta_version();
        let today_key = local_today_date();
        {
            let cache = self.stats_cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((cached_version, cached_today, counts)) = cache.get(&site_filter)
                && *cached_version == version
                && *cached_today == today_key
            {
                return Ok((counts.clone(), true));
            }
        }
        let filter = site_filter.clone();
        let counts = self
            .db
            .with_read(move |conn| Self::stats_in(conn, &filter))
            .await?;
        if version == self.db.video_meta_version() {
            let mut cache = self.stats_cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache.len() >= 4 {
                cache.clear();
            }
            cache.insert(site_filter, (version, today_key, counts.clone()));
        }
        Ok((counts, false))
    }

    pub async fn get_video_stats(&self, site: &str) -> anyhow::Result<Map<String, Value>> {
        let (counts, _) = self.get_video_stats_with_cache_info(site).await?;
        Ok(counts)
    }

    pub async fn get_video_stats_all(&self) -> anyhow::Result<Map<String, Value>> {
        self.get_video_stats("").await
    }
}

#[cfg(test)]
mod history_tests {
    use super::*;
    use crate::db::Database;

    #[tokio::test]
    async fn history_response_stays_consistent_during_wal_commits() {
        let dir = std::env::temp_dir().join(format!("phdl-history-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = Database::new(dir.join("test.db"));
        db.connect().await.unwrap();
        let repo = Repository::new(db.clone());
        let writer = repo.clone();
        let writes = tokio::spawn(async move {
            for i in 0..60 {
                let key = format!("video{i}");
                let spec = VideoUpsert::new(&key)
                    .with_status("downloaded")
                    .with_uploader(format!("user{i}"));
                writer.upsert_video(&key, &spec).await.unwrap();
            }
        });
        let query = VideoQuery {
            page: 1000,
            page_size: 7,
            clamp_page: true,
            ..VideoQuery::default()
        };
        for _ in 0..80 {
            let page = repo.history_page(query.clone(), true).await.unwrap();
            assert_eq!(page.stats.unwrap()["total"], page.total);
            let facets = page.facets.unwrap();
            let uploaders = facets["uploaders"].as_array().unwrap();
            assert_eq!(uploaders.len() as i64, page.total);
            let expected = if page.total == 0 {
                0
            } else {
                (page.total - 1) % 7 + 1
            };
            assert_eq!(page.items.len() as i64, expected);
            assert!(
                page.items
                    .iter()
                    .all(|item| uploaders.contains(&item["uploader"]))
            );
        }
        writes.await.unwrap();
        assert_eq!(repo.history_page(query, true).await.unwrap().total, 60);
        db.close().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }
}
