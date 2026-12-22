//! Unified SQLite database schema and versioned migrations (v21).
//!
//! Ported from `backend/app/db/schema.py` with identical SQL statements.

use serde_json::{Map, Value};

use crate::parsers::urls::is_site_url;

pub const SCHEMA_VERSION: i64 = 21;
pub const JOB_SUMMARY_URL_LIMIT: usize = 64;

pub const BASELINE_METADATA_FILTER: &str = r#"
    status = 'baseline' AND (video_page_url != '') = 1
    AND metadata_unavailable = 0
    AND (quality = '' OR (site != 'xhamster' AND file_size <= 0))
"#;

pub const TARGET_IDENTITY_TYPE: &str = r#"
    CASE
        WHEN site = 'pornhub' AND LOWER(TRIM(target_type)) IN ('model', 'pornstar') THEN 'model'
        WHEN site = 'xhamster' AND LOWER(TRIM(target_type)) IN ('creator', 'pornstar') THEN 'creator'
        ELSE LOWER(TRIM(target_type))
    END
"#;

/// Detect site from a URL for job-summary projection (xHamster or default PornHub).
pub fn detect_site_from_url_for_summary(url: &str) -> &'static str {
    let trimmed = url.trim();
    if !trimmed.is_empty() && is_site_url(trimmed, "xhamster", true) {
        "xhamster"
    } else {
        "pornhub"
    }
}

/** Keep compact jobs in `params_json` only; large URL lists have a separate read projection. */
pub fn job_params_summary_json(params: &Map<String, Value>) -> Option<String> {
    let urls = params.get("urls")?;
    let urls = urls.as_array()?;
    if urls.len() <= JOB_SUMMARY_URL_LIMIT {
        return None;
    }
    let mut summary = params.clone();
    summary.remove("urls");
    let mut sites: Vec<&'static str> = Vec::new();
    for url in urls {
        if let Some(text) = url.as_str()
            && !text.is_empty()
        {
            let site = detect_site_from_url_for_summary(text);
            if !sites.contains(&site) {
                sites.push(site);
            }
            if sites.len() == 2 {
                break;
            }
        }
    }
    sites.sort_unstable();
    summary.insert("url_count".to_owned(), Value::from(urls.len() as i64));
    summary.insert(
        "url_sites".to_owned(),
        Value::Array(
            sites
                .into_iter()
                .map(|s| Value::String(s.to_owned()))
                .collect(),
        ),
    );
    serde_json::to_string(&Value::Object(summary)).ok()
}

pub const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS targets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT NOT NULL,
    target_type TEXT NOT NULL DEFAULT 'model',
    enabled INTEGER NOT NULL DEFAULT 1,
    preferred_quality TEXT NOT NULL DEFAULT '',
    last_checked_at TEXT,
    last_new_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    UNIQUE(username, target_type)
);

CREATE TABLE IF NOT EXISTS videos (
    viewkey TEXT PRIMARY KEY,
    title TEXT NOT NULL DEFAULT '',
    uploader TEXT NOT NULL DEFAULT '',
    target_type TEXT NOT NULL DEFAULT 'model',
    quality TEXT NOT NULL DEFAULT '',
    video_page_url TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'baseline',
    local_path TEXT NOT NULL DEFAULT '',
    remote_path TEXT NOT NULL DEFAULT '',
    file_size INTEGER NOT NULL DEFAULT 0,
    downloaded_at TEXT,
    uploaded_at TEXT,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_videos_uploader ON videos(uploader);
CREATE INDEX IF NOT EXISTS idx_videos_status ON videos(status);
CREATE INDEX IF NOT EXISTS idx_videos_downloaded_at ON videos(downloaded_at DESC);

CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    trigger TEXT NOT NULL DEFAULT 'manual',
    status TEXT NOT NULL DEFAULT 'queued',
    label TEXT NOT NULL DEFAULT '',
    params_json TEXT NOT NULL DEFAULT '{}',
    total_items INTEGER NOT NULL DEFAULT 0,
    done_items INTEGER NOT NULL DEFAULT 0,
    uploaded_items INTEGER NOT NULL DEFAULT 0,
    failed_items INTEGER NOT NULL DEFAULT 0,
    skipped_items INTEGER NOT NULL DEFAULT 0,
    error_message TEXT NOT NULL DEFAULT '',
    export_text TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs(created_at DESC);

CREATE TABLE IF NOT EXISTS job_items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL,
    viewkey TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    uploader TEXT NOT NULL DEFAULT '',
    target_type TEXT NOT NULL DEFAULT 'model',
    page_url TEXT NOT NULL DEFAULT '',
    download_url TEXT NOT NULL DEFAULT '',
    referer_url TEXT NOT NULL DEFAULT '',
    quality TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'pending',
    temp_path TEXT NOT NULL DEFAULT '',
    local_path TEXT NOT NULL DEFAULT '',
    bytes_downloaded INTEGER NOT NULL DEFAULT 0,
    bytes_total INTEGER NOT NULL DEFAULT 0,
    retry_count INTEGER NOT NULL DEFAULT 0,
    error_message TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_job_items_job_id ON job_items(job_id);
CREATE INDEX IF NOT EXISTS idx_job_items_viewkey ON job_items(viewkey);
CREATE INDEX IF NOT EXISTS idx_job_items_status ON job_items(status);

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"#;

/// Versioned migrations applied in ascending order (versions 2..=20).
pub static MIGRATIONS: &[(i64, &[&str])] = &[
    (
        2,
        &[
            r#"CREATE INDEX IF NOT EXISTS idx_videos_status_local_path ON videos(status, local_path);"#,
        ],
    ),
    (
        3,
        &[r#"ALTER TABLE targets ADD COLUMN avatar_url TEXT NOT NULL DEFAULT '';"#],
    ),
    (
        4,
        &[r#"ALTER TABLE targets ADD COLUMN display_name TEXT NOT NULL DEFAULT '';"#],
    ),
    (
        5,
        &[
            r#"ALTER TABLE videos ADD COLUMN upload_requested INTEGER NOT NULL DEFAULT 0;"#,
            r#"ALTER TABLE job_items ADD COLUMN upload_requested INTEGER;"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_pending_upload ON videos(status, upload_requested) WHERE local_path != '';"#,
        ],
    ),
    (
        6,
        &[
            r#"CREATE INDEX IF NOT EXISTS idx_videos_activity_sort ON videos(COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_uploader_lower ON videos(LOWER(uploader));"#,
        ],
    ),
    (
        7,
        &[
            r#"CREATE INDEX IF NOT EXISTS idx_videos_status_activity ON videos(status, COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_uploader_activity ON videos(LOWER(uploader), COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_quality_activity ON videos(quality, COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
        ],
    ),
    (
        8,
        &[
            r#"ALTER TABLE videos ADD COLUMN published_at TEXT NOT NULL DEFAULT '';"#,
            r#"ALTER TABLE videos ADD COLUMN duration_seconds INTEGER NOT NULL DEFAULT 0;"#,
            r#"ALTER TABLE job_items ADD COLUMN published_at TEXT NOT NULL DEFAULT '';"#,
            r#"ALTER TABLE job_items ADD COLUMN duration_seconds INTEGER NOT NULL DEFAULT 0;"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_published_sort ON videos(published_at DESC, COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
        ],
    ),
    (
        9,
        &[
            r#"CREATE TABLE targets_v9 (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                site TEXT NOT NULL DEFAULT 'pornhub',
                username TEXT NOT NULL,
                target_type TEXT NOT NULL DEFAULT 'model',
                enabled INTEGER NOT NULL DEFAULT 1,
                preferred_quality TEXT NOT NULL DEFAULT '',
                avatar_url TEXT NOT NULL DEFAULT '',
                display_name TEXT NOT NULL DEFAULT '',
                last_checked_at TEXT,
                last_new_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                UNIQUE(site, username, target_type)
            );"#,
            r#"INSERT INTO targets_v9 (
                id, site, username, target_type, enabled, preferred_quality,
                avatar_url, display_name, last_checked_at, last_new_count, last_error, created_at
            )
            SELECT
                id, 'pornhub', username, target_type, enabled, preferred_quality,
                COALESCE(avatar_url, ''), COALESCE(display_name, ''),
                last_checked_at, last_new_count, last_error, created_at
            FROM targets;"#,
            r#"DROP TABLE targets;"#,
            r#"ALTER TABLE targets_v9 RENAME TO targets;"#,
            r#"CREATE INDEX IF NOT EXISTS idx_targets_site ON targets(site);"#,
            r#"ALTER TABLE videos ADD COLUMN site TEXT NOT NULL DEFAULT 'pornhub';"#,
            r#"ALTER TABLE job_items ADD COLUMN site TEXT NOT NULL DEFAULT 'pornhub';"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_site_activity ON videos(site, COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
        ],
    ),
    (
        10,
        &[
            r#"ALTER TABLE targets ADD COLUMN today_new_date TEXT NOT NULL DEFAULT '';"#,
            r#"ALTER TABLE targets ADD COLUMN today_new_count INTEGER NOT NULL DEFAULT 0;"#,
            r#"ALTER TABLE targets ADD COLUMN today_new_viewkeys TEXT NOT NULL DEFAULT '[]';"#,
        ],
    ),
    (
        11,
        &[
            r#"ALTER TABLE jobs ADD COLUMN revision INTEGER NOT NULL DEFAULT 0;"#,
            r#"CREATE TRIGGER jobs_revision AFTER UPDATE ON jobs
                WHEN NEW.revision = OLD.revision
                BEGIN
                    UPDATE jobs SET revision = OLD.revision + 1 WHERE id = OLD.id;
                END;"#,
            r#"ALTER TABLE job_items ADD COLUMN revision INTEGER NOT NULL DEFAULT 0;"#,
            r#"CREATE TRIGGER job_items_revision AFTER UPDATE ON job_items
                WHEN NEW.revision = OLD.revision
                BEGIN
                    UPDATE job_items SET revision = OLD.revision + 1 WHERE id = OLD.id;
                END;"#,
            r#"CREATE INDEX IF NOT EXISTS idx_job_items_job_viewkey ON job_items(job_id, viewkey, status);"#,
        ],
    ),
    (
        12,
        &[
            r#"ALTER TABLE videos ADD COLUMN uploader_display_name TEXT NOT NULL DEFAULT '';"#,
            r#"UPDATE videos
               SET uploader_display_name = COALESCE(
                   (SELECT t.display_name
                    FROM targets t
                    WHERE LOWER(t.site) = LOWER(videos.site)
                      AND LOWER(t.username) = LOWER(videos.uploader)
                      AND t.display_name != ''
                    ORDER BY t.id ASC
                    LIMIT 1),
                   ''
               )
               WHERE uploader_display_name = '' AND uploader != '';"#,
        ],
    ),
    (
        13,
        &[
            r#"CREATE INDEX IF NOT EXISTS idx_videos_facets_uploader ON videos(LOWER(site), LOWER(uploader), uploader, uploader_display_name);"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_site_quality ON videos(site, quality);"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_target_type_lower ON videos(LOWER(target_type), site);"#,
        ],
    ),
    (
        14,
        &[
            r#"ALTER TABLE targets ADD COLUMN baseline_pending INTEGER NOT NULL DEFAULT 0;"#,
            r#"CREATE TEMP TABLE duplicate_targets AS
                SELECT id, survivor FROM (
                    SELECT id, FIRST_VALUE(id) OVER (
                        PARTITION BY site, LOWER(TRIM(username)), 
    CASE
        WHEN site = 'pornhub' AND LOWER(TRIM(target_type)) IN ('model', 'pornstar') THEN 'model'
        WHEN site = 'xhamster' AND LOWER(TRIM(target_type)) IN ('creator', 'pornstar') THEN 'creator'
        ELSE LOWER(TRIM(target_type))
    END

                        ORDER BY enabled DESC, last_checked_at DESC, id
                    ) AS survivor
                    FROM targets
                ) WHERE id != survivor;"#,
            r#"UPDATE targets AS t SET
                display_name = COALESCE(NULLIF(t.display_name, ''), (
                    SELECT other.display_name FROM targets other JOIN duplicate_targets d ON d.id = other.id
                    WHERE d.survivor = t.id AND other.display_name != '' ORDER BY other.id LIMIT 1
                ), ''),
                avatar_url = COALESCE(NULLIF(t.avatar_url, ''), (
                    SELECT other.avatar_url FROM targets other JOIN duplicate_targets d ON d.id = other.id
                    WHERE d.survivor = t.id AND other.avatar_url != '' ORDER BY other.id LIMIT 1
                ), ''),
                preferred_quality = COALESCE(NULLIF(t.preferred_quality, ''), (
                    SELECT other.preferred_quality FROM targets other JOIN duplicate_targets d ON d.id = other.id
                    WHERE d.survivor = t.id AND other.preferred_quality != '' ORDER BY other.id LIMIT 1
                ), '')
                WHERE t.id IN (SELECT survivor FROM duplicate_targets);"#,
            r#"WITH group_members(survivor, id) AS (
                    SELECT survivor, id FROM duplicate_targets
                    UNION SELECT survivor, survivor FROM duplicate_targets
                ), latest_dates AS (
                    SELECT m.survivor, MAX(NULLIF(t.today_new_date, '')) AS day
                    FROM group_members m JOIN targets t ON t.id = m.id
                    GROUP BY m.survivor
                ), day_members AS (
                    SELECT m.survivor, t.id, t.today_new_count, t.today_new_viewkeys
                    FROM group_members m JOIN targets t ON t.id = m.id
                    JOIN latest_dates d ON d.survivor = m.survivor AND d.day = t.today_new_date
                ), day_keys AS (
                    SELECT DISTINCT m.survivor, m.id, TRIM(k.value) AS viewkey
                    FROM day_members m, json_each(CASE WHEN json_valid(m.today_new_viewkeys)
                        THEN m.today_new_viewkeys ELSE '[]' END) k
                    WHERE k.type = 'text' AND TRIM(k.value) != ''
                ), distinct_keys AS (
                    SELECT DISTINCT survivor, viewkey FROM day_keys ORDER BY survivor, viewkey
                ), untracked_counts AS (
                    SELECT m.survivor, SUM(MAX(0, m.today_new_count - (
                        SELECT COUNT(*) FROM day_keys k WHERE k.id = m.id
                    ))) AS count
                    FROM day_members m GROUP BY m.survivor
                )
                UPDATE targets AS t SET
                    today_new_date = d.day,
                    today_new_count = u.count + (SELECT COUNT(*) FROM distinct_keys k WHERE k.survivor = t.id),
                    today_new_viewkeys = (SELECT json_group_array(k.viewkey) FROM distinct_keys k WHERE k.survivor = t.id)
                FROM latest_dates d JOIN untracked_counts u ON u.survivor = d.survivor
                WHERE t.id = d.survivor;"#,
            r#"UPDATE jobs SET params_json = json_set(params_json, '$.target_id', d.survivor)
                FROM duplicate_targets d
                WHERE d.id = CASE WHEN json_valid(params_json) THEN json_extract(params_json, '$.target_id') END;"#,
            r#"UPDATE jobs AS j
                SET params_json = json_set(params_json, '$.target_ids', (
                    SELECT json_group_array(target_id) FROM (
                        SELECT COALESCE(d.survivor, entry.value) AS target_id
                        FROM json_each(j.params_json, '$.target_ids') entry
                        LEFT JOIN duplicate_targets d ON d.id = entry.value
                        GROUP BY target_id ORDER BY MIN(entry.key)
                    )
                ))
                WHERE EXISTS (
                    SELECT 1 FROM json_each(
                        CASE WHEN json_valid(j.params_json) THEN j.params_json ELSE '{}' END, '$.target_ids'
                    ) entry JOIN duplicate_targets d ON d.id = entry.value
                );"#,
            r#"DELETE FROM targets WHERE id IN (SELECT id FROM duplicate_targets);"#,
            r#"DROP TABLE duplicate_targets;"#,
            r#"CREATE UNIQUE INDEX idx_targets_identity
                ON targets(site, LOWER(TRIM(username)), 
    CASE
        WHEN site = 'pornhub' AND LOWER(TRIM(target_type)) IN ('model', 'pornstar') THEN 'model'
        WHEN site = 'xhamster' AND LOWER(TRIM(target_type)) IN ('creator', 'pornstar') THEN 'creator'
        ELSE LOWER(TRIM(target_type))
    END
);"#,
        ],
    ),
    (
        15,
        &[
            r#"UPDATE videos SET site = LOWER(COALESCE(NULLIF(TRIM(site), ''), 'pornhub')) WHERE site IS NULL OR site = '' OR site != LOWER(TRIM(site));"#,
            r#"DROP INDEX IF EXISTS idx_videos_facets_uploader;"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_facets_uploader ON videos(site, LOWER(uploader), uploader, uploader_display_name);"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_target_counts ON videos(site, LOWER(uploader), LOWER(target_type), status);"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_published_sort ON videos(published_at DESC, COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_site_published_sort ON videos(site, published_at DESC, COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_stats_cover ON videos(site, status, published_at, quality, file_size, (video_page_url != ''));"#,
        ],
    ),
    (
        16,
        &[
            r#"CREATE INDEX IF NOT EXISTS idx_job_items_job_status_id ON job_items(job_id, status, id);"#,
        ],
    ),
    (
        17,
        &[
            r#"CREATE INDEX IF NOT EXISTS idx_videos_uploader_published ON videos(LOWER(uploader), published_at DESC, COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_site_uploader_activity ON videos(site, LOWER(uploader), COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_site_uploader_published ON videos(site, LOWER(uploader), published_at DESC, COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
        ],
    ),
    (
        18,
        &[
            r#"CREATE INDEX IF NOT EXISTS idx_videos_quality_published ON videos(quality, published_at DESC, COALESCE(downloaded_at, uploaded_at, created_at) DESC, viewkey DESC);"#,
        ],
    ),
    (
        19,
        &[
            r#"ALTER TABLE videos ADD COLUMN metadata_unavailable INTEGER NOT NULL DEFAULT 0;"#,
            r#"UPDATE videos SET metadata_unavailable = 1 WHERE status = 'baseline' AND EXISTS (SELECT 1 FROM job_items ji JOIN jobs j ON j.id = ji.job_id WHERE j.kind = 'enrich_metadata' AND ji.viewkey = videos.viewkey AND ji.status = 'skipped' AND (ji.error_message LIKE '%禁用%' OR ji.error_message LIKE '%下架%' OR ji.error_message LIKE '%删除%' OR ji.error_message LIKE '%私密%' OR ji.error_message LIKE '%HTTP 410%' OR ji.error_message LIKE '%HTTP 404%' OR ji.error_message LIKE '%HTTP 423%'));"#,
            r#"DROP INDEX IF EXISTS idx_videos_stats_cover;"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_stats_cover ON videos(site, status, published_at, quality, file_size, metadata_unavailable, (video_page_url != ''));"#,
        ],
    ),
    (
        20,
        &[
            r#"ALTER TABLE job_items ADD COLUMN video_format TEXT NOT NULL DEFAULT '';"#,
            r#"ALTER TABLE jobs ADD COLUMN params_summary_json TEXT;"#,
            r#"ALTER TABLE targets ADD COLUMN download_gap INTEGER NOT NULL DEFAULT 0;"#,
            r#"CREATE INDEX IF NOT EXISTS idx_videos_metadata_cursor ON videos(status, created_at, viewkey) WHERE 
    status = 'baseline' AND (video_page_url != '') = 1
    AND metadata_unavailable = 0
    AND (quality = '' OR (site != 'xhamster' AND file_size <= 0))
;"#,
        ],
    ),
    (
        21,
        &[r#"ALTER TABLE targets ADD COLUMN known_pages INTEGER NOT NULL DEFAULT 0;"#],
    ),
];

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn params_summary_elides_large_url_lists() {
        let mut params = Map::new();
        params.insert(
            "urls".into(),
            json!(vec![
                "https://www.pornhub.com/view_video.php?viewkey=v1";
                65
            ]),
        );
        params.insert("batch_name".into(), json!("batch"));
        let summary = job_params_summary_json(&params).expect("summary");
        let value: Value = serde_json::from_str(&summary).unwrap();
        assert_eq!(value["url_count"], json!(65));
        assert_eq!(value["url_sites"], json!(["pornhub"]));
        assert_eq!(value["batch_name"], json!("batch"));
        assert!(value.get("urls").is_none());
        params.insert(
            "urls".into(),
            json!(vec!["https://www.pornhub.com/watch"; 64]),
        );
        assert!(job_params_summary_json(&params).is_none());
    }
}
