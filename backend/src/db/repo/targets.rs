//! Target repository methods (port of the targets section of `repo.py`).

use std::collections::{HashMap, HashSet};

use anyhow::anyhow;
use rusqlite::Connection;
use serde_json::{Map, Value};

use super::{
    Counts, DiagnosticHandle, Repository, TargetVideoCounts, json_i64_field, json_str_field,
    json_str_or_empty, json_truthy, local_day_start_utc, local_today_date, normalize_site,
    parse_iso_utc, redact_with_diag, row_str, utc_now_iso,
};
use crate::db::pool::{SqlValue, execute_sql, query_opt};
use crate::db::schema::TARGET_IDENTITY_TYPE;

/// Input/options for `upsert_target` and `ensure_target`.
#[derive(Debug, Clone)]
pub struct TargetUpsert {
    pub username: String,
    pub target_type: String,
    pub enabled: bool,
    pub preferred_quality: String,
    pub avatar_url: String,
    pub display_name: String,
    pub site: String,
    pub init_baseline: bool,
}

impl Default for TargetUpsert {
    fn default() -> Self {
        Self {
            username: String::new(),
            target_type: "model".to_owned(),
            enabled: true,
            preferred_quality: String::new(),
            avatar_url: String::new(),
            display_name: String::new(),
            site: "pornhub".to_owned(),
            init_baseline: false,
        }
    }
}

impl TargetUpsert {
    pub fn new(username: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            ..Self::default()
        }
    }

    pub fn with_target_type(mut self, target_type: impl Into<String>) -> Self {
        self.target_type = target_type.into();
        self
    }

    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    pub fn with_preferred_quality(mut self, quality: impl Into<String>) -> Self {
        self.preferred_quality = quality.into();
        self
    }

    pub fn with_avatar_url(mut self, avatar_url: impl Into<String>) -> Self {
        self.avatar_url = avatar_url.into();
        self
    }

    pub fn with_display_name(mut self, display_name: impl Into<String>) -> Self {
        self.display_name = display_name.into();
        self
    }

    pub fn with_site(mut self, site: impl Into<String>) -> Self {
        self.site = site.into();
        self
    }

    pub fn with_init_baseline(mut self, init_baseline: bool) -> Self {
        self.init_baseline = init_baseline;
        self
    }
}

fn normalize_target_row(row: &mut Map<String, Value>, diag: &DiagnosticHandle) {
    let enabled = row.get("enabled").map(json_truthy).unwrap_or(false);
    row.insert("enabled".to_owned(), Value::Bool(enabled));
    let baseline_pending = row
        .get("baseline_pending")
        .map(json_truthy)
        .unwrap_or(false);
    row.insert("baseline_pending".to_owned(), Value::Bool(baseline_pending));
    let site = normalize_site(&json_str_field(row, "site"));
    row.insert("site".to_owned(), Value::String(site));
    let last_error = redact_with_diag(diag, &json_str_field(row, "last_error"));
    row.insert("last_error".to_owned(), Value::String(last_error));
}

fn get_target_in(
    conn: &Connection,
    target_id: i64,
    diag: &DiagnosticHandle,
) -> anyhow::Result<Option<Map<String, Value>>> {
    let row = query_opt(conn, "SELECT * FROM targets WHERE id = ?", (target_id,))?;
    Ok(row.map(|mut row| {
        normalize_target_row(&mut row, diag);
        row
    }))
}

fn find_target_by_identity(
    conn: &Connection,
    norm_site: &str,
    norm_user: &str,
    norm_type: &str,
) -> anyhow::Result<Option<Map<String, Value>>> {
    let identity_type = if norm_type == "pornstar" {
        match norm_site {
            "pornhub" => "model",
            "xhamster" => "creator",
            _ => norm_type,
        }
    } else {
        norm_type
    };
    query_opt(
        conn,
        &format!(
            "SELECT * FROM targets WHERE site = ? AND LOWER(TRIM(username)) = LOWER(?) AND ({TARGET_IDENTITY_TYPE}) = ?"
        ),
        (norm_site, norm_user, identity_type),
    )
}

#[allow(clippy::too_many_arguments)]
fn insert_target_in(
    conn: &Connection,
    site: &str,
    username: &str,
    target_type: &str,
    enabled: bool,
    preferred_quality: &str,
    avatar_url: &str,
    display_name: &str,
    baseline_pending: bool,
    diag: &DiagnosticHandle,
) -> anyhow::Result<Map<String, Value>> {
    let (_, last_id) = execute_sql(
        conn,
        "
        INSERT INTO targets (
            site, username, target_type, enabled, preferred_quality, avatar_url,
            display_name, created_at, baseline_pending
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ",
        (
            site,
            username,
            target_type,
            i64::from(enabled),
            preferred_quality.trim(),
            avatar_url.trim(),
            display_name.trim(),
            utc_now_iso(),
            i64::from(baseline_pending),
        ),
    )?;
    get_target_in(conn, last_id, diag)?
        .ok_or_else(|| anyhow!("inserted target could not be read back"))
}

fn normalized_target_type(raw: &str, norm_site: &str) -> String {
    if raw.is_empty() {
        if norm_site == "xhamster" {
            "creator".to_owned()
        } else {
            "model".to_owned()
        }
    } else {
        raw.trim().to_lowercase()
    }
}

impl Repository {
    async fn get_target_video_counts(&self) -> anyhow::Result<TargetVideoCounts> {
        let version = self.db.video_meta_version();
        {
            let cached = self
                .target_counts_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some((cached_version, counts)) = cached.as_ref()
                && *cached_version == version
            {
                return Ok(counts.clone());
            }
        }
        let rows = self
            .db
            .fetch_all(
                "
                SELECT site AS site_lower,
                       LOWER(uploader) AS uploader_lower,
                       LOWER(target_type) AS target_type_lower,
                       COUNT(*) AS total_cnt,
                       SUM(CASE WHEN status IN ('downloaded', 'uploaded') THEN 1 ELSE 0 END) AS saved_cnt,
                       SUM(CASE WHEN status = 'baseline' THEN 1 ELSE 0 END) AS baseline_cnt
                FROM videos
                GROUP BY site, LOWER(uploader), LOWER(target_type)
                ",
                (),
            )
            .await?;
        let mut result = TargetVideoCounts::default();
        for item in rows {
            let s_low = normalize_site(&json_str_field(&item, "site_lower"));
            let u_low = json_str_field(&item, "uploader_lower").trim().to_owned();
            let t_low = json_str_field(&item, "target_type_lower").trim().to_owned();
            let total_c = json_i64_field(&item, "total_cnt");
            let saved_c = json_i64_field(&item, "saved_cnt");
            let base_c = json_i64_field(&item, "baseline_cnt");
            result
                .by_pair
                .entry((s_low.clone(), u_low.clone(), t_low.clone()))
                .or_default()
                .add(total_c, saved_c, base_c);
            if t_low == "liked" || u_low == "my_liked" {
                result
                    .by_liked_site
                    .entry(s_low)
                    .or_default()
                    .add(total_c, saved_c, base_c);
            } else if s_low == "xhamster" && (t_low == "favorites" || u_low == "my_favorites") {
                result.xh_favorites.add(total_c, saved_c, base_c);
            } else if t_low != "favorites" && !u_low.is_empty() {
                result
                    .by_uploader
                    .entry((s_low, u_low))
                    .or_default()
                    .add(total_c, saved_c, base_c);
            }
        }
        if version == self.db.video_meta_version() {
            let mut cached = self
                .target_counts_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *cached = Some((version, result.clone()));
        }
        Ok(result)
    }

    /// List targets with computed video counts and today's new counts.
    pub async fn list_targets(&self) -> anyhow::Result<Vec<Map<String, Value>>> {
        self.list_targets_filtered(false, None, false).await
    }

    pub async fn list_targets_filtered(
        &self,
        enabled_only: bool,
        site: Option<&str>,
        exclude_baseline_pending: bool,
    ) -> anyhow::Result<Vec<Map<String, Value>>> {
        let mut clauses: Vec<&str> = Vec::new();
        let mut params: Vec<SqlValue> = Vec::new();
        if enabled_only {
            clauses.push("enabled = 1");
        }
        if exclude_baseline_pending {
            clauses.push("baseline_pending = 0");
        }
        if let Some(site) = site
            && !site.trim().is_empty()
        {
            clauses.push("site = ?");
            params.push(SqlValue::Text(normalize_site(site)));
        }
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", clauses.join(" AND "))
        };
        let mut rows = self
            .db
            .fetch_all(
                &format!("SELECT * FROM targets {where_sql} ORDER BY LOWER(username) ASC, id ASC"),
                params,
            )
            .await?;
        if rows.is_empty() {
            return Ok(rows);
        }
        let today_start = local_day_start_utc();
        let today_str = local_today_date();
        let counts = self.get_target_video_counts().await?;
        let mut non_special_targets_per_user: HashMap<(String, String), i64> = HashMap::new();
        for row in &rows {
            let s_low = normalize_site(&json_str_field(row, "site"));
            let u_low = json_str_field(row, "username").trim().to_lowercase();
            let raw_type = json_str_field(row, "target_type");
            let t_low = if raw_type.is_empty() {
                "model".to_owned()
            } else {
                raw_type.trim().to_lowercase()
            };
            if t_low != "liked" && t_low != "favorites" && !u_low.is_empty() {
                *non_special_targets_per_user
                    .entry((s_low, u_low))
                    .or_insert(0) += 1;
            }
        }
        for row in &mut rows {
            normalize_target_row(row, &self.diagnostic);
            let s_low = normalize_site(&json_str_field(row, "site"));
            row.insert("site".to_owned(), Value::String(s_low.clone()));
            let u_low = json_str_field(row, "username").trim().to_lowercase();
            let raw_type = json_str_field(row, "target_type");
            let t_low = if raw_type.is_empty() {
                "model".to_owned()
            } else {
                raw_type.trim().to_lowercase()
            };
            let matched: Counts = if t_low == "liked" {
                counts
                    .by_liked_site
                    .get(&s_low)
                    .cloned()
                    .unwrap_or_default()
            } else if t_low == "favorites" {
                if s_low == "xhamster" {
                    counts.xh_favorites.clone()
                } else {
                    counts
                        .by_pair
                        .get(&(s_low.clone(), u_low.clone(), "favorites".to_owned()))
                        .cloned()
                        .unwrap_or_default()
                }
            } else if non_special_targets_per_user
                .get(&(s_low.clone(), u_low.clone()))
                .copied()
                == Some(1)
            {
                counts
                    .by_uploader
                    .get(&(s_low.clone(), u_low.clone()))
                    .cloned()
                    .unwrap_or_default()
            } else {
                counts
                    .by_pair
                    .get(&(s_low.clone(), u_low.clone(), t_low.clone()))
                    .cloned()
                    .unwrap_or_default()
            };
            row.remove("today_new_viewkeys");
            let row_date = json_str_field(row, "today_new_date").trim().to_owned();
            let today_new = if row_date == today_str {
                json_i64_field(row, "today_new_count").max(0)
            } else if row_date.is_empty() {
                let checked_dt = parse_iso_utc(row.get("last_checked_at").and_then(Value::as_str));
                let checked_today = checked_dt.map(|dt| dt >= today_start).unwrap_or(false);
                if checked_today {
                    json_i64_field(row, "last_new_count").max(0)
                } else {
                    0
                }
            } else {
                0
            };
            row.insert("today_new_count".to_owned(), Value::from(today_new));
            row.insert("video_total_count".to_owned(), Value::from(matched.total));
            row.insert("video_saved_count".to_owned(), Value::from(matched.saved));
            row.insert(
                "video_baseline_count".to_owned(),
                Value::from(matched.baseline),
            );
        }
        Ok(rows)
    }

    pub async fn list_enabled_targets(&self) -> anyhow::Result<Vec<Map<String, Value>>> {
        self.list_targets_filtered(true, None, false).await
    }

    pub async fn count_targets(&self) -> anyhow::Result<(i64, i64)> {
        let row = self
            .db
            .fetch_one(
                "SELECT COUNT(*) AS total, COUNT(CASE WHEN enabled THEN 1 END) AS enabled FROM targets",
                (),
            )
            .await?;
        let Some(row) = row else {
            return Ok((0, 0));
        };
        Ok((
            json_i64_field(&row, "total"),
            json_i64_field(&row, "enabled"),
        ))
    }

    pub async fn get_target(&self, target_id: i64) -> anyhow::Result<Option<Map<String, Value>>> {
        let row = self
            .db
            .fetch_one("SELECT * FROM targets WHERE id = ?", (target_id,))
            .await?;
        Ok(row.map(|mut row| {
            normalize_target_row(&mut row, &self.diagnostic);
            row
        }))
    }

    pub async fn upsert_target(&self, spec: &TargetUpsert) -> anyhow::Result<Map<String, Value>> {
        let norm_site = normalize_site(&spec.site);
        let norm_type = normalized_target_type(&spec.target_type, &norm_site);
        let is_current_user =
            norm_type == "liked" || (norm_site == "xhamster" && norm_type == "favorites");
        let norm_user = if is_current_user {
            "_currentUser_".to_owned()
        } else {
            spec.username.trim().to_owned()
        };
        let enabled = spec.enabled;
        let preferred_quality = spec.preferred_quality.clone();
        let avatar_url = spec.avatar_url.clone();
        let display_name = spec.display_name.clone();
        let init_baseline = spec.init_baseline;
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx(move |conn| -> anyhow::Result<Map<String, Value>> {
                if let Some(existing) =
                    find_target_by_identity(conn, &norm_site, &norm_user, &norm_type)?
                {
                    let existing_id = json_i64_field(&existing, "id");
                    execute_sql(
                        conn,
                        "
                        UPDATE targets
                        SET enabled = ?, preferred_quality = ?,
                            avatar_url = CASE WHEN ? != '' THEN ? ELSE avatar_url END,
                            display_name = CASE WHEN ? != '' THEN ? ELSE display_name END,
                            baseline_pending = CASE WHEN ? AND last_checked_at IS NULL THEN 1 ELSE baseline_pending END
                        WHERE id = ?
                        ",
                        (
                            i64::from(enabled),
                            preferred_quality.trim(),
                            avatar_url.trim(),
                            avatar_url.trim(),
                            display_name.trim(),
                            display_name.trim(),
                            i64::from(init_baseline),
                            existing_id,
                        ),
                    )?;
                    return get_target_in(conn, existing_id, &diag)?
                        .ok_or_else(|| anyhow!("updated target missing"));
                }
                insert_target_in(
                    conn,
                    &norm_site,
                    &norm_user,
                    &norm_type,
                    enabled,
                    &preferred_quality,
                    &avatar_url,
                    &display_name,
                    init_baseline,
                    &diag,
                )
            })
            .await
    }

    /// Insert an enabled target if absent, never overwriting existing settings.
    pub async fn ensure_target(
        &self,
        spec: &TargetUpsert,
    ) -> anyhow::Result<(Map<String, Value>, bool)> {
        let norm_site = normalize_site(&spec.site);
        let norm_type = normalized_target_type(&spec.target_type, &norm_site);
        let is_current_user =
            norm_type == "liked" || (norm_site == "xhamster" && norm_type == "favorites");
        let norm_user = if is_current_user {
            "_currentUser_".to_owned()
        } else {
            spec.username.trim().to_owned()
        };
        let avatar_url = spec.avatar_url.clone();
        let display_name = spec.display_name.clone();
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx(move |conn| -> anyhow::Result<(Map<String, Value>, bool)> {
                if let Some(existing) =
                    find_target_by_identity(conn, &norm_site, &norm_user, &norm_type)?
                {
                    let existing_id = json_i64_field(&existing, "id");
                    let clean_avatar = avatar_url.trim();
                    let clean_name = display_name.trim();
                    let need_avatar = !clean_avatar.is_empty()
                        && json_str_field(&existing, "avatar_url").trim().is_empty();
                    let need_name = !clean_name.is_empty()
                        && json_str_field(&existing, "display_name").trim().is_empty();
                    if need_avatar || need_name {
                        execute_sql(
                            conn,
                            "
                            UPDATE targets
                            SET avatar_url = CASE WHEN COALESCE(avatar_url, '') = '' AND ? != '' THEN ? ELSE avatar_url END,
                                display_name = CASE WHEN COALESCE(display_name, '') = '' AND ? != '' THEN ? ELSE display_name END
                            WHERE id = ?
                            ",
                            (
                                clean_avatar,
                                clean_avatar,
                                clean_name,
                                clean_name,
                                existing_id,
                            ),
                        )?;
                    }
                    let row = get_target_in(conn, existing_id, &diag)?
                        .ok_or_else(|| anyhow!("existing target missing"))?;
                    return Ok((row, false));
                }
                let created = insert_target_in(
                    conn,
                    &norm_site,
                    &norm_user,
                    &norm_type,
                    true,
                    "",
                    &avatar_url,
                    &display_name,
                    false,
                    &diag,
                )?;
                Ok((created, true))
            })
            .await
    }

    pub async fn update_target_profile(
        &self,
        target_id: i64,
        avatar_url: &str,
        display_name: &str,
    ) -> anyhow::Result<()> {
        let mut sets = Vec::new();
        let mut params: Vec<SqlValue> = Vec::new();
        if !avatar_url.trim().is_empty() {
            sets.push("avatar_url = ?");
            params.push(SqlValue::Text(avatar_url.trim().to_owned()));
        }
        if !display_name.trim().is_empty() {
            sets.push("display_name = ?");
            params.push(SqlValue::Text(display_name.trim().to_owned()));
        }
        if sets.is_empty() {
            return Ok(());
        }
        params.push(SqlValue::Integer(target_id));
        let touches_display = !display_name.trim().is_empty();
        self.db
            .execute_with_options(
                &format!("UPDATE targets SET {} WHERE id = ?", sets.join(", ")),
                params,
                Some(touches_display),
                false,
            )
            .await?;
        Ok(())
    }

    pub async fn mark_unchecked_target_baseline_pending(
        &self,
        target_id: i64,
    ) -> anyhow::Result<()> {
        self.db
            .execute_with_options(
                "UPDATE targets SET baseline_pending = 1 WHERE id = ? AND last_checked_at IS NULL",
                (target_id,),
                Some(false),
                false,
            )
            .await?;
        Ok(())
    }

    pub async fn update_target_profile_by_username(
        &self,
        username: &str,
        target_type: &str,
        avatar_url: &str,
        display_name: &str,
        site: &str,
    ) -> anyhow::Result<()> {
        let mut sets = Vec::new();
        let mut params: Vec<SqlValue> = Vec::new();
        if !avatar_url.trim().is_empty() {
            sets.push("avatar_url = ?");
            params.push(SqlValue::Text(avatar_url.trim().to_owned()));
        }
        if !display_name.trim().is_empty() {
            sets.push("display_name = ?");
            params.push(SqlValue::Text(display_name.trim().to_owned()));
        }
        if sets.is_empty() {
            return Ok(());
        }
        let norm_site = normalize_site(site);
        let norm_type = if target_type.is_empty() {
            "model".to_owned()
        } else {
            target_type.trim().to_lowercase()
        };
        params.push(SqlValue::Text(norm_site));
        params.push(SqlValue::Text(username.trim().to_owned()));
        params.push(SqlValue::Text(norm_type));
        self.db
            .execute(
                &format!(
                    "UPDATE targets SET {} WHERE site = ? AND LOWER(username) = LOWER(?) AND target_type = ?",
                    sets.join(", ")
                ),
                params,
            )
            .await?;
        Ok(())
    }

    pub async fn update_target_avatar(
        &self,
        target_id: i64,
        avatar_url: &str,
    ) -> anyhow::Result<()> {
        self.update_target_profile(target_id, avatar_url, "").await
    }

    pub async fn update_target_avatar_by_username(
        &self,
        username: &str,
        target_type: &str,
        avatar_url: &str,
        site: &str,
    ) -> anyhow::Result<()> {
        self.update_target_profile_by_username(username, target_type, avatar_url, "", site)
            .await
    }

    pub async fn update_target(
        &self,
        target_id: i64,
        patch: &Map<String, Value>,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let patch = patch.clone();
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx(move |conn| -> anyhow::Result<Option<Map<String, Value>>> {
                let Some(existing) = get_target_in(conn, target_id, &diag)? else {
                    return Ok(None);
                };
                let site = json_str_field(&existing, "site");
                let old_username = json_str_field(&existing, "username").trim().to_owned();
                let existing_type = json_str_field(&existing, "target_type");
                let old_type = if existing_type.is_empty() {
                    "model".to_owned()
                } else {
                    existing_type.trim().to_lowercase()
                };
                let mut fields: Vec<(String, SqlValue)> = Vec::new();
                for key in [
                    "username",
                    "target_type",
                    "preferred_quality",
                    "display_name",
                ] {
                    if let Some(value) = patch.get(key) {
                        let text = super::python_str_value(value).trim().to_owned();
                        let text = if key == "target_type" {
                            text.to_lowercase()
                        } else {
                            text
                        };
                        fields.push((key.to_owned(), SqlValue::Text(text)));
                    }
                }
                if let Some(value) = patch.get("enabled") {
                    fields.push((
                        "enabled".to_owned(),
                        SqlValue::Integer(i64::from(json_truthy(value))),
                    ));
                }
                if fields.is_empty() {
                    return Ok(Some(existing));
                }
                let sets = fields
                    .iter()
                    .map(|(key, _)| format!("{key} = ?"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let mut params: Vec<SqlValue> =
                    fields.iter().map(|(_, value)| value.clone()).collect();
                params.push(SqlValue::Integer(target_id));
                execute_sql(
                    conn,
                    &format!("UPDATE targets SET {sets} WHERE id = ?"),
                    params,
                )?;
                let find_text = |key: &str| -> Option<String> {
                    fields.iter().find_map(|(name, value)| {
                        if name == key {
                            if let SqlValue::Text(text) = value {
                                Some(text.clone())
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    })
                };
                let next_username =
                    find_text("username").unwrap_or_else(|| old_username.clone());
                let next_type = find_text("target_type").unwrap_or_else(|| old_type.clone());
                let username_changed = !old_username.is_empty()
                    && !next_username.is_empty()
                    && old_username.to_lowercase() != next_username.to_lowercase();
                if old_type != "liked"
                    && next_type != "liked"
                    && (username_changed || old_type != next_type)
                {
                    let mut history_set = "uploader = ?".to_owned();
                    let mut history_where = "site = ? AND LOWER(uploader) = LOWER(?)".to_owned();
                    let mut history_params: Vec<SqlValue> = vec![
                        SqlValue::Text(next_username.clone()),
                        SqlValue::Text(site.clone()),
                        SqlValue::Text(old_username.clone()),
                    ];
                    if old_type == "favorites" && next_type == "favorites" {
                        history_where.push_str(" AND LOWER(target_type) = 'favorites'");
                    } else if site == "pornhub"
                        && matches!(old_type.as_str(), "model" | "pornstar")
                        && matches!(next_type.as_str(), "model" | "pornstar")
                    {
                        history_set.push_str(
                            ", target_type = CASE WHEN LOWER(target_type) IN ('model', 'pornstar') THEN ? ELSE target_type END",
                        );
                        history_where
                            .push_str(" AND LOWER(target_type) NOT IN ('favorites', 'liked')");
                        history_params = vec![
                            SqlValue::Text(next_username.clone()),
                            SqlValue::Text(next_type.clone()),
                            SqlValue::Text(site.clone()),
                            SqlValue::Text(old_username.clone()),
                        ];
                    } else if site == "xhamster"
                        && old_type != "favorites"
                        && next_type != "favorites"
                    {
                        history_set.push_str(", target_type = ?");
                        history_where.push_str(&format!(" AND ({TARGET_IDENTITY_TYPE}) = ?"));
                        let identity_type = if old_type == "pornstar" {
                            "creator"
                        } else {
                            old_type.as_str()
                        };
                        history_params = vec![
                            SqlValue::Text(next_username.clone()),
                            SqlValue::Text(next_type.clone()),
                            SqlValue::Text(site.clone()),
                            SqlValue::Text(old_username.clone()),
                            SqlValue::Text(identity_type.to_owned()),
                        ];
                    } else {
                        return get_target_in(conn, target_id, &diag);
                    }
                    for table in ["videos", "job_items"] {
                        execute_sql(
                            conn,
                            &format!(
                                "UPDATE {table} SET {history_set} WHERE {history_where}"
                            ),
                            history_params.clone(),
                        )?;
                    }
                }
                get_target_in(conn, target_id, &diag)
            })
            .await
    }

    pub async fn mark_target_checked(
        &self,
        target_id: i64,
        new_count: i64,
        error: &str,
        new_viewkeys: Option<&[String]>,
    ) -> anyhow::Result<()> {
        let today_str = local_today_date();
        let today_start = local_day_start_utc();
        let error = error.to_owned();
        let new_viewkeys = new_viewkeys.map(|keys| keys.to_vec());
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<()> {
                    let existing = query_opt(
                        conn,
                        "
                        SELECT last_checked_at, last_new_count, today_new_date, today_new_count, today_new_viewkeys
                        FROM targets
                        WHERE id = ?
                        ",
                        (target_id,),
                    )?;
                    let mut prev_count = 0_i64;
                    let mut prev_vkeys: Vec<String> = Vec::new();
                    if let Some(existing) = existing {
                        let row_date = json_str_field(&existing, "today_new_date")
                            .trim()
                            .to_owned();
                        if row_date == today_str {
                            prev_count = json_i64_field(&existing, "today_new_count").max(0);
                            let raw_keys = json_str_field(&existing, "today_new_viewkeys");
                            let parsed: Option<Value> = serde_json::from_str(
                                if raw_keys.is_empty() { "[]" } else { &raw_keys },
                            )
                            .ok();
                            if let Some(Value::Array(items)) = parsed {
                                for item in items {
                                    let text = json_str_or_empty(&item).trim().to_owned();
                                    if !text.is_empty() {
                                        prev_vkeys.push(text);
                                    }
                                }
                            }
                        } else if row_date.is_empty() {
                            let checked_dt = parse_iso_utc(
                                existing.get("last_checked_at").and_then(Value::as_str),
                            );
                            if checked_dt.map(|dt| dt >= today_start).unwrap_or(false) {
                                prev_count =
                                    json_i64_field(&existing, "last_new_count").max(0);
                            }
                        }
                    }
                    let clean_new_count = new_count.max(0);
                    let (merged_vkeys, next_today_count) = if let Some(keys) = new_viewkeys {
                        let mut merged = prev_vkeys;
                        let mut seen: HashSet<String> = merged.iter().cloned().collect();
                        let mut added = 0_i64;
                        for raw_key in keys {
                            let vk = raw_key.trim().to_owned();
                            if !vk.is_empty() && seen.insert(vk.clone()) {
                                merged.push(vk);
                                added += 1;
                            }
                        }
                        let next = (merged.len() as i64).max(prev_count + added);
                        (merged, next)
                    } else {
                        (prev_vkeys, prev_count + clean_new_count)
                    };
                    let error_redacted = redact_with_diag(&diag, &error);
                    let keys_json = serde_json::to_string(&merged_vkeys)?;
                    execute_sql(
                        conn,
                        "
                        UPDATE targets
                        SET last_checked_at = ?,
                            last_new_count = ?,
                            last_error = ?,
                            today_new_date = ?,
                            today_new_count = ?,
                            today_new_viewkeys = ?
                        WHERE id = ?
                        ",
                        (
                            utc_now_iso(),
                            clean_new_count,
                            error_redacted,
                            today_str,
                            next_today_count,
                            keys_json,
                            target_id,
                        ),
                    )?;
                    Ok(())
                },
                false,
                false,
            )
            .await
    }

    /// Alias used by later phases for persisting a target scan result.
    pub async fn update_target_scan_result(
        &self,
        target_id: i64,
        new_count: i64,
        error: &str,
        new_viewkeys: Option<&[String]>,
    ) -> anyhow::Result<()> {
        self.mark_target_checked(target_id, new_count, error, new_viewkeys)
            .await
    }

    pub async fn reconcile_download_gaps(
        &self,
        job_id: i64,
        target_by_key: &HashMap<String, i64>,
        previously_incomplete: &HashSet<i64>,
        allow_clear: bool,
        extra_incomplete: Option<&HashSet<i64>>,
    ) -> anyhow::Result<()> {
        let unfinished = self
            .db
            .fetch_all(
                "SELECT i.viewkey FROM job_items i
                   WHERE i.job_id=? AND i.status IN ('failed', 'cancelled', 'pending', 'downloading', 'remuxing')
                     AND NOT EXISTS (SELECT 1 FROM videos v WHERE v.viewkey=i.viewkey AND v.site=i.site)",
                (job_id,),
            )
            .await?;
        let mut incomplete: HashSet<i64> = HashSet::new();
        for row in unfinished {
            let viewkey = row_str(&row, "viewkey");
            if let Some(target_id) = target_by_key.get(&viewkey) {
                incomplete.insert(*target_id);
            }
        }
        if let Some(extra) = extra_incomplete {
            incomplete.extend(extra.iter().copied());
        }
        let updates: Vec<(i64, i64)> = if allow_clear {
            previously_incomplete
                .symmetric_difference(&incomplete)
                .map(|target_id| (i64::from(incomplete.contains(target_id)), *target_id))
                .collect()
        } else {
            incomplete
                .difference(previously_incomplete)
                .map(|target_id| (1_i64, *target_id))
                .collect()
        };
        if !updates.is_empty() {
            self.db
                .executemany("UPDATE targets SET download_gap=? WHERE id=?", updates)
                .await?;
        }
        Ok(())
    }

    pub async fn set_target_download_gap(&self, target_id: i64, gap: i64) -> anyhow::Result<()> {
        self.db
            .execute(
                "UPDATE targets SET download_gap=? WHERE id=?",
                (gap, target_id),
            )
            .await?;
        Ok(())
    }

    pub async fn update_target_known_pages(
        &self,
        target_id: i64,
        known_pages: i64,
    ) -> anyhow::Result<()> {
        let clamped = known_pages.max(0);
        self.db
            .execute(
                "UPDATE targets SET known_pages=? WHERE id=?",
                (clamped, target_id),
            )
            .await?;
        Ok(())
    }

    pub async fn delete_target(&self, target_id: i64) -> anyhow::Result<bool> {
        let rowcount = self
            .db
            .execute_with_options("DELETE FROM targets WHERE id = ?", (target_id,), None, true)
            .await?;
        Ok(rowcount > 0)
    }
}
