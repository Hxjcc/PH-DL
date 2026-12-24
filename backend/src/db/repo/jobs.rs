//! Jobs & JobItems repository methods (port of the jobs section of `repo.py`).

use std::collections::{HashMap, HashSet};

use anyhow::anyhow;
use rusqlite::Connection;
use serde_json::{Map, Value};

use super::{
    DiagnosticHandle, Repository, job_scan_incomplete, job_uses_item_counts, json_i64_field,
    json_str_field, json_str_or_empty, json_truthy, parse_job_params, redact_with_diag,
    utc_now_iso,
};
use crate::db::pool::{SqlParams, SqlValue, execute_sql, executemany_sql, query_all, query_opt};
use crate::db::schema::{BASELINE_METADATA_FILTER, job_params_summary_json};

type JobDetail = (Option<Map<String, Value>>, Vec<Map<String, Value>>);
type BoundedJobDetail = (bool, Option<Map<String, Value>>, Vec<Map<String, Value>>);

const RECALCULATE_JOB_COUNTS: &str = "
    SELECT COUNT(*) AS total_items,
           COUNT(CASE WHEN status IN ('done', 'downloaded', 'uploading') THEN 1 END) AS done_items,
           COUNT(CASE WHEN status = 'done' THEN 1 END) AS uploaded_items,
           COUNT(CASE WHEN status = 'failed' THEN 1 END) AS failed_items,
           COUNT(CASE WHEN status = 'skipped' THEN 1 END) AS skipped_items
    FROM job_items WHERE job_id = ?
";

/// Input spec for creating job items.
#[derive(Debug, Clone)]
pub struct JobItemInput {
    pub site: String,
    pub viewkey: String,
    pub title: String,
    pub uploader: String,
    pub target_type: String,
    pub page_url: String,
    pub download_url: String,
    pub referer_url: String,
    pub quality: String,
    pub status: String,
    pub temp_path: String,
    pub local_path: String,
    pub bytes_downloaded: i64,
    pub bytes_total: i64,
    pub upload_requested: Option<bool>,
    pub error_message: String,
    pub published_at: String,
    pub duration_seconds: i64,
    pub video_format: String,
}

impl Default for JobItemInput {
    fn default() -> Self {
        Self {
            site: String::new(),
            viewkey: String::new(),
            title: String::new(),
            uploader: String::new(),
            target_type: String::new(),
            page_url: String::new(),
            download_url: String::new(),
            referer_url: String::new(),
            quality: String::new(),
            status: "pending".to_owned(),
            temp_path: String::new(),
            local_path: String::new(),
            bytes_downloaded: 0,
            bytes_total: 0,
            upload_requested: None,
            error_message: String::new(),
            published_at: String::new(),
            duration_seconds: 0,
            video_format: String::new(),
        }
    }
}

impl JobItemInput {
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

    pub fn with_target_type(mut self, target_type: impl Into<String>) -> Self {
        self.target_type = target_type.into();
        self
    }

    pub fn with_status(mut self, status: impl Into<String>) -> Self {
        self.status = status.into();
        self
    }

    pub fn with_download_url(mut self, url: impl Into<String>) -> Self {
        self.download_url = url.into();
        self
    }

    pub fn with_page_url(mut self, url: impl Into<String>) -> Self {
        self.page_url = url.into();
        self
    }

    pub fn with_error_message(mut self, error: impl Into<String>) -> Self {
        self.error_message = error.into();
        self
    }

    pub fn with_upload_requested(mut self, value: Option<bool>) -> Self {
        self.upload_requested = value;
        self
    }
}

fn redact_job_error(row: &mut Map<String, Value>, diag: &DiagnosticHandle) {
    let err = json_str_field(row, "error_message");
    if !err.is_empty() {
        row.insert(
            "error_message".to_owned(),
            Value::String(redact_with_diag(diag, &err)),
        );
    }
}

pub(super) fn get_job_in(
    conn: &Connection,
    job_id: i64,
    diag: &DiagnosticHandle,
) -> anyhow::Result<Option<Map<String, Value>>> {
    let mut row = query_opt(conn, "SELECT * FROM jobs WHERE id = ?", (job_id,))?;
    if let Some(row) = row.as_mut() {
        row.remove("params_summary_json");
        let params = parse_job_params(row.get("params_json").and_then(Value::as_str));
        row.insert("params".to_owned(), Value::Object(params));
        redact_job_error(row, diag);
    }
    Ok(row)
}

fn parse_resume_count(params: &Map<String, Value>) -> i64 {
    match params.get("resume_count") {
        None | Some(Value::Null) => 0,
        Some(Value::Bool(value)) => i64::from(*value),
        Some(Value::Number(number)) => number
            .as_i64()
            .or_else(|| number.as_f64().map(|v| v as i64))
            .unwrap_or(0),
        Some(Value::String(text)) => text.trim().parse::<i64>().unwrap_or(0),
        _ => 0,
    }
}

fn python_value_to_sql(value: Option<&Value>) -> SqlValue {
    match value {
        None | Some(Value::Null) => SqlValue::Null,
        Some(value) => SqlValue::from(value.clone()),
    }
}

fn refresh_counts_in(
    conn: &Connection,
    job_id: i64,
    only_changed: bool,
    minimum_total: i64,
    diag: &DiagnosticHandle,
) -> anyhow::Result<Option<Map<String, Value>>> {
    let Some(mut job) = get_job_in(conn, job_id, diag)? else {
        return Ok(None);
    };
    let counts_row = query_opt(conn, RECALCULATE_JOB_COUNTS, (job_id,))?
        .ok_or_else(|| anyhow!("failed to recompute job counts"))?;
    let mut total_items = json_i64_field(&counts_row, "total_items");
    let done_items = json_i64_field(&counts_row, "done_items");
    let mut uploaded_items = json_i64_field(&counts_row, "uploaded_items");
    let failed_items = json_i64_field(&counts_row, "failed_items");
    let skipped_items = json_i64_field(&counts_row, "skipped_items");
    if json_str_field(&job, "kind") == "enrich_metadata" {
        uploaded_items = 0;
        total_items = minimum_total.max(total_items);
    }
    let same = json_i64_field(&job, "total_items") == total_items
        && json_i64_field(&job, "done_items") == done_items
        && json_i64_field(&job, "uploaded_items") == uploaded_items
        && json_i64_field(&job, "failed_items") == failed_items
        && json_i64_field(&job, "skipped_items") == skipped_items;
    if same {
        return Ok(if only_changed { None } else { Some(job) });
    }
    let updated = query_opt(
        conn,
        "UPDATE jobs SET total_items=?, done_items=?, uploaded_items=?, failed_items=?, skipped_items=?,
               revision=revision+1 WHERE id=? RETURNING revision",
        (
            total_items,
            done_items,
            uploaded_items,
            failed_items,
            skipped_items,
            job_id,
        ),
    )?;
    let revision = updated
        .as_ref()
        .map(|row| json_i64_field(row, "revision"))
        .unwrap_or_else(|| json_i64_field(&job, "revision") + 1);
    job.insert("revision".to_owned(), Value::from(revision));
    job.insert("total_items".to_owned(), Value::from(total_items));
    job.insert("done_items".to_owned(), Value::from(done_items));
    job.insert("uploaded_items".to_owned(), Value::from(uploaded_items));
    job.insert("failed_items".to_owned(), Value::from(failed_items));
    job.insert("skipped_items".to_owned(), Value::from(skipped_items));
    Ok(Some(job))
}

fn finish_job_in(
    conn: &Connection,
    job: &Map<String, Value>,
    status: &str,
    message: &str,
    cancel_items: bool,
    diag: &DiagnosticHandle,
) -> anyhow::Result<Option<Map<String, Value>>> {
    let now = utc_now_iso();
    let job_id = json_i64_field(job, "id");
    let message = redact_with_diag(diag, message);
    let item_message = if !message.is_empty() {
        message.clone()
    } else if cancel_items {
        "已取消".to_owned()
    } else {
        "任务结束时条目尚未处理".to_owned()
    };
    let item_status = if cancel_items { "cancelled" } else { "failed" };
    let (item_rowcount, _) = execute_sql(
        conn,
        "
        UPDATE job_items SET status = ?, error_message = ?, updated_at = ?
        WHERE job_id = ? AND status IN ('pending', 'downloading', 'remuxing', 'uploading')
        ",
        (item_status, item_message.clone(), now.clone(), job_id),
    )?;
    let mut final_status = status.to_owned();
    let mut final_message = message;
    if item_rowcount > 0 && status == "completed" {
        final_status = "partial_failed".to_owned();
        final_message = item_message;
    }
    if job_uses_item_counts(job) {
        refresh_counts_in(conn, job_id, false, 0, diag)?;
    }
    let mut params = job
        .get("params")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    params.remove("resume_mode");
    let params_json = serde_json::to_string(&Value::Object(params.clone()))?;
    let summary = job_params_summary_json(&params);
    let (changed, _) = execute_sql(
        conn,
        "UPDATE jobs SET status = ?, error_message = ?, finished_at = ?, params_json = ?, \
         params_summary_json = ? WHERE id = ?",
        (
            final_status.clone(),
            final_message.clone(),
            now,
            params_json,
            summary,
            job_id,
        ),
    )?;
    if changed != 1 {
        return Err(anyhow!("任务终态未写入"));
    }
    if final_status == "completed" && json_str_field(job, "kind") == "baseline_sync" {
        let target_id = python_value_to_sql(params.get("target_id"));
        execute_sql(
            conn,
            "
            UPDATE targets
            SET baseline_pending = 0
            WHERE id = ?
              AND NOT EXISTS (
                  SELECT 1 FROM jobs
                  WHERE kind = 'baseline_sync'
                    AND id != ?
                    AND status IN ('queued', 'scanning', 'running')
                    AND CASE WHEN json_valid(params_json)
                        THEN CAST(json_extract(params_json, '$.target_id') AS INTEGER) END = targets.id
              )
            ",
            SqlParams::new(vec![target_id, SqlValue::Integer(job_id)]),
        )?;
    }
    let finished = get_job_in(conn, job_id, diag)?.ok_or_else(|| anyhow!("任务终态无法读回"))?;
    if json_str_field(&finished, "status") != final_status {
        return Err(anyhow!("任务终态读回不一致"));
    }
    Ok(Some(finished))
}

fn job_exceeds_item_limit_in(conn: &Connection, job_id: i64, limit: i64) -> anyhow::Result<bool> {
    Ok(query_opt(
        conn,
        "SELECT 1 FROM job_items WHERE job_id = ? LIMIT 1 OFFSET ?",
        (job_id, limit),
    )?
    .is_some())
}

/// Insert a queued job row inside an existing write transaction.
///
/// Shared by the regular enqueue path and the target + initial-baseline
/// atomic creation path so both produce identical rows and summaries.
pub(super) fn expand_queued_baseline_job_pages_in(
    conn: &Connection,
    job_id: i64,
    merged_pages: &str,
) -> anyhow::Result<bool> {
    let Some(row) = query_opt(
        conn,
        "SELECT params_json FROM jobs WHERE id = ? AND kind = 'baseline_sync' AND status = 'queued'",
        (job_id,),
    )?
    else {
        return Ok(false);
    };
    let mut params = parse_job_params(row.get("params_json").and_then(Value::as_str));
    params.insert("pages".to_owned(), Value::String(merged_pages.to_owned()));
    let params_json = serde_json::to_string(&Value::Object(params.clone()))?;
    let summary = job_params_summary_json(&params);
    let (changed, _) = execute_sql(
        conn,
        "UPDATE jobs SET params_json = ?, params_summary_json = ? WHERE id = ? AND status = 'queued'",
        (params_json, summary, job_id),
    )?;
    Ok(changed == 1)
}

pub(super) fn insert_queued_job_in(
    conn: &Connection,
    kind: &str,
    trigger: &str,
    label: &str,
    params: &Map<String, Value>,
    diag: &DiagnosticHandle,
) -> anyhow::Result<Map<String, Value>> {
    let params_json = serde_json::to_string(params)?;
    let summary = job_params_summary_json(params);
    let (_, job_id) = execute_sql(
        conn,
        "INSERT INTO jobs (kind, trigger, status, label, params_json, params_summary_json, created_at)
         VALUES (?, ?, 'queued', ?, ?, ?, ?)",
        (kind, trigger, label, params_json, summary, utc_now_iso()),
    )?;
    get_job_in(conn, job_id, diag)?.ok_or_else(|| anyhow!("created job could not be read back"))
}

impl Repository {
    pub async fn create_job(
        &self,
        kind: &str,
        label: &str,
        params: &Map<String, Value>,
    ) -> anyhow::Result<Map<String, Value>> {
        self.create_job_with_trigger(kind, label, params, "manual")
            .await
    }

    pub async fn create_job_with_trigger(
        &self,
        kind: &str,
        label: &str,
        params: &Map<String, Value>,
        trigger: &str,
    ) -> anyhow::Result<Map<String, Value>> {
        let (kind, label, trigger) = (kind.to_owned(), label.to_owned(), trigger.to_owned());
        let params = params.clone();
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx_opts(
                move |conn| insert_queued_job_in(conn, &kind, &trigger, &label, &params, &diag),
                false,
                false,
            )
            .await
    }

    pub async fn create_scheduled_job(
        &self,
        date: &str,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let date = date.to_owned();
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<Option<Map<String, Value>>> {
                    if Self::scheduler_last_run_date_in(conn)?.as_deref() == Some(date.as_str()) {
                        return Ok(None);
                    }
                    let now = utc_now_iso();
                    let (_, job_id) = execute_sql(
                        conn,
                        "INSERT INTO jobs (kind, trigger, label, created_at) VALUES ('auto_update', 'schedule', '定时自动追更', ?)",
                        (now.clone(),),
                    )?;
                    execute_sql(
                        conn,
                        "
                        INSERT INTO settings (key, value_json, updated_at) VALUES ('scheduler_state', ?, ?)
                        ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at
                        ",
                        (
                            serde_json::to_string(&serde_json::json!({"last_run_date": date}))?,
                            now,
                        ),
                    )?;
                    let job = get_job_in(conn, job_id, &diag)?
                        .ok_or_else(|| anyhow!("scheduled job could not be read back"))?;
                    Ok(Some(job))
                },
                false,
                false,
            )
            .await
    }

    pub async fn get_job(&self, job_id: i64) -> anyhow::Result<Option<Map<String, Value>>> {
        let row = self
            .db
            .fetch_one("SELECT * FROM jobs WHERE id = ?", (job_id,))
            .await?;
        Ok(row.map(|mut row| {
            row.remove("params_summary_json");
            let params = parse_job_params(row.get("params_json").and_then(Value::as_str));
            row.insert("params".to_owned(), Value::Object(params));
            redact_job_error(&mut row, &self.diagnostic);
            row
        }))
    }

    pub async fn list_jobs(&self, limit: i64) -> anyhow::Result<Vec<Map<String, Value>>> {
        let clamped = limit.clamp(1, 200);
        let rows = self
            .db
            .fetch_all(
                "
                SELECT id, kind, trigger, status, label, created_at, started_at, finished_at,
                       total_items, done_items, uploaded_items, failed_items, skipped_items, error_message, revision,
                       (export_text != '') AS has_export_text, COALESCE(params_summary_json, params_json) AS params_json
                FROM jobs
                ORDER BY CASE WHEN status IN ('running', 'scanning') THEN 0 WHEN status = 'queued' THEN 1 ELSE 2 END,
                         COALESCE(finished_at, created_at) DESC, id DESC LIMIT ?
                ",
                (clamped,),
            )
            .await?;
        let mut result = Vec::with_capacity(rows.len());
        for mut row in rows {
            let raw_params = row.remove("params_json").map(|value| match value {
                Value::String(text) => text,
                other => other.to_string(),
            });
            let params = parse_job_params(raw_params.as_deref());
            row.insert("params".to_owned(), Value::Object(params));
            let has_export = row.get("has_export_text").map(json_truthy).unwrap_or(false);
            row.insert("has_export_text".to_owned(), Value::Bool(has_export));
            redact_job_error(&mut row, &self.diagnostic);
            result.push(row);
        }
        Ok(result)
    }

    pub async fn list_jobs_default(&self) -> anyhow::Result<Vec<Map<String, Value>>> {
        self.list_jobs(30).await
    }

    pub async fn list_queued_job_ids(&self) -> anyhow::Result<Vec<i64>> {
        let rows = self
            .db
            .fetch_all("SELECT id FROM jobs WHERE status='queued' ORDER BY id", ())
            .await?;
        Ok(rows
            .into_iter()
            .map(|row| json_i64_field(&row, "id"))
            .collect())
    }

    pub async fn list_queued_jobs(&self) -> anyhow::Result<Vec<Map<String, Value>>> {
        let rows = self
            .db
            .fetch_all("SELECT * FROM jobs WHERE status='queued' ORDER BY id", ())
            .await?;
        let mut result = Vec::with_capacity(rows.len());
        for mut row in rows {
            row.remove("params_summary_json");
            let params = parse_job_params(row.get("params_json").and_then(Value::as_str));
            row.insert("params".to_owned(), Value::Object(params));
            redact_job_error(&mut row, &self.diagnostic);
            result.push(row);
        }
        Ok(result)
    }

    pub async fn queued_checkpoint_owner(&self) -> anyhow::Result<Option<i64>> {
        let row = self
            .db
            .fetch_one(
                "SELECT id FROM jobs WHERE status='queued' AND (
                    kind IN ('resume_temp', 'retry_items') OR
                    CASE WHEN json_valid(params_json) THEN json_extract(params_json, '$.resume_mode') IS NOT NULL END
                ) ORDER BY id LIMIT 1",
                (),
            )
            .await?;
        Ok(row.map(|row| json_i64_field(&row, "id")))
    }

    pub async fn claim_queued_job(
        &self,
        job_id: i64,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx_opts(
                move |conn| {
                    let (changed, _) = execute_sql(
                        conn,
                        "UPDATE jobs SET status='scanning', started_at=? WHERE id=? AND status='queued'",
                        (utc_now_iso(), job_id),
                    )?;
                    if changed == 0 {
                        return Ok(None);
                    }
                    let job = get_job_in(conn, job_id, &diag)?
                        .ok_or_else(|| anyhow!("claimed job could not be read back"))?;
                    Ok(Some(job))
                },
                false,
                false,
            )
            .await
    }

    pub async fn cancel_queued_job(
        &self,
        job_id: i64,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<Option<Map<String, Value>>> {
                    let Some(job) = get_job_in(conn, job_id, &diag)? else {
                        return Ok(None);
                    };
                    if json_str_field(&job, "status") != "queued" {
                        return Ok(None);
                    }
                    let mode = job
                        .get("params")
                        .and_then(Value::as_object)
                        .and_then(|params| params.get("resume_mode"))
                        .and_then(Value::as_str);
                    let message = if mode == Some("rescan") {
                        "用户取消排队任务，扫描未完成"
                    } else {
                        "用户取消排队任务"
                    };
                    finish_job_in(conn, &job, "cancelled", message, true, &diag)
                },
                false,
                false,
            )
            .await
    }

    pub async fn requeue_job_in_place(
        &self,
        job_id: i64,
        params_patch: &Map<String, Value>,
        clear_export_text: bool,
        item_resets: Option<&HashMap<i64, Map<String, Value>>>,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let params_patch = params_patch.clone();
        let item_resets = item_resets.cloned();
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<Option<Map<String, Value>>> {
                    let Some(row) = query_opt(
                        conn,
                        "SELECT params_json, kind FROM jobs WHERE id = ?",
                        (job_id,),
                    )? else {
                        return Ok(None);
                    };
                    // #30: replaying a check_updates job is a brand-new scan, so
                    // the previous export links and derived counts are stale.
                    // Other job kinds keep their counts (e.g. manual_urls
                    // requeue must preserve total_items/done_items).
                    let kind = row
                        .get("kind")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    let clear_export = clear_export_text || kind == "check_updates";
                    let mut params = parse_job_params(
                        row.get("params_json").and_then(Value::as_str),
                    );
                    let resume_count = parse_resume_count(&params);
                    for (key, value) in &params_patch {
                        params.insert(key.clone(), value.clone());
                    }
                    params.insert(
                        "resume_count".to_owned(),
                        Value::from(resume_count + 1),
                    );
                    let export_reset = if clear_export {
                        ", export_text = ''"
                    } else {
                        ""
                    };
                    let counts_reset = if kind == "check_updates" {
                        ", total_items = 0, done_items = 0, failed_items = 0"
                    } else {
                        ""
                    };
                    let sql = format!(
                        "UPDATE jobs SET status = 'queued', error_message = '', started_at = NULL, finished_at = NULL,
                                params_json = ?, params_summary_json = ? {export_reset}{counts_reset}
                           WHERE id = ? AND status NOT IN ('queued', 'scanning', 'running') RETURNING id"
                    );
                    let params_json =
                        serde_json::to_string(&Value::Object(params.clone()))?;
                    let summary = job_params_summary_json(&params);
                    if query_opt(
                        conn,
                        &sql,
                        (
                            params_json,
                            summary,
                            job_id,
                        ),
                    )?
                    .is_none()
                    {
                        return Ok(None);
                    }
                    if let Some(resets) = item_resets {
                        let now = utc_now_iso();
                        let mut rows: Vec<SqlParams> = Vec::with_capacity(resets.len());
                        for (item_id, patch) in resets {
                            rows.push(SqlParams::new(vec![
                                SqlValue::Text(now.clone()),
                                python_value_to_sql(patch.get("temp_path")),
                                python_value_to_sql(patch.get("bytes_downloaded")),
                                python_value_to_sql(patch.get("upload_requested")),
                                SqlValue::Integer(job_id),
                                SqlValue::Integer(item_id),
                            ]));
                        }
                        executemany_sql(
                            conn,
                            "
                            UPDATE job_items SET status = 'pending', error_message = '', updated_at = ?,
                                   temp_path = COALESCE(?, temp_path), bytes_downloaded = COALESCE(?, bytes_downloaded),
                                   upload_requested = COALESCE(?, upload_requested)
                            WHERE job_id = ? AND id = ?
                              AND (status IN ('failed', 'cancelled', 'pending', 'downloading', 'remuxing', 'uploading')
                                   OR (status = 'downloaded' AND upload_requested IS NOT 0))
                            ",
                            &rows,
                        )?;
                        refresh_counts_in(conn, job_id, false, 0, &diag)?;
                    }
                    let job = get_job_in(conn, job_id, &diag)?
                        .ok_or_else(|| anyhow!("requeued job could not be read back"))?;
                    Ok(Some(job))
                },
                false,
                false,
            )
            .await
    }

    pub async fn update_job(
        &self,
        job_id: i64,
        fields: &Map<String, Value>,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let allowed = [
            "status",
            "label",
            "total_items",
            "done_items",
            "uploaded_items",
            "failed_items",
            "skipped_items",
            "error_message",
            "export_text",
            "started_at",
            "finished_at",
        ];
        let fields = fields.clone();
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<Option<Map<String, Value>>> {
                    let mut sets: Vec<String> = Vec::new();
                    let mut params: Vec<SqlValue> = Vec::new();
                    for (key, value) in &fields {
                        if !allowed.contains(&key.as_str()) {
                            continue;
                        }
                        sets.push(format!("{key} = ?"));
                        if key == "error_message" {
                            params.push(SqlValue::Text(redact_with_diag(
                                &diag,
                                &json_str_or_empty(value),
                            )));
                        } else {
                            params.push(SqlValue::from(value.clone()));
                        }
                    }
                    if !sets.is_empty() {
                        params.push(SqlValue::Integer(job_id));
                        execute_sql(
                            conn,
                            &format!("UPDATE jobs SET {} WHERE id = ?", sets.join(", ")),
                            params,
                        )?;
                    }
                    get_job_in(conn, job_id, &diag)
                },
                false,
                false,
            )
            .await
    }

    pub async fn merge_job_params(
        &self,
        job_id: i64,
        patch: &Map<String, Value>,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let patch = patch.clone();
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<Option<Map<String, Value>>> {
                    let Some(job) = get_job_in(conn, job_id, &diag)? else {
                        return Ok(None);
                    };
                    let mut merged = job
                        .get("params")
                        .and_then(Value::as_object)
                        .cloned()
                        .unwrap_or_default();
                    for (key, value) in &patch {
                        merged.insert(key.clone(), value.clone());
                    }
                    execute_sql(
                        conn,
                        "UPDATE jobs SET params_json = ?, params_summary_json = ? WHERE id = ?",
                        (
                            serde_json::to_string(&Value::Object(merged.clone()))?,
                            job_params_summary_json(&merged),
                            job_id,
                        ),
                    )?;
                    get_job_in(conn, job_id, &diag)
                },
                false,
                false,
            )
            .await
    }

    pub async fn delete_job(&self, job_id: i64) -> anyhow::Result<(bool, String)> {
        let result = self.delete_jobs(&[job_id]).await?;
        let deleted_empty = result
            .get("deleted_ids")
            .and_then(Value::as_array)
            .map(Vec::is_empty)
            .unwrap_or(true);
        if !deleted_empty {
            return Ok((true, String::new()));
        }
        let active_empty = result
            .get("skipped_active_ids")
            .and_then(Value::as_array)
            .map(Vec::is_empty)
            .unwrap_or(true);
        if !active_empty {
            Ok((false, "active".to_owned()))
        } else {
            Ok((false, "not_found".to_owned()))
        }
    }

    pub async fn delete_jobs(&self, job_ids: &[i64]) -> anyhow::Result<Map<String, Value>> {
        let mut seen = HashSet::new();
        let mut unique: Vec<i64> = Vec::new();
        for job_id in job_ids {
            if seen.insert(*job_id) {
                unique.push(*job_id);
            }
        }
        if unique.is_empty() {
            let mut result = Map::new();
            result.insert("deleted_ids".to_owned(), Value::Array(Vec::new()));
            result.insert("skipped_active_ids".to_owned(), Value::Array(Vec::new()));
            return Ok(result);
        }
        let unique = unique;
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<Map<String, Value>> {
                    let mut deletable: Vec<i64> = Vec::new();
                    let mut skipped_active: Vec<i64> = Vec::new();
                    for chunk in unique.chunks(400) {
                        let placeholders = vec!["?"; chunk.len()].join(",");
                        let deleted = query_all(
                            conn,
                            &format!(
                                "DELETE FROM jobs WHERE id IN ({placeholders}) AND status NOT IN ('queued', 'scanning', 'running') RETURNING id"
                            ),
                            chunk.to_vec(),
                        )?;
                        let active = query_all(
                            conn,
                            &format!("SELECT id FROM jobs WHERE id IN ({placeholders})"),
                            chunk.to_vec(),
                        )?;
                        deletable.extend(
                            deleted
                                .iter()
                                .map(|row| json_i64_field(row, "id")),
                        );
                        skipped_active.extend(
                            active
                                .iter()
                                .map(|row| json_i64_field(row, "id")),
                        );
                    }
                    let mut result = Map::new();
                    result.insert(
                        "deleted_ids".to_owned(),
                        Value::Array(
                            deletable.into_iter().map(Value::from).collect(),
                        ),
                    );
                    result.insert(
                        "skipped_active_ids".to_owned(),
                        Value::Array(
                            skipped_active.into_iter().map(Value::from).collect(),
                        ),
                    );
                    Ok(result)
                },
                false,
                false,
            )
            .await
    }

    pub async fn prune_old_jobs(&self, max_finished_jobs: i64) -> anyhow::Result<i64> {
        if max_finished_jobs <= 0 {
            return Ok(0);
        }
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<i64> {
                    let (rowcount, _) = execute_sql(
                        conn,
                        "
                        DELETE FROM jobs WHERE id IN (
                            SELECT id FROM jobs
                            WHERE status NOT IN ('queued', 'scanning', 'running')
                              AND id NOT IN (
                                  SELECT latest.id
                                  FROM jobs AS latest
                                  JOIN targets AS t
                                    ON t.baseline_pending = 1
                                   AND t.id = CAST(
                                       json_extract(
                                           CASE WHEN json_valid(latest.params_json)
                                                THEN latest.params_json ELSE '{}' END,
                                           '$.target_id'
                                       ) AS INTEGER
                                   )
                                  WHERE latest.kind = 'baseline_sync'
                                    AND latest.status IN ('failed', 'cancelled')
                                    AND latest.id = (
                                        SELECT candidate.id
                                        FROM jobs AS candidate
                                        WHERE candidate.kind = 'baseline_sync'
                                          AND candidate.status IN ('failed', 'cancelled')
                                          AND CAST(
                                              json_extract(
                                                  CASE WHEN json_valid(candidate.params_json)
                                                       THEN candidate.params_json ELSE '{}' END,
                                                  '$.target_id'
                                              ) AS INTEGER
                                          ) = t.id
                                        ORDER BY COALESCE(candidate.finished_at, candidate.created_at) DESC,
                                                 candidate.id DESC
                                        LIMIT 1
                                    )
                              )
                            ORDER BY COALESCE(finished_at, created_at) DESC, id DESC LIMIT -1 OFFSET ?
                        )
                        ",
                        (max_finished_jobs,),
                    )?;
                    Ok(rowcount as i64)
                },
                false,
                false,
            )
            .await
    }

    pub async fn add_job_items(
        &self,
        job_id: i64,
        items: &[JobItemInput],
    ) -> anyhow::Result<Vec<Map<String, Value>>> {
        self.add_job_items_batch_opts(job_id, items, 200, false)
            .await
    }

    pub async fn add_job_items_batch(
        &self,
        job_id: i64,
        items: &[JobItemInput],
    ) -> anyhow::Result<Vec<Map<String, Value>>> {
        self.add_job_items_batch_opts(job_id, items, 200, false)
            .await
    }

    pub async fn add_job_items_batch_opts(
        &self,
        job_id: i64,
        items: &[JobItemInput],
        chunk_size: usize,
        return_ids_only: bool,
    ) -> anyhow::Result<Vec<Map<String, Value>>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let now = utc_now_iso();
        let mut arguments: Vec<SqlParams> = Vec::with_capacity(items.len());
        for spec in items {
            let raw_site = spec.site.trim();
            let item_site = if !raw_site.is_empty() {
                super::normalize_site(raw_site)
            } else {
                let inferred = super::infer_site_from_url(&spec.page_url);
                if inferred.is_empty() {
                    "pornhub".to_owned()
                } else {
                    inferred
                }
            };
            let target_type = if spec.target_type.is_empty() {
                if item_site == "xhamster" {
                    "creator".to_owned()
                } else {
                    "model".to_owned()
                }
            } else {
                spec.target_type.clone()
            };
            let upload_requested = spec
                .upload_requested
                .map(|value| SqlValue::Integer(i64::from(value)))
                .unwrap_or(SqlValue::Null);
            arguments.push(SqlParams::new(vec![
                SqlValue::Integer(job_id),
                SqlValue::Text(item_site),
                SqlValue::Text(spec.viewkey.clone()),
                SqlValue::Text(spec.title.clone()),
                SqlValue::Text(spec.uploader.clone()),
                SqlValue::Text(target_type),
                SqlValue::Text(spec.page_url.clone()),
                SqlValue::Text(spec.download_url.clone()),
                SqlValue::Text(spec.referer_url.clone()),
                SqlValue::Text(spec.quality.clone()),
                SqlValue::Text(spec.status.clone()),
                SqlValue::Text(spec.temp_path.clone()),
                SqlValue::Text(spec.local_path.clone()),
                SqlValue::Integer(spec.bytes_downloaded),
                SqlValue::Integer(spec.bytes_total),
                SqlValue::Text(now.clone()),
                upload_requested,
                SqlValue::Text(self.redact_diagnostic(&spec.error_message)),
                SqlValue::Text(spec.published_at.trim().to_owned()),
                SqlValue::Integer(spec.duration_seconds.max(0)),
                SqlValue::Text(spec.video_format.clone()),
            ]));
        }
        let insert_sql = "
            INSERT INTO job_items (
                job_id, site, viewkey, title, uploader, target_type, page_url,
                download_url, referer_url, quality, status, temp_path, local_path,
                bytes_downloaded, bytes_total, updated_at, upload_requested, error_message,
                published_at, duration_seconds, video_format
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ";
        let columns = if return_ids_only { "id, viewkey" } else { "*" };
        let step = chunk_size.max(1);
        let mut inserted: Vec<Map<String, Value>> = Vec::new();
        for chunk in arguments.chunks(step) {
            let chunk = chunk.to_vec();
            let rows = self
                .db
                .with_write_tx_opts(
                    move |conn| -> anyhow::Result<Vec<Map<String, Value>>> {
                        let last_id = query_opt(
                            conn,
                            "SELECT COALESCE(MAX(id), 0) AS last_id FROM job_items",
                            (),
                        )?
                        .map(|row| json_i64_field(&row, "last_id"))
                        .unwrap_or(0);
                        executemany_sql(conn, insert_sql, &chunk)?;
                        let rows = query_all(
                            conn,
                            &format!(
                                "SELECT {columns} FROM job_items WHERE job_id = ? AND id > ? ORDER BY id ASC"
                            ),
                            (job_id, last_id),
                        )?;
                        if rows.len() != chunk.len() {
                            return Err(anyhow!("job item batch did not insert every item"));
                        }
                        Ok(rows)
                    },
                    false,
                    false,
                )
                .await?;
            inserted.extend(rows);
        }
        Ok(inserted)
    }

    pub async fn add_job_item(
        &self,
        job_id: i64,
        item: &JobItemInput,
    ) -> anyhow::Result<Map<String, Value>> {
        let raw_site = item.site.trim();
        let item_site = if !raw_site.is_empty() {
            super::normalize_site(raw_site)
        } else {
            let inferred = super::infer_site_from_url(&item.page_url);
            if inferred.is_empty() {
                "pornhub".to_owned()
            } else {
                inferred
            }
        };
        let target_type = if item.target_type.is_empty() {
            if item_site == "xhamster" {
                "creator".to_owned()
            } else {
                "model".to_owned()
            }
        } else {
            item.target_type.clone()
        };
        let upload_requested = item
            .upload_requested
            .map(|value| SqlValue::Integer(i64::from(value)))
            .unwrap_or(SqlValue::Null);
        let item_id = self
            .db
            .execute(
                "
                INSERT INTO job_items (
                    job_id, site, viewkey, title, uploader, target_type, page_url,
                    download_url, referer_url, quality, status, temp_path, local_path,
                    bytes_downloaded, updated_at, upload_requested, error_message,
                    published_at, duration_seconds, video_format
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ",
                SqlParams::new(vec![
                    SqlValue::Integer(job_id),
                    SqlValue::Text(item_site),
                    SqlValue::Text(item.viewkey.clone()),
                    SqlValue::Text(item.title.clone()),
                    SqlValue::Text(item.uploader.clone()),
                    SqlValue::Text(target_type),
                    SqlValue::Text(item.page_url.clone()),
                    SqlValue::Text(item.download_url.clone()),
                    SqlValue::Text(item.referer_url.clone()),
                    SqlValue::Text(item.quality.clone()),
                    SqlValue::Text(item.status.clone()),
                    SqlValue::Text(item.temp_path.clone()),
                    SqlValue::Text(item.local_path.clone()),
                    SqlValue::Integer(item.bytes_downloaded),
                    SqlValue::Text(utc_now_iso()),
                    upload_requested,
                    SqlValue::Text(item.error_message.clone()),
                    SqlValue::Text(item.published_at.trim().to_owned()),
                    SqlValue::Integer(item.duration_seconds.max(0)),
                    SqlValue::Text(item.video_format.clone()),
                ]),
            )
            .await?;
        self.get_job_item(item_id)
            .await?
            .ok_or_else(|| anyhow!("inserted job item could not be read back"))
    }

    pub async fn get_job_item(&self, item_id: i64) -> anyhow::Result<Option<Map<String, Value>>> {
        self.db
            .fetch_one("SELECT * FROM job_items WHERE id = ?", (item_id,))
            .await
    }

    pub async fn get_job_items_by_ids(
        &self,
        item_ids: &[i64],
    ) -> anyhow::Result<HashMap<i64, Map<String, Value>>> {
        let mut seen = HashSet::new();
        let mut unique = Vec::new();
        for item_id in item_ids {
            if seen.insert(*item_id) {
                unique.push(*item_id);
            }
        }
        let mut result = HashMap::new();
        for chunk in unique.chunks(400) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let rows = self
                .db
                .fetch_all(
                    &format!("SELECT * FROM job_items WHERE id IN ({placeholders})"),
                    chunk.to_vec(),
                )
                .await?;
            for row in rows {
                result.insert(json_i64_field(&row, "id"), row);
            }
        }
        Ok(result)
    }

    pub async fn list_job_items(
        &self,
        job_id: i64,
        status: Option<&str>,
    ) -> anyhow::Result<Vec<Map<String, Value>>> {
        if let Some(status) = status {
            self.db
                .fetch_all(
                    "SELECT * FROM job_items WHERE job_id = ? AND status = ? ORDER BY id ASC",
                    (job_id, status),
                )
                .await
        } else {
            self.db
                .fetch_all(
                    "SELECT * FROM job_items WHERE job_id = ? ORDER BY id ASC",
                    (job_id,),
                )
                .await
        }
    }

    pub async fn list_retryable_job_items(
        &self,
        job_id: i64,
        auto_upload: bool,
    ) -> anyhow::Result<Vec<Map<String, Value>>> {
        self.db
            .fetch_all(
                "
                SELECT * FROM job_items WHERE job_id = ?
                  AND (status IN ('failed', 'cancelled', 'pending', 'downloading', 'remuxing', 'uploading')
                       OR (? AND status = 'downloaded' AND upload_requested IS NOT 0))
                ORDER BY id ASC
                ",
                (job_id, i64::from(auto_upload)),
            )
            .await
    }

    pub async fn job_exceeds_item_limit(&self, job_id: i64, limit: i64) -> anyhow::Result<bool> {
        let row = self
            .db
            .fetch_one(
                "SELECT 1 FROM job_items WHERE job_id = ? LIMIT 1 OFFSET ?",
                (job_id, limit),
            )
            .await?;
        Ok(row.is_some())
    }

    pub fn job_exceeds_item_limit_in(
        conn: &Connection,
        job_id: i64,
        limit: i64,
    ) -> anyhow::Result<bool> {
        job_exceeds_item_limit_in(conn, job_id, limit)
    }

    pub async fn get_job_detail(
        &self,
        job_id: i64,
    ) -> anyhow::Result<(Option<Map<String, Value>>, Vec<Map<String, Value>>)> {
        let diag = self.diagnostic.clone();
        self.db
            .with_read(move |conn| -> anyhow::Result<JobDetail> {
                let job = get_job_in(conn, job_id, &diag)?;
                let mut items = if job.is_some() {
                    query_all(
                        conn,
                        "SELECT * FROM job_items WHERE job_id = ? ORDER BY id ASC",
                        (job_id,),
                    )?
                } else {
                    Vec::new()
                };
                for item in &mut items {
                    redact_job_error(item, &diag);
                }
                Ok((job, items))
            })
            .await
    }

    /// Read a job detail and its items inside one deferred read snapshot,
    /// returning `use_pagination = true` when more than `limit` items exist.
    pub async fn get_job_detail_bounded(
        &self,
        job_id: i64,
        limit: i64,
    ) -> anyhow::Result<BoundedJobDetail> {
        let diag = self.diagnostic.clone();
        self.db
            .with_read(move |conn| -> anyhow::Result<BoundedJobDetail> {
                if job_exceeds_item_limit_in(conn, job_id, limit)? {
                    return Ok((true, None, Vec::new()));
                }
                let job = get_job_in(conn, job_id, &diag)?;
                let mut items = if job.is_some() {
                    query_all(
                        conn,
                        "SELECT * FROM job_items WHERE job_id = ? ORDER BY id ASC",
                        (job_id,),
                    )?
                } else {
                    Vec::new()
                };
                for item in &mut items {
                    redact_job_error(item, &diag);
                }
                Ok((false, job, items))
            })
            .await
    }

    pub async fn get_job_detail_page(
        &self,
        job_id: i64,
        page: i64,
        page_size: i64,
        status: &str,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let status_filter = {
            let raw = status.trim();
            if raw == "all" {
                String::new()
            } else {
                raw.to_owned()
            }
        };
        let raw_page_size = if page_size == 0 { 50 } else { page_size };
        let safe_page_size = raw_page_size.clamp(1, 200);
        let req_page = page.max(1);
        let diag = self.diagnostic.clone();
        self.db
            .with_read(move |conn| -> anyhow::Result<Option<Map<String, Value>>> {
                let Some(job) = get_job_in(conn, job_id, &diag)? else {
                    return Ok(None);
                };
                let count_rows = query_all(
                    conn,
                    "SELECT status, COUNT(*) AS cnt FROM job_items WHERE job_id = ? GROUP BY status",
                    (job_id,),
                )?;
                let mut status_counts = Map::new();
                let mut total_all = 0_i64;
                for row in count_rows {
                    let st = json_str_field(&row, "status").trim().to_owned();
                    let cnt = json_i64_field(&row, "cnt");
                    if !st.is_empty() && cnt > 0 {
                        status_counts.insert(st, Value::from(cnt));
                    }
                    total_all += cnt;
                }
                let filtered_total = if !status_filter.is_empty() {
                    status_counts
                        .get(&status_filter)
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                } else {
                    total_all
                };
                let max_page = 1_i64.max((filtered_total + safe_page_size - 1) / safe_page_size);
                let safe_page = req_page.min(max_page);
                let offset = (safe_page - 1) * safe_page_size;
                let mut items = if filtered_total == 0 {
                    Vec::new()
                } else if !status_filter.is_empty() {
                    query_all(
                        conn,
                        "SELECT * FROM job_items WHERE job_id = ? AND status = ? ORDER BY id ASC LIMIT ? OFFSET ?",
                        (
                            job_id,
                            status_filter.clone(),
                            safe_page_size,
                            offset,
                        ),
                    )?
                } else {
                    query_all(
                        conn,
                        "SELECT * FROM job_items WHERE job_id = ? ORDER BY id ASC LIMIT ? OFFSET ?",
                        (job_id, safe_page_size, offset),
                    )?
                };
                for item in &mut items {
                    redact_job_error(item, &diag);
                }
                let mut result = Map::new();
                result.insert("job".to_owned(), Value::Object(job));
                result.insert(
                    "items".to_owned(),
                    Value::Array(items.into_iter().map(Value::Object).collect()),
                );
                result.insert("total".to_owned(), Value::from(filtered_total));
                result.insert("total_all".to_owned(), Value::from(total_all));
                result.insert("page".to_owned(), Value::from(safe_page));
                result.insert("page_size".to_owned(), Value::from(safe_page_size));
                result.insert(
                    "status".to_owned(),
                    Value::String(if status_filter.is_empty() {
                        "all".to_owned()
                    } else {
                        status_filter.clone()
                    }),
                );
                result.insert(
                    "status_counts".to_owned(),
                    Value::Object(status_counts),
                );
                Ok(Some(result))
            })
            .await
    }

    pub async fn find_temp_job_item(
        &self,
        viewkey: &str,
        temp_path: &str,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        self.db
            .fetch_one(
                "
                SELECT i.*, j.params_json FROM job_items i JOIN jobs j ON j.id=i.job_id
                WHERE i.viewkey=? AND i.temp_path=? ORDER BY i.id DESC LIMIT 1
                ",
                (viewkey, temp_path),
            )
            .await
    }

    pub(super) fn job_item_update(
        &self,
        item_id: i64,
        fields: &Map<String, Value>,
    ) -> (String, Vec<SqlValue>) {
        let allowed = [
            "site",
            "viewkey",
            "title",
            "uploader",
            "target_type",
            "download_url",
            "referer_url",
            "quality",
            "status",
            "temp_path",
            "local_path",
            "bytes_downloaded",
            "bytes_total",
            "retry_count",
            "error_message",
            "upload_requested",
            "published_at",
            "video_format",
            "duration_seconds",
        ];
        let mut sets: Vec<String> = vec![
            "updated_at = ?".to_owned(),
            "revision = revision + 1".to_owned(),
        ];
        let mut params: Vec<SqlValue> = vec![SqlValue::Text(utc_now_iso())];
        for (key, value) in fields {
            if !allowed.contains(&key.as_str()) {
                continue;
            }
            sets.push(format!("{key} = ?"));
            if key == "error_message" {
                params.push(SqlValue::Text(redact_with_diag(
                    &self.diagnostic,
                    &json_str_or_empty(value),
                )));
            } else {
                params.push(SqlValue::from(value.clone()));
            }
        }
        params.push(SqlValue::Integer(item_id));
        let sql = format!(
            "UPDATE job_items SET {} WHERE id = ? RETURNING *",
            sets.join(", ")
        );
        (sql, params)
    }

    pub async fn update_job_item(
        &self,
        item_id: i64,
        fields: &Map<String, Value>,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let (sql, params) = self.job_item_update(item_id, fields);
        let mut item = self.db.execute_returning(&sql, params).await?;
        if let Some(item) = item.as_mut() {
            redact_job_error(item, &self.diagnostic);
        }
        Ok(item)
    }

    pub async fn cancel_job_uploads(
        &self,
        job_id: i64,
        item_ids: &[i64],
        message: &str,
    ) -> anyhow::Result<()> {
        let reason = self.redact_diagnostic(message);
        let now = utc_now_iso();
        let rows: Vec<SqlParams> = item_ids
            .iter()
            .map(|item_id| {
                SqlParams::new(vec![
                    SqlValue::Text(reason.clone()),
                    SqlValue::Text(now.clone()),
                    SqlValue::Integer(job_id),
                    SqlValue::Integer(*item_id),
                ])
            })
            .collect();
        if rows.is_empty() {
            return Ok(());
        }
        self.db
            .executemany(
                "
                UPDATE job_items SET status = 'cancelled', error_message = ?, updated_at = ?
                WHERE job_id = ? AND id = ? AND status IN ('downloaded', 'uploading')
                ",
                rows,
            )
            .await?;
        Ok(())
    }

    pub async fn bulk_skip_job_items(
        &self,
        job_id: i64,
        entries: &[(i64, String, String)],
    ) -> anyhow::Result<usize> {
        if entries.is_empty() {
            return Ok(0);
        }
        let now = utc_now_iso();
        let rows: Vec<SqlParams> = entries
            .iter()
            .map(|(item_id, temp_path, error_message)| {
                SqlParams::new(vec![
                    SqlValue::Text(temp_path.clone()),
                    SqlValue::Text(self.redact_diagnostic(error_message)),
                    SqlValue::Text(now.clone()),
                    SqlValue::Integer(job_id),
                    SqlValue::Integer(*item_id),
                ])
            })
            .collect();
        let count = rows.len();
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<()> {
                    executemany_sql(
                        conn,
                        "
                        UPDATE job_items
                        SET status = 'skipped', temp_path = ?, error_message = ?, updated_at = ?
                        WHERE job_id = ? AND id = ?
                        ",
                        &rows,
                    )?;
                    Ok(())
                },
                false,
                false,
            )
            .await?;
        Ok(count)
    }

    pub async fn bulk_cancel_pending_job_items(
        &self,
        job_id: i64,
        item_ids: Option<&[i64]>,
        error_message: &str,
    ) -> anyhow::Result<usize> {
        let now = utc_now_iso();
        let Some(item_ids) = item_ids else {
            self.db
                .execute(
                    "
                    UPDATE job_items
                    SET status = 'cancelled', error_message = ?, updated_at = ?
                    WHERE job_id = ? AND status = 'pending'
                    ",
                    (error_message, now, job_id),
                )
                .await?;
            return Ok(1);
        };
        let mut seen = HashSet::new();
        let mut ids = Vec::new();
        for item_id in item_ids {
            if seen.insert(*item_id) {
                ids.push(*item_id);
            }
        }
        if ids.is_empty() {
            return Ok(0);
        }
        let count = ids.len();
        let error_message = error_message.to_owned();
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<()> {
                    for chunk in ids.chunks(400) {
                        let placeholders = vec!["?"; chunk.len()].join(",");
                        let mut params: Vec<SqlValue> = vec![
                            SqlValue::Text(error_message.clone()),
                            SqlValue::Text(now.clone()),
                            SqlValue::Integer(job_id),
                        ];
                        params.extend(
                            chunk.iter().copied().map(SqlValue::Integer),
                        );
                        execute_sql(
                            conn,
                            &format!(
                                "UPDATE job_items
                                   SET status = 'cancelled', error_message = ?, updated_at = ?
                                   WHERE job_id = ? AND status = 'pending' AND id IN ({placeholders})"
                            ),
                            params,
                        )?;
                    }
                    Ok(())
                },
                false,
                false,
            )
            .await?;
        Ok(count)
    }

    pub async fn recalculate_job_counts(
        &self,
        job_id: i64,
        only_changed: bool,
        minimum_total: i64,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx_opts(
                move |conn| refresh_counts_in(conn, job_id, only_changed, minimum_total, &diag),
                false,
                true,
            )
            .await
    }

    pub async fn recompute_job_counts(
        &self,
        job_id: i64,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        self.recalculate_job_counts(job_id, false, 0).await
    }

    pub async fn finish_job(
        &self,
        job_id: i64,
        status: &str,
        error_message: &str,
        cancel_items: bool,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        self.finish_job_with_callbacks(job_id, status, error_message, cancel_items, None, None)
            .await
    }

    pub async fn finish_job_with_callbacks(
        &self,
        job_id: i64,
        status: &str,
        error_message: &str,
        cancel_items: bool,
        cancel_requested: Option<Box<dyn FnOnce() -> bool + Send>>,
        on_finalizing: Option<Box<dyn FnOnce() + Send>>,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let status = status.to_owned();
        let error_message = error_message.to_owned();
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx(move |conn| -> anyhow::Result<Option<Map<String, Value>>> {
                let Some(job) = get_job_in(conn, job_id, &diag)? else {
                    return Ok(None);
                };
                let job_status = json_str_field(&job, "status");
                if job_status != "scanning" && job_status != "running" {
                    return Ok(None);
                }
                if let Some(callback) = on_finalizing {
                    callback();
                }
                let mut final_status = status;
                let mut final_message = error_message;
                let mut final_cancel = cancel_items;
                if final_status != "cancelled"
                    && let Some(callback) = cancel_requested
                    && callback()
                {
                    let job_error = json_str_field(&job, "error_message");
                    let unfinished_scan = job_scan_incomplete(&job)
                        || job_error.contains("扫描未完成")
                        || job_error.contains("目标检查失败");
                    final_status = "cancelled".to_owned();
                    final_cancel = true;
                    final_message = if unfinished_scan {
                        "扫描未完成，已取消".to_owned()
                    } else {
                        "已取消".to_owned()
                    };
                }
                finish_job_in(
                    conn,
                    &job,
                    &final_status,
                    &final_message,
                    final_cancel,
                    &diag,
                )
            })
            .await
    }

    pub async fn reset_failed_or_cancelled_items(&self, job_id: i64) -> anyhow::Result<usize> {
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<usize> {
                    let (rowcount, _) = execute_sql(
                        conn,
                        "UPDATE job_items SET status = 'pending', error_message = '', updated_at = ? \
                         WHERE job_id = ? AND status IN ('failed', 'cancelled')",
                        (utc_now_iso(), job_id),
                    )?;
                    refresh_counts_in(conn, job_id, false, 0, &diag)?;
                    Ok(rowcount)
                },
                false,
                false,
            )
            .await
    }

    pub async fn mark_job_items_cancelled(
        &self,
        job_id: i64,
        error_message: &str,
        item_ids: Option<&[i64]>,
    ) -> anyhow::Result<usize> {
        let message = self.redact_diagnostic(error_message);
        let now = utc_now_iso();
        let ids = item_ids.map(|ids| ids.to_vec());
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<usize> {
                    match ids {
                        None => {
                            let (rowcount, _) = execute_sql(
                                conn,
                                "UPDATE job_items SET status = 'cancelled', error_message = ?, updated_at = ?
                                   WHERE job_id = ? AND status IN ('pending', 'downloading', 'remuxing', 'uploading')",
                                (message, now, job_id),
                            )?;
                            Ok(rowcount)
                        }
                        Some(ids) => {
                            let mut total = 0;
                            let mut unique = HashSet::new();
                            let ids: Vec<i64> = ids
                                .into_iter()
                                .filter(|id| unique.insert(*id))
                                .collect();
                            for chunk in ids.chunks(400) {
                                let placeholders = vec!["?"; chunk.len()].join(",");
                                let mut params: Vec<SqlValue> = vec![
                                    SqlValue::Text(message.clone()),
                                    SqlValue::Text(now.clone()),
                                    SqlValue::Integer(job_id),
                                ];
                                params.extend(
                                    chunk.iter().copied().map(SqlValue::Integer),
                                );
                                let (rowcount, _) = execute_sql(
                                    conn,
                                    &format!(
                                        "UPDATE job_items SET status = 'cancelled', error_message = ?, updated_at = ?
                                           WHERE job_id = ? AND status IN ('pending', 'downloading', 'remuxing', 'uploading')
                                             AND id IN ({placeholders})"
                                    ),
                                    params,
                                )?;
                                total += rowcount;
                            }
                            Ok(total)
                        }
                    }
                },
                false,
                false,
            )
            .await
    }

    pub async fn has_active_job_for_viewkey(&self, viewkey: &str) -> anyhow::Result<bool> {
        let row = self
            .db
            .fetch_one(
                "SELECT 1 AS hit FROM job_items i JOIN jobs j ON j.id = i.job_id
                   WHERE i.viewkey = ? AND j.status IN ('queued', 'scanning', 'running') LIMIT 1",
                (viewkey,),
            )
            .await?;
        Ok(row.is_some())
    }

    pub async fn reconcile_metadata_job_items(&self, job_id: i64) -> anyhow::Result<()> {
        let sql = format!(
            "
            UPDATE job_items
            SET status = CASE WHEN NOT EXISTS (
                    SELECT 1 FROM videos WHERE videos.viewkey = job_items.viewkey AND videos.status = 'baseline'
                ) THEN 'skipped' WHEN EXISTS (
                    SELECT 1 FROM videos WHERE videos.viewkey = job_items.viewkey AND {BASELINE_METADATA_FILTER}
                ) THEN 'pending' ELSE 'done' END,
                error_message = '', updated_at = ?
            WHERE job_id = ? AND status IN ('pending', 'failed', 'cancelled')
            "
        );
        self.db
            .execute_with_options(&sql, (utc_now_iso(), job_id), Some(false), false)
            .await?;
        Ok(())
    }

    pub async fn recover_interrupted_jobs(&self) -> anyhow::Result<usize> {
        let diag = self.diagnostic.clone();
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<usize> {
                    let mut active = query_all(
                        conn,
                        "SELECT id, kind, status, error_message, params_json FROM jobs WHERE status IN ('scanning', 'running')",
                        (),
                    )?;
                    let count = active.len();
                    for job in &mut active {
                        let params =
                            parse_job_params(job.get("params_json").and_then(Value::as_str));
                        job.insert("params".to_owned(), Value::Object(params));
                        let mut message = "服务重启中断，可点击续传或重试".to_owned();
                        let job_error = json_str_field(job, "error_message");
                        if job_scan_incomplete(job)
                            || job_error.contains("扫描未完成")
                            || job_error.contains("目标检查失败")
                        {
                            message = format!("扫描未完成，{message}");
                        }
                        finish_job_in(conn, job, "cancelled", &message, true, &diag)?;
                    }
                    Ok(count)
                },
                false,
                false,
            )
            .await
    }
}
