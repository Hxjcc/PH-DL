//! Settings-related repository methods (port of `repo.py` settings section).

use anyhow::{Context, anyhow};
use rand::Rng;
use rusqlite::Connection;
use serde_json::{Map, Value};

use super::{Repository, json_truthy, python_str_value, utc_now_iso};
use crate::config::RuntimeSettings;
use crate::db::pool::{Row, execute_sql, query_opt};

fn default_settings(rclone_bin: &str) -> RuntimeSettings {
    RuntimeSettings {
        rclone_bin: rclone_bin.to_owned(),
        ..RuntimeSettings::default()
    }
}

/// Result of loading the persisted runtime settings row.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum SettingsLoadState {
    /// No row exists yet (fresh installation); defaults may be used.
    Missing,
    /// The row decoded and validated successfully.
    Valid(RuntimeSettings),
    /// The row exists but cannot be decoded. `raw` keeps the original value so
    /// callers can repair it through a patch without replacing unrelated fields.
    Corrupted { raw: Value, error: String },
}

fn decode_settings_row(row: Option<&Row>, rclone_bin: &str) -> SettingsLoadState {
    let Some(row) = row else {
        return SettingsLoadState::Missing;
    };
    let raw = row.get("value_json").and_then(Value::as_str).unwrap_or("");
    let parsed: Value = match serde_json::from_str(raw) {
        Ok(parsed) => parsed,
        Err(error) => {
            return SettingsLoadState::Corrupted {
                raw: Value::String(raw.to_owned()),
                error: format!("配置 JSON 解析失败: {error}"),
            };
        }
    };
    let Value::Object(mut data) = parsed.clone() else {
        return SettingsLoadState::Corrupted {
            raw: parsed,
            error: "配置必须是 JSON 对象".to_owned(),
        };
    };
    RuntimeSettings::normalize_legacy_object(&mut data);
    data.insert(
        "rclone_bin".to_owned(),
        Value::String(rclone_bin.to_owned()),
    );
    match RuntimeSettings::from_json_value(&Value::Object(data)) {
        Ok(settings) => SettingsLoadState::Valid(settings),
        Err(error) => SettingsLoadState::Corrupted { raw: parsed, error },
    }
}

fn settings_payload_json(settings: &RuntimeSettings) -> String {
    let mut value = serde_json::to_value(settings).unwrap_or(Value::Null);
    if let Some(object) = value.as_object_mut() {
        object.remove("rclone_bin");
    }
    serde_json::to_string(&value).unwrap_or_else(|_| "{}".to_owned())
}

fn load_settings_in(conn: &Connection, rclone_bin: &str) -> anyhow::Result<SettingsLoadState> {
    let row = query_opt(
        conn,
        "SELECT value_json FROM settings WHERE key = ?",
        ("runtime",),
    )?;
    Ok(decode_settings_row(row.as_ref(), rclone_bin))
}

fn save_runtime_settings_in(conn: &Connection, settings: &RuntimeSettings) -> anyhow::Result<()> {
    execute_sql(
        conn,
        "
        INSERT INTO settings (key, value_json, updated_at) VALUES ('runtime', ?, ?)
        ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at
        ",
        (settings_payload_json(settings), utc_now_iso()),
    )?;
    Ok(())
}

fn scheduler_last_run_date_in(conn: &Connection) -> anyhow::Result<Option<String>> {
    let Some(row) = query_opt(
        conn,
        "SELECT value_json FROM settings WHERE key = ?",
        ("scheduler_state",),
    )?
    else {
        return Ok(None);
    };
    let raw = row
        .get("value_json")
        .and_then(Value::as_str)
        .unwrap_or("null");
    let parsed: Value = serde_json::from_str(raw)?;
    Ok(parsed
        .get("last_run_date")
        .filter(|value| json_truthy(value))
        .map(python_str_value))
}

fn cookie_field<'a>(settings: &'a RuntimeSettings, prefix: &str, suffix: &str) -> Option<&'a str> {
    match (prefix, suffix) {
        ("ph", "cookie") => Some(&settings.ph_cookie),
        ("ph", "logged_in_username") => Some(&settings.ph_logged_in_username),
        ("ph", "username") => Some(&settings.ph_username),
        ("ph", "password") => Some(&settings.ph_password),
        ("xh", "cookie") => Some(&settings.xh_cookie),
        ("xh", "logged_in_username") => Some(&settings.xh_logged_in_username),
        ("xh", "username") => Some(&settings.xh_username),
        ("xh", "password") => Some(&settings.xh_password),
        _ => None,
    }
}

fn parse_int_value(value: &Value) -> Option<u64> {
    match value {
        Value::Number(number) => number
            .as_u64()
            .or_else(|| number.as_i64().map(|v| v as u64)),
        Value::String(text) => text.trim().parse::<u64>().ok(),
        _ => None,
    }
}

impl Repository {
    pub async fn get_settings(&self) -> anyhow::Result<RuntimeSettings> {
        let row = self
            .db
            .fetch_one(
                "SELECT value_json FROM settings WHERE key = ?",
                ("runtime",),
            )
            .await?;
        let settings = match decode_settings_row(row.as_ref(), &self.rclone_bin) {
            SettingsLoadState::Missing => default_settings(&self.rclone_bin),
            SettingsLoadState::Valid(settings) => settings,
            SettingsLoadState::Corrupted { raw, .. } => {
                RuntimeSettings::salvage_from_raw(&raw, &self.rclone_bin)
            }
        };
        Ok(self.remember_settings(settings))
    }

    pub async fn save_settings(
        &self,
        mut settings: RuntimeSettings,
    ) -> anyhow::Result<RuntimeSettings> {
        settings.rclone_bin = self.rclone_bin.clone();
        self.db
            .execute(
                "
                INSERT INTO settings (key, value_json, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at
                ",
                ("runtime", settings_payload_json(&settings), utc_now_iso()),
            )
            .await?;
        Ok(self.remember_settings(settings))
    }

    pub async fn update_settings_patch(
        &self,
        patch: &Map<String, Value>,
    ) -> anyhow::Result<RuntimeSettings> {
        let (_, updated) = self.patch_settings(patch).await?;
        Ok(updated)
    }

    pub async fn patch_settings(
        &self,
        patch: &Map<String, Value>,
    ) -> anyhow::Result<(RuntimeSettings, RuntimeSettings)> {
        let rclone_bin = self.rclone_bin.clone();
        let patch = patch.clone();
        let (current, updated) = self
            .db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<(RuntimeSettings, RuntimeSettings)> {
                    match load_settings_in(conn, &rclone_bin)? {
                        SettingsLoadState::Missing => {
                            let current = default_settings(&rclone_bin);
                            let updated =
                                current.merge_update(&patch).map_err(anyhow::Error::msg)?;
                            save_runtime_settings_in(conn, &updated)?;
                            Ok((current, updated))
                        }
                        SettingsLoadState::Valid(current) => {
                            let updated =
                                current.merge_update(&patch).map_err(anyhow::Error::msg)?;
                            save_runtime_settings_in(conn, &updated)?;
                            Ok((current, updated))
                        }
                        SettingsLoadState::Corrupted { raw, error } => {
                            let updated = RuntimeSettings::merge_update_from_raw(
                                &raw, &patch, &rclone_bin,
                            )
                            .map_err(|merge_error| {
                                anyhow!(
                                    "配置数据损坏，无法应用更新: {merge_error}（当前配置错误: {error}）"
                                )
                            })?;
                            save_runtime_settings_in(conn, &updated)?;
                            let current =
                                RuntimeSettings::salvage_from_raw(&raw, &rclone_bin);
                            Ok((current, updated))
                        }
                    }
                },
                false,
                false,
            )
            .await?;
        let remembered_current = self.remember_settings(current);
        let remembered_updated = self.remember_settings(updated);
        Ok((remembered_current, remembered_updated))
    }

    pub async fn save_cookie_check(
        &self,
        prefix: &str,
        original: &RuntimeSettings,
        username: &str,
    ) -> anyhow::Result<Option<RuntimeSettings>> {
        let rclone_bin = self.rclone_bin.clone();
        let original = original.clone();
        let prefix = prefix.to_owned();
        let username = username.to_owned();
        enum Outcome {
            Superseded(RuntimeSettings),
            Unchanged(RuntimeSettings),
            Updated(RuntimeSettings, Box<RuntimeSettings>),
        }
        let outcome = self
            .db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<Outcome> {
                    let current = match load_settings_in(conn, &rclone_bin)? {
                        SettingsLoadState::Missing => default_settings(&rclone_bin),
                        SettingsLoadState::Valid(current) => current,
                        SettingsLoadState::Corrupted { error, .. } => {
                            return Err(anyhow!(
                                "配置数据损坏，已拒绝写入 Cookie 以免覆盖原设置: {error}"
                            ));
                        }
                    };
                    let username_key = format!("{prefix}_logged_in_username");
                    let mismatch_cookie = cookie_field(&current, &prefix, "cookie").unwrap_or("")
                        != cookie_field(&original, &prefix, "cookie").unwrap_or("");
                    if mismatch_cookie || current.proxy_url != original.proxy_url {
                        return Ok(Outcome::Superseded(current));
                    }
                    let current_username =
                        cookie_field(&current, &prefix, "logged_in_username").unwrap_or("");
                    if !username.is_empty() && username != current_username {
                        let mut patch = Map::new();
                        patch.insert(username_key, Value::String(username.clone()));
                        let updated = current.merge_update(&patch).map_err(anyhow::Error::msg)?;
                        save_runtime_settings_in(conn, &updated)?;
                        return Ok(Outcome::Updated(current, Box::new(updated)));
                    }
                    Ok(Outcome::Unchanged(current))
                },
                false,
                false,
            )
            .await?;
        match outcome {
            Outcome::Superseded(current) => {
                self.remember_settings(current);
                Ok(None)
            }
            Outcome::Unchanged(current) => {
                let current = self.remember_settings(current);
                Ok(Some(current))
            }
            Outcome::Updated(current, updated) => {
                self.remember_settings(current);
                let updated = self.remember_settings(*updated);
                Ok(Some(updated))
            }
        }
    }

    pub async fn save_refreshed_cookie(
        &self,
        prefix: &str,
        original: &RuntimeSettings,
        cookie: &str,
        username: &str,
    ) -> anyhow::Result<Option<RuntimeSettings>> {
        let rclone_bin = self.rclone_bin.clone();
        let original = original.clone();
        let prefix = prefix.to_owned();
        let cookie = cookie.to_owned();
        let username = username.to_owned();
        let outcome = self
            .db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<Option<(RuntimeSettings, RuntimeSettings)>> {
                    let current = match load_settings_in(conn, &rclone_bin)? {
                        SettingsLoadState::Missing => default_settings(&rclone_bin),
                        SettingsLoadState::Valid(current) => current,
                        SettingsLoadState::Corrupted { error, .. } => {
                            return Err(anyhow!(
                                "配置数据损坏，已拒绝写入 Cookie 以免覆盖原设置: {error}"
                            ));
                        }
                    };
                    let current_cookie = cookie_field(&current, &prefix, "cookie").unwrap_or("");
                    let original_cookie = cookie_field(&original, &prefix, "cookie").unwrap_or("");
                    let username_mismatch = cookie_field(&current, &prefix, "username")
                        .unwrap_or("")
                        != cookie_field(&original, &prefix, "username").unwrap_or("");
                    let password_mismatch = cookie_field(&current, &prefix, "password")
                        .unwrap_or("")
                        != cookie_field(&original, &prefix, "password").unwrap_or("");
                    if username_mismatch
                        || password_mismatch
                        || current.proxy_url != original.proxy_url
                        || (current_cookie != original_cookie && current_cookie != cookie)
                    {
                        return Ok(None);
                    }
                    let mut patch = Map::new();
                    patch.insert(format!("{prefix}_cookie"), Value::String(cookie.clone()));
                    if !username.is_empty() {
                        patch.insert(
                            format!("{prefix}_logged_in_username"),
                            Value::String(username.clone()),
                        );
                    }
                    let updated = current.merge_update(&patch).map_err(anyhow::Error::msg)?;
                    save_runtime_settings_in(conn, &updated)?;
                    Ok(Some((current, updated)))
                },
                false,
                false,
            )
            .await?;
        match outcome {
            None => Ok(None),
            Some((current, updated)) => {
                self.remember_settings(current);
                let updated = self.remember_settings(updated);
                Ok(Some(updated))
            }
        }
    }

    pub async fn get_scheduler_last_run_date(&self) -> anyhow::Result<Option<String>> {
        let row = self
            .db
            .fetch_one(
                "SELECT value_json FROM settings WHERE key = ?",
                ("scheduler_state",),
            )
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let Some(raw) = row.get("value_json").and_then(Value::as_str) else {
            return Ok(None);
        };
        let Ok(parsed) = serde_json::from_str::<Value>(raw) else {
            return Ok(None);
        };
        let Some(value) = parsed
            .as_object()
            .and_then(|object| object.get("last_run_date"))
        else {
            return Ok(None);
        };
        Ok(if json_truthy(value) {
            Some(python_str_value(value))
        } else {
            None
        })
    }

    pub async fn set_scheduler_last_run_date(&self, date_str: &str) -> anyhow::Result<()> {
        let payload = serde_json::to_string(&serde_json::json!({"last_run_date": date_str}))?;
        self.db
            .execute(
                "
                INSERT INTO settings (key, value_json, updated_at) VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at
                ",
                ("scheduler_state", payload, utc_now_iso()),
            )
            .await?;
        Ok(())
    }

    pub(crate) fn scheduler_last_run_date_in(conn: &Connection) -> anyhow::Result<Option<String>> {
        scheduler_last_run_date_in(conn)
    }

    /// Return the persisted session generation, creating a fresh random one on
    /// first use so old in-memory sessions cannot survive an upgrade.
    pub async fn get_auth_generation(&self) -> anyhow::Result<u64> {
        let generated = 1 + rand::thread_rng().gen_range(0_u64..(1_u64 << 60));
        self.db
            .with_write_tx_opts(
                move |conn| -> anyhow::Result<u64> {
                    execute_sql(
                        conn,
                        "INSERT OR IGNORE INTO settings (key,value_json,updated_at) VALUES (?,?,?)",
                        ("auth_generation", generated.to_string(), utc_now_iso()),
                    )?;
                    let row = query_opt(
                        conn,
                        "SELECT value_json FROM settings WHERE key='auth_generation'",
                        (),
                    )?
                    .ok_or_else(|| anyhow!("auth_generation setting missing"))?;
                    let value = row
                        .get("value_json")
                        .and_then(parse_int_value)
                        .ok_or_else(|| anyhow!("invalid auth_generation value"))?;
                    Ok(value)
                },
                false,
                false,
            )
            .await
    }

    pub async fn revoke_auth_sessions(&self) -> anyhow::Result<u64> {
        self.db
            .with_write_tx_opts(
                |conn| -> anyhow::Result<u64> {
                    execute_sql(
                        conn,
                        "UPDATE settings SET value_json=CAST(value_json AS INTEGER)+1, updated_at=? \
                         WHERE key='auth_generation'",
                        (utc_now_iso(),),
                    )?;
                    let row = query_opt(
                        conn,
                        "SELECT value_json FROM settings WHERE key='auth_generation'",
                        (),
                    )?
                    .ok_or_else(|| anyhow!("auth_generation setting missing"))?;
                    let value = row
                        .get("value_json")
                        .and_then(parse_int_value)
                        .ok_or_else(|| anyhow!("invalid auth_generation value"))?;
                    Ok(value)
                },
                false,
                false,
            )
            .await
            .with_context(|| "failed to revoke auth sessions")
    }
}
