//! ServerChan notification service and auto-update report builder.
//!
//! Semantic port of `backend/app/services/notifier.py`.

use std::time::Duration;

use serde_json::Value;
use wreq::redirect::Policy;

use crate::config::{RuntimeSettings, normalize_serverchan_api_url};
use crate::urlsplit::{quote, quote_plus, urlsplit};

/// Send a notification through ServerChan.
///
/// Returns `(ok, message)` matching the Python service's user-facing result.
pub async fn send_serverchan(
    title: &str,
    content: &str,
    settings: &RuntimeSettings,
    force: bool,
) -> (bool, String) {
    if !force && !settings.serverchan_enabled {
        return (false, "ServerChan 未启用".to_owned());
    }
    let send_key = settings.serverchan_send_key.trim();
    if send_key.is_empty() {
        return (false, "未配置 ServerChan SendKey".to_owned());
    }

    let base = match normalize_serverchan_api_url(&settings.serverchan_api_url) {
        Ok(base) => base,
        Err(err) => return (false, err),
    };
    let api_url = format!("{base}/{}.send", quote(send_key));
    let is_turbo = urlsplit(&api_url)
        .ok()
        .and_then(|parsed| parsed.hostname())
        .is_some_and(|host| host == "sctapi.ftqq.com");

    let mut builder = wreq::Client::builder()
        .redirect(Policy::none())
        .timeout(Duration::from_secs(15));
    builder = match settings.normalized_proxy() {
        Some(proxy_url) => match wreq::Proxy::all(proxy_url.as_str()) {
            Ok(proxy) => builder.proxy(proxy),
            Err(err) => return (false, format!("通知发送异常 ({})", client_error_kind(&err))),
        },
        None => builder.no_proxy(),
    };
    let client = match builder.build() {
        Ok(client) => client,
        Err(err) => return (false, format!("通知发送异常 ({})", client_error_kind(&err))),
    };

    let response = if is_turbo {
        let body = format!(
            "title={}&desp={}",
            quote_plus(title),
            quote_plus(&content.replace('\n', "\n\n"))
        );
        match client
            .post(&api_url)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await
        {
            Ok(response) => response,
            Err(err) => {
                return (
                    false,
                    format!("通知发送异常 ({})", request_error_kind(&err)),
                );
            }
        }
    } else {
        let query = format!("text={}&desp={}", quote_plus(title), quote_plus(content));
        let url = format!("{api_url}?{query}");
        match client.get(&url).send().await {
            Ok(response) => response,
            Err(err) => {
                return (
                    false,
                    format!("通知发送异常 ({})", request_error_kind(&err)),
                );
            }
        }
    };

    let status = response.status().as_u16();
    if !(200..300).contains(&status) {
        return (false, format!("ServerChan 返回 HTTP {status}"));
    }

    let body = match response.text().await {
        Ok(body) => body,
        Err(err) => {
            return (
                false,
                format!("通知发送异常 ({})", request_error_kind(&err)),
            );
        }
    };
    let data: Value = match serde_json::from_str(&body) {
        Ok(data) => data,
        Err(_) => return (false, "通知发送异常 (JSONDecodeError)".to_owned()),
    };
    let Some(object) = data.as_object() else {
        return (false, "通知发送异常 (AttributeError)".to_owned());
    };

    let is_zero = |value: Option<&Value>| -> bool {
        match value {
            Some(Value::Number(number)) => number.as_f64() == Some(0.0),
            _ => false,
        }
    };
    let ok = if is_turbo {
        let data_errno = match object.get("data") {
            None => None,
            Some(Value::Object(inner)) => inner.get("errno"),
            Some(_) => return (false, "通知发送异常 (AttributeError)".to_owned()),
        };
        is_zero(object.get("code")) && is_zero(data_errno)
    } else {
        is_zero(object.get("errno"))
    };

    if ok {
        return (true, "通知发送成功".to_owned());
    }
    let err_msg = truthy_string(object.get("message"))
        .or_else(|| truthy_string(object.get("errmsg")))
        .unwrap_or_else(|| "未知错误".to_owned());
    (
        false,
        settings.redact_diagnostic(&format!("ServerChan 返回错误: {err_msg}")),
    )
}

fn truthy_string(value: Option<&Value>) -> Option<String> {
    match value {
        None | Some(Value::Null) | Some(Value::Bool(false)) => None,
        Some(Value::String(text)) if text.is_empty() => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(Value::Number(number)) if number.as_f64() == Some(0.0) => None,
        Some(Value::Number(number)) => Some(number.to_string()),
        Some(Value::Bool(true)) => Some("True".to_owned()),
        Some(Value::Array(items)) if items.is_empty() => None,
        Some(Value::Object(map)) if map.is_empty() => None,
        Some(other) => Some(other.to_string()),
    }
}

fn request_error_kind(err: &wreq::Error) -> &'static str {
    if err.is_timeout() {
        "TimeoutError"
    } else {
        "ClientError"
    }
}

fn client_error_kind(_err: &wreq::Error) -> &'static str {
    "ClientError"
}

/// Build the ServerChan summary message for an auto-update run.
///
/// Inputs are ordered `(target_name, value)` lists so insertion order matches
/// Python's dictionaries.
pub fn build_auto_update_report(
    new_by_target: &[(String, i64)],
    uploaded_by_target: &[(String, i64)],
    failed_urls_by_target: &[(String, Vec<String>)],
) -> (String, String) {
    let title = "PH-DL 自动追更汇总".to_owned();
    let mut targets: Vec<String> = Vec::new();
    for (name, _) in new_by_target {
        if !targets.contains(name) {
            targets.push(name.clone());
        }
    }
    for (name, _) in uploaded_by_target {
        if !targets.contains(name) {
            targets.push(name.clone());
        }
    }
    for (name, _) in failed_urls_by_target {
        if !targets.contains(name) {
            targets.push(name.clone());
        }
    }
    if targets.is_empty() {
        return (title, "本次自动追更未发现新视频。".to_owned());
    }

    let lookup_i64 = |pairs: &[(String, i64)], name: &str| -> i64 {
        pairs
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| *value)
            .unwrap_or(0)
    };
    let mut lines = vec!["本次自动追更结果：".to_owned()];
    for (idx, name) in targets.iter().enumerate() {
        let n_new = lookup_i64(new_by_target, name);
        let n_up = lookup_i64(uploaded_by_target, name);
        let failed = failed_urls_by_target
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, urls)| urls.as_slice())
            .unwrap_or(&[]);
        let mut parts = vec![format!("新增 {n_new}"), format!("已上传 {n_up}")];
        if !failed.is_empty() {
            parts.push(format!("失败 {}", failed.len()));
        }
        lines.push(format!("{}. **{}**: {}", idx + 1, name, parts.join(", ")));
        for url in failed {
            lines.push(format!("   - 失败链接: {url}"));
        }
    }
    (title, lines.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_update_report_matches_python_format() {
        let (title, body) = build_auto_update_report(&[], &[], &[]);
        assert_eq!(title, "PH-DL 自动追更汇总");
        assert_eq!(body, "本次自动追更未发现新视频。");

        let (_, body) = build_auto_update_report(
            &[("alice".to_owned(), 2)],
            &[("alice".to_owned(), 1), ("bob".to_owned(), 3)],
            &[(
                "alice".to_owned(),
                vec!["https://www.pornhub.com/view_video.php?viewkey=v1".to_owned()],
            )],
        );
        assert_eq!(
            body,
            "本次自动追更结果：\n1. **alice**: 新增 2, 已上传 1, 失败 1\n   - 失败链接: https://www.pornhub.com/view_video.php?viewkey=v1\n2. **bob**: 新增 0, 已上传 3"
        );
    }

    #[tokio::test]
    async fn disabled_notifications_fail_before_network() {
        let settings = RuntimeSettings::default();
        let (ok, message) = send_serverchan("t", "c", &settings, false).await;
        assert!(!ok);
        assert_eq!(message, "ServerChan 未启用");

        let settings = RuntimeSettings {
            serverchan_send_key: "key".to_owned(),
            serverchan_api_url: "https://example.test".to_owned(),
            ..RuntimeSettings::default()
        };
        let (ok, message) = send_serverchan("t", "c", &settings, true).await;
        assert!(!ok);
        assert!(message.contains("官方"), "message={message}");
    }
}
