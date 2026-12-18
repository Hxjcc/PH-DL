//! WebSocket endpoint (`/api/ws`) for snapshots, live events, pings, and revocation.

use std::collections::HashMap;
use std::time::Duration;

use axum::extract::State;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Map, Value, json};
use tokio::sync::watch;

use crate::auth::AuthManager;
use crate::events::EventBus;
use crate::state::AppState;

fn snapshot_map_to_json(map: HashMap<i64, Map<String, Value>>) -> Value {
    let mut object = Map::new();
    for (id, entry) in map {
        object.insert(id.to_string(), Value::Object(entry));
    }
    Value::Object(object)
}

fn initial_snapshot(events: &EventBus) -> Value {
    json!({
        "type": "snapshot",
        "data": {
            "logs": events.recent_logs(200),
            "live_progress": snapshot_map_to_json(events.live_progress_snapshot()),
            "scheduler_status": snapshot_map_to_json(events.scheduler_status_snapshot()),
            "scan_status": snapshot_map_to_json(events.scan_status_snapshot()),
            "cancelling_jobs": events.cancelling_jobs_snapshot(),
        }
    })
}

pub async fn ws_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let allowed_origins = state.env.parsed_allowed_origins();
    if !AuthManager::verify_websocket_origin(&headers, &allowed_origins) {
        return (StatusCode::FORBIDDEN, "Forbidden origin").into_response();
    }

    if !state.auth.verify_websocket(&headers) {
        // Accept before closing so browsers receive close code 4401 instead of 1006.
        return ws.on_upgrade(move |mut socket| async move {
            let _ = socket
                .send(Message::Close(Some(CloseFrame {
                    code: 4401,
                    reason: Utf8Bytes::from_static("Unauthorized"),
                })))
                .await;
        });
    }

    let token = state.auth.extract_cookie_token(&headers);
    let invalidation = state.auth.subscribe_invalidation();
    ws.on_upgrade(move |socket| async move {
        run_socket(socket, state, token, invalidation).await;
    })
}

async fn send_json(
    sink: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    value: &Value,
) -> bool {
    let Ok(text) = serde_json::to_string(value) else {
        return false;
    };
    tokio::time::timeout(
        Duration::from_secs(15),
        sink.send(Message::Text(text.into())),
    )
    .await
    .is_ok_and(|result| result.is_ok())
}

async fn run_socket(
    socket: WebSocket,
    state: AppState,
    token: Option<String>,
    mut invalidation: watch::Receiver<u64>,
) {
    let queue = state.events.subscribe();
    let (mut sink, mut stream) = socket.split();

    let snapshot = initial_snapshot(&state.events);
    if !send_json(&mut sink, &snapshot).await {
        state.events.unsubscribe(&queue);
        return;
    }

    let mut ping_deadline = tokio::time::Instant::now() + Duration::from_secs(25);
    let mut session_invalidated = false;

    loop {
        if !state.auth.verify_token(token.as_deref()) {
            session_invalidated = true;
            break;
        }
        let invalidation_changed = invalidation.changed();
        let pop_future = queue.pop();
        let sleep = tokio::time::sleep_until(ping_deadline);
        tokio::pin!(invalidation_changed);
        tokio::pin!(pop_future);
        tokio::pin!(sleep);

        tokio::select! {
            biased;
            _ = state.shutdown.cancelled() => break,
            _ = &mut invalidation_changed => {
                session_invalidated = true;
                break;
            }
            incoming = stream.next() => {
                match incoming {
                    None | Some(Err(_)) => break,
                    Some(Ok(Message::Close(_))) => break,
                    Some(Ok(_)) => continue,
                }
            }
            event = &mut pop_future => {
                if !state.auth.verify_token(token.as_deref()) {
                    session_invalidated = true;
                    break;
                }
                if !send_json(&mut sink, &event).await {
                    break;
                }
                ping_deadline = tokio::time::Instant::now() + Duration::from_secs(25);
            }
            _ = &mut sleep => {
                if !state.auth.verify_token(token.as_deref()) {
                    session_invalidated = true;
                    break;
                }
                if !send_json(&mut sink, &json!({"type": "ping"})).await {
                    break;
                }
                ping_deadline = tokio::time::Instant::now() + Duration::from_secs(25);
            }
        }
    }

    state.events.unsubscribe(&queue);
    if session_invalidated {
        let _ = sink
            .send(Message::Close(Some(CloseFrame {
                code: 4401,
                reason: Utf8Bytes::from_static("Session invalidated"),
            })))
            .await;
    }
    let _ = sink.close().await;
}
