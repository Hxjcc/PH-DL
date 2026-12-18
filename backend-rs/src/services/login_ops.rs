//! Track UI-triggered background cookie refresh operations.
//!
//! Semantic port of `backend/app/services/login_ops.py`.

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Instant;

use futures_util::FutureExt;
use serde_json::{Map, Value, json};
use tokio::sync::watch;
use tokio::task::JoinHandle;

fn now_secs() -> f64 {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    START.elapsed().as_secs_f64()
}

/// Output accepted from a login runner. A plain `Value::Object` is used as-is;
/// non-object values are converted into a failure result matching Python.
pub trait LoginRunnerOutput {
    fn into_login_value(self) -> Value;
}

impl LoginRunnerOutput for Value {
    fn into_login_value(self) -> Value {
        self
    }
}

impl LoginRunnerOutput for Map<String, Value> {
    fn into_login_value(self) -> Value {
        Value::Object(self)
    }
}

struct OpState {
    started_at: f64,
    finished_at: f64,
    result: Option<Map<String, Value>>,
    running: bool,
    run_id: u64,
}

struct LoginOperation {
    site: String,
    state: Mutex<OpState>,
    done_tx: Mutex<watch::Sender<bool>>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl LoginOperation {
    fn new(site: &str) -> Self {
        let (done_tx, _) = watch::channel(false);
        Self {
            site: site.to_owned(),
            state: Mutex::new(OpState {
                started_at: 0.0,
                finished_at: 0.0,
                result: None,
                running: false,
                run_id: 0,
            }),
            done_tx: Mutex::new(done_tx),
            task: Mutex::new(None),
        }
    }

    fn snapshot(&self) -> Value {
        let (running, elapsed, result) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let running = state.running;
            let elapsed = if state.started_at == 0.0 {
                0.0
            } else {
                let end = if state.finished_at != 0.0 {
                    state.finished_at
                } else {
                    now_secs()
                };
                (end - state.started_at).max(0.0)
            };
            (running, elapsed, state.result.clone())
        };
        let rounded = (elapsed * 10.0).round() / 10.0;
        let mut body = Map::new();
        body.insert("site".to_owned(), Value::String(self.site.clone()));
        body.insert("running".to_owned(), Value::Bool(running));
        body.insert("has_result".to_owned(), Value::Bool(result.is_some()));
        body.insert("elapsed_seconds".to_owned(), json!(rounded));
        if running {
            body.insert(
                "message".to_owned(),
                Value::String("登录仍在进行中...".to_owned()),
            );
        } else if let Some(result) = result {
            for (key, value) in result {
                body.insert(key, value);
            }
        }
        Value::Object(body)
    }
}

struct RunGuard {
    op: Arc<LoginOperation>,
    run_id: u64,
    armed: bool,
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        {
            let mut state = self
                .op
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.run_id == self.run_id {
                // A cancelled Python task leaves the result empty and the task done.
                state.running = false;
            }
        }
        let sender = self
            .op
            .done_tx
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _ = sender.send(true);
    }
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "panic".to_owned()
    }
}

fn normalize_runner_value(
    value: Value,
    panic_payload: Option<Box<dyn Any + Send>>,
) -> Map<String, Value> {
    if let Some(payload) = panic_payload {
        let mut map = Map::new();
        map.insert("success".to_owned(), Value::Bool(false));
        map.insert(
            "message".to_owned(),
            Value::String(format!("登录任务异常: {}", panic_message(payload))),
        );
        return map;
    }
    match value {
        Value::Object(map) => map,
        _ => {
            let mut map = Map::new();
            map.insert("success".to_owned(), Value::Bool(false));
            map.insert(
                "message".to_owned(),
                Value::String("登录任务返回了异常结果".to_owned()),
            );
            map
        }
    }
}

/// Keep one background login per site and expose its latest result.
#[derive(Clone)]
pub struct LoginOperationManager {
    ops: Arc<Mutex<HashMap<String, Arc<LoginOperation>>>>,
}

impl Default for LoginOperationManager {
    fn default() -> Self {
        Self::new()
    }
}

impl LoginOperationManager {
    pub fn new() -> Self {
        Self {
            ops: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn operation(&self, site: &str) -> Arc<LoginOperation> {
        let mut ops = self
            .ops
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        ops.entry(site.to_owned())
            .or_insert_with(|| Arc::new(LoginOperation::new(site)))
            .clone()
    }

    pub fn snapshot(&self, site: &str) -> Value {
        self.operation(site).snapshot()
    }

    pub fn is_running(&self, site: &str) -> bool {
        let operation = self.operation(site);
        let state = operation
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.running
    }

    /// Start a login unless one is already running for this site.
    pub async fn start<F, Fut, R>(&self, site: &str, runner: F, wait: bool) -> Value
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: LoginRunnerOutput + Send + 'static,
    {
        let op = self.operation(site);
        let (started, mut done_rx) = {
            let mut state = op
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if !state.running {
                state.run_id = state.run_id.wrapping_add(1);
                let run_id = state.run_id;
                state.result = None;
                state.started_at = now_secs();
                state.finished_at = 0.0;
                state.running = true;
                let (sender, receiver) = watch::channel(false);
                {
                    let mut done_tx = op
                        .done_tx
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    *done_tx = sender;
                }
                let op_task = op.clone();
                let handle = tokio::spawn(async move {
                    let mut guard = RunGuard {
                        op: op_task.clone(),
                        run_id,
                        armed: true,
                    };
                    let outcome =
                        AssertUnwindSafe(async move { runner().await.into_login_value() })
                            .catch_unwind()
                            .await;
                    let map = match outcome {
                        Ok(value) => normalize_runner_value(value, None),
                        Err(payload) => normalize_runner_value(Value::Null, Some(payload)),
                    };
                    {
                        let mut state = op_task
                            .state
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if state.run_id == run_id {
                            state.result = Some(map);
                            state.finished_at = now_secs();
                            state.running = false;
                        }
                        guard.armed = false;
                        drop(state);
                        let done_tx = op_task
                            .done_tx
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        let _ = done_tx.send(true);
                    }
                    drop(guard);
                });
                {
                    let mut task = op
                        .task
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    *task = Some(handle);
                }
                (true, receiver)
            } else {
                let receiver = op
                    .done_tx
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .subscribe();
                (false, receiver)
            }
        };

        if wait {
            loop {
                if *done_rx.borrow() {
                    break;
                }
                if done_rx.changed().await.is_err() {
                    if *done_rx.borrow() {
                        break;
                    }
                    return json!({"success": false, "message": "登录任务已取消"});
                }
            }
            let result = op
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .result
                .clone();
            return result
                .map(Value::Object)
                .unwrap_or_else(|| json!({"success": false, "message": "登录任务已取消"}));
        }

        json!({
            "site": site,
            "started": started,
            "running": true,
            "message": if started {
                "已开始登录，请稍候..."
            } else {
                "登录已在进行中，请稍候..."
            },
        })
    }

    pub async fn shutdown(&self) {
        let ops: Vec<Arc<LoginOperation>> = {
            let map = self
                .ops
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            map.values().cloned().collect()
        };
        let mut pending: Vec<(Arc<LoginOperation>, JoinHandle<()>)> = Vec::new();
        for op in &ops {
            let handle = op
                .task
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take();
            if let Some(handle) = handle {
                if !handle.is_finished() {
                    handle.abort();
                    pending.push((op.clone(), handle));
                }
            }
        }
        for (op, handle) in pending {
            let _ = handle.await;
            let mut state = op
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.running = false;
            drop(state);
            let done_tx = op
                .done_tx
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let _ = done_tx.send(true);
        }
    }
}
