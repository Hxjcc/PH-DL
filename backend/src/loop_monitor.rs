//! Lightweight Tokio scheduling-lag monitor matching `backend/app/engine/loop_monitor.py`.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::events::EventBus;

struct MonitorState {
    samples: VecDeque<f64>,
    last_warning_at: Option<f64>,
    warning_count: u64,
    task: Option<JoinHandle<()>>,
}

struct MonitorInner {
    events: EventBus,
    interval_seconds: f64,
    warning_threshold_ms: f64,
    warning_cooldown_seconds: f64,
    window_size: usize,
    state: Mutex<MonitorState>,
}

/// Sample Tokio scheduling delay without spawning a background OS thread.
#[derive(Clone)]
pub struct EventLoopMonitor {
    inner: Arc<MonitorInner>,
}

impl EventLoopMonitor {
    pub fn new(events: EventBus) -> Self {
        Self::with_config(events, 1.0, 250.0, 10.0, 60)
    }

    pub fn with_config(
        events: EventBus,
        interval_seconds: f64,
        warning_threshold_ms: f64,
        warning_cooldown_seconds: f64,
        window_size: usize,
    ) -> Self {
        Self {
            inner: Arc::new(MonitorInner {
                events,
                interval_seconds: interval_seconds.max(0.01),
                warning_threshold_ms: warning_threshold_ms.max(1.0),
                warning_cooldown_seconds: warning_cooldown_seconds.max(0.0),
                window_size: window_size.max(1),
                state: Mutex::new(MonitorState {
                    samples: VecDeque::new(),
                    last_warning_at: None,
                    warning_count: 0,
                    task: None,
                }),
            }),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, MonitorState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn start(&self) {
        let mut state = self.lock_state();
        if state.task.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        let inner = self.inner.clone();
        let handle = tokio::spawn(async move {
            run_monitor(inner).await;
        });
        state.task = Some(handle);
    }

    pub async fn stop(&self) {
        let handle = self.lock_state().task.take();
        if let Some(handle) = handle {
            handle.abort();
            let _ = handle.await;
        }
    }

    pub fn snapshot(&self) -> Value {
        let (samples, warning_count) = {
            let state = self.lock_state();
            (
                state.samples.iter().copied().collect::<Vec<f64>>(),
                state.warning_count,
            )
        };
        let current = samples.last().copied().unwrap_or(0.0);
        let avg = if samples.is_empty() {
            0.0
        } else {
            samples.iter().sum::<f64>() / samples.len() as f64
        };
        let max = samples.iter().copied().fold(0.0_f64, f64::max);
        json!({
            "current_ms": round2(current),
            "avg_ms": round2(avg),
            "max_ms": round2(max),
            "samples": samples.len(),
            "interval_ms": round2(self.inner.interval_seconds * 1000.0),
            "warning_threshold_ms": self.inner.warning_threshold_ms,
            "warning_count": warning_count,
        })
    }

    pub fn samples_count(&self) -> usize {
        self.lock_state().samples.len()
    }

    pub fn warning_count(&self) -> u64 {
        self.lock_state().warning_count
    }
}

fn round2(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

async fn run_monitor(inner: Arc<MonitorInner>) {
    let interval = Duration::from_secs_f64(inner.interval_seconds);
    let mut expected = Instant::now() + interval;
    let warning_threshold = inner.warning_threshold_ms;
    let cooldown = inner.warning_cooldown_seconds;
    let window_size = inner.window_size;
    let warning_clock = std::time::Instant::now();
    loop {
        tokio::time::sleep_until(expected).await;
        let now = Instant::now();
        let lag_ms = now.saturating_duration_since(expected).as_secs_f64() * 1000.0;
        let now_secs = warning_clock.elapsed().as_secs_f64();
        let mut emit_warning = false;
        {
            let mut state = inner
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.samples.push_back(lag_ms);
            while state.samples.len() > window_size {
                state.samples.pop_front();
            }
            if lag_ms >= warning_threshold
                && (state.last_warning_at.is_none()
                    || now_secs - state.last_warning_at.unwrap_or(0.0) >= cooldown)
            {
                state.last_warning_at = Some(now_secs);
                state.warning_count += 1;
                emit_warning = true;
            }
        }
        if emit_warning {
            inner.events.emit_log(
                "WARNING",
                &format!(
                    "事件循环延迟 {:.0}ms（阈值 {:.0}ms）",
                    lag_ms, warning_threshold
                ),
                None,
            );
        }
        expected += interval;
        if expected <= now {
            expected = now + interval;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn monitor_records_lag_and_warns_on_blocking_work() {
        let events = EventBus::default();
        let monitor = EventLoopMonitor::with_config(events.clone(), 0.02, 80.0, 1.0, 20);
        monitor.start();
        tokio::time::sleep(Duration::from_millis(30)).await;
        std::thread::sleep(Duration::from_millis(150));
        tokio::time::sleep(Duration::from_millis(50)).await;
        monitor.stop().await;

        let snapshot = monitor.snapshot();
        assert!(snapshot["samples"].as_u64().unwrap() > 0);
        assert!(snapshot["max_ms"].as_f64().unwrap() >= 80.0);
        assert!(snapshot["warning_count"].as_u64().unwrap() >= 1);
        assert_eq!(snapshot["warning_threshold_ms"], json!(80.0));
        assert!(events.recent_logs(200).iter().any(|entry| {
            entry["message"]
                .as_str()
                .unwrap_or("")
                .contains("事件循环延迟")
        }));
    }
}
