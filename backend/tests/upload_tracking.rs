//! Keep the process-wide upload counter in its own integration test binary.
//! Parallel rclone tests in the transfer suite also register upload processes.

#![cfg(unix)]

use std::sync::Arc;
use std::time::Duration;

use phdl_backend::parsers::client::CancelFlag;
use phdl_backend::services::subprocesses::{
    ProcessOptions, has_active_real_upload_processes, run_bounded_process,
};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::timeout;

async fn start_upload() -> (CancelFlag, JoinHandle<i32>) {
    let cancel = CancelFlag::new();
    let ready = Arc::new(Notify::new());
    let signal = ready.clone();
    let options = ProcessOptions {
        cancel: Some(cancel.clone()),
        track_upload_net: true,
        consume_stdout: Some(Box::new(move |_| {
            signal.notify_one();
            Ok(())
        })),
        ..ProcessOptions::default()
    };
    let task = tokio::spawn(async move {
        let cmd = ["/bin/sh", "-c", "printf ready; exec sleep 30"].map(String::from);
        run_bounded_process(&cmd, options)
            .await
            .expect("spawn upload")
            .exit_code
    });
    // Wait for this child to signal readiness, not just any active upload.
    timeout(Duration::from_secs(5), ready.notified())
        .await
        .expect("upload startup");
    (cancel, task)
}

async fn cancel_upload((cancel, task): (CancelFlag, JoinHandle<i32>)) {
    cancel.cancel();
    let code = timeout(Duration::from_secs(5), task)
        .await
        .expect("cancel timeout")
        .expect("join");
    assert_eq!(code, 130);
}

#[tokio::test]
async fn upload_tracking_clears_only_after_the_last_child_stops() {
    assert!(!has_active_real_upload_processes());
    let first = start_upload().await;
    assert!(has_active_real_upload_processes());
    let second = start_upload().await;
    cancel_upload(first).await;
    assert!(has_active_real_upload_processes());
    cancel_upload(second).await;
    assert!(!has_active_real_upload_processes());
}
