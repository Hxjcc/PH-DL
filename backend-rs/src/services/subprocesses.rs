//! Bounded subprocess execution with pipe draining and reliable child reaping.
//!
//! Semantic port of `backend/app/services/subprocesses.py`.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::task::JoinHandle;

use crate::parsers::client::CancelFlag;

const PIPE_CHUNK: usize = 16 * 1024;
const STDERR_LIMIT: usize = 64 * 1024;
const STDOUT_LIMIT: usize = 8 * 1024 * 1024;
const CANCEL_TERMINATE_GRACE: f64 = 0.4;
const CANCEL_KILL_GRACE: f64 = 1.0;
const TIMEOUT_GRACE: f64 = 2.0;

static ACTIVE_REAL_UPLOAD_PROCESSES: AtomicUsize = AtomicUsize::new(0);

/// True while at least one real upload subprocess is running.
pub fn has_active_real_upload_processes() -> bool {
    ACTIVE_REAL_UPLOAD_PROCESSES.load(Ordering::SeqCst) > 0
}

struct ActiveUploadGuard;

impl ActiveUploadGuard {
    fn acquire() -> Self {
        ACTIVE_REAL_UPLOAD_PROCESSES.fetch_add(1, Ordering::SeqCst);
        Self
    }
}

impl Drop for ActiveUploadGuard {
    fn drop(&mut self) {
        let mut current = ACTIVE_REAL_UPLOAD_PROCESSES.load(Ordering::SeqCst);
        loop {
            let next = current.saturating_sub(1);
            match ACTIVE_REAL_UPLOAD_PROCESSES.compare_exchange(
                current,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }
}

pub type StderrLineFilter = Box<dyn FnMut(&str) -> Option<String> + Send>;
pub type StdoutConsumer = Box<dyn FnMut(&[u8]) -> Result<(), String> + Send>;

/// Options controlling subprocess capture, limits, cancellation, and timeouts.
pub struct ProcessOptions {
    pub timeout: Option<Duration>,
    pub cancel: Option<CancelFlag>,
    pub env: Option<HashMap<String, String>>,
    pub capture_stdout: bool,
    pub consume_stdout: Option<StdoutConsumer>,
    pub filter_stderr: Option<StderrLineFilter>,
    pub track_upload_net: bool,
}

impl Default for ProcessOptions {
    fn default() -> Self {
        Self {
            timeout: None,
            cancel: None,
            env: None,
            capture_stdout: true,
            consume_stdout: None,
            filter_stderr: None,
            track_upload_net: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ProcessOutput {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

struct StderrCollector {
    output: Vec<u8>,
    line: Vec<u8>,
    filter: Option<StderrLineFilter>,
}

impl StderrCollector {
    fn new(filter: Option<StderrLineFilter>) -> Self {
        Self {
            output: Vec::new(),
            line: Vec::new(),
            filter,
        }
    }

    fn append(&mut self, part: &[u8]) {
        let remaining = PIPE_CHUNK.saturating_sub(self.line.len());
        if remaining > 0 {
            let take = part.len().min(remaining);
            self.line.extend_from_slice(&part[..take]);
        }
    }

    fn retain_line(&mut self) {
        if self.line.is_empty() {
            return;
        }
        let raw = String::from_utf8_lossy(&self.line);
        let msg = raw.trim_end_matches('\r').to_owned();
        self.line.clear();
        let filtered = match self.filter.as_mut() {
            Some(filter) => filter(&msg),
            None => Some(msg),
        };
        let Some(msg) = filtered else {
            return;
        };
        if msg.is_empty() {
            return;
        }
        let bytes = msg.as_bytes();
        let take = bytes.len().min(STDERR_LIMIT);
        self.output.extend_from_slice(&bytes[..take]);
        self.output.push(b'\n');
        if self.output.len() > STDERR_LIMIT {
            let excess = self.output.len() - STDERR_LIMIT;
            self.output.drain(..excess);
        }
    }

    fn push_chunk(&mut self, chunk: &[u8]) {
        let mut start = 0usize;
        for (index, byte) in chunk.iter().enumerate() {
            if *byte == b'\n' {
                self.append(&chunk[start..index]);
                self.retain_line();
                start = index + 1;
            }
        }
        self.append(&chunk[start..]);
    }

    fn finish(mut self) -> String {
        self.retain_line();
        String::from_utf8_lossy(&self.output).trim().to_owned()
    }
}

async fn read_stderr(
    mut stream: tokio::process::ChildStderr,
    filter: Option<StderrLineFilter>,
) -> String {
    let mut collector = StderrCollector::new(filter);
    let mut buf = vec![0u8; PIPE_CHUNK];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(read) => collector.push_chunk(&buf[..read]),
        }
    }
    collector.finish()
}

async fn read_stdout_captured(mut stream: tokio::process::ChildStdout) -> (String, bool) {
    let mut output = Vec::new();
    let mut overflow = false;
    let mut buf = vec![0u8; PIPE_CHUNK];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                let remaining = STDOUT_LIMIT.saturating_sub(output.len());
                if read > remaining {
                    overflow = true;
                }
                let take = read.min(remaining);
                output.extend_from_slice(&buf[..take]);
            }
        }
    }
    (String::from_utf8_lossy(&output).into_owned(), overflow)
}

async fn read_stdout_streaming(
    mut stream: tokio::process::ChildStdout,
    mut consume: StdoutConsumer,
    error_tx: tokio::sync::mpsc::UnboundedSender<String>,
) {
    let mut buf = vec![0u8; PIPE_CHUNK];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(read) => {
                if let Err(error) = consume(&buf[..read]) {
                    let _ = error_tx.send(error);
                    break;
                }
            }
        }
    }
}

async fn await_reader<T>(mut handle: JoinHandle<T>, grace: Duration) -> Option<T> {
    tokio::select! {
        result = &mut handle => result.ok(),
        _ = tokio::time::sleep(grace) => {
            handle.abort();
            None
        }
    }
}

enum WaitReason {
    Exited(std::io::Result<std::process::ExitStatus>),
    Cancelled,
    TimedOut,
    ConsumerError(String),
}

async fn terminate_and_reap(child: &mut tokio::process::Child, cancelled: bool) {
    let term_grace = if cancelled {
        CANCEL_TERMINATE_GRACE
    } else {
        TIMEOUT_GRACE
    };
    let kill_grace = if cancelled {
        CANCEL_KILL_GRACE
    } else {
        TIMEOUT_GRACE
    };
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: `pid` is the direct child's process id; kill(2) is safe with any pid.
        let _ = unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
    }
    let exited = matches!(
        tokio::time::timeout(Duration::from_secs_f64(term_grace), child.wait()).await,
        Ok(Ok(_))
    );
    if exited {
        return;
    }
    let _ = child.start_kill();
    let killed = matches!(
        tokio::time::timeout(Duration::from_secs_f64(kill_grace), child.wait()).await,
        Ok(Ok(_))
    );
    if !killed {
        let _ = child.start_kill();
        let _ = child.wait().await;
    }
}

async fn wait_cancelled(flag: &CancelFlag) {
    loop {
        if flag.is_cancelled() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_with_cancel(
    child: &mut tokio::process::Child,
    timeout: Option<Duration>,
    cancel: Option<&CancelFlag>,
    consumer_error_rx: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
) -> WaitReason {
    let deadline = timeout.map(|timeout| tokio::time::Instant::now() + timeout);
    let timeout_fut = async move {
        match deadline {
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(timeout_fut);
    let cancel_fut = async {
        match cancel {
            Some(flag) => wait_cancelled(flag).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(cancel_fut);
    let mut wait_fut = Box::pin(child.wait());
    tokio::select! {
        result = &mut wait_fut => WaitReason::Exited(result),
        _ = &mut timeout_fut => WaitReason::TimedOut,
        _ = &mut cancel_fut => WaitReason::Cancelled,
        Some(error) = consumer_error_rx.recv() => WaitReason::ConsumerError(error),
    }
}

fn exit_code_from_status(status: &std::process::ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return -signal;
        }
    }
    1
}

/// Spawn `cmd`, drain its pipes with bounded memory, enforce timeout/cancel,
/// and always reap the child process.
pub async fn run_bounded_process(
    cmd: &[String],
    options: ProcessOptions,
) -> Result<ProcessOutput, std::io::Error> {
    let ProcessOptions {
        timeout,
        cancel,
        env,
        capture_stdout,
        consume_stdout,
        filter_stderr,
        track_upload_net,
    } = options;
    if cancel.as_ref().is_some_and(CancelFlag::is_cancelled) {
        return Ok(ProcessOutput {
            exit_code: 130,
            stdout: String::new(),
            stderr: String::new(),
        });
    }
    let Some(program) = cmd.first() else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "empty command",
        ));
    };

    let mut command = Command::new(program);
    command.args(&cmd[1..]);
    command.stdin(Stdio::null());
    let capture = capture_stdout && consume_stdout.is_none();
    if capture || consume_stdout.is_some() {
        command.stdout(Stdio::piped());
    } else {
        command.stdout(Stdio::null());
    }
    command.stderr(Stdio::piped());
    command.kill_on_drop(true);
    if let Some(env) = env.as_ref() {
        command.env_clear();
        command.envs(env);
    }

    let mut child = command.spawn()?;
    let _track_guard = track_upload_net.then(ActiveUploadGuard::acquire);

    let (error_tx, mut error_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut captured_task: Option<JoinHandle<(String, bool)>> = None;
    let mut streaming_task: Option<JoinHandle<()>> = None;
    match (child.stdout.take(), consume_stdout) {
        (Some(stream), Some(consume)) => {
            streaming_task = Some(tokio::spawn(read_stdout_streaming(
                stream, consume, error_tx,
            )));
        }
        (Some(stream), None) if capture => {
            captured_task = Some(tokio::spawn(read_stdout_captured(stream)));
        }
        (Some(stream), None) => {
            drop(stream);
        }
        (None, _) => {}
    }
    let stderr_task = child
        .stderr
        .take()
        .map(|stream| tokio::spawn(read_stderr(stream, filter_stderr)));

    let reason = wait_with_cancel(&mut child, timeout, cancel.as_ref(), &mut error_rx).await;

    match reason {
        WaitReason::Exited(Ok(status)) => {
            let stderr = finish_stderr(stderr_task, Duration::from_secs(5)).await;
            let code = exit_code_from_status(&status);
            let mut stdout = String::new();
            let mut overflow = false;
            if let Some(handle) = captured_task {
                if let Some((text, did_overflow)) =
                    await_reader(handle, Duration::from_secs(5)).await
                {
                    stdout = text;
                    overflow = did_overflow;
                }
            }
            if let Some(handle) = streaming_task {
                let _ = await_reader(handle, Duration::from_secs(5)).await;
            }
            if overflow {
                let code = if code == 0 { 1 } else { code };
                let stderr = format!(
                    "{stderr}\n子进程标准输出超过 {} MiB",
                    STDOUT_LIMIT / (1024 * 1024)
                );
                return Ok(ProcessOutput {
                    exit_code: code,
                    stdout: String::new(),
                    stderr: stderr.trim().to_owned(),
                });
            }
            Ok(ProcessOutput {
                exit_code: code,
                stdout,
                stderr,
            })
        }
        WaitReason::Exited(Err(error)) => {
            let _ = child.start_kill();
            let _ = child.wait().await;
            if let Some(handle) = captured_task {
                handle.abort();
            }
            if let Some(handle) = streaming_task {
                handle.abort();
            }
            if let Some(handle) = stderr_task {
                handle.abort();
            }
            Err(error)
        }
        WaitReason::Cancelled => {
            terminate_and_reap(&mut child, true).await;
            let stderr = finish_stderr(stderr_task, Duration::from_secs(1)).await;
            if let Some(handle) = captured_task {
                let _ = await_reader(handle, Duration::from_secs(1)).await;
            }
            if let Some(handle) = streaming_task {
                let _ = await_reader(handle, Duration::from_secs(1)).await;
            }
            Ok(ProcessOutput {
                exit_code: 130,
                stdout: String::new(),
                stderr,
            })
        }
        WaitReason::TimedOut => {
            terminate_and_reap(&mut child, false).await;
            let stderr = finish_stderr(stderr_task, Duration::from_secs(1)).await;
            if let Some(handle) = captured_task {
                let _ = await_reader(handle, Duration::from_secs(1)).await;
            }
            if let Some(handle) = streaming_task {
                let _ = await_reader(handle, Duration::from_secs(1)).await;
            }
            Ok(ProcessOutput {
                exit_code: 124,
                stdout: String::new(),
                stderr,
            })
        }
        WaitReason::ConsumerError(error) => {
            terminate_and_reap(&mut child, true).await;
            let _ = finish_stderr(stderr_task, Duration::from_secs(1)).await;
            if let Some(handle) = captured_task {
                handle.abort();
            }
            if let Some(handle) = streaming_task {
                handle.abort();
            }
            Err(std::io::Error::new(std::io::ErrorKind::InvalidData, error))
        }
    }
}

async fn finish_stderr(handle: Option<JoinHandle<String>>, grace: Duration) -> String {
    match handle {
        Some(handle) => await_reader(handle, grace).await.unwrap_or_default(),
        None => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_upload_guard_tracks_and_releases() {
        assert!(!has_active_real_upload_processes());
        {
            let _guard = ActiveUploadGuard::acquire();
            assert!(has_active_real_upload_processes());
        }
        assert!(!has_active_real_upload_processes());
    }
}
