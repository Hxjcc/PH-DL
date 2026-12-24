//! CLI entrypoint: server mode (default) and `healthcheck` subcommand.

use std::net::SocketAddr;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use phdl_backend::auth::AuthManager;
use phdl_backend::config::EnvSettings;
use phdl_backend::db::{Database, Repository};
use phdl_backend::events::EventBus;
use phdl_backend::loop_monitor::EventLoopMonitor;
use phdl_backend::services::avatar_cache::AvatarCacheService;
use phdl_backend::state::AppState;
use phdl_backend::{APP_VERSION, build_router};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

#[cfg(all(test, unix))]
mod shutdown_tests;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const HEALTHCHECK_TIMEOUT: Duration = Duration::from_secs(3);

fn usage() -> &'static str {
    "usage: phdl-server [server|healthcheck]"
}

fn main() -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            eprintln!("failed to start runtime: {err}");
            return ExitCode::FAILURE;
        }
    };
    let result = runtime.block_on(run());
    // A stalled blocking I/O call must not defeat the server shutdown deadline.
    runtime.shutdown_timeout(Duration::from_millis(500));
    result
}

async fn run() -> ExitCode {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("healthcheck") => {
            if args.next().is_some() {
                eprintln!("{}", usage());
                return ExitCode::from(2);
            }
            let settings = EnvSettings::from_env();
            if run_healthcheck(settings.port).await {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        None | Some("server") => run_server().await,
        Some("-h" | "--help") => {
            println!("{}", usage());
            ExitCode::SUCCESS
        }
        Some(other) => {
            eprintln!("unknown subcommand: {other}\n{}", usage());
            ExitCode::from(2)
        }
    }
}

/// Keep the file open for the server lifetime. Never unlink a held lock file:
/// a second opener could otherwise lock a different inode at the same path.
fn lock_data_dir(settings: &EnvSettings) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.create(true).truncate(false).write(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(0);
    }
    let file = options.open(settings.resolved_data_dir().join(".phdl.lock"))?;
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: file owns a valid fd for the duration of this call.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(file)
}

async fn run_server() -> ExitCode {
    let settings = EnvSettings::from_env();
    if let Err(err) = settings.validate_startup() {
        eprintln!("startup refused: {err}");
        return ExitCode::FAILURE;
    }
    // A rejected startup must never recover, claim or cancel another worker's jobs.
    let bind_addr = format!("{}:{}", settings.host, settings.port);
    let listener =
        match tokio::net::TcpListener::bind((settings.host.as_str(), settings.port)).await {
            Ok(listener) => listener,
            Err(err) => {
                eprintln!("failed to bind {bind_addr}: {err}");
                return ExitCode::FAILURE;
            }
        };
    if let Err(err) = settings.ensure_dirs() {
        eprintln!("failed to prepare data directories: {err}");
        return ExitCode::FAILURE;
    }

    let _data_lock = match lock_data_dir(&settings) {
        Ok(file) => file,
        Err(err) => {
            eprintln!("failed to lock data directory (check for another PH-DL instance): {err}");
            return ExitCode::FAILURE;
        }
    };
    let _log_guard = init_tracing(&settings);

    let db = Database::new(settings.db_path());
    if let Err(err) = db.connect().await {
        eprintln!("failed to connect database: {err:#}");
        return ExitCode::FAILURE;
    }
    let repo = Repository::with_rclone_bin(db.clone(), &settings.rclone_bin);
    let secret_key = match settings.get_or_create_secret_key() {
        Ok(key) => key,
        Err(err) => {
            eprintln!("failed to load secret key: {err}");
            let _ = db.close().await;
            return ExitCode::FAILURE;
        }
    };
    let generation = match repo.get_auth_generation().await {
        Ok(value) => value,
        Err(err) => {
            eprintln!("failed to load auth generation: {err:#}");
            let _ = db.close().await;
            return ExitCode::FAILURE;
        }
    };
    let auth = AuthManager::from_env(&settings, &secret_key).with_generation(Some(generation));
    let _ = repo.get_settings().await;
    let recovered = match repo.recover_interrupted_jobs().await {
        Ok(count) => count,
        Err(err) => {
            eprintln!("failed to recover interrupted jobs: {err:#}");
            let _ = db.close().await;
            return ExitCode::FAILURE;
        }
    };

    let events = EventBus::new(500, {
        let repo = repo.clone();
        move |text| repo.redact_diagnostic(text)
    });
    let loop_monitor = Arc::new(EventLoopMonitor::new(events.clone()));
    loop_monitor.start();
    let state = AppState::new(
        settings.clone(),
        db.clone(),
        repo,
        auth,
        events.clone(),
        loop_monitor.clone(),
        AvatarCacheService::default(),
    );
    state.set_target_probe_real();
    let restored = match state.tasks.restore_queued_jobs().await {
        Ok(count) => count,
        Err(err) => {
            eprintln!("failed to restore queued jobs: {err}");
            0
        }
    };
    state.playback.start();
    state.tasks.start();
    state.scheduler.start();
    let app = build_router(state.clone());

    events.emit_log("INFO", "PH-DL 后端已启动", None);
    if recovered > 0 {
        events.emit_log(
            "WARNING",
            &format!(
                "启动恢复：已将 {recovered} 个上次意外中断的任务标记为 cancelled，可在任务页重试/续传。"
            ),
            None,
        );
    }
    if restored > 0 {
        events.emit_log(
            "INFO",
            &format!("启动恢复：已恢复 {restored} 个排队中的任务。"),
            None,
        );
    }
    tracing::info!(
        addr = %bind_addr,
        version = APP_VERSION,
        "PH-DL Rust backend started"
    );

    serve_until(listener, app, state, shutdown_signal()).await
}

async fn serve_until(
    listener: tokio::net::TcpListener,
    app: axum::Router,
    state: AppState,
    signal: impl Future<Output = ()>,
) -> ExitCode {
    let shutdown = state.shutdown.clone();
    let server = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move { shutdown.cancelled().await })
    .into_future();
    tokio::pin!(server);
    let early_result = tokio::select! {
        () = signal => None,
        result = &mut server => Some(result),
    };

    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    state.shutdown.cancel();
    state.tasks.begin_shutdown();
    state.playback.begin_shutdown();
    let drain = async {
        match early_result {
            Some(result) => result,
            None => server.await,
        }
    };
    let stop = async {
        let (result, ..) = tokio::join!(
            drain,
            state.scheduler.stop(),
            state.tasks.stop(),
            state.logins.shutdown(),
            state.playback.close(),
            state.loop_monitor.stop(),
        );
        result
    };
    // Reserve the final second for closing SQLite even if an HTTP peer never drains.
    let result = tokio::time::timeout_at(deadline - Duration::from_secs(1), stop).await;
    let closed = tokio::time::timeout_at(deadline, state.db.close()).await;
    match (result, closed) {
        (Ok(Ok(())), Ok(Ok(()))) => ExitCode::SUCCESS,
        (server, db) => {
            eprintln!("server shutdown incomplete: server={server:?}, db={db:?}");
            ExitCode::FAILURE
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => tracing::info!("SIGINT received, shutting down"),
        () = terminate => tracing::info!("SIGTERM received, shutting down"),
    }
}

async fn run_healthcheck(port: u16) -> bool {
    let url = format!("http://127.0.0.1:{port}/api/health");
    let client = match wreq::Client::builder()
        .no_proxy()
        .redirect(wreq::redirect::Policy::none())
        .timeout(HEALTHCHECK_TIMEOUT)
        .build()
    {
        Ok(client) => client,
        Err(err) => {
            eprintln!("healthcheck client init failed: {}", err.without_uri());
            return false;
        }
    };

    let check = async {
        let response = client
            .get(&url)
            .send()
            .await
            .map_err(|err| err.without_uri().to_string())?;
        if response.status() != wreq::StatusCode::OK {
            return Err(format!("unexpected status {}", response.status().as_u16()));
        }
        let body = response
            .text()
            .await
            .map_err(|err| err.without_uri().to_string())?;
        let value: serde_json::Value =
            serde_json::from_str(&body).map_err(|err| format!("invalid JSON response: {err}"))?;
        if value.get("status").and_then(serde_json::Value::as_str) == Some("ok") {
            Ok(())
        } else {
            Err("health payload missing status=ok".to_owned())
        }
    };

    match tokio::time::timeout(HEALTHCHECK_TIMEOUT, check).await {
        Ok(Ok(())) => true,
        Ok(Err(err)) => {
            eprintln!("healthcheck failed: {err}");
            false
        }
        Err(_) => {
            eprintln!("healthcheck timed out");
            false
        }
    }
}

fn init_tracing(settings: &EnvSettings) -> Option<tracing_appender::non_blocking::WorkerGuard> {
    let raw_filter = std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_owned());
    let make_filter = || EnvFilter::try_new(&raw_filter).unwrap_or_else(|_| EnvFilter::new("info"));

    let logs_dir = settings.logs_dir();
    let _ = std::fs::create_dir_all(&logs_dir);
    let file_appender = tracing_appender::rolling::Builder::new()
        .rotation(tracing_appender::rolling::Rotation::DAILY)
        .filename_prefix("phdl")
        .filename_suffix("log")
        .max_log_files(7)
        .build(&logs_dir)
        .ok()
        .map(|appender| {
            let (non_blocking, guard) = tracing_appender::non_blocking(appender);
            (non_blocking, guard)
        });

    let stdout_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stdout)
        .with_filter(make_filter());
    match file_appender {
        Some((non_blocking, guard)) => {
            let file_layer = tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(non_blocking)
                .with_filter(make_filter());
            let initialized = tracing_subscriber::registry()
                .with(stdout_layer)
                .with(file_layer)
                .try_init()
                .is_ok();
            if initialized { Some(guard) } else { None }
        }
        None => {
            let initialized = tracing_subscriber::registry()
                .with(stdout_layer)
                .try_init()
                .is_ok();
            let _ = initialized;
            None
        }
    }
}
