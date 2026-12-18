# PH-DL Rust Backend Architecture & Migration Specification

This document is the authoritative engineering specification for rewriting `backend/` (Python / FastAPI) into `backend-rs/` (Rust / Axum) on branch `feat/rust-backend`.

## 1. Hard Invariants (Non-Negotiable)

1. **Zero Frontend Changes**: Every HTTP endpoint (`/api/*`), query parameter, JSON field name/type, HTTP status code, error body (`{"detail": ...}`), cookie (`phdl_session`), and WebSocket event (`/api/ws`) MUST match `frontend/src/types/api.ts`, `frontend/src/api/client.ts`, and `backend/app/api/*.py`.
2. **100% SQLite Data Compatibility**: Must read/write the existing `data/phdl.db` (`PRAGMA user_version = 20`, WAL mode, `jobs_revision` / `job_items_revision` triggers, `targets`/`videos`/`jobs`/`job_items`/`settings` tables), `data/.secret_key`, `data/downloads`, `data/temp`, `data/logs`, `data/account_avatar.*`, and `data/target_avatars/`.
3. **Zero Regression on Security Controls**:
   - Refuse startup if `PHDL_ADMIN_PASSWORD` is empty or in `{"admin", "change-me-strong-password"}` unless `PHDL_ALLOW_INSECURE_DEFAULT_PASSWORD=true`.
   - Same-origin / `PHDL_ALLOWED_ORIGINS` verification on mutating `/api/*` requests (`POST`/`PUT`/`PATCH`/`DELETE`) and `/api/ws` handshake.
   - Security headers on every response (`X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`) plus `Cache-Control: private, no-store` default on `/api/*` (overridable by avatar endpoints).
   - Trusted-proxy-aware client IP extraction + 5-min / 10-attempt login rate limiting.
   - Upstream URL host allowlists (`is_site_url`, `is_cookie_origin`, `is_media_url`, `normalize_serverchan_api_url`) and safe `rclone_extra_flags` validation.
   - Diagnostic redaction (`redact_diagnostic`) on all logs, errors, and tool outputs.
4. **Zero VPS Compile RAM**: CI builds `linux/amd64` Docker images with `cargo-chef` caching on GitHub Actions and publishes to GHCR; production server deploys via `docker compose pull && docker compose up -d`.
5. **Single TLS Stack**: Use `wreq` + `wreq-util` (BoringSSL, Chrome TLS/HTTP2 impersonation, HTTP/SOCKS5 proxy, streaming) as the unified HTTP client so we never compile multiple TLS stacks.

## 2. Crate Stack (`backend-rs/Cargo.toml`)

- **Async & HTTP Server**: `tokio` (`full`), `axum` (`ws`), `axum-extra` (`cookie`), `tower`, `tower-http` (`cors`, `trace`, `set-header`)
- **Database**: `rusqlite` (`bundled`, `serde_json`, `chrono`) with:
  - One serialized writer connection (`PRAGMA journal_mode=WAL`, `synchronous=NORMAL`, `foreign_keys=ON`, `busy_timeout=10000`, `journal_size_limit=16777216`)
  - Dedicated read-only reader pool (`PRAGMA query_only=ON`, `busy_timeout=10000`) + `video_meta_version` cache invalidation counter
- **HTTP / Anti-Bot Client**: `wreq`, `wreq-util` (Chrome impersonation, cookie jars, HTTP/SOCKS5 proxy, streaming response, redirect control)
- **Parsing & Serialization**: `serde`, `serde_json`, `scraper`, `regex`, `url`, `base64`
- **Crypto / Auth / Time / Logging**: `hmac`, `sha2`, `hex`, `rand`, `subtle`, `chrono`, `chrono-tz`, `tracing`, `tracing-subscriber`, `tracing-appender`, `thiserror`, `anyhow`, `fs2` (or `libc::statvfs` for disk free/total bytes), `ipnet`
- **Subprocesses**: `tokio::process::Command` wrapping static `rclone`, `ffmpeg`, `ffprobe` (with process-group kill on cancel).
- **Release Profile**:
  ```toml
  [profile.release]
  opt-level = 3
  lto = "thin"
  codegen-units = 16
  strip = true
  panic = "abort"
  ```

## 3. Module Layout

```text
backend-rs/
├── Cargo.toml
├── Dockerfile               # cargo-chef + rclone 1.76.0 + static-ffmpeg 9.1 + debian:bookworm-slim
└── src/
    ├── main.rs              # CLI entrypoint: server (default) & `healthcheck` subcommand
    ├── lib.rs               # Library root for integration tests
    ├── config.rs            # EnvSettings (PHDL_*), RuntimeSettings, SelectorSettings, validation & redaction
    ├── auth.rs              # AuthManager (HMAC-SHA256 `exp.nonce.gen.sig`), Origin check, rate limit
    ├── redaction.rs         # redact_diagnostic parity with backend/app/redaction.py
    ├── error.rs             # AppError -> FastAPI-compatible {"detail": ...} JSON responses
    ├── db/
    │   ├── mod.rs
    │   ├── schema.rs        # SCHEMA_VERSION=20, SCHEMA_SQL, MIGRATIONS 2..=20
    │   ├── pool.rs          # Serialized writer + read-only readers + transaction helper
    │   └── repo/
    │       ├── mod.rs
    │       ├── settings.rs
    │       ├── targets.rs
    │       ├── videos.rs
    │       └── jobs.rs
    ├── events.rs            # EventBus (bounded subscriber queues, lag resync_required, logs ring, NIC TX meter, snapshots)
    ├── loop_monitor.rs      # Tokio scheduling lag sampler matching EventLoopMonitor snapshot
    ├── parsers/
    │   ├── mod.rs
    │   ├── urls.rs          # Host/origin allowlists (PH/XH site/cookie/media)
    │   ├── client.rs        # wreq TaskHttpContext (impersonation, proxy, retries, concurrency sem)
    │   ├── challenge.rs     # PH JS challenge solver
    │   ├── pornhub/         # video.rs, list_scanner.rs, target.rs
    │   └── xhamster/        # url.rs, video.rs, list_scanner.rs, subscriptions.rs, profile.rs
    ├── services/
    │   ├── mod.rs
    │   ├── avatar_cache.rs  # Target avatar disk cache (/data/target_avatars, ETag/304, inflight dedup)
    │   ├── filename.rs      # Sanitized filenames & path safety
    │   ├── notifier.rs      # ServerChan notifications & auto-update summary
    │   ├── captcha.rs       # YesCaptcha API client
    │   ├── login_ops.rs     # Background per-site login manager
    │   ├── cookie_ops.rs    # PH/XH cookie validation & auto-login
    │   ├── playback.rs      # Video playback ticket resolver, Range proxy, HLS manifest/segment relay
    │   ├── downloader.rs    # MP4 chunked/resumable downloader
    │   ├── hls.rs           # HLS concurrent segment downloader, separate audio, ffmpeg lossless remux
    │   └── uploader.rs      # rclone remotes/test/upload, failover/round-robin, quota detection, cleanup
    ├── engine/
    │   ├── mod.rs
    │   ├── disk_scheduler.rs # Disk headroom tiers (green/yellow/orange/red) & backpressure
    │   ├── scheduler.rs      # Daily HH:MM auto-update trigger
    │   └── task_manager/     # queue.rs, runner.rs, scan.rs, pipeline.rs, auto_update.rs, enrich.rs, resume.rs
    └── api/
        ├── mod.rs           # Router assembly, CORS, security headers, /api/health
        ├── auth.rs          # POST /login, POST /logout, GET /me
        ├── overview.rs      # GET /overview, GET /subscriptions
        ├── settings.rs      # GET/PUT /, cookie & xh-cookie ops, yescaptcha, rclone, notify, avatar, logs
        ├── targets.rs       # GET/POST /, POST /batch, GET /:id/avatar/:ver, PATCH/DELETE /:id, sync-baseline, run-update
        ├── jobs.rs          # GET/POST /, temp-files CRUD/resume, batch-delete, GET/DELETE /:id, cancel, retry-failed
        ├── videos.rs        # GET /, POST /metadata/enrich, POST /batch-delete, playback/*, DELETE /:vk, POST /:vk/redownload
        └── ws.rs            # GET /api/ws (4403 origin, 4401 unauth after accept, snapshot, 25s ping, session revocation)
```

## 4. Phased Delivery Plan

### Phase 0: Skeleton, `wreq` Anti-Bot PoC, and CI Pipeline
- Initialize `backend-rs/Cargo.toml` and minimal runnable Axum server (`/api/health` + `healthcheck` subcommand).
- Verify `wreq` + `wreq-util` compiles cleanly in WSL Ubuntu (`cargo test` passes) and add a live/ignored + unit-tested HTTP fingerprint probe for PornHub and xHamster URLs & media streams.
- Add `backend-rs/Dockerfile` (`cargo-chef` multi-stage, static `rclone` + `ffmpeg`/`ffprobe`, `debian:bookworm-slim`) and a GitHub Actions workflow template for `linux/amd64` GHCR publishing (triggered cleanly without breaking existing `main` CI).
- **Exit Gate**: `cargo check`, `cargo test`, `cargo clippy -- -D warnings` all green; `wreq` verified compiling and working.

### Phase 1: DB v20, Auth, EventBus, Settings/Targets/Videos/Overview CRUD, and WebSocket
- Implement `config.rs`, `redaction.rs`, `auth.rs`, `db/schema.rs` (all 20 migrations + upgrade test from legacy v1 and existing real schema), `db/pool.rs`, and `db/repo/*`.
- Implement `events.rs`, `loop_monitor.rs`, `services/avatar_cache.rs`, `services/notifier.rs`.
- Implement `api/auth.rs`, `api/settings.rs` (settings CRUD, avatar upload/get/delete, logs, notify/test), `api/targets.rs` (CRUD + target avatar cache), `api/videos.rs` (list/filter/facets/stats/delete/batch-delete), `api/overview.rs` (overview), `api/jobs.rs` (list/detail/pagination/delete/batch-delete), `api/ws.rs`.
- **Exit Gate**: Comprehensive Rust integration tests covering auth, origin CSRF, rate limit, DB v1→v20 migration, settings redaction/validation, video filter/facets/stats, target CRUD + avatar ETag/304, job pagination, WS snapshot/auth-4401/origin-4403/revocation.

### Phase 2: Parsers (PornHub + xHamster), Cookie/Captcha Ops, and Playback Relay
- Port `parsers/urls.rs`, `parsers/client.rs`, `parsers/challenge.rs`, `parsers/pornhub/*`, `parsers/xhamster/*` with full unit test coverage ported from `backend/tests/test_parsers.py`, `test_xhamster.py`, `test_creator_linkage.py`, `test_published_dates.py`.
- Port `services/captcha.rs`, `services/login_ops.rs`, `services/cookie_ops.rs`, `services/playback.rs` and wire `/api/subscriptions`, `/api/settings/*cookie*`, `/api/settings/yescaptcha/test`, `/api/videos/{vk}/playback*`.
- **Exit Gate**: Parser & playback unit/integration tests pass; all Phase 2 endpoints wired and verified.

### Phase 3: Download/Upload Engine, Disk Scheduler, TaskManager, and Daily Scheduler
- Port `services/filename.rs`, `services/downloader.rs`, `services/hls.rs`, `services/uploader.rs`, `engine/disk_scheduler.rs`, `engine/scheduler.rs`, and `engine/task_manager/*` (all 8 job kinds: `manual_target`, `manual_urls`, `auto_update`, `check_updates`, `baseline_sync`, `resume_temp`, `retry_items`, `enrich_metadata`, plus graceful cancellation, startup recovery, temp-file scanning/resume, remote cooldowns, and NIC TX upload speed rescaling).
- Wire remaining `api/jobs.rs`, `api/targets.rs` (`sync-baseline`, `run-update`), `api/videos.rs` (`metadata/enrich`, `redownload`), `api/settings.rs` (`rclone/remotes`, `rclone/test`).
- **Exit Gate**: Full engine unit + integration tests (mock HTTP + mock rclone/ffmpeg + cancellation + disk backpressure + WAL concurrency).

### Phase 4: End-to-End Parity Verification, Docker/GHCR Rollout & Review
- Run HTTP/WS black-box parity suite against the live Rust binary verifying compatibility with `frontend/` contracts and real SQLite database migrations.
- Run `cargo test`, `cargo clippy --all-targets -- -D warnings`, and verify Docker image build on GitHub Actions (`amd64`).
- Review diff and prepare switchover option for `docker-compose.yml`.

## 5. Reference Source of Truth

Whenever implementing any module in `backend-rs/`, ALWAYS read the corresponding Python implementation in `backend/app/` and tests in `backend/tests/` first so no edge case, error message, SQL query, or regression fix is lost.
