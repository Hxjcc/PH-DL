use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use hmac::{Hmac, Mac};
use phdl_backend::auth::{
    AuthManager, SESSION_COOKIE_NAME, derive_session_key, extract_client_ip, verify_origin,
};
use phdl_backend::config::{
    EnvSettings, REDACTED_PLACEHOLDER, RuntimeSettings, SelectorSettings,
    normalize_serverchan_api_url, parse_hhmm,
};
use phdl_backend::db::Database;
use phdl_backend::db::pool::{Row, execute_sql, query_opt};
use phdl_backend::db::repo::{
    BaselineCandidateQuery, BaselineMetadataUpdate, JobItemInput, Repository, TargetUpsert,
    VideoMetadataUpdate, VideoQuery, VideoUpsert, detect_site_from_url, normalize_site,
    utc_now_iso, video_page_for_total,
};
use phdl_backend::db::schema::{MIGRATIONS, SCHEMA_SQL, SCHEMA_VERSION};
use phdl_backend::error::AppError;
use phdl_backend::redaction::redact_diagnostic;
use serde_json::{Map, Value, json};
use sha2::Sha256;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "phdl-phase1a-{label}-{}-{nanos}-{n}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

async fn open_repo(label: &str) -> (Database, Repository, PathBuf) {
    let dir = temp_dir(label);
    let path = dir.join("phdl.db");
    let db = Database::new(&path);
    db.connect().await.expect("connect database");
    let repo = Repository::new(db.clone());
    (db, repo, dir)
}

fn i64_field(row: &Row, key: &str) -> i64 {
    row.get(key).and_then(Value::as_i64).unwrap_or(-999)
}

fn str_field(row: &Row, key: &str) -> String {
    row.get(key)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}

fn map_of(value: Value) -> Map<String, Value> {
    value.as_object().cloned().expect("json object")
}

fn apply_migrations_before(conn: &rusqlite::Connection, before: i64) {
    for (version, statements) in MIGRATIONS {
        if *version >= before {
            break;
        }
        for statement in *statements {
            conn.execute_batch(statement)
                .expect("apply legacy migration");
        }
    }
}

async fn raw_setup(
    path: &Path,
    version: i64,
    before: i64,
    setup: impl FnOnce(&rusqlite::Connection),
) {
    let conn = rusqlite::Connection::open(path).expect("open raw db");
    conn.execute_batch(SCHEMA_SQL).expect("schema");
    apply_migrations_before(&conn, before);
    conn.execute_batch(&format!("PRAGMA user_version = {version}"))
        .expect("set user version");
    setup(&conn);
    drop(conn);
}

#[tokio::test]
async fn fresh_database_migrates_to_v20_with_wal_and_indexes() {
    let (db, _repo, dir) = open_repo("fresh").await;
    assert_eq!(db.schema_version().await.unwrap(), SCHEMA_VERSION);
    let row = db
        .fetch_one(
            "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_videos_status_local_path'",
            (),
        )
        .await
        .unwrap()
        .expect("v2 index");
    assert_eq!(str_field(&row, "name"), "idx_videos_status_local_path");
    let row = db
        .fetch_one(
            "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_job_items_job_status_id'",
            (),
        )
        .await
        .unwrap()
        .expect("v16 index");
    assert_eq!(str_field(&row, "name"), "idx_job_items_job_status_id");
    let (fk, mode, sync) = db
        .with_write_tx(|conn| {
            let fk: i64 = conn.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?;
            let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
            let sync: i64 = conn.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
            Ok((fk, mode, sync))
        })
        .await
        .unwrap();
    assert_eq!(fk, 1);
    assert_eq!(mode.to_lowercase(), "wal");
    assert_eq!(sync, 1);
    let conns = db
        .fetch_one("PRAGMA journal_mode", ())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&conns, "journal_mode").to_lowercase(), "wal");
    db.shrink_memory().await.unwrap();
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn refuses_newer_database_version_without_touching_schema() {
    let dir = temp_dir("refuse");
    let path = dir.join("phdl.db");
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(SCHEMA_SQL).unwrap();
        let future_version = SCHEMA_VERSION + 1;
        conn.execute_batch(&format!("PRAGMA user_version = {future_version}"))
            .unwrap();
        conn.execute_batch("CREATE TABLE marker (id INTEGER PRIMARY KEY)")
            .unwrap();
    }
    let db = Database::new(&path);
    let err = db
        .connect()
        .await
        .expect_err("future version must be refused");
    let message = err.to_string();
    let expected_future = format!("数据库版本为 {}", SCHEMA_VERSION + 1);
    let expected_max = format!("最高支持 {SCHEMA_VERSION}");
    assert!(
        message.contains(&expected_future) && message.contains(&expected_max),
        "unexpected error: {message}"
    );
    drop(db);
    let conn = rusqlite::Connection::open(&path).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, SCHEMA_VERSION + 1);
    let marker: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='marker'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(marker, 1);
    let v2_index: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_videos_status_local_path'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(v2_index, 0);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn legacy_v1_database_upgrades_to_v20() {
    let dir = temp_dir("v1");
    let path = dir.join("phdl.db");
    raw_setup(&path, 1, 2, |_| {}).await;
    let db = Database::new(&path);
    db.connect().await.unwrap();
    assert_eq!(db.schema_version().await.unwrap(), SCHEMA_VERSION);
    let columns = db
        .fetch_all("PRAGMA table_info(targets)", ())
        .await
        .unwrap();
    let names: HashSet<String> = columns.iter().map(|row| str_field(row, "name")).collect();
    for expected in [
        "avatar_url",
        "display_name",
        "site",
        "baseline_pending",
        "download_gap",
        "known_pages",
    ] {
        assert!(
            names.contains(expected),
            "missing targets column {expected}"
        );
    }
    let video_columns = db.fetch_all("PRAGMA table_info(videos)", ()).await.unwrap();
    let names: HashSet<String> = video_columns
        .iter()
        .map(|row| str_field(row, "name"))
        .collect();
    for expected in [
        "site",
        "published_at",
        "duration_seconds",
        "uploader_display_name",
        "metadata_unavailable",
    ] {
        assert!(names.contains(expected), "missing videos column {expected}");
    }
    let job_columns = db.fetch_all("PRAGMA table_info(jobs)", ()).await.unwrap();
    let names: HashSet<String> = job_columns
        .iter()
        .map(|row| str_field(row, "name"))
        .collect();
    assert!(names.contains("revision"));
    assert!(names.contains("params_summary_json"));
    let item_columns = db
        .fetch_all("PRAGMA table_info(job_items)", ())
        .await
        .unwrap();
    let names: HashSet<String> = item_columns
        .iter()
        .map(|row| str_field(row, "name"))
        .collect();
    assert!(names.contains("video_format"));
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn schema_upgrade_preserves_existing_download_without_upload_opt_in() {
    let dir = temp_dir("v4");
    let path = dir.join("phdl.db");
    let local = dir.join("legacy.mp4");
    std::fs::write(&local, b"legacy-bytes").unwrap();
    raw_setup(&path, 4, 5, |conn| {
        conn.execute(
            "INSERT INTO videos (viewkey,status,local_path,created_at) VALUES (?,?,?,?)",
            (
                "legacy",
                "downloaded",
                local.to_string_lossy(),
                "2026-01-01",
            ),
        )
        .unwrap();
    })
    .await;
    let db = Database::new(&path);
    db.connect().await.unwrap();
    let repo = Repository::new(db.clone());
    let row = repo.get_video("legacy").await.unwrap().unwrap();
    assert_eq!(str_field(&row, "status"), "downloaded");
    assert_eq!(str_field(&row, "local_path"), local.to_string_lossy());
    assert_eq!(i64_field(&row, "upload_requested"), 0);
    assert!(
        repo.list_pending_upload_videos(100, None)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(std::fs::read(&local).unwrap(), b"legacy-bytes");
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn v14_deduplicates_creators_preserves_history_and_rewrites_jobs() {
    let dir = temp_dir("v14");
    let path = dir.join("phdl.db");
    raw_setup(&path, 13, 14, |conn| {
        let targets = [
            (1, "pornhub", "Alice", "model", 0, "Alice Display"),
            (2, "pornhub", "alice", "pornstar", 1, ""),
            (3, "pornhub", "alice", "favorites", 1, ""),
            (4, "xhamster", "alice", "creator", 1, ""),
            (5, "pornhub", "ALICE", "model", 0, ""),
        ];
        for (id, site, username, target_type, enabled, display_name) in targets {
            conn.execute(
                "INSERT INTO targets(id, site, username, target_type, enabled, display_name, created_at) VALUES(?, ?, ?, ?, ?, ?, '2026-01-01')",
                rusqlite::params![id, site, username, target_type, enabled, display_name],
            )
            .unwrap();
        }
        conn.execute(
            "UPDATE targets SET today_new_date=?, today_new_count=?, today_new_viewkeys=? WHERE id=?",
            rusqlite::params!["2026-12-05", 2, r#"["a", "b"]"#, 1],
        )
        .unwrap();
        conn.execute(
            "UPDATE targets SET today_new_date=?, today_new_count=?, today_new_viewkeys=? WHERE id=?",
            rusqlite::params!["2026-12-05", 3, r#"["b", "c"]"#, 2],
        )
        .unwrap();
        conn.execute(
            "UPDATE targets SET today_new_date=?, today_new_count=?, today_new_viewkeys=? WHERE id=?",
            rusqlite::params!["2026-12-04", 1, r#"["yesterday"]"#, 5],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs(kind, params_json, created_at) VALUES('baseline_sync', ?, '2026-01-01')",
            [json!({"target_id": 1}).to_string()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO jobs(kind, params_json, created_at) VALUES('auto_update', ?, '2026-01-01')",
            [json!({"target_ids": [1, 3, 2, 4]}).to_string()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO videos(viewkey, uploader, created_at) VALUES('legacy', 'Alice', '2026-01-01')",
            [],
        )
        .unwrap();
    })
    .await;
    let db = Database::new(&path);
    db.connect().await.unwrap();
    let repo = Repository::new(db.clone());
    let targets = repo.list_targets().await.unwrap();
    let target_map: HashMap<i64, Row> = targets
        .into_iter()
        .map(|row| (i64_field(&row, "id"), row))
        .collect();
    assert_eq!(
        target_map.keys().copied().collect::<HashSet<_>>(),
        HashSet::from([2, 3, 4])
    );
    assert_eq!(target_map[&2].get("enabled"), Some(&Value::Bool(true)));
    assert_eq!(str_field(&target_map[&2], "display_name"), "Alice Display");
    let merged = db
        .fetch_one(
            "SELECT today_new_date, today_new_count, today_new_viewkeys FROM targets WHERE id=2",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&merged, "today_new_date"), "2026-12-05");
    assert_eq!(i64_field(&merged, "today_new_count"), 4);
    let keys: Vec<String> =
        serde_json::from_str(&str_field(&merged, "today_new_viewkeys")).unwrap();
    assert_eq!(keys, vec!["a", "b", "c"]);
    assert!(
        target_map
            .values()
            .all(|row| row.get("baseline_pending") == Some(&Value::Bool(false)))
    );
    let job1 = repo.get_job(1).await.unwrap().unwrap();
    assert_eq!(job1["params"]["target_id"], json!(2));
    let job2 = repo.get_job(2).await.unwrap().unwrap();
    assert_eq!(job2["params"]["target_ids"], json!([2, 3, 4]));
    let video = repo.get_video("legacy").await.unwrap().unwrap();
    assert_eq!(str_field(&video, "uploader"), "Alice");
    let duplicate = db
        .execute(
            "INSERT INTO targets(username, target_type, created_at) VALUES(' ALICE ', 'model', '2026-01-01')",
            (),
        )
        .await;
    assert!(
        duplicate.is_err(),
        "unique identity index must reject duplicates"
    );
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn v19_metadata_backfill_and_v20_params_summary_backfill() {
    let dir = temp_dir("v18");
    let path = dir.join("phdl.db");
    let urls: Vec<String> = (0..65)
        .map(|index| {
            if index % 2 == 0 {
                format!("https://www.pornhub.com/view_video.php?viewkey=v{index}")
            } else {
                format!("https://xhamster.com/videos/xh{index}")
            }
        })
        .collect();
    raw_setup(&path, 18, 19, |conn| {
        conn.execute_batch(
            "INSERT INTO videos(viewkey,status,video_page_url,created_at) VALUES('v_bad','baseline','https://www.pornhub.com/view_video.php?viewkey=v_bad','2026-01-01');\
             INSERT INTO videos(viewkey,status,video_page_url,created_at) VALUES('v_ok','baseline','https://www.pornhub.com/view_video.php?viewkey=v_ok','2026-01-01');\
             INSERT INTO jobs(id,kind,label,params_json,created_at) VALUES(10,'enrich_metadata','enrich','{}','2026-01-01');\
             INSERT INTO job_items(job_id,viewkey,status,error_message,updated_at) VALUES(10,'v_bad','skipped','视频已被禁用','2026-01-01');\
             INSERT INTO jobs(id,kind,label,params_json,created_at) VALUES(11,'manual_urls','batch','{}','2026-01-01');",
        )
        .unwrap();
        conn.execute(
            "UPDATE jobs SET params_json=? WHERE id=11",
            [json!({"urls": urls, "batch_name": "big"}).to_string()],
        )
        .unwrap();
    })
    .await;
    let db = Database::new(&path);
    db.connect().await.unwrap();
    let repo = Repository::new(db.clone());
    assert_eq!(db.schema_version().await.unwrap(), SCHEMA_VERSION);
    let bad = repo.get_video("v_bad").await.unwrap().unwrap();
    assert_eq!(i64_field(&bad, "metadata_unavailable"), 1);
    let ok = repo.get_video("v_ok").await.unwrap().unwrap();
    assert_eq!(i64_field(&ok, "metadata_unavailable"), 0);
    let summary_row = db
        .fetch_one("SELECT params_summary_json FROM jobs WHERE id=11", ())
        .await
        .unwrap()
        .unwrap();
    let summary: Value =
        serde_json::from_str(&str_field(&summary_row, "params_summary_json")).unwrap();
    assert_eq!(summary["url_count"], json!(65));
    assert_eq!(summary["url_sites"], json!(["pornhub", "xhamster"]));
    assert_eq!(summary["batch_name"], json!("big"));
    assert!(summary.get("urls").is_none());
    let listed = repo.list_jobs(10).await.unwrap();
    let job = listed
        .iter()
        .find(|row| i64_field(row, "id") == 11)
        .unwrap();
    assert_eq!(job["params"]["url_count"], json!(65));
    assert_eq!(job["params"]["url_sites"], json!(["pornhub", "xhamster"]));
    assert!(job["params"].get("urls").is_none());
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn wal_allows_concurrent_history_read_and_writer_commit_with_snapshot() {
    let (db, repo, dir) = open_repo("wal").await;
    repo.upsert_video(
        "v1",
        &VideoUpsert::new("v1")
            .with_site("pornhub")
            .with_uploader("alice"),
    )
    .await
    .unwrap();
    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let db_read = db.clone();
    let reader = tokio::spawn(async move {
        db_read
            .with_history_read(move |conn| {
                let before = query_opt(conn, "SELECT COUNT(*) AS cnt FROM videos", ())?
                    .map(|row| i64_field(&row, "cnt"))
                    .unwrap_or(0);
                entered_tx.send(()).unwrap();
                release_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("release read snapshot");
                let after = query_opt(conn, "SELECT COUNT(*) AS cnt FROM videos", ())?
                    .map(|row| i64_field(&row, "cnt"))
                    .unwrap_or(0);
                Ok((before, after))
            })
            .await
    });
    tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(5)))
        .await
        .unwrap()
        .unwrap();
    let write = tokio::time::timeout(
        Duration::from_secs(3),
        repo.upsert_video("v2", &VideoUpsert::new("v2").with_site("pornhub")),
    )
    .await
    .expect("write must not block on a WAL reader");
    write.unwrap();
    release_tx.send(()).unwrap();
    let (before, after) = reader.await.unwrap().unwrap();
    assert_eq!(before, 1);
    assert_eq!(
        after, 1,
        "reader snapshot must stay isolated from concurrent write"
    );
    let fresh = repo.get_video_stats("").await.unwrap();
    assert_eq!(i64_field(&fresh, "total"), 2);
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn cancelled_write_waiter_still_bumps_version_and_refreshes_stats() {
    let (db, repo, dir) = open_repo("cancelled-write").await;
    // Warm the statistics cache with the empty snapshot.
    let (empty_stats, _) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert_eq!(i64_field(&empty_stats, "total"), 0);
    let (_, cached) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert!(cached, "stats cache should be warm before the write");
    let version_before = db.video_meta_version();

    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let db_writer = db.clone();
    let waiter = tokio::spawn(async move {
        db_writer
            .with_write_tx(move |conn| -> anyhow::Result<()> {
                execute_sql(
                    conn,
                    "INSERT INTO videos (viewkey, title, uploader, target_type, quality, \
                     video_page_url, status, local_path, remote_path, file_size, created_at) \
                     VALUES ('cancelled-write', 'Cancelled', 'alice', 'model', '', '', \
                     'downloaded', '', '', 0, '2026-01-01T00:00:00Z')",
                    (),
                )?;
                entered_tx.send(()).unwrap();
                release_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("release write closure");
                Ok(())
            })
            .await
    });
    tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(10)))
        .await
        .unwrap()
        .unwrap();

    // Cancel the async waiter while the blocking closure still holds the
    // writer lock; the transaction is not committed yet.
    waiter.abort();
    let join_error = waiter.await.expect_err("cancelled waiter");
    assert!(join_error.is_cancelled());

    // Let the closure commit. Waiting for the writer connection guarantees the
    // blocking closure has finished, including its in-lock cache bump.
    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if db.schema_version().await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("writer connection must be released after commit");

    assert_eq!(
        db.video_meta_version(),
        version_before + 1,
        "committed write must bump the version even when the waiter was cancelled"
    );
    let (stats, cached) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert!(
        !cached,
        "stats cache must be recomputed after the committed write"
    );
    assert_eq!(i64_field(&stats, "total"), 1);
    assert_eq!(i64_field(&stats, "downloaded"), 1);
    let row = repo.get_video("cancelled-write").await.unwrap().unwrap();
    assert_eq!(str_field(&row, "status"), "downloaded");
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn failed_and_noop_writes_do_not_bump_video_meta_version() {
    let (db, repo, dir) = open_repo("failed-writes").await;
    repo.upsert_video(
        "existing",
        &VideoUpsert::new("existing")
            .with_site("pornhub")
            .with_uploader("alice")
            .with_status("downloaded"),
    )
    .await
    .unwrap();
    let (stats, _) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert_eq!(i64_field(&stats, "total"), 1);
    let (_, cached) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert!(cached);
    let version = db.video_meta_version();

    // A closure error rolls the transaction back and must not bump.
    let error = db
        .with_write_tx(|conn| -> anyhow::Result<()> {
            execute_sql(
                conn,
                "INSERT INTO videos (viewkey, title, uploader, target_type, status, created_at) \
                 VALUES ('rolled-back', 'Rolled Back', 'alice', 'model', 'downloaded', \
                 '2026-01-01T00:00:00Z')",
                (),
            )?;
            anyhow::bail!("abort this write");
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("abort this write"));
    assert_eq!(db.video_meta_version(), version);
    assert!(repo.get_video("rolled-back").await.unwrap().is_none());
    let (stats, cached) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert!(cached);
    assert_eq!(i64_field(&stats, "total"), 1);

    // A failing single statement must not bump either.
    assert!(
        db.execute(
            "INSERT INTO videos (viewkey, title, uploader, target_type, status, created_at) \
             VALUES ('existing', 'Duplicate', 'alice', 'model', 'downloaded', \
             '2026-01-01T00:00:00Z')",
            (),
        )
        .await
        .is_err()
    );
    assert_eq!(db.video_meta_version(), version);

    // A successful statement that changes no rows must not bump.
    let changed = db
        .execute_with_options(
            "UPDATE videos SET title='noop' WHERE viewkey='missing'",
            (),
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(changed, 0);
    assert_eq!(db.video_meta_version(), version);

    // A failing RETURNING statement must not bump.
    assert!(
        db.execute_returning(
            "UPDATE videos SET missing_column=1 WHERE viewkey='existing' RETURNING *",
            (),
        )
        .await
        .is_err()
    );
    assert_eq!(db.video_meta_version(), version);
    let (_, cached) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert!(cached);

    // Successful writes still bump and refresh the stats cache.
    let returned = db
        .execute_returning(
            "UPDATE videos SET title='Renamed' WHERE viewkey='existing' RETURNING *",
            (),
        )
        .await
        .unwrap();
    assert_eq!(str_field(&returned.unwrap(), "title"), "Renamed");
    assert_eq!(db.video_meta_version(), version + 1);

    repo.upsert_video(
        "second",
        &VideoUpsert::new("second")
            .with_site("pornhub")
            .with_uploader("alice")
            .with_status("downloaded"),
    )
    .await
    .unwrap();
    assert!(db.video_meta_version() > version + 1);
    let (stats, cached) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert!(!cached);
    assert_eq!(i64_field(&stats, "total"), 2);
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn noop_target_profile_and_known_pages_writes_keep_video_caches_hot() {
    let (db, repo, dir) = open_repo("noop-target-writes").await;
    let mut targets = Vec::new();
    for index in 0..230 {
        let username = format!("cache-user-{index:03}");
        // Keep the first target on the automatic default display name (equal to
        // the username) so a later real rename is still allowed to replace it.
        let display = if index == 0 {
            username.clone()
        } else {
            format!("Cache User {index:03}")
        };
        let avatar = format!("https://img.example/{index:03}.jpg");
        let created = repo
            .upsert_target(
                &TargetUpsert::new(&username)
                    .with_target_type("model")
                    .with_display_name(&display)
                    .with_avatar_url(&avatar),
            )
            .await
            .unwrap();
        targets.push((i64_field(&created, "id"), username, avatar, display));
    }
    let (first_id, first_user, first_avatar, first_display) = targets[0].clone();
    repo.upsert_video(
        "cache-video",
        &VideoUpsert::new("cache-video")
            .with_site("pornhub")
            .with_uploader(&first_user)
            .with_target_type("model")
            .with_status("downloaded"),
    )
    .await
    .unwrap();

    // Warm the video statistics and target video-count caches.
    let (stats, _) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert_eq!(i64_field(&stats, "total"), 1);
    let (_, cached) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert!(cached, "stats cache should be warm");
    let listed = repo.list_targets().await.unwrap();
    let cache_target = listed
        .iter()
        .find(|row| i64_field(row, "id") == first_id)
        .unwrap();
    assert_eq!(i64_field(cache_target, "video_total_count"), 1);
    assert_eq!(i64_field(cache_target, "video_saved_count"), 1);

    // Changing known_pages stores the value but must not invalidate video caches.
    let version_before = db.video_meta_version();
    for (target_id, ..) in &targets {
        repo.update_target_known_pages(*target_id, 7).await.unwrap();
    }
    assert_eq!(db.video_meta_version(), version_before);
    assert_eq!(
        i64_field(
            &repo.get_target(first_id).await.unwrap().unwrap(),
            "known_pages"
        ),
        7
    );

    // 230 identical rewrites of the same profile and known_pages (the classic
    // update-check pattern) plus one no-op pass over every target.
    for _ in 0..230 {
        repo.update_target_profile(first_id, &first_avatar, &first_display)
            .await
            .unwrap();
        repo.update_target_known_pages(first_id, 7).await.unwrap();
        repo.update_target_profile_by_username(
            &first_user,
            "model",
            &first_avatar,
            &first_display,
            "pornhub",
        )
        .await
        .unwrap();
    }
    for (target_id, username, avatar, display) in &targets {
        repo.update_target_profile(*target_id, avatar, display)
            .await
            .unwrap();
        repo.update_target_known_pages(*target_id, 7).await.unwrap();
        repo.update_target_profile_by_username(username, "model", avatar, display, "pornhub")
            .await
            .unwrap();
    }
    assert_eq!(
        db.video_meta_version(),
        version_before,
        "no-op target writes must not invalidate the shared cache version"
    );
    let (_, cached) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert!(cached, "video stats cache must stay warm");

    // Prove the target video-count cache is still hit: an out-of-band insert
    // (which bypasses the version bump) stays invisible to list_targets().
    let external = rusqlite::Connection::open(dir.join("phdl.db")).unwrap();
    external
        .execute(
            "INSERT INTO videos (viewkey, title, uploader, target_type, site, status, created_at) \
             VALUES ('external-video', 'External', ?1, 'model', 'pornhub', 'downloaded', \
             '2026-01-01T00:00:00Z')",
            [&first_user],
        )
        .unwrap();
    drop(external);
    let listed = repo.list_targets().await.unwrap();
    let cache_target = listed
        .iter()
        .find(|row| i64_field(row, "id") == first_id)
        .unwrap();
    assert_eq!(
        i64_field(cache_target, "video_total_count"),
        1,
        "target video counts must come from the still-valid cache"
    );
    let (stats, cached) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert!(cached);
    assert_eq!(i64_field(&stats, "total"), 1);
    let external = rusqlite::Connection::open(dir.join("phdl.db")).unwrap();
    external
        .execute("DELETE FROM videos WHERE viewkey='external-video'", [])
        .unwrap();
    drop(external);

    // A real display-name change invalidates the cache and updates the display map.
    repo.update_target_profile(first_id, "", "Renamed Display")
        .await
        .unwrap();
    assert!(db.video_meta_version() > version_before);
    let renamed_version = db.video_meta_version();
    let (_, cached) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert!(
        !cached,
        "real profile change must invalidate the stats cache"
    );
    let query = VideoQuery {
        uploader: first_user.clone(),
        ..VideoQuery::default()
    };
    let (items, _) = repo.query_videos(&query).await.unwrap();
    assert!(
        items
            .iter()
            .all(|row| str_field(row, "uploader_display_name") == "Renamed Display")
    );

    // A real new video bumps again and refreshes stats and target counts.
    repo.upsert_video(
        "cache-video-2",
        &VideoUpsert::new("cache-video-2")
            .with_site("pornhub")
            .with_uploader(&first_user)
            .with_target_type("model")
            .with_status("uploaded"),
    )
    .await
    .unwrap();
    assert!(db.video_meta_version() > renamed_version);
    let (stats, cached) = repo.get_video_stats_with_cache_info("").await.unwrap();
    assert!(!cached);
    assert_eq!(i64_field(&stats, "total"), 2);
    assert_eq!(i64_field(&stats, "uploaded"), 1);
    let listed = repo.list_targets().await.unwrap();
    let cache_target = listed
        .iter()
        .find(|row| i64_field(row, "id") == first_id)
        .unwrap();
    assert_eq!(i64_field(cache_target, "video_total_count"), 2);
    assert_eq!(i64_field(cache_target, "video_saved_count"), 2);
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn scan_profile_updates_preserve_custom_target_display_alias() {
    let (db, repo, dir) = open_repo("display-alias").await;

    // A user-defined alias must survive full/baseline/manual scan backfills,
    // while the scanned avatar is still refreshed.
    let custom = repo
        .upsert_target(
            &TargetUpsert::new("alice")
                .with_target_type("model")
                .with_display_name("Local Label"),
        )
        .await
        .unwrap();
    let custom_id = i64_field(&custom, "id");
    repo.update_target_profile(custom_id, "https://img.example/a1.jpg", "Remote Label")
        .await
        .unwrap();
    let row = repo.get_target(custom_id).await.unwrap().unwrap();
    assert_eq!(str_field(&row, "display_name"), "Local Label");
    assert_eq!(str_field(&row, "avatar_url"), "https://img.example/a1.jpg");

    // The manual scan entry point matches the canonical identity (including
    // PornHub pornstar <-> model) and applies the same alias rule.
    repo.update_target_profile_by_username(
        "ALICE",
        "pornstar",
        "https://img.example/a2.jpg",
        "Remote Label 2",
        "pornhub",
    )
    .await
    .unwrap();
    let row = repo.get_target(custom_id).await.unwrap().unwrap();
    assert_eq!(str_field(&row, "display_name"), "Local Label");
    assert_eq!(str_field(&row, "avatar_url"), "https://img.example/a2.jpg");

    // A blocked alias backfill with no avatar change performs no write and
    // therefore does not invalidate the shared video cache version.
    let version = db.video_meta_version();
    repo.update_target_profile(custom_id, "", "Yet Another Remote")
        .await
        .unwrap();
    repo.update_target_profile_by_username("alice", "model", "", "Yet Another Remote", "pornhub")
        .await
        .unwrap();
    assert_eq!(db.video_meta_version(), version);
    let row = repo.get_target(custom_id).await.unwrap().unwrap();
    assert_eq!(str_field(&row, "display_name"), "Local Label");

    // Empty stored display name is filled by the scan.
    let blank = repo
        .upsert_target(&TargetUpsert::new("bob").with_target_type("model"))
        .await
        .unwrap();
    let blank_id = i64_field(&blank, "id");
    repo.update_target_profile(blank_id, "https://img.example/b1.jpg", "Remote Bob")
        .await
        .unwrap();
    let row = repo.get_target(blank_id).await.unwrap().unwrap();
    assert_eq!(str_field(&row, "display_name"), "Remote Bob");
    assert_eq!(str_field(&row, "avatar_url"), "https://img.example/b1.jpg");

    let blank_by_user = repo
        .upsert_target(&TargetUpsert::new("erin").with_target_type("model"))
        .await
        .unwrap();
    let erin_id = i64_field(&blank_by_user, "id");
    repo.update_target_profile_by_username("erin", "model", "", "Remote Erin", "pornhub")
        .await
        .unwrap();
    assert_eq!(
        str_field(
            &repo.get_target(erin_id).await.unwrap().unwrap(),
            "display_name"
        ),
        "Remote Erin"
    );

    // The automatic default name (equal to the username, case-insensitive) is
    // still replaceable through both entry points.
    let default_named = repo
        .upsert_target(
            &TargetUpsert::new("carol")
                .with_target_type("model")
                .with_display_name("CAROL"),
        )
        .await
        .unwrap();
    let carol_id = i64_field(&default_named, "id");
    repo.update_target_profile_by_username("carol", "model", "", "Remote Carol", "pornhub")
        .await
        .unwrap();
    assert_eq!(
        str_field(
            &repo.get_target(carol_id).await.unwrap().unwrap(),
            "display_name"
        ),
        "Remote Carol"
    );

    let default_by_id = repo
        .upsert_target(
            &TargetUpsert::new("dave")
                .with_target_type("model")
                .with_display_name("dave"),
        )
        .await
        .unwrap();
    let dave_id = i64_field(&default_by_id, "id");
    repo.update_target_profile(dave_id, "", "Remote Dave")
        .await
        .unwrap();
    assert_eq!(
        str_field(
            &repo.get_target(dave_id).await.unwrap().unwrap(),
            "display_name"
        ),
        "Remote Dave"
    );

    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn auth_token_format_matches_python_hmac_formula_and_generation_revocation() {
    let auth =
        AuthManager::new("admin-password", "secret-key", 168, false).with_generation(Some(7));
    assert_eq!(auth.max_age_seconds(), 168 * 3600);
    let token = auth.issue_token();
    let parts: Vec<&str> = token.split('.').collect();
    assert_eq!(parts.len(), 4);
    assert_eq!(parts[2], "7");
    let payload = format!("{}.{}.{}", parts[0], parts[1], parts[2]);
    let mut key_mac = Hmac::<Sha256>::new_from_slice(b"secret-key").unwrap();
    key_mac.update(b"phdl-session-key\x00admin-password");
    let derived = key_mac.finalize().into_bytes();
    let mut sig_mac = Hmac::<Sha256>::new_from_slice(&derived).unwrap();
    sig_mac.update(payload.as_bytes());
    let expected = hex::encode(sig_mac.finalize().into_bytes());
    assert_eq!(parts[3], expected);
    assert_eq!(
        derive_session_key("secret-key", "admin-password").to_vec(),
        derived.to_vec()
    );
    assert!(auth.verify_token(token.as_str()));
    assert!(auth.verify_token(&token));
    assert!(auth.verify_token(Some(token.as_str())));
    assert!(auth.verify_token(Some(&token)));
    assert!(!auth.verify_token(""));
    assert!(!auth.verify_token("a.b.c"));
    assert!(auth.verify_password("admin-password"));
    assert!(!auth.verify_password("wrong"));
    assert!(!auth.verify_password(""));

    // Craft an expired token signed with the same key and generation.
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let expired_payload = format!("{}.{}.7", now - 10, "ab".repeat(16));
    let mut mac = Hmac::<Sha256>::new_from_slice(&derived).unwrap();
    mac.update(expired_payload.as_bytes());
    let expired = format!(
        "{expired_payload}.{}",
        hex::encode(mac.finalize().into_bytes())
    );
    assert!(!auth.verify_token(expired.as_str()));

    // Generation revocation invalidates old tokens and wakes receivers.
    let mut receiver = auth.subscribe_invalidation();
    let old_token = auth.issue_token();
    auth.set_generation(8);
    assert!(receiver.has_changed().unwrap());
    assert_eq!(*receiver.borrow_and_update(), 8);
    assert!(!auth.verify_token(old_token.as_str()));
    let new_token = auth.issue_token();
    assert_eq!(new_token.split('.').nth(2), Some("8"));
    assert!(auth.verify_token(new_token.as_str()));
    auth.set_generation(1);
    assert_eq!(auth.generation(), 8, "generation must never downgrade");
    assert_eq!(SESSION_COOKIE_NAME, "phdl_session");
}

#[tokio::test]
async fn auth_rate_limit_returns_429_on_eleventh_attempt() {
    let auth = AuthManager::new("pw", "secret", 168, false);
    for attempt in 1..=10 {
        assert!(
            auth.check_rate_limit("203.0.113.7").is_ok(),
            "attempt {attempt} should be allowed"
        );
        auth.record_login_failure("203.0.113.7");
    }
    let err = auth
        .check_rate_limit("203.0.113.7")
        .expect_err("11th attempt must be rate limited");
    assert_eq!(err.status().as_u16(), 429);
    assert_eq!(err.detail(), "登录尝试过于频繁，请 5 分钟后再试");
    assert!(matches!(
        err,
        AppError::TooManyRequests(ref message) if message == "登录尝试过于频繁，请 5 分钟后再试"
    ));
    assert!(auth.check_rate_limit("203.0.113.8").is_ok());
    auth.clear_login_failures("203.0.113.7");
    assert!(auth.check_rate_limit("203.0.113.7").is_ok());
}

#[tokio::test]
async fn auth_verify_origin_edge_cases() {
    let headers = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    let allowed: Vec<String> = vec!["https://panel.example.com/".to_owned()];
    assert!(verify_origin(headers(&[]), &[]));
    assert!(verify_origin(headers(&[("origin", "   ")]), &[]));
    assert!(verify_origin(
        headers(&[("origin", "https://PANEL.example.com")]),
        &allowed
    ));
    assert!(verify_origin(
        headers(&[
            ("origin", "https://panel.example.com"),
            ("host", "panel.example.com"),
        ]),
        &[]
    ));
    assert!(verify_origin(
        headers(&[
            ("origin", "https://panel.example.com:443"),
            ("host", "panel.example.com"),
        ]),
        &[]
    ));
    assert!(verify_origin(
        headers(&[
            ("origin", "http://panel.example.com:80"),
            ("host", "panel.example.com"),
        ]),
        &[]
    ));
    assert!(!verify_origin(
        headers(&[
            ("origin", "http://panel.example.com"),
            ("host", "panel.example.com:443"),
        ]),
        &[]
    ));
    assert!(!verify_origin(
        headers(&[
            ("origin", "https://panel.example.com"),
            ("host", "other.example.com"),
        ]),
        &[]
    ));
    for bad_origin in [
        "ftp://panel.example.com",
        "https://user@panel.example.com",
        "https://panel.example.com/path",
        "https://panel.example.com?x=1",
        "https://panel.example.com#frag",
        "https://panel.example.com:0",
        "https://panel.example.com:99999",
        "https://[::1",
    ] {
        assert!(
            !verify_origin(
                headers(&[("origin", bad_origin), ("host", "panel.example.com"),]),
                &[]
            ),
            "origin {bad_origin} must be rejected"
        );
    }
    for bad_host in [
        "user@panel.example.com",
        "panel.example.com/path",
        "panel.example.com?x=1",
    ] {
        assert!(!verify_origin(
            headers(&[("origin", "https://panel.example.com"), ("host", bad_host),]),
            &[]
        ));
    }
    assert!(verify_origin(
        headers(&[("origin", "https://panel.example.com")]),
        &allowed
    ));
}

#[tokio::test]
async fn extract_client_ip_trusted_proxy_behavior() {
    let headers = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    assert_eq!(
        extract_client_ip("8.8.8.8", headers(&[("x-forwarded-for", "1.2.3.4")]), None),
        "8.8.8.8"
    );
    assert_eq!(
        extract_client_ip(
            "127.0.0.1",
            headers(&[("x-forwarded-for", "203.0.113.9, 172.16.1.2")]),
            None
        ),
        "203.0.113.9"
    );
    assert_eq!(
        extract_client_ip(
            "127.0.0.1",
            headers(&[("x-forwarded-for", "203.0.113.9, 172.16.1.2, 10.0.0.1")]),
            None
        ),
        "10.0.0.1"
    );
    assert_eq!(
        extract_client_ip(
            "::1",
            headers(&[("x-forwarded-for", "not-an-ip, 198.51.100.4, 127.0.0.1")]),
            None
        ),
        "198.51.100.4"
    );
    assert_eq!(
        extract_client_ip(
            "127.0.0.1",
            headers(&[("x-real-ip", " 2001:0db8::1 ")]),
            None
        ),
        "2001:db8::1"
    );
    assert_eq!(
        extract_client_ip(
            "127.0.0.1",
            headers(&[("x-forwarded-for", "1.2.3.4")]),
            Some(&[])
        ),
        "127.0.0.1"
    );
    let custom: Vec<ipnet::IpNet> = vec!["10.0.0.0/8".parse().unwrap()];
    assert_eq!(
        extract_client_ip(
            "10.1.2.3",
            headers(&[("x-forwarded-for", "198.51.100.7, 10.2.3.4")]),
            Some(&custom)
        ),
        "198.51.100.7"
    );
    assert_eq!(extract_client_ip("", headers(&[]), None), "unknown");
}

#[tokio::test]
async fn redaction_parity_and_url_query_allowlist() {
    let secrets = vec!["abcdef".to_owned(), "abc".to_owned()];
    assert_eq!(redact_diagnostic("abcabcdef", &secrets), "******");
    let msg = "Authorization: Bearer topsecret\nCookie: sid=1\npassword=hunter2\nhttps://u:p@example.com/p?page=12&viewkey=Ab_c-9&token=secret";
    let out = redact_diagnostic(msg, &[]);
    assert!(!out.contains("topsecret"));
    assert!(!out.contains("hunter2"));
    assert!(out.contains("https://***@example.com/p?page=12&viewkey=Ab_c-9"));
    assert!(!out.contains("token="));
    assert!(redact_diagnostic("x\r\ny", &[]).contains(' '));
    let long = format!("{}你好", "a".repeat(4096));
    assert_eq!(redact_diagnostic(&long, &[]).chars().count(), 4096);
}

#[test]
fn config_helpers_defaults_and_validation_parity() {
    assert_eq!(normalize_site("XHamster"), "xhamster");
    assert_eq!(normalize_site("xh"), "xhamster");
    assert_eq!(normalize_site("anything"), "pornhub");
    assert_eq!(
        detect_site_from_url("https://xhamster.com/videos/1"),
        "xhamster"
    );
    assert_eq!(
        detect_site_from_url("https://www.pornhub.com/watch"),
        "pornhub"
    );
    assert_eq!(detect_site_from_url(""), "pornhub");
    assert_eq!(video_page_for_total(99, 10, 25), 3);
    assert_eq!(video_page_for_total(2, 10, 0), 2);
    assert_eq!(parse_hhmm("4:05"), Some((4, 5)));
    assert_eq!(parse_hhmm(" 23:59 "), Some((23, 59)));
    assert_eq!(parse_hhmm("24:00"), None);
    assert_eq!(parse_hhmm("04:60"), None);
    assert_eq!(parse_hhmm("004:00"), None);
    assert_eq!(
        normalize_serverchan_api_url(" https://sctapi.ftqq.com/ ").unwrap(),
        "https://sctapi.ftqq.com"
    );
    assert!(normalize_serverchan_api_url("https://sc.ftqq.com:443/api").is_ok());
    assert!(normalize_serverchan_api_url("https://a.push.ft07.com").is_ok());
    for bad in [
        "http://sctapi.ftqq.com",
        "https://evil.com",
        "https://sctapi.ftqq.com@evil.com",
        "https://sctapi.ftqq.com?x=1",
        "https://sctapi.ftqq.com#x",
        "https://sctapi.ftqq.com:8443",
        "https://sctapi.ftqq.com/a b",
        "",
    ] {
        let err = normalize_serverchan_api_url(bad).expect_err(bad);
        assert_eq!(err, "serverchan_api_url 必须是官方 ServerChan HTTPS 地址");
    }

    let mut settings = RuntimeSettings::default();
    assert_eq!(settings.max_retries_page_fetch, 3);
    settings.rclone_remote = "pikpak:".to_owned();
    settings.rclone_backup_remotes = "gd2，PIKPAK; gd2\ngd3:".to_owned();
    assert_eq!(
        settings.rclone_remote_chain(),
        vec!["pikpak".to_owned(), "gd2".to_owned(), "gd3".to_owned()]
    );
    assert_eq!(settings.normalized_proxy().as_deref(), None);
    settings.proxy_url = " http://127.0.0.1:8080 ".to_owned();
    assert_eq!(
        settings.normalized_proxy().as_deref(),
        Some("http://127.0.0.1:8080")
    );

    let selectors = SelectorSettings::default();
    assert_eq!(selectors.split_list("list_page_li_in_container").len(), 6);
    assert_eq!(
        selectors.split_list("pornstar_page_video_container_check"),
        vec!["div.profileVids"]
    );
    assert!(selectors.split_list("unknown").is_empty());

    let list: Map<String, Value> = map_of(json!({"schedule_time": "5:07"}));
    let updated = RuntimeSettings::default().merge_update(&list).unwrap();
    assert_eq!(updated.schedule_time, "05:07");
    let bad = RuntimeSettings::default()
        .merge_update(&map_of(json!({"schedule_time": "25:00"})))
        .unwrap_err();
    assert_eq!(bad, "定时追更时间必须使用有效的 HH:MM 格式，启用时不能为空");
    let disabled = RuntimeSettings::default()
        .merge_update(&map_of(
            json!({"schedule_enabled": false, "schedule_time": ""}),
        ))
        .unwrap();
    assert_eq!(disabled.schedule_time, "");
    let bad_delay = RuntimeSettings::default()
        .merge_update(&map_of(
            json!({"page_delay_min": 3.0, "page_delay_max": 4.0, "retry_delay_base": 15.0}),
        ))
        .unwrap_err();
    assert_eq!(
        bad_delay,
        "重试基础退避（retry_delay_base）不能大于最大退避（retry_delay_max）"
    );
    let bad_page_delay = RuntimeSettings::default()
        .merge_update(&map_of(
            json!({"page_delay_min": 5.0, "page_delay_max": 4.0}),
        ))
        .unwrap_err();
    assert_eq!(
        bad_page_delay,
        "列表翻页最小间隔（page_delay_min）不能大于最大间隔（page_delay_max）"
    );
    let coerced = RuntimeSettings::default()
        .merge_update(&map_of(json!({
            "request_timeout": "45",
            "max_retries_page_fetch": "4",
            "min_file_size_bytes": 1,
            "rclone_bin": "ignored",
            "unknown_field": 1,
            "selectors": {"detail_page_title_tag": "custom-title"}
        })))
        .unwrap();
    assert_eq!(coerced.request_timeout, 45.0);
    assert_eq!(coerced.max_retries_page_fetch, 4);
    assert_eq!(coerced.rclone_bin, "rclone");
    assert_eq!(coerced.selectors.detail_page_title_tag, "custom-title");
    assert_eq!(
        coerced.selectors.pornstar_page_video_container_check,
        "div.profileVids"
    );
    assert!(
        RuntimeSettings::default()
            .merge_update(&map_of(json!({"request_timeout": 4.0})))
            .is_err()
    );
    assert!(
        RuntimeSettings::default()
            .merge_update(&map_of(json!({"xh_preferred_codec": "vp9"})))
            .is_err()
    );
}

#[test]
fn runtime_settings_redaction_placeholder_and_serverchan_rules() {
    let settings = RuntimeSettings {
        ph_cookie: "accessAgeDisclaimerPH=1; lang=en; sess=abcdef1234567890".to_owned(),
        xh_cookie: "token=supersecretcookie".to_owned(),
        ph_password: "ph-password".to_owned(),
        yescaptcha_client_key: "captcha-key".to_owned(),
        proxy_url: "http://user:proxypass@proxy.example:8080".to_owned(),
        rclone_extra_flags: "--token=hidden --api-key hidden2".to_owned(),
        serverchan_api_url: "https://sctapi.ftqq.com?token=abc".to_owned(),
        ..RuntimeSettings::default()
    };
    let redacted = settings.to_redacted_dict();
    assert_eq!(redacted["ph_cookie"], json!(REDACTED_PLACEHOLDER));
    assert_eq!(redacted["xh_cookie"], json!(REDACTED_PLACEHOLDER));
    assert_eq!(redacted["ph_password"], json!(REDACTED_PLACEHOLDER));
    assert_eq!(
        redacted["yescaptcha_client_key"],
        json!(REDACTED_PLACEHOLDER)
    );
    assert_eq!(redacted["proxy_url"], json!(REDACTED_PLACEHOLDER));
    assert_eq!(redacted["rclone_extra_flags"], json!(REDACTED_PLACEHOLDER));
    assert_eq!(redacted["serverchan_api_url"], json!(REDACTED_PLACEHOLDER));
    assert_eq!(redacted["has_cookie"], json!(true));
    assert_eq!(redacted["has_xh_cookie"], json!(true));
    let empty = RuntimeSettings::default().to_redacted_dict();
    assert_eq!(empty["ph_password"], json!(""));
    assert_eq!(empty["proxy_url"], json!(""));
    assert_eq!(empty["has_cookie"], json!(false));

    assert_eq!(
        settings.redact_diagnostic("password=ph-password cookie accessAgeDisclaimerPH"),
        "password=*** cookie accessAgeDisclaimerPH"
    );
    assert_eq!(
        settings.redact_diagnostic("cookie value supersecretcookie"),
        "cookie value ***" // explicit cookie header pattern masks the rest of line
    );
    assert!(
        !settings
            .redact_diagnostic("sess token abcdef1234567890")
            .contains("abcdef1234567890")
    );
    let benign = RuntimeSettings {
        ph_cookie: "accessAgeDisclaimerPH=1; lang=en".to_owned(),
        ..RuntimeSettings::default()
    };
    let secrets = benign.diagnostic_secrets();
    assert!(!secrets.contains(&"1".to_owned()));
    assert!(!secrets.contains(&"en".to_owned()));
    assert_eq!(benign.redact_diagnostic("page 1 lang en"), "page 1 lang en");
    let numeric_cookie = RuntimeSettings {
        ph_cookie: "created=1234567890; sid=abcdefgh12345678".to_owned(),
        ..RuntimeSettings::default()
    };
    let secrets = numeric_cookie.diagnostic_secrets();
    assert!(!secrets.contains(&"1234567890".to_owned()));
    assert!(secrets.contains(&"abcdefgh12345678".to_owned()));
    let url_secrets = RuntimeSettings {
        proxy_url: "http://user:pa%40ssword@proxy.example:8080/?token=querysecret".to_owned(),
        ..RuntimeSettings::default()
    };
    let secrets = url_secrets.diagnostic_secrets();
    assert!(secrets.contains(&"pa%40ssword".to_owned()));
    assert!(secrets.contains(&"pa@ssword".to_owned()));
    assert!(secrets.contains(&"querysecret".to_owned()));

    // Sensitive placeholder preservation and ServerChan host-change rules.
    let base = RuntimeSettings {
        serverchan_send_key: "send-key-value".to_owned(),
        ..RuntimeSettings::default()
    };
    let preserved = base
        .merge_update(&map_of(json!({
            "ph_cookie": REDACTED_PLACEHOLDER,
            "serverchan_send_key": REDACTED_PLACEHOLDER,
            "proxy_url": REDACTED_PLACEHOLDER,
            "rclone_extra_flags": REDACTED_PLACEHOLDER,
            "serverchan_api_url": REDACTED_PLACEHOLDER,
            "ph_username": "alice"
        })))
        .unwrap();
    assert_eq!(preserved.ph_username, "alice");
    assert_eq!(preserved.serverchan_send_key, "send-key-value");
    let host_err = base
        .merge_update(&map_of(
            json!({"serverchan_api_url": "https://sc.ftqq.com"}),
        ))
        .unwrap_err();
    assert_eq!(
        host_err,
        "修改 ServerChan 主机时请重新填写 SendKey，或清空原 SendKey"
    );
    let host_with_key = base
        .merge_update(&map_of(json!({
            "serverchan_api_url": "https://sc.ftqq.com/",
            "serverchan_send_key": "new-key"
        })))
        .unwrap();
    assert_eq!(host_with_key.serverchan_api_url, "https://sc.ftqq.com");
    assert_eq!(host_with_key.serverchan_send_key, "new-key");
    let host_cleared = base
        .merge_update(&map_of(json!({
            "serverchan_api_url": "https://sc.ftqq.com",
            "serverchan_send_key": ""
        })))
        .unwrap();
    assert_eq!(host_cleared.serverchan_send_key, "");
    let same_host = base
        .merge_update(&map_of(
            json!({"serverchan_api_url": "https://sctapi.ftqq.com/"}),
        ))
        .unwrap();
    assert_eq!(same_host.serverchan_api_url, "https://sctapi.ftqq.com");
    let bad_url = base
        .merge_update(&map_of(
            json!({"serverchan_api_url": "http://evil.example.com"}),
        ))
        .unwrap_err();
    assert_eq!(
        bad_url,
        "serverchan_api_url 必须是官方 ServerChan HTTPS 地址"
    );
}

#[tokio::test]
async fn env_secret_key_and_trusted_proxies() {
    let dir = temp_dir("secret");
    let data_dir = dir.join("nested-data");
    let env = EnvSettings::from_lookup(|key| match key {
        "PHDL_DATA_DIR" => Some(data_dir.to_string_lossy().into_owned()),
        "PHDL_TRUSTED_PROXIES" => Some("127.0.0.1/32, 10.0.0.0/8, bad, fc00::/7".to_owned()),
        _ => None,
    });
    let proxies = env.parsed_trusted_proxies().unwrap();
    assert_eq!(proxies.len(), 3);
    assert!(proxies[0].contains(&"127.0.0.1".parse::<std::net::IpAddr>().unwrap()));
    let off =
        EnvSettings::from_lookup(|key| (key == "PHDL_TRUSTED_PROXIES").then(|| "none".to_owned()));
    assert_eq!(off.parsed_trusted_proxies(), Some(Vec::new()));
    let unset = EnvSettings::from_lookup(|_| None);
    assert_eq!(unset.parsed_trusted_proxies(), None);

    let key = env.get_or_create_secret_key().unwrap();
    assert_eq!(key.len(), 64);
    assert!(data_dir.join(".secret_key").is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(data_dir.join(".secret_key"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
    }
    assert_eq!(env.get_or_create_secret_key().unwrap(), key);
    // Short stored keys are replaced.
    std::fs::write(data_dir.join(".secret_key"), "short").unwrap();
    let replaced = env.get_or_create_secret_key().unwrap();
    assert_eq!(replaced.len(), 64);
    assert_ne!(replaced, key);
    let configured = EnvSettings::from_lookup(|key| match key {
        "PHDL_SECRET_KEY" => Some("  configured-secret  ".to_owned()),
        _ => None,
    });
    assert_eq!(
        configured.get_or_create_secret_key().unwrap(),
        "configured-secret"
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn settings_repository_patch_cookie_check_generation_scheduler() {
    let (db, _, dir) = open_repo("settings").await;
    let repo = Repository::with_rclone_bin(db.clone(), "custom-rclone");
    let defaults = repo.get_settings().await.unwrap();
    assert_eq!(defaults.rclone_bin, "custom-rclone");
    assert_eq!(defaults.schedule_time, "04:00");
    assert_eq!(defaults.request_timeout, 30.0);

    let patch = map_of(json!({
        "serverchan_send_key": "secret-send-key",
        "ph_cookie": "sid=abcdefgh12345678",
        "ph_logged_in_username": "alice",
        "ph_username": "Alice",
        "schedule_time": "6:05",
        "request_timeout": "12.5"
    }));
    let (current, updated) = repo.patch_settings(&patch).await.unwrap();
    assert_eq!(current.ph_username, "");
    assert_eq!(updated.ph_username, "Alice");
    assert_eq!(updated.schedule_time, "06:05");
    assert_eq!(updated.request_timeout, 12.5);
    assert_eq!(updated.rclone_bin, "custom-rclone");
    let stored = repo.get_settings().await.unwrap();
    assert_eq!(stored.ph_cookie, "sid=abcdefgh12345678");
    let raw_row = db
        .fetch_one("SELECT value_json FROM settings WHERE key='runtime'", ())
        .await
        .unwrap()
        .unwrap();
    let raw_json: Value = serde_json::from_str(&str_field(&raw_row, "value_json")).unwrap();
    assert!(raw_json.get("rclone_bin").is_none());
    assert_eq!(raw_json["ph_username"], json!("Alice"));

    let preserved = repo
        .update_settings_patch(&map_of(json!({
            "ph_cookie": REDACTED_PLACEHOLDER,
            "serverchan_send_key": REDACTED_PLACEHOLDER,
            "proxy_url": REDACTED_PLACEHOLDER,
            "ph_username": "Bob"
        })))
        .await
        .unwrap();
    assert_eq!(preserved.ph_username, "Bob");
    assert_eq!(preserved.ph_cookie, "sid=abcdefgh12345678");
    assert_eq!(preserved.serverchan_send_key, "secret-send-key");

    let invalid = repo
        .update_settings_patch(&map_of(json!({"request_timeout": 1.0})))
        .await
        .unwrap_err()
        .to_string();
    assert!(invalid.contains("request_timeout"), "err={invalid}");

    // Diagnostic secrets become available to repository redaction after loads.
    let redacted = repo.redact_diagnostic("key secret-send-key cookie sid=abcdefgh12345678");
    assert!(!redacted.contains("secret-send-key"), "redacted={redacted}");
    assert!(
        !redacted.contains("abcdefgh12345678"),
        "redacted={redacted}"
    );

    // save_cookie_check: superseded when cookie/proxy changed since original.
    let original = repo.get_settings().await.unwrap();
    repo.update_settings_patch(&map_of(json!({"ph_cookie": "sid=updatedcookie123"})))
        .await
        .unwrap();
    assert!(
        repo.save_cookie_check("ph", &original, "alice")
            .await
            .unwrap()
            .is_none()
    );
    let current = repo.get_settings().await.unwrap();
    let saved = repo
        .save_cookie_check("ph", &current, "carol")
        .await
        .unwrap()
        .expect("username update should save");
    assert_eq!(saved.ph_logged_in_username, "carol");
    let unchanged = repo
        .save_cookie_check("ph", &saved, "carol")
        .await
        .unwrap()
        .expect("unchanged check returns current");
    assert_eq!(unchanged.ph_cookie, "sid=updatedcookie123");

    // save_refreshed_cookie commits refreshed cookie/username unless superseded.
    let original = repo.get_settings().await.unwrap();
    let refreshed = repo
        .save_refreshed_cookie("ph", &original, "sid=refreshedcookie99", "dave")
        .await
        .unwrap()
        .expect("refresh should save");
    assert_eq!(refreshed.ph_cookie, "sid=refreshedcookie99");
    assert_eq!(refreshed.ph_logged_in_username, "dave");
    repo.update_settings_patch(&map_of(json!({"ph_username": "OtherUser"})))
        .await
        .unwrap();
    let stale = repo.get_settings().await.unwrap();
    repo.update_settings_patch(&map_of(json!({"ph_username": "ChangedAgain"})))
        .await
        .unwrap();
    assert!(
        repo.save_refreshed_cookie("ph", &stale, "sid=anothercookie123", "erin")
            .await
            .unwrap()
            .is_none()
    );

    // Auth generation persists and increments monotonically.
    let gen1 = repo.get_auth_generation().await.unwrap();
    assert!(gen1 >= 1);
    assert_eq!(repo.get_auth_generation().await.unwrap(), gen1);
    assert_eq!(repo.revoke_auth_sessions().await.unwrap(), gen1 + 1);
    assert_eq!(repo.revoke_auth_sessions().await.unwrap(), gen1 + 2);
    assert_eq!(repo.get_auth_generation().await.unwrap(), gen1 + 2);

    // Scheduler last-run date and scheduled job deduplication.
    assert_eq!(repo.get_scheduler_last_run_date().await.unwrap(), None);
    repo.set_scheduler_last_run_date("2026-12-18")
        .await
        .unwrap();
    assert_eq!(
        repo.get_scheduler_last_run_date().await.unwrap(),
        Some("2026-12-18".to_owned())
    );
    assert!(
        repo.create_scheduled_job("2026-12-18")
            .await
            .unwrap()
            .is_none()
    );
    let scheduled = repo
        .create_scheduled_job("2026-12-19")
        .await
        .unwrap()
        .expect("new day schedules job");
    assert_eq!(str_field(&scheduled, "kind"), "auto_update");
    assert_eq!(str_field(&scheduled, "trigger"), "schedule");
    assert_eq!(str_field(&scheduled, "label"), "定时自动追更");
    assert_eq!(
        repo.get_scheduler_last_run_date().await.unwrap(),
        Some("2026-12-19".to_owned())
    );

    // save_settings forces the repository rclone_bin override.
    let custom = RuntimeSettings {
        rclone_bin: "other".to_owned(),
        ph_username: "saved-user".to_owned(),
        ..RuntimeSettings::default()
    };
    let saved = repo.save_settings(custom).await.unwrap();
    assert_eq!(saved.rclone_bin, "custom-rclone");
    assert_eq!(repo.get_settings().await.unwrap().ph_username, "saved-user");

    // Legacy invalid schedule/ranges are normalized when loaded.
    db.execute(
        "INSERT INTO settings (key, value_json, updated_at) VALUES ('runtime', ?, '2026-01-01') \
         ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json",
        (json!({
            "schedule_time": "bad",
            "schedule_enabled": true,
            "page_delay_min": 5,
            "page_delay_max": 2.5,
            "retry_delay_base": 20,
            "retry_delay_max": 10,
            "ph_username": "kept"
        })
        .to_string(),),
    )
    .await
    .unwrap();
    let normalized = repo.get_settings().await.unwrap();
    assert!(!normalized.schedule_enabled);
    assert_eq!(normalized.schedule_time, "");
    assert_eq!(normalized.page_delay_min, 2.5);
    assert_eq!(normalized.retry_delay_base, 10.0);
    assert_eq!(normalized.ph_username, "kept");

    db.execute(
        "UPDATE settings SET value_json='not-json' WHERE key='runtime'",
        (),
    )
    .await
    .unwrap();
    let fallback = repo.get_settings().await.unwrap();
    assert_eq!(fallback.rclone_bin, "custom-rclone");
    assert_eq!(fallback.ph_username, "");
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn targets_repository_crud_identity_counts_rename_and_gaps() {
    let (db, repo, dir) = open_repo("targets").await;
    let created = repo
        .upsert_target(
            &TargetUpsert::new("Alice")
                .with_target_type("model")
                .with_display_name("Alice Display")
                .with_preferred_quality("1080p"),
        )
        .await
        .unwrap();
    let target_id = i64_field(&created, "id");
    assert_eq!(str_field(&created, "site"), "pornhub");
    assert_eq!(created.get("enabled"), Some(&Value::Bool(true)));
    assert_eq!(created.get("baseline_pending"), Some(&Value::Bool(false)));
    assert_eq!(str_field(&created, "last_error"), "");
    let duplicate = repo
        .upsert_target(&TargetUpsert::new("ALICE").with_target_type("pornstar"))
        .await
        .unwrap();
    assert_eq!(i64_field(&duplicate, "id"), target_id);
    assert_eq!(str_field(&duplicate, "display_name"), "Alice Display");
    assert_eq!(repo.list_targets().await.unwrap().len(), 1);

    // ensure_target never overwrites but fills empty profile fields.
    let ensured_spec = TargetUpsert::new("alice")
        .with_target_type("model")
        .with_display_name("Filled");
    let (ensured, created_new) = repo.ensure_target(&ensured_spec).await.unwrap();
    assert!(!created_new);
    assert_eq!(i64_field(&ensured, "id"), target_id);
    assert_eq!(str_field(&ensured, "display_name"), "Alice Display");
    let (fresh, created_new) = repo
        .ensure_target(
            &TargetUpsert::new("newbie")
                .with_display_name("Newbie Name")
                .with_avatar_url("https://img.example/a.jpg"),
        )
        .await
        .unwrap();
    assert!(created_new);
    assert_eq!(str_field(&fresh, "display_name"), "Newbie Name");
    let fresh_id = i64_field(&fresh, "id");
    // Existing empty profile fields get filled by a follow-up ensure.
    db.execute(
        "UPDATE targets SET display_name='', avatar_url='' WHERE id=?",
        (fresh_id,),
    )
    .await
    .unwrap();
    let (filled, created_new) = repo
        .ensure_target(
            &TargetUpsert::new("newbie")
                .with_display_name("Filled Later")
                .with_avatar_url("https://img.example/b.jpg"),
        )
        .await
        .unwrap();
    assert!(!created_new);
    assert_eq!(str_field(&filled, "display_name"), "Filled Later");
    assert_eq!(
        str_field(&filled, "avatar_url"),
        "https://img.example/b.jpg"
    );

    // xHamster identity aliases and self collections.
    let xh_creator = repo
        .upsert_target(
            &TargetUpsert::new("Creator")
                .with_site("xhamster")
                .with_target_type("creator")
                .with_init_baseline(true),
        )
        .await
        .unwrap();
    assert_eq!(xh_creator.get("baseline_pending"), Some(&Value::Bool(true)));
    let xh_pornstar = repo
        .upsert_target(
            &TargetUpsert::new("creator")
                .with_site("xh")
                .with_target_type("pornstar"),
        )
        .await
        .unwrap();
    assert_eq!(i64_field(&xh_pornstar, "id"), i64_field(&xh_creator, "id"));
    let liked = repo
        .upsert_target(&TargetUpsert::new("ignored").with_target_type("liked"))
        .await
        .unwrap();
    assert_eq!(str_field(&liked, "username"), "_currentUser_");
    let favorites = repo
        .upsert_target(
            &TargetUpsert::new("ignored")
                .with_site("xhamster")
                .with_target_type("favorites"),
        )
        .await
        .unwrap();
    assert_eq!(str_field(&favorites, "username"), "_currentUser_");
    assert_eq!(str_field(&favorites, "site"), "xhamster");

    // Video counts are computed per target and cached by video_meta_version.
    repo.upsert_video(
        "v_base",
        &VideoUpsert::new("v_base")
            .with_site("pornhub")
            .with_uploader("alice")
            .with_target_type("model")
            .with_status("baseline"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "v_dl",
        &VideoUpsert::new("v_dl")
            .with_site("pornhub")
            .with_uploader("alice")
            .with_target_type("model")
            .with_status("downloaded"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "v_up",
        &VideoUpsert::new("v_up")
            .with_site("pornhub")
            .with_uploader("ALICE")
            .with_target_type("model")
            .with_status("uploaded"),
    )
    .await
    .unwrap();
    let target_row = repo.get_target(target_id).await.unwrap().unwrap();
    let listed = repo.list_targets().await.unwrap();
    let listed_target = listed
        .iter()
        .find(|row| i64_field(row, "id") == target_id)
        .unwrap();
    assert!(listed_target.get("today_new_viewkeys").is_none());
    assert_eq!(i64_field(listed_target, "video_total_count"), 3);
    assert_eq!(i64_field(listed_target, "video_saved_count"), 2);
    assert_eq!(i64_field(listed_target, "video_baseline_count"), 1);
    assert_eq!(i64_field(&target_row, "id"), target_id);
    let (total_targets, enabled_targets) = repo.count_targets().await.unwrap();
    assert_eq!(total_targets, listed.len() as i64);
    assert!(enabled_targets >= 2);
    assert!(
        repo.list_targets_filtered(false, Some("xhamster"), false)
            .await
            .unwrap()
            .iter()
            .all(|row| str_field(row, "site") == "xhamster")
    );
    assert!(
        repo.list_enabled_targets()
            .await
            .unwrap()
            .iter()
            .all(|row| row.get("enabled") == Some(&Value::Bool(true)))
    );

    // mark_target_checked accumulates today's count/viewkeys and does not bump
    // video_meta_version (stats/facets caches stay valid).
    let meta_version = db.video_meta_version();
    repo.mark_target_checked(target_id, 2, "error with password=secretvalue", None)
        .await
        .unwrap();
    let checked = repo.get_target(target_id).await.unwrap().unwrap();
    assert!(
        checked
            .get("last_checked_at")
            .and_then(Value::as_str)
            .is_some()
    );
    assert_eq!(i64_field(&checked, "today_new_count"), 2);
    assert_eq!(i64_field(&checked, "last_new_count"), 2);
    assert!(!str_field(&checked, "last_error").contains("secretvalue"));
    repo.mark_target_checked(
        target_id,
        1,
        "",
        Some(&["keyA".to_owned(), "keyB".to_owned()]),
    )
    .await
    .unwrap();
    let checked = repo.get_target(target_id).await.unwrap().unwrap();
    assert_eq!(i64_field(&checked, "today_new_count"), 4);
    let keys: Vec<String> =
        serde_json::from_str(&str_field(&checked, "today_new_viewkeys")).unwrap();
    assert_eq!(keys, vec!["keyA", "keyB"]);
    assert_eq!(db.video_meta_version(), meta_version);
    repo.mark_unchecked_target_baseline_pending(target_id)
        .await
        .unwrap();
    let checked = repo.get_target(target_id).await.unwrap().unwrap();
    assert_eq!(checked.get("baseline_pending"), Some(&Value::Bool(false)));
    repo.mark_unchecked_target_baseline_pending(fresh_id)
        .await
        .unwrap();
    assert_eq!(
        repo.get_target(fresh_id)
            .await
            .unwrap()
            .unwrap()
            .get("baseline_pending"),
        Some(&Value::Bool(true))
    );

    // Rename propagates to both videos and job_items, rolling back atomically.
    let rename_target = repo
        .upsert_target(&TargetUpsert::new("original").with_target_type("model"))
        .await
        .unwrap();
    let rename_id = i64_field(&rename_target, "id");
    repo.upsert_video(
        "rename-video",
        &VideoUpsert::new("rename-video")
            .with_uploader("original")
            .with_target_type("model"),
    )
    .await
    .unwrap();
    let job = repo
        .create_job("manual_urls", "fixture", &Map::new())
        .await
        .unwrap();
    let job_id = i64_field(&job, "id");
    repo.add_job_item(
        job_id,
        &JobItemInput::new("rename-video")
            .with_uploader("original")
            .with_target_type("model"),
    )
    .await
    .unwrap();
    db.execute(
        "CREATE TRIGGER reject_rename BEFORE UPDATE OF uploader ON job_items \
         BEGIN SELECT RAISE(ABORT, 'rename failed'); END",
        (),
    )
    .await
    .unwrap();
    let err = repo
        .update_target(
            rename_id,
            &map_of(json!({"username": "renamed", "target_type": "pornstar"})),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("rename failed"), "err={err}");
    assert_eq!(
        str_field(
            &repo.get_target(rename_id).await.unwrap().unwrap(),
            "username"
        ),
        "original"
    );
    assert_eq!(
        str_field(
            &repo.get_video("rename-video").await.unwrap().unwrap(),
            "uploader"
        ),
        "original"
    );
    db.execute("DROP TRIGGER reject_rename", ()).await.unwrap();
    let renamed = repo
        .update_target(
            rename_id,
            &map_of(json!({"username": "renamed", "target_type": "pornstar"})),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&renamed, "username"), "renamed");
    assert_eq!(str_field(&renamed, "target_type"), "pornstar");
    let video = repo.get_video("rename-video").await.unwrap().unwrap();
    assert_eq!(str_field(&video, "uploader"), "renamed");
    assert_eq!(str_field(&video, "target_type"), "pornstar");
    let (_, items) = repo.get_job_detail(job_id).await.unwrap();
    assert_eq!(str_field(&items[0], "uploader"), "renamed");
    assert_eq!(str_field(&items[0], "target_type"), "pornstar");

    // Duplicate identity update fails with unique constraint.
    repo.upsert_target(&TargetUpsert::new("bob").with_target_type("model"))
        .await
        .unwrap();
    assert!(
        repo.update_target(
            rename_id,
            &map_of(json!({"username": "bob", "target_type": "model"})),
        )
        .await
        .is_err()
    );

    // Profile update invalidates display-name cache; avatar-only does not.
    let version = db.video_meta_version();
    repo.update_target_profile(rename_id, "https://img.example/a.jpg", "")
        .await
        .unwrap();
    assert_eq!(db.video_meta_version(), version);
    repo.update_target_profile(rename_id, "", "Renamed Display")
        .await
        .unwrap();
    assert!(db.video_meta_version() > version);
    repo.update_target_avatar(rename_id, "https://img.example/b.jpg")
        .await
        .unwrap();
    assert_eq!(
        str_field(
            &repo.get_target(rename_id).await.unwrap().unwrap(),
            "avatar_url"
        ),
        "https://img.example/b.jpg"
    );
    repo.update_target_avatar_by_username(
        "renamed",
        "pornstar",
        "https://img.example/c.jpg",
        "pornhub",
    )
    .await
    .unwrap();
    assert_eq!(
        str_field(
            &repo.get_target(rename_id).await.unwrap().unwrap(),
            "avatar_url"
        ),
        "https://img.example/c.jpg"
    );

    // Download gap reconciliation sets and clears the column.
    let gap_job = repo
        .create_job("manual_target", "gap", &Map::new())
        .await
        .unwrap();
    let gap_job_id = i64_field(&gap_job, "id");
    repo.add_job_item(
        gap_job_id,
        &JobItemInput::new("gap-key").with_status("failed"),
    )
    .await
    .unwrap();
    let mut target_by_key = HashMap::new();
    target_by_key.insert("gap-key".to_owned(), rename_id);
    let empty_set = HashSet::new();
    let gap_version = db.video_meta_version();
    repo.reconcile_download_gaps(gap_job_id, &target_by_key, &empty_set, true, None)
        .await
        .unwrap();
    assert_eq!(
        i64_field(
            &repo.get_target(rename_id).await.unwrap().unwrap(),
            "download_gap"
        ),
        1
    );
    assert_eq!(
        db.video_meta_version(),
        gap_version,
        "download gap writes must not invalidate video caches"
    );
    repo.set_target_download_gap(rename_id, 5).await.unwrap();
    assert_eq!(
        i64_field(
            &repo.get_target(rename_id).await.unwrap().unwrap(),
            "download_gap"
        ),
        5
    );
    assert_eq!(db.video_meta_version(), gap_version);
    repo.upsert_video(
        "gap-key",
        &VideoUpsert::new("gap-key")
            .with_site("pornhub")
            .with_uploader("renamed"),
    )
    .await
    .unwrap();
    let gap_video_version = db.video_meta_version();
    assert!(gap_video_version > gap_version);
    let mut previously = HashSet::new();
    previously.insert(rename_id);
    repo.reconcile_download_gaps(gap_job_id, &target_by_key, &previously, true, None)
        .await
        .unwrap();
    assert_eq!(
        i64_field(
            &repo.get_target(rename_id).await.unwrap().unwrap(),
            "download_gap"
        ),
        0
    );
    assert_eq!(db.video_meta_version(), gap_video_version);

    assert!(repo.delete_target(rename_id).await.unwrap());
    assert!(!repo.delete_target(rename_id).await.unwrap());
    assert!(!repo.delete_target(999999).await.unwrap());
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn videos_repository_query_filters_facets_stats_and_upsert_guards() {
    let (db, repo, dir) = open_repo("videos").await;
    repo.upsert_target(
        &TargetUpsert::new("alice")
            .with_target_type("model")
            .with_display_name("Alice Official"),
    )
    .await
    .unwrap();
    repo.upsert_target(
        &TargetUpsert::new("xhalice")
            .with_site("xhamster")
            .with_target_type("creator")
            .with_display_name("Only xHamster"),
    )
    .await
    .unwrap();

    repo.upsert_video(
        "ph_a1",
        &VideoUpsert::new("ph_a1")
            .with_site("pornhub")
            .with_title("First Video")
            .with_uploader("Alice")
            .with_target_type("model")
            .with_quality("1080p")
            .with_status("uploaded")
            .with_local_path("/tmp/a1.mp4")
            .with_published_at("2026-12-01")
            .with_downloaded_at(Some("2026-12-02T00:00:00+00:00".to_owned()))
            .with_uploaded_at(Some("2026-12-03T00:00:00+00:00".to_owned())),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "ph_a2",
        &VideoUpsert::new("ph_a2")
            .with_site("pornhub")
            .with_title("Second Video")
            .with_uploader("alice")
            .with_target_type("model")
            .with_quality("720p")
            .with_status("baseline")
            .with_published_at("2026-12-05")
            .with_video_page_url("https://www.pornhub.com/view_video.php?viewkey=ph_a2"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "ph_b1",
        &VideoUpsert::new("ph_b1")
            .with_site("pornhub")
            .with_title("Special Keyword")
            .with_uploader("bob")
            .with_target_type("model")
            .with_quality("720p")
            .with_status("downloaded")
            .with_published_at("2026-12-04")
            .with_downloaded_at(Some("2026-12-06T00:00:00+00:00".to_owned())),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "xh_1",
        &VideoUpsert::new("xh_1")
            .with_site("xhamster")
            .with_title("XH Video")
            .with_uploader("xhalice")
            .with_target_type("creator")
            .with_quality("1080p")
            .with_status("baseline")
            .with_published_at("2026-12-03"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "ph_liked",
        &VideoUpsert::new("ph_liked")
            .with_site("pornhub")
            .with_title("Liked One")
            .with_uploader("My_Liked")
            .with_target_type("liked")
            .with_status("uploaded"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "xh_fav1",
        &VideoUpsert::new("xh_fav1")
            .with_site("xhamster")
            .with_title("Fav One")
            .with_uploader("My_Favorites")
            .with_target_type("favorites")
            .with_status("downloaded"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "xh_fav2",
        &VideoUpsert::new("xh_fav2")
            .with_site("xhamster")
            .with_title("Fav Two")
            .with_uploader("carol")
            .with_target_type("favorites")
            .with_status("baseline"),
    )
    .await
    .unwrap();

    let empty = VideoQuery {
        search: "missing-search-result".to_owned(),
        ..VideoQuery::default()
    };
    assert!(repo.query_videos(&empty).await.unwrap().0.is_empty());
    let named = VideoQuery {
        uploader: "alice".to_owned(),
        site: "pornhub".to_owned(),
        ..VideoQuery::default()
    };
    let (rows, _) = repo.query_videos(&named).await.unwrap();
    assert!(!rows.is_empty());
    assert!(
        rows.iter()
            .all(|row| row["uploader_display_name"] == "Alice Official")
    );

    // Basic filters, site scoping, display-name mapping, and sort order.
    let query = VideoQuery {
        site: "pornhub".to_owned(),
        uploader: "alice".to_owned(),
        sort_by: "published".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&query).await.unwrap();
    assert_eq!(total, 2);
    assert_eq!(
        items
            .iter()
            .map(|row| str_field(row, "viewkey"))
            .collect::<Vec<_>>(),
        vec!["ph_a2", "ph_a1"]
    );
    assert!(
        items
            .iter()
            .all(|row| str_field(row, "uploader_display_name") == "Alice Official")
    );
    assert!(items.iter().all(|row| str_field(row, "site") == "pornhub"));

    let by_status = VideoQuery {
        site: "pornhub".to_owned(),
        uploader: "alice".to_owned(),
        status: "uploaded".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&by_status).await.unwrap();
    assert_eq!(total, 1);
    assert_eq!(str_field(&items[0], "viewkey"), "ph_a1");

    let by_quality = VideoQuery {
        quality: "720p".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&by_quality).await.unwrap();
    assert_eq!(total, 2);
    let keys: HashSet<String> = items.iter().map(|row| str_field(row, "viewkey")).collect();
    assert_eq!(
        keys,
        HashSet::from(["ph_a2".to_owned(), "ph_b1".to_owned()])
    );

    // Search by target display name is site scoped.
    let display_search = VideoQuery {
        site: "pornhub".to_owned(),
        search: "Alice Official".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&display_search).await.unwrap();
    assert_eq!(total, 2);
    assert!(
        items
            .iter()
            .all(|row| str_field(row, "viewkey").starts_with("ph_a"))
    );
    let cross_site_search = VideoQuery {
        site: "xhamster".to_owned(),
        search: "Alice Official".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&cross_site_search).await.unwrap();
    assert_eq!(total, 0);
    assert!(items.is_empty());
    let xh_search = VideoQuery {
        site: "xhamster".to_owned(),
        search: "Only xHamster".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&xh_search).await.unwrap();
    assert_eq!(total, 1);
    assert_eq!(str_field(&items[0], "viewkey"), "xh_1");

    let text_search = VideoQuery {
        search: "Keyword".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&text_search).await.unwrap();
    assert_eq!(total, 1);
    assert_eq!(str_field(&items[0], "viewkey"), "ph_b1");
    let key_search = VideoQuery {
        search: "ph_a1".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&key_search).await.unwrap();
    assert_eq!(total, 1);
    assert_eq!(str_field(&items[0], "viewkey"), "ph_a1");

    // Pseudo-uploaders: My_Liked / My_Favorites.
    let liked = VideoQuery {
        site: "pornhub".to_owned(),
        uploader: "My_Liked".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&liked).await.unwrap();
    assert_eq!(total, 1);
    assert_eq!(
        str_field(&items[0], "uploader_display_name"),
        "Liked Videos"
    );
    let liked_xh = VideoQuery {
        site: "xhamster".to_owned(),
        uploader: "My_Liked".to_owned(),
        ..VideoQuery::default()
    };
    assert_eq!(repo.query_videos(&liked_xh).await.unwrap().1, 0);
    let favorites = VideoQuery {
        site: "xhamster".to_owned(),
        uploader: "My_Favorites".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&favorites).await.unwrap();
    assert_eq!(total, 2);
    let keys: HashSet<String> = items.iter().map(|row| str_field(row, "viewkey")).collect();
    assert_eq!(
        keys,
        HashSet::from(["xh_fav1".to_owned(), "xh_fav2".to_owned()])
    );
    assert!(
        items
            .iter()
            .any(|row| str_field(row, "uploader_display_name") == "xHamster Favorites")
    );
    let favorites_ph = VideoQuery {
        site: "pornhub".to_owned(),
        uploader: "My_Favorites".to_owned(),
        ..VideoQuery::default()
    };
    assert_eq!(repo.query_videos(&favorites_ph).await.unwrap().1, 0);

    // Time range filters (published_7d/30d and activity_7d).
    let today = chrono::Local::now().date_naive();
    let recent_date = today.format("%Y-%m-%d").to_string();
    let old_date = (today - chrono::Duration::days(40))
        .format("%Y-%m-%d")
        .to_string();
    repo.upsert_video(
        "time_recent",
        &VideoUpsert::new("time_recent")
            .with_site("pornhub")
            .with_uploader("timeuser")
            .with_status("uploaded")
            .with_published_at(recent_date.clone())
            .with_downloaded_at(Some(utc_now_iso())),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "time_old",
        &VideoUpsert::new("time_old")
            .with_site("pornhub")
            .with_uploader("timeuser")
            .with_status("downloaded")
            .with_published_at(old_date.clone())
            .with_downloaded_at(Some(format!("{old_date}T00:00:00+00:00"))),
    )
    .await
    .unwrap();
    let published_7d = VideoQuery {
        uploader: "timeuser".to_owned(),
        time_range: "published_7d".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&published_7d).await.unwrap();
    assert_eq!(total, 1);
    assert_eq!(str_field(&items[0], "viewkey"), "time_recent");
    let published_30d = VideoQuery {
        uploader: "timeuser".to_owned(),
        time_range: "published_30d".to_owned(),
        ..VideoQuery::default()
    };
    assert_eq!(repo.query_videos(&published_30d).await.unwrap().1, 1);
    let activity_7d = VideoQuery {
        uploader: "timeuser".to_owned(),
        time_range: "activity_7d".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&activity_7d).await.unwrap();
    assert_eq!(total, 1);
    assert_eq!(str_field(&items[0], "viewkey"), "time_recent");

    // Pagination: total inference, known_total, and clamping.
    let paged = VideoQuery {
        uploader: "alice".to_owned(),
        site: "pornhub".to_owned(),
        page: 2,
        page_size: 1,
        sort_by: "published".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&paged).await.unwrap();
    assert_eq!(total, 2);
    assert_eq!(items.len(), 1);
    assert_eq!(str_field(&items[0], "viewkey"), "ph_a1");
    let out_of_range = VideoQuery {
        uploader: "alice".to_owned(),
        site: "pornhub".to_owned(),
        page: 5,
        page_size: 10,
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&out_of_range).await.unwrap();
    assert!(items.is_empty());
    assert_eq!(total, 2);
    let clamped = VideoQuery {
        uploader: "alice".to_owned(),
        site: "pornhub".to_owned(),
        page: 99,
        page_size: 1,
        clamp_page: true,
        sort_by: "published".to_owned(),
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&clamped).await.unwrap();
    assert_eq!(total, 2);
    assert_eq!(str_field(&items[0], "viewkey"), "ph_a1");
    let known = VideoQuery {
        uploader: "alice".to_owned(),
        site: "pornhub".to_owned(),
        known_total: Some(2),
        page_size: 1,
        ..VideoQuery::default()
    };
    let (items, total) = repo.query_videos(&known).await.unwrap();
    assert_eq!(total, 2);
    assert_eq!(items.len(), 1);

    // Facets: labels, ordering, includes liked pseudo uploader.
    let facets = repo.get_video_filter_facets("").await.unwrap();
    assert_eq!(facets["sites"], json!(["pornhub", "xhamster"]));
    let uploaders: Vec<String> = facets["uploaders"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    assert!(uploaders.iter().any(|u| u == "Alice"));
    assert!(uploaders.iter().any(|u| u == "My_Liked"));
    assert!(uploaders.iter().any(|u| u == "My_Favorites"));
    assert_eq!(facets["uploader_labels"]["Alice"], json!("Alice Official"));
    assert_eq!(facets["uploader_labels"]["My_Liked"], json!("Liked Videos"));
    assert_eq!(
        facets["uploader_labels"]["My_Favorites"],
        json!("xHamster Favorites")
    );
    assert_eq!(facets["qualities"], json!(["1080p", "720p"]));
    let ph_facets = repo.get_video_filter_facets("pornhub").await.unwrap();
    assert!(
        ph_facets["uploaders"]
            .as_array()
            .unwrap()
            .iter()
            .all(|u| u != "xhalice")
    );

    // Stats cache hit/population and invalidation on writes.
    let (stats, cached) = repo
        .get_video_stats_with_cache_info("pornhub")
        .await
        .unwrap();
    assert!(!cached || cached);
    let (_, cached_again) = repo
        .get_video_stats_with_cache_info("pornhub")
        .await
        .unwrap();
    assert!(cached_again);
    let total_before = i64_field(&stats, "total");
    assert!(total_before >= 6);
    assert!(i64_field(&stats, "uploaded") >= 1);
    assert!(i64_field(&stats, "downloaded") >= 1);
    assert!(i64_field(&stats, "baseline") >= 1);
    let version_before = db.video_meta_version();
    repo.upsert_video(
        "new_480",
        &VideoUpsert::new("new_480")
            .with_site("pornhub")
            .with_uploader("bob")
            .with_quality("480p")
            .with_status("uploaded"),
    )
    .await
    .unwrap();
    assert!(db.video_meta_version() > version_before);
    let (stats_after, cached_after) = repo
        .get_video_stats_with_cache_info("pornhub")
        .await
        .unwrap();
    assert!(!cached_after);
    assert_eq!(i64_field(&stats_after, "total"), total_before + 1);
    let facets_after = repo.get_video_filter_facets("").await.unwrap();
    assert!(
        facets_after["qualities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|q| q == "480p")
    );

    // Display-name update invalidates facets/query cache.
    let target = repo
        .upsert_target(
            &TargetUpsert::new("bob")
                .with_target_type("model")
                // Automatic default name (equal to the username): scans may
                // replace it, unlike a user-defined alias.
                .with_display_name("bob"),
        )
        .await
        .unwrap();
    let bob_id = i64_field(&target, "id");
    let query_bob = VideoQuery {
        uploader: "bob".to_owned(),
        ..VideoQuery::default()
    };
    let (items, _) = repo.query_videos(&query_bob).await.unwrap();
    assert!(
        items
            .iter()
            .all(|row| str_field(row, "uploader_display_name") == "bob")
    );
    repo.update_target_profile(bob_id, "", "Bob New")
        .await
        .unwrap();
    let (items, _) = repo.query_videos(&query_bob).await.unwrap();
    assert!(
        items
            .iter()
            .all(|row| str_field(row, "uploader_display_name") == "Bob New")
    );

    // Upsert guard: baseline scan never downgrades uploaded or clears local path.
    repo.upsert_video(
        "guard",
        &VideoUpsert::new("guard")
            .with_site("pornhub")
            .with_title("Guard Title")
            .with_uploader("bob")
            .with_quality("1080p")
            .with_status("uploaded")
            .with_local_path("/kept.mp4"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "guard",
        &VideoUpsert::new("guard")
            .with_site("pornhub")
            .with_title("Guard Renamed")
            .with_uploader("bob")
            .with_quality("720p")
            .with_status("baseline"),
    )
    .await
    .unwrap();
    let guard = repo.get_video("guard").await.unwrap().unwrap();
    assert_eq!(str_field(&guard, "status"), "uploaded");
    assert_eq!(str_field(&guard, "local_path"), "/kept.mp4");
    assert_eq!(str_field(&guard, "title"), "Guard Renamed");
    assert_eq!(str_field(&guard, "quality"), "720p");
    repo.upsert_video(
        "guard",
        &VideoUpsert::new("guard")
            .with_site("pornhub")
            .with_status("uploaded"),
    )
    .await
    .unwrap();
    assert_eq!(
        str_field(
            &repo.get_video("guard").await.unwrap().unwrap(),
            "local_path"
        ),
        ""
    );

    // Cross-site conflict keeps the first site's record.
    repo.upsert_video(
        "conflict",
        &VideoUpsert::new("conflict")
            .with_site("pornhub")
            .with_title("PH wins")
            .with_uploader("alice"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "conflict",
        &VideoUpsert::new("conflict")
            .with_site("xhamster")
            .with_title("XH loses")
            .with_uploader("xhalice"),
    )
    .await
    .unwrap();
    let conflict = repo.get_video("conflict").await.unwrap().unwrap();
    assert_eq!(str_field(&conflict, "site"), "pornhub");
    assert_eq!(str_field(&conflict, "title"), "PH wins");

    // mark_video_uploaded clears local path and records remote metadata.
    repo.upsert_video(
        "upload_me",
        &VideoUpsert::new("upload_me")
            .with_site("pornhub")
            .with_status("downloaded")
            .with_local_path("/tmp/upload.mp4")
            .with_file_size(100),
    )
    .await
    .unwrap();
    repo.mark_video_uploaded("upload_me", "/remote/upload.mp4")
        .await
        .unwrap();
    let uploaded = repo.get_video("upload_me").await.unwrap().unwrap();
    assert_eq!(str_field(&uploaded, "status"), "uploaded");
    assert_eq!(str_field(&uploaded, "local_path"), "");
    assert_eq!(str_field(&uploaded, "remote_path"), "/remote/upload.mp4");
    assert!(
        uploaded
            .get("uploaded_at")
            .and_then(Value::as_str)
            .is_some()
    );

    let meta = repo.get_video("ph_a2").await.unwrap().unwrap();
    assert_eq!(str_field(&meta, "quality"), "720p");
    let updated = repo
        .update_video_metadata(
            "ph_a2",
            &VideoMetadataUpdate {
                quality: "2160p".to_owned(),
                file_size: 9000,
                published_at: "2026-12-10".to_owned(),
                duration_seconds: 123,
            },
        )
        .await
        .unwrap();
    assert!(updated);
    let meta = repo.get_video("ph_a2").await.unwrap().unwrap();
    assert_eq!(str_field(&meta, "quality"), "2160p");
    assert_eq!(i64_field(&meta, "file_size"), 9000);
    assert_eq!(str_field(&meta, "published_at"), "2026-12-10");
    assert_eq!(i64_field(&meta, "duration_seconds"), 123);
    assert!(
        !repo
            .update_video_metadata("ph_a2", &VideoMetadataUpdate::default())
            .await
            .unwrap()
    );

    // mark_video_text unavailable flag and mark_video_downloaded shorthand.
    repo.mark_video_metadata_unavailable("ph_a2").await.unwrap();
    assert_eq!(
        i64_field(
            &repo.get_video("ph_a2").await.unwrap().unwrap(),
            "metadata_unavailable"
        ),
        1
    );
    repo.mark_video_downloaded(
        "xh_1",
        &VideoUpsert::new("xh_1")
            .with_site("xhamster")
            .with_local_path("/tmp/xh.mp4")
            .with_file_size(444)
            .with_quality("1080p"),
    )
    .await
    .unwrap();
    let downloaded = repo.get_video("xh_1").await.unwrap().unwrap();
    assert_eq!(str_field(&downloaded, "status"), "downloaded");
    assert_eq!(str_field(&downloaded, "local_path"), "/tmp/xh.mp4");
    assert_eq!(i64_field(&downloaded, "file_size"), 444);
    assert!(
        downloaded
            .get("downloaded_at")
            .and_then(Value::as_str)
            .is_some()
    );

    // Batch upsert trims viewkeys and skips empty ones.
    let batch = vec![
        VideoUpsert::new(" batch1 ").with_site("pornhub"),
        VideoUpsert::new("").with_site("pornhub"),
        VideoUpsert::new("batch2").with_site("pornhub"),
    ];
    assert_eq!(repo.upsert_videos_batch(&batch).await.unwrap(), 2);
    assert!(repo.get_video("batch1").await.unwrap().is_some());
    assert!(repo.get_video("batch2").await.unwrap().is_some());
    let json_batch = vec![
        json!({"viewkey": "json1", "site": "pornhub", "uploader": "alice", "quality": "720p"}),
    ];
    assert_eq!(repo.upsert_videos_batch_json(&json_batch).await.unwrap(), 1);
    assert!(repo.get_video("json1").await.unwrap().is_some());
    assert_eq!(
        repo.upsert_baseline_videos(&[VideoUpsert::new("base_batch")])
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        str_field(
            &repo.get_video("base_batch").await.unwrap().unwrap(),
            "status"
        ),
        "baseline"
    );
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn videos_baseline_candidates_metadata_batch_upload_cleanup_and_pending() {
    let (db, repo, dir) = open_repo("video-maint").await;

    // Baseline metadata candidates follow BASELINE_METADATA_FILTER + site/match.
    repo.upsert_video(
        "b1",
        &VideoUpsert::new("b1")
            .with_site("pornhub")
            .with_uploader("alice")
            .with_video_page_url("https://www.pornhub.com/view_video.php?viewkey=b1")
            .with_status("baseline"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "b2",
        &VideoUpsert::new("b2")
            .with_site("pornhub")
            .with_quality("1080p")
            .with_video_page_url("https://www.pornhub.com/view_video.php?viewkey=b2")
            .with_status("baseline"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "b3",
        &VideoUpsert::new("b3")
            .with_site("xhamster")
            .with_video_page_url("https://xhamster.com/videos/b3")
            .with_status("baseline"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "b4",
        &VideoUpsert::new("b4")
            .with_site("xhamster")
            .with_quality("720p")
            .with_file_size(100)
            .with_video_page_url("https://xhamster.com/videos/b4")
            .with_status("baseline"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "b5",
        &VideoUpsert::new("b5")
            .with_site("pornhub")
            .with_status("baseline"),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE videos SET created_at='2026-01-01' WHERE viewkey='b1'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE videos SET created_at='2026-01-02' WHERE viewkey='b3'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE videos SET created_at='2026-01-03' WHERE viewkey='b2'",
        (),
    )
    .await
    .unwrap();
    db.execute("UPDATE videos SET video_page_url='' WHERE viewkey='b5'", ())
        .await
        .unwrap();
    assert_eq!(
        repo.count_baseline_metadata_candidates("", None)
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        repo.count_baseline_metadata_candidates("pornhub", None)
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        repo.count_baseline_metadata_candidates("xh", None)
            .await
            .unwrap(),
        1
    );
    let candidates = repo
        .list_baseline_metadata_candidates(&BaselineCandidateQuery::default())
        .await
        .unwrap();
    assert_eq!(
        candidates
            .iter()
            .map(|row| str_field(row, "viewkey"))
            .collect::<Vec<_>>(),
        vec!["b1", "b3", "b2"]
    );
    let limited = repo
        .list_baseline_metadata_candidates(&BaselineCandidateQuery {
            limit: 1,
            ..BaselineCandidateQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(limited.len(), 1);
    assert_eq!(str_field(&limited[0], "viewkey"), "b1");
    let after = repo
        .list_baseline_metadata_candidates(&BaselineCandidateQuery {
            after: Some(("2026-01-01".to_owned(), "b1".to_owned())),
            ..BaselineCandidateQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(after.len(), 2);
    assert_eq!(str_field(&after[0], "viewkey"), "b3");
    let site_only = repo
        .list_baseline_metadata_candidates(&BaselineCandidateQuery {
            site_only: true,
            ..BaselineCandidateQuery::default()
        })
        .await
        .unwrap();
    let sites: HashSet<String> = site_only.iter().map(|row| str_field(row, "site")).collect();
    assert_eq!(
        sites,
        HashSet::from(["pornhub".to_owned(), "xhamster".to_owned()])
    );
    let job = repo
        .create_job("enrich_metadata", " enrich", &Map::new())
        .await
        .unwrap();
    let job_id = i64_field(&job, "id");
    let item_b1 = repo
        .add_job_item(job_id, &JobItemInput::new("b1").with_status("skipped"))
        .await
        .unwrap();
    let _ = item_b1;
    assert_eq!(
        repo.count_baseline_metadata_candidates("", Some(job_id))
            .await
            .unwrap(),
        2
    );
    let resumed = repo
        .list_baseline_metadata_candidates(&BaselineCandidateQuery {
            resume_job_id: Some(job_id),
            ..BaselineCandidateQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(resumed.len(), 2);
    assert_eq!(str_field(&resumed[0], "viewkey"), "b3");
    let item_b3 = repo
        .add_job_item(job_id, &JobItemInput::new("b3").with_status("pending"))
        .await
        .unwrap();
    let existing = repo
        .list_baseline_metadata_candidates(&BaselineCandidateQuery {
            resume_job_id: Some(job_id),
            existing_only: Some(true),
            ..BaselineCandidateQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(existing.len(), 1);
    assert_eq!(
        i64_field(&existing[0], "item_id"),
        i64_field(&item_b3, "id")
    );
    let missing = repo
        .list_baseline_metadata_candidates(&BaselineCandidateQuery {
            resume_job_id: Some(job_id),
            existing_only: Some(false),
            ..BaselineCandidateQuery::default()
        })
        .await
        .unwrap();
    assert_eq!(missing.len(), 1);
    assert_eq!(str_field(&missing[0], "viewkey"), "b2");

    // apply_baseline_metadata_batch updates only baseline videos + item states.
    repo.upsert_video(
        "ab1",
        &VideoUpsert::new("ab1")
            .with_site("pornhub")
            .with_video_page_url("https://www.pornhub.com/view_video.php?viewkey=ab1")
            .with_status("baseline"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "ab2",
        &VideoUpsert::new("ab2")
            .with_site("xhamster")
            .with_video_page_url("https://xhamster.com/videos/ab2")
            .with_status("baseline"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "ab3",
        &VideoUpsert::new("ab3")
            .with_site("pornhub")
            .with_status("downloaded")
            .with_video_page_url("https://www.pornhub.com/view_video.php?viewkey=ab3"),
    )
    .await
    .unwrap();
    let enrich_job = repo
        .create_job("enrich_metadata", "enrich", &Map::new())
        .await
        .unwrap();
    let enrich_id = i64_field(&enrich_job, "id");
    let item1 = repo
        .add_job_item(enrich_id, &JobItemInput::new("ab1").with_status("pending"))
        .await
        .unwrap();
    let item2 = repo
        .add_job_item(enrich_id, &JobItemInput::new("ab2").with_status("pending"))
        .await
        .unwrap();
    let item3 = repo
        .add_job_item(enrich_id, &JobItemInput::new("ab3").with_status("pending"))
        .await
        .unwrap();
    let version = db.video_meta_version();
    repo.apply_baseline_metadata_batch(&[
        BaselineMetadataUpdate {
            item_id: i64_field(&item1, "id"),
            viewkey: "ab1".to_owned(),
            status: "done".to_owned(),
            quality: Some("1080p".to_owned()),
            file_size: Some(555),
            published_at: Some("2026-02-02".to_owned()),
            duration_seconds: Some(77),
            mark_unavailable: false,
            error_message: "error password=hidden".to_owned(),
        },
        BaselineMetadataUpdate {
            item_id: i64_field(&item2, "id"),
            viewkey: "ab2".to_owned(),
            status: "skipped".to_owned(),
            quality: None,
            file_size: None,
            published_at: None,
            duration_seconds: None,
            mark_unavailable: true,
            error_message: "视频下架 password=hidden2".to_owned(),
        },
        BaselineMetadataUpdate {
            item_id: i64_field(&item3, "id"),
            viewkey: "ab3".to_owned(),
            status: "done".to_owned(),
            quality: Some("2160p".to_owned()),
            file_size: Some(999),
            published_at: None,
            duration_seconds: None,
            mark_unavailable: false,
            error_message: String::new(),
        },
    ])
    .await
    .unwrap();
    assert!(db.video_meta_version() > version);
    let ab1 = repo.get_video("ab1").await.unwrap().unwrap();
    assert_eq!(str_field(&ab1, "quality"), "1080p");
    assert_eq!(i64_field(&ab1, "file_size"), 555);
    assert_eq!(str_field(&ab1, "published_at"), "2026-02-02");
    assert_eq!(i64_field(&ab1, "duration_seconds"), 77);
    assert_eq!(i64_field(&ab1, "metadata_unavailable"), 0);
    assert_eq!(str_field(&ab1, "status"), "baseline");
    let ab2 = repo.get_video("ab2").await.unwrap().unwrap();
    assert_eq!(i64_field(&ab2, "metadata_unavailable"), 1);
    let ab3 = repo.get_video("ab3").await.unwrap().unwrap();
    assert_eq!(str_field(&ab3, "quality"), "", "non-baseline row untouched");
    let done_item = repo
        .get_job_item(i64_field(&item1, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&done_item, "status"), "done");
    assert_eq!(str_field(&done_item, "quality"), "1080p");
    assert_eq!(i64_field(&done_item, "bytes_total"), 555);
    assert!(!str_field(&done_item, "error_message").contains("hidden"));
    assert!(i64_field(&done_item, "revision") > 0);
    let skipped_item = repo
        .get_job_item(i64_field(&item2, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&skipped_item, "status"), "skipped");
    assert!(!str_field(&skipped_item, "error_message").contains("hidden2"));

    // record_verified_upload updates both ledgers atomically.
    repo.upsert_video(
        "rv1",
        &VideoUpsert::new("rv1")
            .with_site("pornhub")
            .with_status("downloaded")
            .with_local_path("/tmp/rv1.mp4"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "rv2",
        &VideoUpsert::new("rv2")
            .with_site("pornhub")
            .with_status("downloaded")
            .with_local_path("/tmp/rv2.mp4"),
    )
    .await
    .unwrap();
    let upload_job = repo
        .create_job("manual_urls", "upload", &Map::new())
        .await
        .unwrap();
    let upload_job_id = i64_field(&upload_job, "id");
    let uploading = repo
        .add_job_item(
            upload_job_id,
            &JobItemInput::new("rv1").with_status("uploading"),
        )
        .await
        .unwrap();
    let pending_upload = repo
        .add_job_item(
            upload_job_id,
            &JobItemInput::new("rv2").with_status("pending"),
        )
        .await
        .unwrap();
    assert!(
        repo.record_verified_upload(
            "rv1",
            "/tmp/rv1.mp4",
            "/remote/rv1.mp4",
            Some(i64_field(&uploading, "id")),
        )
        .await
        .unwrap()
    );
    let rv1 = repo.get_video("rv1").await.unwrap().unwrap();
    assert_eq!(str_field(&rv1, "status"), "uploaded");
    assert_eq!(str_field(&rv1, "remote_path"), "/remote/rv1.mp4");
    assert_eq!(i64_field(&rv1, "upload_requested"), 0);
    let upload_item = repo
        .get_job_item(i64_field(&uploading, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&upload_item, "status"), "done");
    assert_eq!(str_field(&upload_item, "local_path"), "/tmp/rv1.mp4");
    assert_eq!(i64_field(&upload_item, "upload_requested"), 0);
    let err = repo
        .record_verified_upload(
            "rv2",
            "/tmp/rv2.mp4",
            "/remote/rv2.mp4",
            Some(i64_field(&pending_upload, "id")),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("上传条目状态已变更"), "err={err}");
    let rv2 = repo.get_video("rv2").await.unwrap().unwrap();
    assert_eq!(str_field(&rv2, "status"), "downloaded");
    assert_eq!(str_field(&rv2, "remote_path"), "");
    repo.clear_uploaded_local_path("rv1", "/tmp/rv1.mp4")
        .await
        .unwrap();
    assert_eq!(
        str_field(&repo.get_video("rv1").await.unwrap().unwrap(), "local_path"),
        ""
    );

    // Upload viewkey helpers.
    let known = repo
        .get_known_viewkeys(
            Some(&["rv1".to_owned(), "rv2".to_owned(), "missing".to_owned()]),
            false,
        )
        .await
        .unwrap();
    assert_eq!(known, HashSet::from(["rv1".to_owned(), "rv2".to_owned()]));
    let uploaded_exists = repo
        .get_known_viewkeys(Some(&["rv1".to_owned()]), true)
        .await
        .unwrap();
    assert_eq!(uploaded_exists, HashSet::from(["rv1".to_owned()]));
    assert!(repo.get_uploaded_viewkeys().await.unwrap().contains("rv1"));
    assert!(repo.get_completed_viewkeys().await.unwrap().contains("rv2"));
    let by_keys = repo
        .get_videos_by_viewkeys(vec!["rv2", " rv1 ", "rv2", ""])
        .await
        .unwrap();
    assert_eq!(by_keys.len(), 2);
    let all_known = repo.get_known_viewkeys(None, false).await.unwrap();
    assert!(all_known.contains("b1"));

    // Pending upload queue + cursor pagination + clear.
    for (key, downloaded_at) in [
        ("p1", "2026-03-01T00:00:00+00:00"),
        ("p2", "2026-03-02T00:00:00+00:00"),
    ] {
        repo.upsert_video(
            key,
            &VideoUpsert::new(key)
                .with_site("pornhub")
                .with_status("downloaded")
                .with_local_path(format!("/tmp/{key}.mp4"))
                .with_upload_requested(Some(true))
                .with_downloaded_at(Some(downloaded_at.to_owned())),
        )
        .await
        .unwrap();
    }
    repo.upsert_video(
        "p3",
        &VideoUpsert::new("p3")
            .with_site("pornhub")
            .with_status("downloaded")
            .with_local_path("/tmp/p3.mp4")
            .with_upload_requested(Some(false)),
    )
    .await
    .unwrap();
    let pending = repo.list_pending_upload_videos(100, None).await.unwrap();
    let pending_keys: Vec<String> = pending
        .iter()
        .map(|row| str_field(row, "viewkey"))
        .collect();
    assert!(pending_keys.contains(&"p1".to_owned()));
    assert!(pending_keys.contains(&"p2".to_owned()));
    assert!(!pending_keys.contains(&"p3".to_owned()));
    let first_page = repo.list_pending_upload_videos(1, None).await.unwrap();
    assert_eq!(first_page.len(), 1);
    let first_key = str_field(&first_page[0], "viewkey");
    let queued_at = str_field(&first_page[0], "queued_at");
    let next_page = repo
        .list_pending_upload_videos(10, Some((&queued_at, &first_key)))
        .await
        .unwrap();
    assert!(
        next_page
            .iter()
            .all(|row| str_field(row, "viewkey") != first_key)
    );
    assert_eq!(
        repo.clear_missing_pending_uploads(&["p1".to_owned(), "p1".to_owned(), " p2 ".to_owned(),])
            .await
            .unwrap(),
        2
    );
    let p1 = repo.get_video("p1").await.unwrap().unwrap();
    assert_eq!(i64_field(&p1, "upload_requested"), 0);
    assert_eq!(str_field(&p1, "local_path"), "");
    assert!(
        repo.list_pending_upload_videos(100, None)
            .await
            .unwrap()
            .is_empty()
    );

    // video_cleanup_blocked checks active job items and optional ledger rows.
    for key in ["del1", "del2", "del3"] {
        repo.upsert_video(
            key,
            &VideoUpsert::new(key)
                .with_site("pornhub")
                .with_status("downloaded")
                .with_local_path(format!("/tmp/{key}.mp4")),
        )
        .await
        .unwrap();
    }
    let running_job = repo
        .create_job("manual_target", "running", &Map::new())
        .await
        .unwrap();
    let running_id = i64_field(&running_job, "id");
    db.execute("UPDATE jobs SET status='running' WHERE id=?", (running_id,))
        .await
        .unwrap();
    repo.add_job_item(
        running_id,
        &JobItemInput::new("del2").with_status("downloading"),
    )
    .await
    .unwrap();
    let queued_job = repo
        .create_job("manual_target", "queued", &Map::new())
        .await
        .unwrap();
    repo.add_job_item(
        i64_field(&queued_job, "id"),
        &JobItemInput::new("del1").with_status("pending"),
    )
    .await
    .unwrap();
    let keys = vec!["del1".to_owned(), "del2".to_owned(), "del3".to_owned()];
    let blocked = repo.video_cleanup_blocked(&keys, true).await.unwrap();
    assert_eq!(
        blocked,
        HashSet::from(["del1".to_owned(), "del2".to_owned(), "del3".to_owned(),])
    );
    let blocked_sql_only = repo.video_cleanup_blocked(&keys, false).await.unwrap();
    assert_eq!(blocked_sql_only, HashSet::from(["del2".to_owned()]));
    let deleted = repo
        .delete_videos(&["del3", "del1", "missing", "del3"])
        .await
        .unwrap();
    assert_eq!(deleted, vec!["del3".to_owned(), "del1".to_owned()]);
    assert!(repo.get_video("del1").await.unwrap().is_none());
    assert!(repo.get_video("del2").await.unwrap().is_some());
    assert!(repo.delete_video("del2").await.unwrap());
    assert!(!repo.delete_video("missing").await.unwrap());

    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn jobs_repository_lifecycle_detail_pagination_and_delete() {
    let (db, repo, dir) = open_repo("jobs-detail").await;
    let urls: Vec<String> = (0..65)
        .map(|i| {
            if i % 2 == 0 {
                format!("https://www.pornhub.com/view_video.php?viewkey=v{i}")
            } else {
                format!("https://xhamster.com/videos/xh{i}")
            }
        })
        .collect();
    let big_params = map_of(json!({"urls": urls, "batch_name": "Big Batch", "quality": "1080p"}));
    let big_job = repo
        .create_job("manual_urls", "Big Job", &big_params)
        .await
        .unwrap();
    let big_id = i64_field(&big_job, "id");
    assert_eq!(str_field(&big_job, "status"), "queued");
    assert_eq!(str_field(&big_job, "trigger"), "manual");
    assert_eq!(big_job["params"]["urls"].as_array().map(Vec::len), Some(65));
    assert!(big_job.get("params_summary_json").is_none());
    assert!(big_job.get("params_json").and_then(Value::as_str).is_some());
    let listed = repo.list_jobs(30).await.unwrap();
    let listed_job = listed
        .iter()
        .find(|row| i64_field(row, "id") == big_id)
        .unwrap();
    assert!(listed_job.get("params_json").is_none());
    assert_eq!(listed_job["params"]["url_count"], json!(65));
    assert_eq!(
        listed_job["params"]["url_sites"],
        json!(["pornhub", "xhamster"])
    );
    assert_eq!(listed_job["params"]["batch_name"], json!("Big Batch"));
    assert!(listed_job["params"].get("urls").is_none());
    assert_eq!(listed_job.get("has_export_text"), Some(&Value::Bool(false)));

    // Add 120 items in chunks; error messages are redacted on storage.
    let mut specs = Vec::new();
    for i in 0..120 {
        let status = if i < 60 {
            "done"
        } else if i < 75 {
            "failed"
        } else if i == 95 {
            "downloading"
        } else {
            "pending"
        };
        let download_url = format!("https://cdn.example/video_{i}.mp4?token=secret-{i}");
        let error_message = if status == "failed" {
            format!("HTTP 500 at https://cdn.example/secret?token=abc{i}")
        } else {
            String::new()
        };
        specs.push(
            JobItemInput::new(format!("vk_{i:04}"))
                .with_title(format!("Video {i}"))
                .with_uploader("alice")
                .with_status(status)
                .with_download_url(download_url)
                .with_error_message(error_message),
        );
    }
    let inserted = repo
        .add_job_items_batch_opts(big_id, &specs, 50, false)
        .await
        .unwrap();
    assert_eq!(inserted.len(), 120);
    let active_item = inserted[95].clone();
    assert_eq!(str_field(&active_item, "viewkey"), "vk_0095");
    let failed_item = inserted[60].clone();
    assert!(!str_field(&failed_item, "error_message").contains("token=abc60"));
    // Return-ids-only projection on a small second job.
    let small_job = repo
        .create_job("manual_urls", "Small", &Map::new())
        .await
        .unwrap();
    let small_id = i64_field(&small_job, "id");
    let ids_only = repo
        .add_job_items_batch_opts(
            small_id,
            &[
                JobItemInput::new("s1"),
                JobItemInput::new("s2").with_site("xhamster"),
            ],
            10,
            true,
        )
        .await
        .unwrap();
    assert_eq!(ids_only.len(), 2);
    assert_eq!(ids_only[0].len(), 2);
    assert!(ids_only[0].contains_key("id"));
    assert!(ids_only[0].contains_key("viewkey"));
    let single = repo
        .add_job_item(
            small_id,
            &JobItemInput::new("s3")
                .with_site("xh")
                .with_error_message("raw-password")
                .with_download_url("https://xhamster.com/videos/s3"),
        )
        .await
        .unwrap();
    assert_eq!(str_field(&single, "site"), "xhamster");
    assert_eq!(str_field(&single, "target_type"), "creator");
    assert_eq!(str_field(&single, "error_message"), "raw-password");
    let fetched_by_ids = repo
        .get_job_items_by_ids(&[
            i64_field(&inserted[0], "id"),
            i64_field(&inserted[1], "id"),
            i64_field(&inserted[0], "id"),
        ])
        .await
        .unwrap();
    assert_eq!(fetched_by_ids.len(), 2);
    let failed_items = repo.list_job_items(big_id, Some("failed")).await.unwrap();
    assert_eq!(failed_items.len(), 15);
    let retryable_false = repo.list_retryable_job_items(big_id, false).await.unwrap();
    assert_eq!(retryable_false.len(), 60);
    let downloaded_opt_in = repo
        .add_job_item(
            big_id,
            &JobItemInput::new("dl_opt_in")
                .with_status("downloaded")
                .with_upload_requested(Some(true)),
        )
        .await
        .unwrap();
    let downloaded_opt_out = repo
        .add_job_item(
            big_id,
            &JobItemInput::new("dl_opt_out")
                .with_status("downloaded")
                .with_upload_requested(Some(false)),
        )
        .await
        .unwrap();
    let retryable_true = repo.list_retryable_job_items(big_id, true).await.unwrap();
    let retryable_keys: HashSet<String> = retryable_true
        .iter()
        .map(|row| str_field(row, "viewkey"))
        .collect();
    assert!(retryable_keys.contains("dl_opt_in"));
    assert!(!retryable_keys.contains("dl_opt_out"));
    let _ = (downloaded_opt_in, downloaded_opt_out);
    assert!(!repo.job_exceeds_item_limit(big_id, 500).await.unwrap());
    assert!(repo.job_exceeds_item_limit(big_id, 121).await.unwrap());
    assert!(!repo.job_exceeds_item_limit(big_id, 122).await.unwrap());
    assert!(repo.job_exceeds_item_limit(big_id, 119).await.unwrap());
    assert!(!repo.job_exceeds_item_limit(big_id, 200).await.unwrap());

    // Detail snapshot + redaction.
    let (job_opt, items) = repo.get_job_detail(big_id).await.unwrap();
    let detail_job = job_opt.expect("job exists");
    assert_eq!(str_field(&detail_job, "kind"), "manual_urls");
    assert_eq!(items.len(), 122);
    assert!(
        items
            .iter()
            .all(|item| !str_field(item, "error_message").contains("token=abc"))
    );
    let (missing_job, missing_items) = repo.get_job_detail(999_999).await.unwrap();
    assert!(missing_job.is_none());
    assert!(missing_items.is_empty());

    // Paginated detail + status filtering + clamping + redaction.
    let page1 = repo
        .get_job_detail_page(big_id, 1, 50, "all")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i64_field(&page1, "page"), 1);
    assert_eq!(i64_field(&page1, "page_size"), 50);
    assert_eq!(i64_field(&page1, "total"), 122);
    assert_eq!(i64_field(&page1, "total_all"), 122);
    assert_eq!(str_field(&page1, "status"), "all");
    assert_eq!(page1["items"].as_array().unwrap().len(), 50);
    assert_eq!(
        str_field(page1["items"][0].as_object().unwrap(), "viewkey"),
        "vk_0000"
    );
    let counts = page1["status_counts"].as_object().unwrap();
    assert_eq!(counts.get("done"), Some(&json!(60)));
    assert_eq!(counts.get("failed"), Some(&json!(15)));
    assert_eq!(counts.get("downloading"), Some(&json!(1)));
    assert_eq!(counts.get("pending"), Some(&json!(44)));
    assert_eq!(counts.get("downloaded"), Some(&json!(2)));
    let page2 = repo
        .get_job_detail_page(big_id, 2, 50, "")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        str_field(page2["items"][0].as_object().unwrap(), "viewkey"),
        "vk_0050"
    );
    let failed_page = repo
        .get_job_detail_page(big_id, 1, 10, "failed")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i64_field(&failed_page, "total"), 15);
    assert_eq!(i64_field(&failed_page, "total_all"), 122);
    assert_eq!(str_field(&failed_page, "status"), "failed");
    assert_eq!(failed_page["items"].as_array().unwrap().len(), 10);
    assert!(
        failed_page["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(
                |item| str_field(item.as_object().unwrap(), "status") == "failed"
                    && !str_field(item.as_object().unwrap(), "error_message").contains("token=abc")
            )
    );
    let clamped_page = repo
        .get_job_detail_page(big_id, 99, 10, "failed")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i64_field(&clamped_page, "page"), 2);
    assert_eq!(clamped_page["items"].as_array().unwrap().len(), 5);
    let default_page = repo
        .get_job_detail_page(big_id, 0, 0, "all")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i64_field(&default_page, "page"), 1);
    assert_eq!(i64_field(&default_page, "page_size"), 50);
    assert!(
        repo.get_job_detail_page(999_999, 1, 50, "all")
            .await
            .unwrap()
            .is_none()
    );

    // Item updates redact errors, advance revision, and temp lookup works.
    let active_id = i64_field(&active_item, "id");
    let initial_revision = i64_field(&active_item, "revision");
    let updated_item = repo
        .update_job_item(
            active_id,
            &map_of(json!({
                "status": "done",
                "quality": "1080p",
                "error_message": "password=hidden-value",
                "bytes_downloaded": 123,
                "bytes_total": 456,
                "upload_requested": true,
                "duration_seconds": 30,
                "video_format": "hls",
                "temp_path": "/tmp/active.tmp"
            })),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&updated_item, "status"), "done");
    assert_eq!(str_field(&updated_item, "quality"), "1080p");
    assert_eq!(str_field(&updated_item, "error_message"), "password=***");
    assert_eq!(i64_field(&updated_item, "bytes_downloaded"), 123);
    assert_eq!(i64_field(&updated_item, "upload_requested"), 1);
    assert_eq!(str_field(&updated_item, "video_format"), "hls");
    assert_eq!(i64_field(&updated_item, "revision"), initial_revision + 1);
    // Direct UPDATE triggers revision increment too.
    db.execute(
        "UPDATE job_items SET title='Direct Update' WHERE id=?",
        (active_id,),
    )
    .await
    .unwrap();
    let direct_item = repo.get_job_item(active_id).await.unwrap().unwrap();
    assert_eq!(str_field(&direct_item, "title"), "Direct Update");
    assert_eq!(i64_field(&direct_item, "revision"), initial_revision + 2);
    let temp_item = repo
        .find_temp_job_item("vk_0095", "/tmp/active.tmp")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i64_field(&temp_item, "id"), active_id);
    assert!(
        temp_item
            .get("params_json")
            .and_then(Value::as_str)
            .is_some()
    );

    // update_job / merge_job_params + jobs revision trigger.
    let job_revision = i64_field(&big_job, "revision");
    let updated_job = repo
        .update_job(
            big_id,
            &map_of(json!({
                "label": "Renamed Job",
                "error_message": "failed password=jobsecret",
                "export_text": "export body"
            })),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&updated_job, "label"), "Renamed Job");
    assert!(!str_field(&updated_job, "error_message").contains("jobsecret"));
    assert!(i64_field(&updated_job, "revision") > job_revision);
    let merged = repo
        .merge_job_params(big_id, &map_of(json!({"resume_mode": "items"})))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(merged["params"]["resume_mode"], json!("items"));
    assert_eq!(merged["params"]["batch_name"], json!("Big Batch"));
    let listed_after = repo.list_jobs(30).await.unwrap();
    let listed_big = listed_after
        .iter()
        .find(|row| i64_field(row, "id") == big_id)
        .unwrap();
    assert_eq!(listed_big.get("has_export_text"), Some(&Value::Bool(true)));

    // Requeue job in place + item reset + counts.
    let req_job = repo
        .create_job(
            "manual_urls",
            "Retry Me",
            &map_of(json!({"urls": ["https://x"]})),
        )
        .await
        .unwrap();
    let req_id = i64_field(&req_job, "id");
    let req_item = repo
        .add_job_item(
            req_id,
            &JobItemInput::new("retry_key").with_status("failed"),
        )
        .await
        .unwrap();
    let req_item_id = i64_field(&req_item, "id");
    repo.update_job(
        req_id,
        &map_of(json!({
            "status": "failed",
            "error_message": "boom",
            "export_text": "old export",
            "finished_at": "2026-04-01T00:00:00+00:00"
        })),
    )
    .await
    .unwrap();
    let mut resets = HashMap::new();
    resets.insert(
        req_item_id,
        map_of(
            json!({"temp_path": "/tmp/retry.tmp", "bytes_downloaded": 0, "upload_requested": true}),
        ),
    );
    let requeued = repo
        .requeue_job_in_place(
            req_id,
            &map_of(json!({"resume_mode": "items"})),
            true,
            Some(&resets),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&requeued, "status"), "queued");
    assert_eq!(str_field(&requeued, "error_message"), "");
    assert_eq!(str_field(&requeued, "export_text"), "");
    assert_eq!(requeued["params"]["resume_mode"], json!("items"));
    assert_eq!(requeued["params"]["resume_count"], json!(1));
    assert_eq!(i64_field(&requeued, "total_items"), 1);
    assert_eq!(i64_field(&requeued, "done_items"), 0);
    let reset_item = repo.get_job_item(req_item_id).await.unwrap().unwrap();
    assert_eq!(str_field(&reset_item, "status"), "pending");
    assert_eq!(str_field(&reset_item, "error_message"), "");
    assert_eq!(str_field(&reset_item, "temp_path"), "/tmp/retry.tmp");
    assert_eq!(i64_field(&reset_item, "upload_requested"), 1);
    assert!(
        repo.requeue_job_in_place(req_id, &Map::new(), false, None)
            .await
            .unwrap()
            .is_none()
    );
    // Claim queued job, then finish with pending item -> partial_failed.
    let claimed = repo.claim_queued_job(req_id).await.unwrap().unwrap();
    assert_eq!(str_field(&claimed, "status"), "scanning");
    assert!(claimed.get("started_at").and_then(Value::as_str).is_some());
    assert!(repo.claim_queued_job(req_id).await.unwrap().is_none());
    let finished = repo
        .finish_job(req_id, "completed", "", false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&finished, "status"), "partial_failed");
    assert_eq!(
        str_field(&finished, "error_message"),
        "任务结束时条目尚未处理"
    );
    let finished_item = repo.get_job_item(req_item_id).await.unwrap().unwrap();
    assert_eq!(str_field(&finished_item, "status"), "failed");
    assert_eq!(
        str_field(&finished_item, "error_message"),
        "任务结束时条目尚未处理"
    );
    // Cancel queued job path.
    let cancel_job = repo
        .create_job("manual_urls", "Cancel Me", &Map::new())
        .await
        .unwrap();
    let cancel_id = i64_field(&cancel_job, "id");
    let cancel_item = repo
        .add_job_item(cancel_id, &JobItemInput::new("cancel_key"))
        .await
        .unwrap();
    let cancelled = repo.cancel_queued_job(cancel_id).await.unwrap().unwrap();
    assert_eq!(str_field(&cancelled, "status"), "cancelled");
    assert_eq!(str_field(&cancelled, "error_message"), "用户取消排队任务");
    let cancelled_item = repo
        .get_job_item(i64_field(&cancel_item, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&cancelled_item, "status"), "cancelled");
    assert_eq!(
        str_field(&cancelled_item, "error_message"),
        "用户取消排队任务"
    );
    assert!(repo.cancel_queued_job(cancel_id).await.unwrap().is_none());

    // delete_job / delete_jobs reject queued/active and report reasons.
    assert_eq!(
        repo.delete_job(req_id).await.unwrap(),
        (true, String::new())
    );
    assert_eq!(
        repo.delete_job(req_id).await.unwrap(),
        (false, "not_found".to_owned())
    );
    let active_job = repo
        .create_job("manual_urls", "Active", &Map::new())
        .await
        .unwrap();
    let active_id_job = i64_field(&active_job, "id");
    assert_eq!(
        repo.delete_job(active_id_job).await.unwrap(),
        (false, "active".to_owned())
    );
    let cancelled_delete_job = repo
        .create_job("manual_urls", "Finished", &Map::new())
        .await
        .unwrap();
    let cancelled_delete_id = i64_field(&cancelled_delete_job, "id");
    repo.update_job(
        cancelled_delete_id,
        &map_of(json!({"status": "cancelled", "finished_at": "2026-04-02T00:00:00+00:00"})),
    )
    .await
    .unwrap();
    let batch = repo
        .delete_jobs(&[
            active_id_job,
            cancelled_delete_id,
            999_999,
            cancelled_delete_id,
        ])
        .await
        .unwrap();
    assert_eq!(batch["deleted_ids"], json!([cancelled_delete_id]));
    assert_eq!(batch["skipped_active_ids"], json!([active_id_job]));
    let empty_delete = repo.delete_jobs(&[]).await.unwrap();
    assert_eq!(empty_delete["deleted_ids"], json!([]));
    assert_eq!(empty_delete["skipped_active_ids"], json!([]));

    // prune_old_jobs keeps the newest finished jobs and never deletes active.
    for (index, finished_at) in [
        ("2026-01-01T00:00:00+00:00", 1),
        ("2026-01-02T00:00:00+00:00", 2),
        ("2026-01-03T00:00:00+00:00", 3),
    ] {
        let job = repo
            .create_job("manual_urls", &format!("old-{}", finished_at), &Map::new())
            .await
            .unwrap();
        let id = i64_field(&job, "id");
        repo.update_job(
            id,
            &map_of(json!({"status": "completed", "finished_at": index})),
        )
        .await
        .unwrap();
    }
    let pruned = repo.prune_old_jobs(1).await.unwrap();
    assert!(pruned >= 1);
    let finished_count = db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM jobs WHERE status NOT IN ('queued','scanning','running')",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i64_field(&finished_count, "cnt"), 1);
    assert!(repo.get_job(active_id_job).await.unwrap().is_some());
    assert_eq!(repo.prune_old_jobs(0).await.unwrap(), 0);
    let queued_ids = repo.list_queued_job_ids().await.unwrap();
    assert!(queued_ids.contains(&big_id));
    let queued_jobs = repo.list_queued_jobs().await.unwrap();
    assert!(queued_jobs.iter().any(|row| i64_field(row, "id") == big_id));
    assert_eq!(repo.queued_checkpoint_owner().await.unwrap(), Some(big_id));
    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn jobs_repository_ordering_recovery_callbacks_and_item_operations() {
    let (db, repo, dir) = open_repo("jobs-ops").await;

    // list_jobs ordering: active first, queued next, then finished newest-first.
    let running_order = repo
        .create_job("manual_urls", "running-order", &Map::new())
        .await
        .unwrap();
    let running_order_id = i64_field(&running_order, "id");
    db.execute(
        "UPDATE jobs SET status='running' WHERE id=?",
        (running_order_id,),
    )
    .await
    .unwrap();
    let queued_order = repo
        .create_job("manual_urls", "queued-order", &Map::new())
        .await
        .unwrap();
    let queued_order_id = i64_field(&queued_order, "id");
    let finished_old = repo
        .create_job("manual_urls", "finished-old", &Map::new())
        .await
        .unwrap();
    let finished_old_id = i64_field(&finished_old, "id");
    repo.update_job(
        finished_old_id,
        &map_of(json!({"status": "completed", "finished_at": "2026-05-01T00:00:00+00:00"})),
    )
    .await
    .unwrap();
    let finished_new = repo
        .create_job("manual_urls", "finished-new", &Map::new())
        .await
        .unwrap();
    let finished_new_id = i64_field(&finished_new, "id");
    repo.update_job(
        finished_new_id,
        &map_of(json!({"status": "completed", "finished_at": "2026-05-02T00:00:00+00:00"})),
    )
    .await
    .unwrap();
    let ordered = repo.list_jobs(30).await.unwrap();
    let ordered_ids: Vec<i64> = ordered.iter().map(|row| i64_field(row, "id")).collect();
    assert!(
        ordered_ids.iter().position(|id| *id == running_order_id)
            < ordered_ids.iter().position(|id| *id == queued_order_id)
    );
    assert!(
        ordered_ids.iter().position(|id| *id == queued_order_id)
            < ordered_ids.iter().position(|id| *id == finished_new_id)
    );
    assert!(
        ordered_ids.iter().position(|id| *id == finished_new_id)
            < ordered_ids.iter().position(|id| *id == finished_old_id)
    );
    // Clean up ordering fixtures.
    db.execute(
        "UPDATE jobs SET status='cancelled' WHERE id IN (?,?)",
        (running_order_id, queued_order_id),
    )
    .await
    .unwrap();
    repo.delete_jobs(&[
        running_order_id,
        queued_order_id,
        finished_old_id,
        finished_new_id,
    ])
    .await
    .unwrap();

    // recover_interrupted_jobs cancels interrupted work, leaves queued intact.
    let scanning_job = repo
        .create_job(
            "manual_target",
            "scanning-job",
            &map_of(json!({"usernames": ["alice"]})),
        )
        .await
        .unwrap();
    let scanning_id = i64_field(&scanning_job, "id");
    let claimed = repo.claim_queued_job(scanning_id).await.unwrap().unwrap();
    assert_eq!(str_field(&claimed, "status"), "scanning");
    let mut scanning_item_ids = Vec::new();
    for status in ["pending", "downloading", "remuxing", "uploading", "done"] {
        let item = repo
            .add_job_item(
                scanning_id,
                &JobItemInput::new(format!("scan-{status}")).with_status(status),
            )
            .await
            .unwrap();
        scanning_item_ids.push((status.to_owned(), i64_field(&item, "id")));
    }
    let running_job = repo
        .create_job("manual_urls", "running-job", &map_of(json!({"urls": []})))
        .await
        .unwrap();
    let running_id = i64_field(&running_job, "id");
    db.execute("UPDATE jobs SET status='running' WHERE id=?", (running_id,))
        .await
        .unwrap();
    repo.update_job(
        running_id,
        &map_of(json!({"error_message": "目标检查失败"})),
    )
    .await
    .unwrap();
    let running_item = repo
        .add_job_item(running_id, &JobItemInput::new("run-pending"))
        .await
        .unwrap();
    let queued_job = repo
        .create_job("manual_urls", "queued-untouched", &Map::new())
        .await
        .unwrap();
    let queued_job_id = i64_field(&queued_job, "id");
    let queued_item = repo
        .add_job_item(queued_job_id, &JobItemInput::new("queued-pending"))
        .await
        .unwrap();
    let recovered = repo.recover_interrupted_jobs().await.unwrap();
    assert_eq!(recovered, 2);
    let recovered_scanning = repo.get_job(scanning_id).await.unwrap().unwrap();
    assert_eq!(str_field(&recovered_scanning, "status"), "cancelled");
    assert_eq!(
        str_field(&recovered_scanning, "error_message"),
        "扫描未完成，服务重启中断，可点击续传或重试"
    );
    for (status, item_id) in &scanning_item_ids {
        let item = repo.get_job_item(*item_id).await.unwrap().unwrap();
        if status == "done" {
            assert_eq!(str_field(&item, "status"), "done");
        } else {
            assert_eq!(str_field(&item, "status"), "cancelled");
            assert_eq!(
                str_field(&item, "error_message"),
                "扫描未完成，服务重启中断，可点击续传或重试"
            );
        }
    }
    let recovered_running = repo.get_job(running_id).await.unwrap().unwrap();
    assert_eq!(str_field(&recovered_running, "status"), "cancelled");
    assert_eq!(
        str_field(&recovered_running, "error_message"),
        "扫描未完成，服务重启中断，可点击续传或重试"
    );
    let recovered_running_item = repo
        .get_job_item(i64_field(&running_item, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&recovered_running_item, "status"), "cancelled");
    let untouched_job = repo.get_job(queued_job_id).await.unwrap().unwrap();
    assert_eq!(str_field(&untouched_job, "status"), "queued");
    let untouched_item = repo
        .get_job_item(i64_field(&queued_item, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&untouched_item, "status"), "pending");

    // finish_job_with_callbacks honors cancellation callbacks.
    let finalizing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let finalizing_flag = finalizing.clone();
    let cancel_job = repo
        .create_job("manual_target", "cancel-callback", &Map::new())
        .await
        .unwrap();
    let cancel_job_id = i64_field(&cancel_job, "id");
    repo.claim_queued_job(cancel_job_id).await.unwrap().unwrap();
    let cancel_item = repo
        .add_job_item(cancel_job_id, &JobItemInput::new("cancel-item"))
        .await
        .unwrap();
    let cancelled_result = repo
        .finish_job_with_callbacks(
            cancel_job_id,
            "completed",
            "",
            false,
            Some(Box::new(|| true)),
            Some(Box::new(move || {
                finalizing_flag.store(true, Ordering::SeqCst);
            })),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(finalizing.load(Ordering::SeqCst));
    assert_eq!(str_field(&cancelled_result, "status"), "cancelled");
    assert_eq!(
        str_field(&cancelled_result, "error_message"),
        "扫描未完成，已取消"
    );
    let cancelled_item = repo
        .get_job_item(i64_field(&cancel_item, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&cancelled_item, "status"), "cancelled");
    let running_finish = repo
        .create_job("manual_urls", "running-finish", &Map::new())
        .await
        .unwrap();
    let running_finish_id = i64_field(&running_finish, "id");
    db.execute(
        "UPDATE jobs SET status='running' WHERE id=?",
        (running_finish_id,),
    )
    .await
    .unwrap();
    let running_finish_result = repo
        .finish_job_with_callbacks(
            running_finish_id,
            "completed",
            "cancel me",
            false,
            Some(Box::new(|| true)),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&running_finish_result, "status"), "cancelled");
    assert_eq!(str_field(&running_finish_result, "error_message"), "已取消");
    assert!(
        repo.finish_job(queued_job_id, "completed", "", false)
            .await
            .unwrap()
            .is_none()
    );

    // reconcile_metadata_job_items classifies pending/failed/cancelled items.
    repo.upsert_video(
        "meta_eligible",
        &VideoUpsert::new("meta_eligible")
            .with_site("pornhub")
            .with_video_page_url("https://www.pornhub.com/view_video.php?viewkey=meta_eligible")
            .with_status("baseline"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "meta_not_baseline",
        &VideoUpsert::new("meta_not_baseline")
            .with_site("pornhub")
            .with_status("downloaded"),
    )
    .await
    .unwrap();
    repo.upsert_video(
        "meta_done",
        &VideoUpsert::new("meta_done")
            .with_site("pornhub")
            .with_quality("720p")
            .with_file_size(100)
            .with_video_page_url("https://www.pornhub.com/view_video.php?viewkey=meta_done")
            .with_status("baseline"),
    )
    .await
    .unwrap();
    let meta_job = repo
        .create_job("enrich_metadata", "meta", &Map::new())
        .await
        .unwrap();
    let meta_job_id = i64_field(&meta_job, "id");
    let meta_item1 = repo
        .add_job_item(meta_job_id, &JobItemInput::new("meta_eligible"))
        .await
        .unwrap();
    let meta_item2 = repo
        .add_job_item(meta_job_id, &JobItemInput::new("meta_not_baseline"))
        .await
        .unwrap();
    let meta_item3 = repo
        .add_job_item(
            meta_job_id,
            &JobItemInput::new("meta_done")
                .with_status("failed")
                .with_error_message("old error"),
        )
        .await
        .unwrap();
    repo.reconcile_metadata_job_items(meta_job_id)
        .await
        .unwrap();
    assert_eq!(
        str_field(
            &repo
                .get_job_item(i64_field(&meta_item1, "id"))
                .await
                .unwrap()
                .unwrap(),
            "status"
        ),
        "pending"
    );
    assert_eq!(
        str_field(
            &repo
                .get_job_item(i64_field(&meta_item2, "id"))
                .await
                .unwrap()
                .unwrap(),
            "status"
        ),
        "skipped"
    );
    let meta3 = repo
        .get_job_item(i64_field(&meta_item3, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&meta3, "status"), "done");
    assert_eq!(str_field(&meta3, "error_message"), "");

    // Bulk skip/cancel/cancel uploads paths.
    let bulk_job = repo
        .create_job("manual_urls", "bulk", &Map::new())
        .await
        .unwrap();
    let bulk_id = i64_field(&bulk_job, "id");
    let bulk_pending1 = repo
        .add_job_item(bulk_id, &JobItemInput::new("bulk_p1"))
        .await
        .unwrap();
    let bulk_pending2 = repo
        .add_job_item(bulk_id, &JobItemInput::new("bulk_p2"))
        .await
        .unwrap();
    let bulk_dl = repo
        .add_job_item(
            bulk_id,
            &JobItemInput::new("bulk_dl")
                .with_status("downloaded")
                .with_upload_requested(Some(true)),
        )
        .await
        .unwrap();
    let bulk_uploading = repo
        .add_job_item(
            bulk_id,
            &JobItemInput::new("bulk_up").with_status("uploading"),
        )
        .await
        .unwrap();
    let skipped_count = repo
        .bulk_skip_job_items(
            bulk_id,
            &[(
                i64_field(&bulk_pending1, "id"),
                "/tmp/bulk1.tmp".to_owned(),
                "password=skip-secret".to_owned(),
            )],
        )
        .await
        .unwrap();
    assert_eq!(skipped_count, 1);
    let skipped_item = repo
        .get_job_item(i64_field(&bulk_pending1, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&skipped_item, "status"), "skipped");
    assert_eq!(str_field(&skipped_item, "temp_path"), "/tmp/bulk1.tmp");
    assert_eq!(str_field(&skipped_item, "error_message"), "password=***");
    assert_eq!(repo.bulk_skip_job_items(bulk_id, &[]).await.unwrap(), 0);
    assert_eq!(
        repo.bulk_cancel_pending_job_items(
            bulk_id,
            Some(&[i64_field(&bulk_pending2, "id")]),
            "manual cancel"
        )
        .await
        .unwrap(),
        1
    );
    let cancelled_bulk2 = repo
        .get_job_item(i64_field(&bulk_pending2, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&cancelled_bulk2, "status"), "cancelled");
    assert_eq!(
        str_field(&cancelled_bulk2, "error_message"),
        "manual cancel"
    );
    let bulk_pending3 = repo
        .add_job_item(bulk_id, &JobItemInput::new("bulk_p3"))
        .await
        .unwrap();
    assert_eq!(
        repo.bulk_cancel_pending_job_items(bulk_id, None, "all cancel")
            .await
            .unwrap(),
        1
    );
    let cancelled_bulk3 = repo
        .get_job_item(i64_field(&bulk_pending3, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&cancelled_bulk3, "status"), "cancelled");
    assert_eq!(str_field(&cancelled_bulk3, "error_message"), "all cancel");
    repo.cancel_job_uploads(
        bulk_id,
        &[i64_field(&bulk_dl, "id"), i64_field(&bulk_uploading, "id")],
        "upload cancel password=hidden",
    )
    .await
    .unwrap();
    for item in [&bulk_dl, &bulk_uploading] {
        let row = repo
            .get_job_item(i64_field(item, "id"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(str_field(&row, "status"), "cancelled");
        assert_eq!(
            str_field(&row, "error_message"),
            "upload cancel password=***"
        );
    }

    // reset_failed_or_cancelled_items + mark_job_items_cancelled + counts.
    let reset_job = repo
        .create_job("manual_urls", "reset", &Map::new())
        .await
        .unwrap();
    let reset_id = i64_field(&reset_job, "id");
    let reset_failed = repo
        .add_job_item(
            reset_id,
            &JobItemInput::new("reset_f")
                .with_status("failed")
                .with_error_message("err"),
        )
        .await
        .unwrap();
    let reset_cancelled = repo
        .add_job_item(
            reset_id,
            &JobItemInput::new("reset_c").with_status("cancelled"),
        )
        .await
        .unwrap();
    let reset_done = repo
        .add_job_item(reset_id, &JobItemInput::new("reset_d").with_status("done"))
        .await
        .unwrap();
    let reset_pending = repo
        .add_job_item(reset_id, &JobItemInput::new("reset_p"))
        .await
        .unwrap();
    let reset_count = repo
        .reset_failed_or_cancelled_items(reset_id)
        .await
        .unwrap();
    assert_eq!(reset_count, 2);
    let item_f = repo
        .get_job_item(i64_field(&reset_failed, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&item_f, "status"), "pending");
    assert_eq!(str_field(&item_f, "error_message"), "");
    let item_c = repo
        .get_job_item(i64_field(&reset_cancelled, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&item_c, "status"), "pending");
    let item_d = repo
        .get_job_item(i64_field(&reset_done, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&item_d, "status"), "done");
    let reset_job_row = repo.get_job(reset_id).await.unwrap().unwrap();
    assert_eq!(i64_field(&reset_job_row, "total_items"), 4);
    assert_eq!(i64_field(&reset_job_row, "done_items"), 1);
    let marked = repo
        .mark_job_items_cancelled(
            reset_id,
            "password=mark-secret",
            Some(&[i64_field(&reset_pending, "id")]),
        )
        .await
        .unwrap();
    assert_eq!(marked, 1);
    let marked_item = repo
        .get_job_item(i64_field(&reset_pending, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&marked_item, "status"), "cancelled");
    assert_eq!(str_field(&marked_item, "error_message"), "password=***");
    let marked_all = repo
        .mark_job_items_cancelled(reset_id, "password=other-secret", None)
        .await
        .unwrap();
    assert_eq!(marked_all, 2);
    let marked_done = repo
        .get_job_item(i64_field(&reset_done, "id"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(str_field(&marked_done, "status"), "done");

    // Active job detection by viewkey.
    let active_view_job = repo
        .create_job("manual_urls", "active-view", &Map::new())
        .await
        .unwrap();
    let active_view_job_id = i64_field(&active_view_job, "id");
    repo.add_job_item(active_view_job_id, &JobItemInput::new("active-key"))
        .await
        .unwrap();
    assert!(repo.has_active_job_for_viewkey("active-key").await.unwrap());
    assert!(
        !repo
            .has_active_job_for_viewkey("unknown-key")
            .await
            .unwrap()
    );
    repo.cancel_queued_job(active_view_job_id).await.unwrap();
    assert!(!repo.has_active_job_for_viewkey("active-key").await.unwrap());

    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn memory_database_and_extra_repository_aliases() {
    let db = Database::new(":memory:");
    db.connect().await.unwrap();
    let repo = Repository::new(db.clone());
    let target = repo
        .upsert_target(&TargetUpsert::new("memuser").with_target_type("model"))
        .await
        .unwrap();
    let target_id = i64_field(&target, "id");
    repo.update_target_scan_result(
        target_id,
        3,
        "password=hidden-memory",
        Some(&["mem-a".to_owned(), "mem-b".to_owned()]),
    )
    .await
    .unwrap();
    let checked = repo.get_target(target_id).await.unwrap().unwrap();
    assert_eq!(i64_field(&checked, "today_new_count"), 2);
    assert_eq!(i64_field(&checked, "last_new_count"), 3);
    assert_eq!(str_field(&checked, "last_error"), "password=***");
    repo.set_target_download_gap(target_id, 2).await.unwrap();
    assert_eq!(
        i64_field(
            &repo.get_target(target_id).await.unwrap().unwrap(),
            "download_gap"
        ),
        2
    );
    let job = repo
        .create_job("manual_urls", "mem-job", &Map::new())
        .await
        .unwrap();
    let job_id = i64_field(&job, "id");
    let item = repo
        .add_job_item(job_id, &JobItemInput::new("mem-viewkey"))
        .await
        .unwrap();
    let counts = repo.recompute_job_counts(job_id).await.unwrap().unwrap();
    assert_eq!(i64_field(&counts, "total_items"), 1);
    assert_eq!(i64_field(&counts, "done_items"), 0);
    repo.update_job_item(
        i64_field(&item, "id"),
        &map_of(json!({"status": "done", "quality": "1080p"})),
    )
    .await
    .unwrap();
    let counts = repo.recompute_job_counts(job_id).await.unwrap().unwrap();
    assert_eq!(i64_field(&counts, "done_items"), 1);
    assert_eq!(i64_field(&counts, "uploaded_items"), 1);
    db.shrink_memory().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn prune_old_jobs_protects_latest_unresolved_baseline_failure() {
    let (db, repo, dir) = open_repo("prune-baseline").await;

    let mut first_job_id = 0_i64;
    let mut first_target_id = 0_i64;
    for index in 0..230_i64 {
        let spec = TargetUpsert::new(format!("baseline-guard-{index}"))
            .with_target_type("model")
            .with_init_baseline(true);
        let (target, job) = repo
            .upsert_target_with_baseline_job(&spec, "", "1", "manual")
            .await
            .unwrap();
        let target_id = i64_field(&target, "id");
        let job = job.expect("baseline job should be created");
        let job_id = i64_field(&job, "id");
        if index == 0 {
            first_target_id = target_id;
            first_job_id = job_id;
        }
        assert_eq!(str_field(&job, "kind"), "baseline_sync");
        assert_eq!(str_field(&job, "status"), "queued");
        let params = job
            .get("params")
            .and_then(Value::as_object)
            .expect("job params");
        assert_eq!(i64_field(params, "target_id"), target_id);
        assert_eq!(str_field(params, "pages"), "1");

        repo.claim_queued_job(job_id)
            .await
            .unwrap()
            .expect("claim baseline job");
        if index == 0 {
            repo.finish_job(job_id, "failed", "injected baseline failure", false)
                .await
                .unwrap()
                .expect("finish failed baseline job");
        } else {
            repo.finish_job(job_id, "completed", "", false)
                .await
                .unwrap()
                .expect("finish completed baseline job");
        }
    }

    let pending_count = db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM targets WHERE baseline_pending = 1",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i64_field(&pending_count, "cnt"), 1);
    let first_target = repo.get_target(first_target_id).await.unwrap().unwrap();
    assert_eq!(first_target["baseline_pending"], json!(true));
    let terminal_count = db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM jobs WHERE status NOT IN ('queued','scanning','running')",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i64_field(&terminal_count, "cnt"), 230);

    // The failed baseline job for the still-pending target is protected and is
    // kept in addition to the newest 200 ordinary terminal jobs.
    let pruned = repo.prune_old_jobs(200).await.unwrap();
    assert_eq!(pruned, 29);
    let terminal_after = db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM jobs WHERE status NOT IN ('queued','scanning','running')",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i64_field(&terminal_after, "cnt"), 201);
    let protected = repo.get_job(first_job_id).await.unwrap().unwrap();
    assert_eq!(str_field(&protected, "kind"), "baseline_sync");
    assert_eq!(str_field(&protected, "status"), "failed");

    // Once the target resolves its pending baseline, the old failure is
    // eligible for normal pruning again.
    db.execute(
        "UPDATE targets SET baseline_pending = 0 WHERE id = ?",
        (first_target_id,),
    )
    .await
    .unwrap();
    assert_eq!(repo.prune_old_jobs(200).await.unwrap(), 1);
    assert!(repo.get_job(first_job_id).await.unwrap().is_none());
    let terminal_final = db
        .fetch_one(
            "SELECT COUNT(*) AS cnt FROM jobs WHERE status NOT IN ('queued','scanning','running')",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(i64_field(&terminal_final, "cnt"), 200);

    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn prune_old_jobs_protects_only_latest_baseline_failure() {
    let (db, repo, dir) = open_repo("prune-baseline-latest").await;
    let spec = TargetUpsert::new("multi-fail")
        .with_target_type("model")
        .with_init_baseline(true);
    let (target, first) = repo
        .upsert_target_with_baseline_job(&spec, "", "1", "manual")
        .await
        .unwrap();
    let target_id = i64_field(&target, "id");
    let first_job_id = i64_field(&first.expect("first baseline job"), "id");
    repo.claim_queued_job(first_job_id)
        .await
        .unwrap()
        .expect("claim first baseline job");
    repo.finish_job(first_job_id, "failed", "first failure", false)
        .await
        .unwrap()
        .expect("finish first failed baseline");

    let (_, second) = repo
        .upsert_target_with_baseline_job(&spec, "", "1", "manual")
        .await
        .unwrap();
    let second_job_id = i64_field(&second.expect("second baseline job"), "id");
    repo.claim_queued_job(second_job_id)
        .await
        .unwrap()
        .expect("claim second baseline job");
    repo.finish_job(second_job_id, "failed", "second failure", false)
        .await
        .unwrap()
        .expect("finish second failed baseline");

    let normal = repo
        .create_job("manual_urls", "normal", &Map::new())
        .await
        .unwrap();
    let normal_id = i64_field(&normal, "id");
    repo.claim_queued_job(normal_id)
        .await
        .unwrap()
        .expect("claim normal job");
    repo.finish_job(normal_id, "completed", "", false)
        .await
        .unwrap()
        .expect("finish normal job");

    let target = repo.get_target(target_id).await.unwrap().unwrap();
    assert_eq!(target["baseline_pending"], json!(true));

    // Only the newest failed baseline job for a pending target is protected.
    assert_eq!(repo.prune_old_jobs(1).await.unwrap(), 1);
    assert!(repo.get_job(first_job_id).await.unwrap().is_none());
    assert!(repo.get_job(second_job_id).await.unwrap().is_some());
    assert!(repo.get_job(normal_id).await.unwrap().is_some());

    db.execute(
        "UPDATE targets SET baseline_pending = 0 WHERE id = ?",
        (target_id,),
    )
    .await
    .unwrap();
    assert_eq!(repo.prune_old_jobs(1).await.unwrap(), 1);
    assert!(repo.get_job(second_job_id).await.unwrap().is_none());
    assert!(repo.get_job(normal_id).await.unwrap().is_some());

    db.close().await.unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
