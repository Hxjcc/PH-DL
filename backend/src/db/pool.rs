//! Async SQLite connection manager with WAL mode, a serialized writer, and
//! dedicated read-only reader connections.
//!
//! Semantics mirror `backend/app/db/database.py`: writer operations are
//! serialized through a `tokio::sync::Mutex`, blocking SQLite work runs on
//! `tokio::task::spawn_blocking`, and file-backed databases use separate
//! `query_only=ON` reader connections for regular and history reads.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, TransactionBehavior};
use serde_json::{Map, Number, Value};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use crate::db::schema::{
    JOB_SUMMARY_URL_LIMIT, MIGRATIONS, SCHEMA_SQL, SCHEMA_VERSION, job_params_summary_json,
};

/// A database row represented with JSON field names and values.
pub type Row = Map<String, Value>;
pub type DbResult<T> = anyhow::Result<T>;

/// A SQLite-compatible bound value used by the async helper methods.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

impl SqlValue {
    fn into_rusqlite(self) -> rusqlite::types::Value {
        match self {
            Self::Null => rusqlite::types::Value::Null,
            Self::Integer(value) => rusqlite::types::Value::Integer(value),
            Self::Real(value) => rusqlite::types::Value::Real(value),
            Self::Text(value) => rusqlite::types::Value::Text(value),
            Self::Blob(value) => rusqlite::types::Value::Blob(value),
        }
    }
}

impl From<Value> for SqlValue {
    fn from(value: Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(value) => Self::Integer(i64::from(value)),
            Value::Number(number) => {
                if let Some(value) = number.as_i64() {
                    Self::Integer(value)
                } else if let Some(value) = number.as_u64() {
                    Self::Integer(value as i64)
                } else if let Some(value) = number.as_f64() {
                    Self::Real(value)
                } else {
                    Self::Null
                }
            }
            Value::String(value) => Self::Text(value),
            other => Self::Text(other.to_string()),
        }
    }
}

impl From<&Value> for SqlValue {
    fn from(value: &Value) -> Self {
        value.clone().into()
    }
}

impl From<&str> for SqlValue {
    fn from(value: &str) -> Self {
        Self::Text(value.to_owned())
    }
}

impl From<String> for SqlValue {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}

impl From<&String> for SqlValue {
    fn from(value: &String) -> Self {
        Self::Text(value.clone())
    }
}

impl From<bool> for SqlValue {
    fn from(value: bool) -> Self {
        Self::Integer(i64::from(value))
    }
}

impl From<i64> for SqlValue {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

macro_rules! impl_int_from {
    ($($ty:ty),* $(,)?) => {
        $(
            impl From<$ty> for SqlValue {
                fn from(value: $ty) -> Self {
                    Self::Integer(value as i64)
                }
            }
        )*
    };
}
impl_int_from!(i8, i16, i32, isize, u8, u16, u32, u64, usize);

impl From<f64> for SqlValue {
    fn from(value: f64) -> Self {
        Self::Real(value)
    }
}

impl From<f32> for SqlValue {
    fn from(value: f32) -> Self {
        Self::Real(f64::from(value))
    }
}

impl<T: Into<SqlValue>> From<Option<T>> for SqlValue {
    fn from(value: Option<T>) -> Self {
        match value {
            Some(value) => value.into(),
            None => Self::Null,
        }
    }
}

impl From<Vec<u8>> for SqlValue {
    fn from(value: Vec<u8>) -> Self {
        Self::Blob(value)
    }
}

/// Parameter list accepted by the async SQL helpers.
#[derive(Debug, Clone, Default)]
pub struct SqlParams(pub Vec<SqlValue>);

impl SqlParams {
    pub fn new(values: Vec<SqlValue>) -> Self {
        Self(values)
    }

    pub fn from_vec<T: Into<SqlValue>>(values: Vec<T>) -> Self {
        Self(values.into_iter().map(Into::into).collect())
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn into_rusqlite(self) -> Vec<rusqlite::types::Value> {
        self.0.into_iter().map(SqlValue::into_rusqlite).collect()
    }
}

impl From<()> for SqlParams {
    fn from(_: ()) -> Self {
        Self(Vec::new())
    }
}

impl<T: Into<SqlValue>> From<Vec<T>> for SqlParams {
    fn from(values: Vec<T>) -> Self {
        Self::from_vec(values)
    }
}

impl<T: Into<SqlValue> + Clone> From<&[T]> for SqlParams {
    fn from(values: &[T]) -> Self {
        Self(values.iter().cloned().map(Into::into).collect())
    }
}

impl<T: Into<SqlValue> + Clone, const N: usize> From<[T; N]> for SqlParams {
    fn from(values: [T; N]) -> Self {
        Self(values.into_iter().map(Into::into).collect())
    }
}

macro_rules! impl_params_tuple {
    ($($name:ident),+) => {
        impl<$($name: Into<SqlValue>),+> From<($($name,)+)> for SqlParams {
            #[allow(non_snake_case)]
            fn from(tuple: ($($name,)+)) -> Self {
                let ($($name,)+) = tuple;
                Self(vec![$($name.into()),+])
            }
        }
    };
}
impl_params_tuple!(A);
impl_params_tuple!(A, B);
impl_params_tuple!(A, B, C);
impl_params_tuple!(A, B, C, D);
impl_params_tuple!(A, B, C, D, E);
impl_params_tuple!(A, B, C, D, E, F);
impl_params_tuple!(A, B, C, D, E, F, G);
impl_params_tuple!(A, B, C, D, E, F, G, H);
impl_params_tuple!(A, B, C, D, E, F, G, H, I);
impl_params_tuple!(A, B, C, D, E, F, G, H, I, J);
impl_params_tuple!(A, B, C, D, E, F, G, H, I, J, K);
impl_params_tuple!(A, B, C, D, E, F, G, H, I, J, K, L);

fn row_to_map(row: &rusqlite::Row<'_>, columns: &[String]) -> rusqlite::Result<Row> {
    let mut result = Row::new();
    for (index, name) in columns.iter().enumerate() {
        let value = match row.get_ref(index)? {
            ValueRef::Null => Value::Null,
            ValueRef::Integer(value) => Value::Number(Number::from(value)),
            ValueRef::Real(value) => Number::from_f64(value)
                .map(Value::Number)
                .unwrap_or(Value::Null),
            ValueRef::Text(bytes) => Value::String(String::from_utf8_lossy(bytes).into_owned()),
            ValueRef::Blob(bytes) => Value::String(String::from_utf8_lossy(bytes).into_owned()),
        };
        result.insert(name.clone(), value);
    }
    Ok(result)
}

/// Synchronously query all rows on a connection inside a transaction closure.
pub fn query_all(
    conn: &Connection,
    sql: &str,
    params: impl Into<SqlParams>,
) -> anyhow::Result<Vec<Row>> {
    let values = params.into().into_rusqlite();
    let mut stmt = conn.prepare(sql)?;
    let columns: Vec<String> = stmt.column_names().into_iter().map(str::to_owned).collect();
    let mut rows = stmt.query(rusqlite::params_from_iter(values.iter()))?;
    let mut result = Vec::new();
    while let Some(row) = rows.next()? {
        result.push(row_to_map(row, &columns)?);
    }
    Ok(result)
}

/// Synchronously query the first row on a connection inside a transaction closure.
pub fn query_opt(
    conn: &Connection,
    sql: &str,
    params: impl Into<SqlParams>,
) -> anyhow::Result<Option<Row>> {
    let values = params.into().into_rusqlite();
    let mut stmt = conn.prepare(sql)?;
    let columns: Vec<String> = stmt.column_names().into_iter().map(str::to_owned).collect();
    let mut rows = stmt.query(rusqlite::params_from_iter(values.iter()))?;
    match rows.next()? {
        Some(row) => Ok(Some(row_to_map(row, &columns)?)),
        None => Ok(None),
    }
}

/// Execute one non-returning statement on a raw connection.
///
/// Returns `(rowcount, last_insert_rowid)`.
pub fn execute_sql(
    conn: &Connection,
    sql: &str,
    params: impl Into<SqlParams>,
) -> anyhow::Result<(usize, i64)> {
    let values = params.into().into_rusqlite();
    let mut stmt = conn.prepare(sql)?;
    let rowcount = stmt.execute(rusqlite::params_from_iter(values.iter()))?;
    Ok((rowcount, conn.last_insert_rowid()))
}

/// Execute a batch of SQL statements (used for schema/migrations/PRAGMAs).
pub fn execute_batch_sql(conn: &Connection, sql: &str) -> anyhow::Result<()> {
    conn.execute_batch(sql)?;
    Ok(())
}

/// Execute the same statement for multiple parameter sets on a raw connection.
pub fn executemany_sql(
    conn: &Connection,
    sql: &str,
    param_rows: &[SqlParams],
) -> anyhow::Result<i64> {
    if param_rows.is_empty() {
        return Ok(0);
    }
    let mut stmt = conn.prepare(sql)?;
    let mut total = 0_i64;
    for row in param_rows {
        let values = row.clone().into_rusqlite();
        total += stmt.execute(rusqlite::params_from_iter(values.iter()))? as i64;
    }
    Ok(total)
}

/// Python-compatible heuristic deciding whether a SQL statement invalidates
/// cached video/target metadata.
pub fn sql_touches_video_meta(sql: &str) -> bool {
    let low = sql.to_lowercase();
    low.contains("videos") || low.contains("targets")
}

struct RawConnections {
    writer: Connection,
    reader: Option<Connection>,
    history_reader: Option<Connection>,
}

struct Connections {
    writer: Arc<AsyncMutex<Connection>>,
    reader: Arc<AsyncMutex<Connection>>,
    history_reader: Option<Arc<AsyncMutex<Connection>>>,
}

struct DatabaseInner {
    db_path: PathBuf,
    conns: Mutex<Option<Arc<Connections>>>,
    video_meta_version: AtomicU64,
}

/// Async SQLite database handle. Cloning shares the same connections and
/// `video_meta_version` counter.
#[derive(Clone)]
pub struct Database {
    inner: Arc<DatabaseInner>,
}

impl Database {
    pub fn new(db_path: impl Into<PathBuf>) -> Self {
        Self {
            inner: Arc::new(DatabaseInner {
                db_path: db_path.into(),
                conns: Mutex::new(None),
                video_meta_version: AtomicU64::new(0),
            }),
        }
    }

    pub fn db_path(&self) -> &Path {
        &self.inner.db_path
    }

    pub fn video_meta_version(&self) -> u64 {
        self.inner.video_meta_version.load(Ordering::SeqCst)
    }

    pub fn video_meta_version_atomic(&self) -> &AtomicU64 {
        &self.inner.video_meta_version
    }

    pub fn bump_video_meta_version(&self) {
        self.inner.video_meta_version.fetch_add(1, Ordering::SeqCst);
    }

    async fn connect_inner(&self) -> anyhow::Result<()> {
        let already_connected = {
            let guard = self
                .inner
                .conns
                .lock()
                .map_err(|_| anyhow!("database state lock poisoned"))?;
            guard.is_some()
        };
        if already_connected {
            return Ok(());
        }
        let path = self.inner.db_path.clone();
        let raw = tokio::task::spawn_blocking(move || open_and_migrate(&path))
            .await
            .map_err(|err| anyhow!("database open task failed: {err}"))??;
        let RawConnections {
            writer,
            reader,
            history_reader,
        } = raw;
        let writer = Arc::new(AsyncMutex::new(writer));
        let reader = match reader {
            Some(conn) => Arc::new(AsyncMutex::new(conn)),
            None => writer.clone(),
        };
        let history_reader = history_reader.map(|conn| Arc::new(AsyncMutex::new(conn)));
        let conns = Arc::new(Connections {
            writer,
            reader,
            history_reader,
        });
        let mut guard = self
            .inner
            .conns
            .lock()
            .map_err(|_| anyhow!("database state lock poisoned"))?;
        if guard.is_none() {
            *guard = Some(conns);
        }
        Ok(())
    }

    /// Open the writer connection, apply pragmas/schema/migrations, and open
    /// the dedicated read-only connections for file-backed databases.
    pub async fn connect(&self) -> anyhow::Result<()> {
        self.connect_inner().await
    }

    pub async fn close(&self) -> anyhow::Result<()> {
        let conns = {
            let mut guard = self
                .inner
                .conns
                .lock()
                .map_err(|_| anyhow!("database state lock poisoned"))?;
            guard.take()
        };
        if let Some(conns) = conns {
            tokio::task::spawn_blocking(move || {
                let conns = conns.clone_ref();
                drop(conns.history_reader);
                if !Arc::ptr_eq(&conns.reader, &conns.writer) {
                    drop(conns.reader);
                }
                drop(conns.writer);
            })
            .await
            .ok();
        }
        Ok(())
    }

    fn connections(&self) -> anyhow::Result<Arc<Connections>> {
        let guard = self
            .inner
            .conns
            .lock()
            .map_err(|_| anyhow!("database state lock poisoned"))?;
        guard
            .clone()
            .ok_or_else(|| anyhow!("Database is not connected"))
    }

    /// Execute a blocking closure against the writer inside an exclusive
    /// transaction. `touches_video_meta` controls cache-version invalidation.
    pub async fn with_write_tx_opts<T, F>(
        &self,
        f: F,
        touches_video_meta: bool,
        deferred: bool,
    ) -> anyhow::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> anyhow::Result<T> + Send + 'static,
    {
        let conns = self.connections()?;
        let writer = conns.writer.clone();
        let mut guard: OwnedMutexGuard<Connection> = writer.lock_owned().await;
        let db = self.clone();
        let outcome = tokio::task::spawn_blocking(move || -> anyhow::Result<T> {
            let behavior = if deferred {
                TransactionBehavior::Deferred
            } else {
                TransactionBehavior::Immediate
            };
            let tx = guard.transaction_with_behavior(behavior)?;
            let conn: &Connection = &tx;
            let value = f(conn)?;
            tx.commit()?;
            // Bump the cache version while the writer connection lock is still
            // held, after COMMIT succeeded. If the awaiting task is cancelled
            // here, the blocking closure still finishes and invalidates caches.
            if touches_video_meta {
                db.bump_video_meta_version();
            }
            Ok(value)
        })
        .await;
        flatten_blocking(outcome)
    }

    /// Transactional writer helper with default invalidation behavior.
    pub async fn with_write_tx<T, F>(&self, f: F) -> anyhow::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> anyhow::Result<T> + Send + 'static,
    {
        self.with_write_tx_opts(f, true, false).await
    }

    async fn with_reader<T, F>(&self, history: bool, f: F) -> anyhow::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> anyhow::Result<T> + Send + 'static,
    {
        let conns = self.connections()?;
        let chosen = if history {
            conns
                .history_reader
                .as_ref()
                .unwrap_or(&conns.reader)
                .clone()
        } else {
            conns.reader.clone()
        };
        let shared_with_writer = Arc::ptr_eq(&chosen, &conns.writer);
        let guard = chosen.lock_owned().await;
        let outcome = tokio::task::spawn_blocking(move || -> anyhow::Result<T> {
            let guard = guard;
            let conn: &Connection = &guard;
            if !shared_with_writer {
                conn.execute_batch("BEGIN DEFERRED")?;
            }
            let result = f(conn);
            if !shared_with_writer {
                let _ = conn.execute_batch("ROLLBACK");
            }
            result
        })
        .await;
        flatten_blocking(outcome)
    }

    /// Read inside a deferred transaction on the regular read-only connection.
    pub async fn with_read<T, F>(&self, f: F) -> anyhow::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> anyhow::Result<T> + Send + 'static,
    {
        self.with_reader(false, f).await
    }

    /// Read inside a deferred transaction on the dedicated history reader.
    pub async fn with_history_read<T, F>(&self, f: F) -> anyhow::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> anyhow::Result<T> + Send + 'static,
    {
        self.with_reader(true, f).await
    }

    pub async fn shrink_memory(&self) -> anyhow::Result<()> {
        let conns = self.connections()?;
        let mut targets = vec![conns.writer.clone()];
        if !Arc::ptr_eq(&conns.reader, &conns.writer) {
            targets.push(conns.reader.clone());
        }
        if let Some(history) = &conns.history_reader {
            targets.push(history.clone());
        }
        for target in targets {
            let guard = target.lock_owned().await;
            tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
                let conn: &Connection = &guard;
                conn.execute_batch("PRAGMA shrink_memory")?;
                Ok(())
            })
            .await
            .map_err(|err| anyhow!("shrink_memory task failed: {err}"))??;
        }
        Ok(())
    }

    pub async fn fetch_one(
        &self,
        sql: &str,
        params: impl Into<SqlParams>,
    ) -> anyhow::Result<Option<Row>> {
        let params = params.into();
        let conns = self.connections()?;
        let reader = conns.reader.clone();
        let guard = reader.lock_owned().await;
        let sql = sql.to_owned();
        let outcome = tokio::task::spawn_blocking(move || -> anyhow::Result<Option<Row>> {
            let conn: &Connection = &guard;
            query_opt(conn, &sql, params)
        })
        .await;
        flatten_blocking(outcome)
    }

    pub async fn fetch_all(
        &self,
        sql: &str,
        params: impl Into<SqlParams>,
    ) -> anyhow::Result<Vec<Row>> {
        let params = params.into();
        let conns = self.connections()?;
        let reader = conns.reader.clone();
        let guard = reader.lock_owned().await;
        let sql = sql.to_owned();
        let outcome = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<Row>> {
            let conn: &Connection = &guard;
            query_all(conn, &sql, params)
        })
        .await;
        flatten_blocking(outcome)
    }

    /// Execute a single SQL statement on the serialized writer.
    ///
    /// Mirrors Python `Database.execute`: returns `last_insert_rowid()` unless
    /// `return_rowcount` is true, and invalidates video metadata caches when
    /// the statement touches `videos`/`targets` and changed rows.
    pub async fn execute_with_options(
        &self,
        sql: &str,
        params: impl Into<SqlParams>,
        touches_video_meta: Option<bool>,
        return_rowcount: bool,
    ) -> anyhow::Result<i64> {
        let params = params.into();
        let should_bump = touches_video_meta.unwrap_or_else(|| sql_touches_video_meta(sql));
        let conns = self.connections()?;
        let writer = conns.writer.clone();
        let guard = writer.lock_owned().await;
        let sql = sql.to_owned();
        let db = self.clone();
        let outcome = tokio::task::spawn_blocking(move || -> anyhow::Result<(usize, i64)> {
            let conn: &Connection = &guard;
            let (rowcount, last_id) = execute_sql(conn, &sql, params)?;
            // Only invalidate after the statement succeeded and changed rows,
            // before the writer lock is released (cancellation-safe).
            if should_bump && rowcount != 0 {
                db.bump_video_meta_version();
            }
            Ok((rowcount, last_id))
        })
        .await;
        let (rowcount, last_id) = flatten_blocking(outcome)?;
        Ok(if return_rowcount {
            rowcount as i64
        } else {
            last_id
        })
    }

    pub async fn execute(&self, sql: &str, params: impl Into<SqlParams>) -> anyhow::Result<i64> {
        self.execute_with_options(sql, params, None, false).await
    }

    pub async fn execute_returning(
        &self,
        sql: &str,
        params: impl Into<SqlParams>,
    ) -> anyhow::Result<Option<Row>> {
        let params = params.into();
        let touches_meta = sql_touches_video_meta(sql);
        let conns = self.connections()?;
        let writer = conns.writer.clone();
        let guard = writer.lock_owned().await;
        let sql = sql.to_owned();
        let db = self.clone();
        let outcome = tokio::task::spawn_blocking(move || -> anyhow::Result<Option<Row>> {
            let conn: &Connection = &guard;
            let row = query_opt(conn, &sql, params)?;
            // Keep the historical invalidation condition (any successful
            // statement mentioning videos/targets) but bump while still
            // holding the writer lock so cancellation cannot lose it.
            if touches_meta {
                db.bump_video_meta_version();
            }
            Ok(row)
        })
        .await;
        flatten_blocking(outcome)
    }

    pub async fn executemany<I, P>(&self, sql: &str, param_rows: I) -> anyhow::Result<i64>
    where
        I: IntoIterator<Item = P>,
        P: Into<SqlParams>,
    {
        let rows: Vec<SqlParams> = param_rows.into_iter().map(Into::into).collect();
        let touches_meta = sql_touches_video_meta(sql);
        let sql = sql.to_owned();
        self.with_write_tx_opts(
            move |conn| -> anyhow::Result<i64> {
                if rows.is_empty() {
                    return Ok(0);
                }
                let mut stmt = conn.prepare(&sql)?;
                let mut total = 0_i64;
                for row in rows {
                    let values = row.into_rusqlite();
                    total += stmt.execute(rusqlite::params_from_iter(values.iter()))? as i64;
                }
                Ok(total)
            },
            touches_meta,
            false,
        )
        .await
    }

    pub async fn schema_version(&self) -> anyhow::Result<i64> {
        let conns = self.connections()?;
        let writer = conns.writer.clone();
        let guard = writer.lock_owned().await;
        tokio::task::spawn_blocking(move || -> anyhow::Result<i64> {
            let conn: &Connection = &guard;
            let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
            Ok(version)
        })
        .await
        .map_err(|err| anyhow!("schema_version task failed: {err}"))?
    }
}

impl Connections {
    fn clone_ref(&self) -> Connections {
        Connections {
            writer: self.writer.clone(),
            reader: self.reader.clone(),
            history_reader: self.history_reader.clone(),
        }
    }
}

fn flatten_blocking<T>(
    outcome: Result<anyhow::Result<T>, tokio::task::JoinError>,
) -> anyhow::Result<T> {
    match outcome {
        Ok(result) => result,
        Err(err) => Err(anyhow!("blocking database task failed: {err}")),
    }
}

fn get_user_version(conn: &Connection) -> anyhow::Result<i64> {
    Ok(conn.query_row("PRAGMA user_version", [], |row| row.get(0))?)
}

fn open_and_migrate(path: &Path) -> anyhow::Result<RawConnections> {
    let memory = path == Path::new(":memory:");
    if !memory
        && let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create data directory {}", parent.display()))?;
    }
    let mut writer = Connection::open(path)?;
    writer.busy_timeout(Duration::from_millis(10_000))?;
    let current = get_user_version(&writer)?;
    if current > SCHEMA_VERSION {
        bail!(
            "数据库版本为 {current}，当前程序最高支持 {SCHEMA_VERSION}，请升级程序或恢复匹配备份。"
        );
    }
    writer.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON; \
         PRAGMA busy_timeout=10000; PRAGMA journal_size_limit=16777216;",
    )?;
    writer.execute_batch(SCHEMA_SQL)?;
    run_migrations(&mut writer)?;
    if memory {
        Ok(RawConnections {
            writer,
            reader: None,
            history_reader: None,
        })
    } else {
        let reader = open_reader(path)?;
        let history_reader = open_reader(path)?;
        Ok(RawConnections {
            writer,
            reader: Some(reader),
            history_reader: Some(history_reader),
        })
    }
}

fn open_reader(path: &Path) -> anyhow::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_millis(10_000))?;
    conn.execute_batch(
        "PRAGMA query_only=ON; PRAGMA busy_timeout=10000; PRAGMA journal_size_limit=16777216;",
    )?;
    Ok(conn)
}

fn run_migrations(writer: &mut Connection) -> anyhow::Result<()> {
    let mut current = get_user_version(writer)?;
    if current == 0 {
        current = 1;
        writer.execute_batch("PRAGMA user_version = 1")?;
    }
    let mut migrations: Vec<(i64, &[&str])> = MIGRATIONS.to_vec();
    migrations.sort_by_key(|(version, _)| *version);
    for (target_version, statements) in migrations {
        if target_version <= current {
            continue;
        }
        let tx = writer.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for statement in statements {
            tx.execute_batch(statement)
                .with_context(|| format!("failed to apply migration v{target_version}"))?;
        }
        if target_version == 20 {
            backfill_job_summaries(&tx)?;
        }
        tx.execute_batch(&format!("PRAGMA user_version = {target_version}"))?;
        tx.commit()?;
        current = target_version;
    }
    if current < SCHEMA_VERSION {
        writer.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))?;
    }
    Ok(())
}

fn backfill_job_summaries(conn: &Connection) -> anyhow::Result<()> {
    // Keep only one large URL list alive and finish each SELECT before mutating jobs.
    let mut stmt = conn.prepare(
        "SELECT id, params_json FROM jobs WHERE id >= ? AND CASE WHEN json_valid(params_json) \
         THEN json_array_length(params_json, '$.urls') > ? ELSE 0 END ORDER BY id LIMIT 1",
    )?;
    let mut next_id = Some(i64::MIN);
    while let Some(cursor) = next_id {
        let next = {
            let mut rows = stmt.query([cursor, JOB_SUMMARY_URL_LIMIT as i64])?;
            let Some(row) = rows.next()? else {
                break;
            };
            (row.get::<_, i64>(0)?, row.get::<_, String>(1)?)
        };
        let (job_id, params_json) = next;
        next_id = job_id.checked_add(1);
        let parsed: Value = serde_json::from_str(&params_json)
            .with_context(|| format!("invalid params_json for job {job_id} during v20 backfill"))?;
        let Some(params) = parsed.as_object() else {
            continue;
        };
        let summary = job_params_summary_json(params);
        execute_sql(
            conn,
            "UPDATE jobs SET params_summary_json=? WHERE id=?",
            (summary, job_id),
        )?;
    }
    Ok(())
}

/// Macro helper for building heterogeneous SQL parameter vectors.
#[macro_export]
macro_rules! sql_params {
    ($($value:expr),* $(,)?) => {
        $crate::db::pool::SqlParams::new(vec![$($crate::db::pool::SqlValue::from($value)),*])
    };
}
