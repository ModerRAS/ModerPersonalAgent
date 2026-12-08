//! SQLite 是事实来源。所有写操作进入单一写入器，读操作使用独立连接池。
//! 独立业务事务不会被合并进同一个 SQLite 事务。

mod backup;
mod error;
mod settings;

pub mod repo;

pub use backup::{create_backup, restore_backup, BackupManifest};

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Connection, SqliteConnection, SqlitePool};
use tokio::sync::{mpsc, oneshot, Notify};

pub use error::DbError;
pub use settings::DatabaseSettings;

#[cfg(test)]
mod reliability_tests;
#[cfg(test)]
mod tests;

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

trait Job: Send {
    fn run(self: Box<Self>, conn: SqliteConnection) -> BoxFuture<SqliteConnection>;
}

impl<F, Fut> Job for F
where
    F: FnOnce(SqliteConnection) -> Fut + Send + 'static,
    Fut: Future<Output = SqliteConnection> + Send + 'static,
{
    fn run(self: Box<Self>, conn: SqliteConnection) -> BoxFuture<SqliteConnection> {
        Box::pin((*self)(conn))
    }
}

enum WriterMsg {
    Job(Box<dyn Job>),
    Shutdown(oneshot::Sender<()>),
}

struct StopFlag {
    stopped: AtomicBool,
    notify: Notify,
}

struct WriterStats {
    cycles: AtomicU64,
}

#[derive(Clone)]
pub struct Database {
    writer: mpsc::Sender<WriterMsg>,
    read_pool: SqlitePool,
    stop: Arc<StopFlag>,
    #[allow(dead_code)]
    stats: Arc<WriterStats>,
}

impl Database {
    pub async fn connect(settings: &DatabaseSettings) -> Result<Self, DbError> {
        if settings.batch_size == 0 {
            return Err(DbError::Invalid("batch_size 必须大于 0".into()));
        }
        if let Some(parent) = settings.path.parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent)
                    .await
                    .map_err(|err| DbError::Io(err.to_string()))?;
            }
        }
        let options = connect_options(settings)?;
        let mut migrating = SqliteConnection::connect_with(&options)
            .await
            .map_err(DbError::from)?;
        sqlx::migrate!("./migrations")
            .run(&mut migrating)
            .await
            .map_err(|err| DbError::Migrate(err.to_string()))?;
        drop(migrating);

        let read_pool = SqlitePoolOptions::new()
            .max_connections(settings.read_pool_size)
            .connect_with(options.clone())
            .await
            .map_err(DbError::from)?;

        let (tx, rx) = mpsc::channel(settings.writer_queue_capacity);
        let stop = Arc::new(StopFlag {
            stopped: AtomicBool::new(false),
            notify: Notify::new(),
        });
        let stats = Arc::new(WriterStats {
            cycles: AtomicU64::new(0),
        });
        let stop_flag = Arc::clone(&stop);
        let actor_options = options.clone();
        let batch_size = settings.batch_size;
        let batch_interval = Duration::from_millis(settings.batch_interval_ms);
        let actor_stats = Arc::clone(&stats);
        tokio::spawn(async move {
            let _guard = ExitGuard(stop_flag);
            writer_loop(actor_options, rx, batch_size, batch_interval, actor_stats).await;
        });

        Ok(Self {
            writer: tx,
            read_pool,
            stop,
            stats,
        })
    }

    pub fn read_pool(&self) -> &SqlitePool {
        &self.read_pool
    }

    pub fn writer_queue_depth(&self) -> usize {
        self.writer
            .max_capacity()
            .saturating_sub(self.writer.capacity())
    }

    #[cfg(test)]
    pub(crate) fn writer_cycles(&self) -> u64 {
        self.stats.cycles.load(Ordering::Relaxed)
    }

    pub async fn write<T, F, Fut>(&self, operation: F) -> Result<T, DbError>
    where
        T: Send + 'static,
        F: FnOnce(SqliteConnection) -> Fut + Send + 'static,
        Fut: Future<Output = (SqliteConnection, Result<T, DbError>)> + Send + 'static,
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        let job = move |conn: SqliteConnection| async move {
            let (conn, result) = operation(conn).await;
            let _ = reply_tx.send(result);
            conn
        };
        self.writer
            .send(WriterMsg::Job(Box::new(job)))
            .await
            .map_err(|_| DbError::WriterClosed)?;
        reply_rx.await.map_err(|_| DbError::WriterClosed)?
    }

    pub async fn ping(&self) -> Result<(), DbError> {
        sqlx::query("SELECT 1")
            .execute(&self.read_pool)
            .await
            .map(|_| ())
            .map_err(DbError::from)
    }

    pub async fn checkpoint(&self) -> Result<(), DbError> {
        self.write(|mut conn| async move {
            let result = sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
                .fetch_optional(&mut conn)
                .await
                .map(|_| ())
                .map_err(DbError::from);
            (conn, result)
        })
        .await
    }

    /// 停止写入器并关闭读连接。只应在进程退出或测试结束时调用一次。
    pub async fn close(&self) {
        let waiter = self.stop.notify.notified();
        if self.stop.stopped.load(Ordering::SeqCst) {
            self.read_pool.close().await;
            return;
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        if self.writer.send(WriterMsg::Shutdown(ack_tx)).await.is_err() {
            self.read_pool.close().await;
            return;
        }
        tokio::select! {
            _ = ack_rx => {}
            _ = waiter => {}
        }
        self.read_pool.close().await;
    }
}

struct ExitGuard(Arc<StopFlag>);

impl Drop for ExitGuard {
    fn drop(&mut self) {
        self.0.stopped.store(true, Ordering::SeqCst);
        self.0.notify.notify_waiters();
    }
}

async fn writer_loop(
    options: SqliteConnectOptions,
    mut rx: mpsc::Receiver<WriterMsg>,
    batch_size: usize,
    batch_interval: Duration,
    stats: Arc<WriterStats>,
) {
    let mut conn = match SqliteConnection::connect_with(&options).await {
        Ok(conn) => conn,
        Err(err) => {
            tracing::error!(error = %err, "数据库写入连接失败");
            return;
        }
    };
    while let Some(message) = rx.recv().await {
        match apply_writer_message(&options, conn, message).await {
            None => break,
            Some(next) => conn = next,
        }
        stats.cycles.fetch_add(1, Ordering::Relaxed);
        let deadline = std::time::Instant::now() + batch_interval;
        let mut taken = 1usize;
        while taken < batch_size {
            let message = match rx.try_recv() {
                Ok(message) => message,
                Err(mpsc::error::TryRecvError::Empty) => {
                    if batch_interval.is_zero() {
                        break;
                    }
                    let left = deadline.saturating_duration_since(std::time::Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    match tokio::time::timeout(left, rx.recv()).await {
                        Ok(Some(message)) => message,
                        _ => break,
                    }
                }
                Err(mpsc::error::TryRecvError::Disconnected) => return,
            };
            match apply_writer_message(&options, conn, message).await {
                None => return,
                Some(next) => conn = next,
            }
            taken += 1;
        }
    }
}

/// 执行一条写入。关闭或无法重新打开连接时返回 `None`。
async fn apply_writer_message(
    options: &SqliteConnectOptions,
    conn: SqliteConnection,
    message: WriterMsg,
) -> Option<SqliteConnection> {
    match message {
        WriterMsg::Shutdown(ack) => {
            drop(conn);
            let _ = ack.send(());
            None
        }
        WriterMsg::Job(job) => {
            let run = AssertUnwindSafe(job.run(conn));
            match run.catch_unwind().await {
                Ok(returned) => Some(returned),
                Err(payload) => {
                    let message = panic_message(&payload);
                    tracing::error!(%message, "数据库写入任务 panic，正在重新打开连接");
                    match SqliteConnection::connect_with(options).await {
                        Ok(conn) => Some(conn),
                        Err(err) => {
                            tracing::error!(error = %err, "重新打开数据库失败，写入器退出");
                            None
                        }
                    }
                }
            }
        }
    }
}

fn panic_message(payload: &Box<dyn std::any::Any + Send>) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            payload
                .downcast_ref::<&str>()
                .map(|value| (*value).to_string())
        })
        .unwrap_or_else(|| "unknown panic".to_string())
}

fn connect_options(settings: &DatabaseSettings) -> Result<SqliteConnectOptions, DbError> {
    let synchronous = match settings.synchronous.as_str() {
        "FULL" => SqliteSynchronous::Full,
        "OFF" => SqliteSynchronous::Off,
        "NORMAL" => SqliteSynchronous::Normal,
        other => {
            return Err(DbError::Invalid(format!(
                "不支持的 synchronous 模式：{other}"
            )))
        }
    };
    Ok(SqliteConnectOptions::new()
        .filename(Path::new(&settings.path))
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(synchronous)
        .busy_timeout(Duration::from_millis(settings.busy_timeout_ms))
        .foreign_keys(true)
        .pragma("temp_store", "MEMORY")
        .pragma(
            "wal_autocheckpoint",
            settings.wal_autocheckpoint_pages.to_string(),
        ))
}
