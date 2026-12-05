//! The adapter's durable outbound spool (CHANNEL-DSH §6.4; ADR-133 D3).
//!
//! `send()` is store-and-forward: it inserts one row into
//! `<state_dir>/outbox.sqlite` and returns a receipt immediately — the
//! durability point is the insert, not the bridge's acknowledgement. A
//! per-channel FIFO flusher drains due rows over `POST /v1/send`; a bridge
//! outage leaves the rows for the next attempt (bounded by `attempts`
//! backoff), never loses them.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rusqlite::{Connection, params};

/// The spool's row bound (§6.4); beyond it `send()` answers
/// `Unavailable` so the kernel's outbox retries instead of dropping.
pub const SPOOL_MAX_ROWS: usize = 2000;

const BUSY_TIMEOUT_MS: u64 = 5_000;

/// One due spool row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingRow {
    pub client_id: String,
    pub conversation: String,
    pub text: String,
    pub created_at_ms: u64,
    pub attempts: u32,
    pub next_attempt_ms: u64,
    pub last_error: Option<String>,
}

/// Honest spool failures: `Full` is the kernel-visible bound, everything
/// else is "the spool cannot be used right now".
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SpoolError {
    #[error("dsh spool is full ({0} pending deliveries)")]
    Full(usize),
    #[error("dsh spool unavailable: {0}")]
    Unavailable(String),
}

impl From<rusqlite::Error> for SpoolError {
    fn from(error: rusqlite::Error) -> Self {
        SpoolError::Unavailable(error.to_string())
    }
}

/// The SQLite spool. Cheap to clone (an `Arc` inside); every operation is a
/// short synchronous transaction against one connection.
#[derive(Clone)]
pub struct Spool {
    conn: Arc<Mutex<Connection>>,
    path: PathBuf,
    retention_ms: u64,
}

impl Spool {
    /// Opens (and creates) `<state_dir>/outbox.sqlite` and its table.
    pub fn open(state_dir: &Path, retention: Duration) -> Result<Self, SpoolError> {
        std::fs::create_dir_all(state_dir).map_err(|error| {
            SpoolError::Unavailable(format!(
                "cannot create the spool directory {}: {error}",
                state_dir.display()
            ))
        })?;
        let path = state_dir.join("outbox.sqlite");
        let conn = Connection::open(&path).map_err(|error| {
            SpoolError::Unavailable(format!("cannot open {}: {error}", path.display()))
        })?;
        conn.busy_timeout(Duration::from_millis(BUSY_TIMEOUT_MS))?;
        let _: String = conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS pending (
                client_id TEXT PRIMARY KEY,
                conversation TEXT NOT NULL,
                text TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_ms INTEGER NOT NULL DEFAULT 0,
                last_error TEXT
            )",
        )?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            path,
            retention_ms: retention.as_millis() as u64,
        })
    }

    /// The spool file path (diagnostics).
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Inserts one delivery. A repeated `client_id` is a no-op: the keyed
    /// retry finds the row that is already spooled (and the bridge dedupes
    /// the send by the same id).
    pub fn insert(
        &self,
        client_id: &str,
        conversation: &str,
        text: &str,
        created_at_ms: u64,
    ) -> Result<(), SpoolError> {
        let conn = self.lock();
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM pending", [], |row| row.get(0))?;
        if count < 0 || count as usize >= SPOOL_MAX_ROWS {
            return Err(SpoolError::Full(SPOOL_MAX_ROWS));
        }
        conn.execute(
            "INSERT OR IGNORE INTO pending (client_id, conversation, text, created_at_ms, attempts, next_attempt_ms)
             VALUES (?1, ?2, ?3, ?4, 0, 0)",
            params![client_id, conversation, text, created_at_ms as i64],
        )?;
        Ok(())
    }

    /// The due rows in FIFO order (oldest first).
    pub fn due(&self, now_ms: u64, limit: usize) -> Result<Vec<PendingRow>, SpoolError> {
        let conn = self.lock();
        let mut statement = conn.prepare(
            "SELECT client_id, conversation, text, created_at_ms, attempts, next_attempt_ms, last_error
             FROM pending
             WHERE next_attempt_ms <= ?1
             ORDER BY created_at_ms ASC, client_id ASC
             LIMIT ?2",
        )?;
        let rows = statement.query_map(params![now_ms as i64, limit as i64], |row| {
            Ok(PendingRow {
                client_id: row.get(0)?,
                conversation: row.get(1)?,
                text: row.get(2)?,
                created_at_ms: row.get::<_, i64>(3)?.max(0) as u64,
                attempts: row.get::<_, i64>(4)?.max(0) as u32,
                next_attempt_ms: row.get::<_, i64>(5)?.max(0) as u64,
                last_error: row.get(6)?,
            })
        })?;
        let mut due = Vec::new();
        for row in rows {
            due.push(row?);
        }
        Ok(due)
    }

    /// Removes a delivered (or permanently refused) row.
    pub fn remove(&self, client_id: &str) -> Result<(), SpoolError> {
        let conn = self.lock();
        conn.execute(
            "DELETE FROM pending WHERE client_id = ?1",
            params![client_id],
        )?;
        Ok(())
    }

    /// Records a failed attempt: the next attempt time and the reason.
    pub fn record_failure(
        &self,
        client_id: &str,
        attempts: u32,
        next_attempt_ms: u64,
        last_error: &str,
    ) -> Result<(), SpoolError> {
        let conn = self.lock();
        conn.execute(
            "UPDATE pending SET attempts = ?2, next_attempt_ms = ?3, last_error = ?4
             WHERE client_id = ?1",
            params![
                client_id,
                attempts as i64,
                next_attempt_ms as i64,
                last_error
            ],
        )?;
        Ok(())
    }

    /// Drops rows past `spool_retention` (honest loss with an audit line).
    pub fn purge(&self, now_ms: u64) -> Result<usize, SpoolError> {
        let cutoff = now_ms.saturating_sub(self.retention_ms);
        let conn = self.lock();
        let removed = conn.execute(
            "DELETE FROM pending WHERE created_at_ms < ?1",
            params![cutoff as i64],
        )?;
        Ok(removed)
    }

    /// How many rows are spooled (diagnostics/tests).
    pub fn count(&self) -> Result<usize, SpoolError> {
        let conn = self.lock();
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM pending", [], |row| row.get(0))?;
        Ok(count.max(0) as usize)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().expect("dsh spool lock")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spool() -> Spool {
        let dir = std::env::temp_dir().join(format!("kian-dsh-spool-{}", uuid::Uuid::new_v4()));
        Spool::open(&dir, Duration::from_secs(7 * 24 * 60 * 60)).expect("spool opens")
    }

    #[test]
    fn a_row_round_trips() {
        let spool = spool();
        spool
            .insert("cid-1", "main", "hello", 1_000)
            .expect("insert");
        let due = spool.due(1_000, 10).expect("due");
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].client_id, "cid-1");
        assert_eq!(due[0].conversation, "main");
        assert_eq!(due[0].text, "hello");
        assert_eq!(due[0].attempts, 0);
        spool.remove("cid-1").expect("remove");
        assert_eq!(spool.count().expect("count"), 0);
    }

    #[test]
    fn a_repeated_client_id_does_not_duplicate_the_row() {
        let spool = spool();
        spool
            .insert("key:abc", "main", "hello", 1_000)
            .expect("first");
        spool
            .insert("key:abc", "main", "hello", 1_000)
            .expect("second");
        assert_eq!(spool.count().expect("count"), 1);
    }

    #[test]
    fn a_future_attempt_is_not_due() {
        let spool = spool();
        spool
            .insert("cid-1", "main", "hello", 1_000)
            .expect("insert");
        spool
            .record_failure("cid-1", 1, 5_000, "bridge unreachable")
            .expect("record failure");
        assert!(spool.due(1_000, 10).expect("due").is_empty());
        let due = spool.due(5_000, 10).expect("due");
        assert_eq!(due[0].attempts, 1);
        assert_eq!(due[0].last_error.as_deref(), Some("bridge unreachable"));
    }

    #[test]
    fn the_row_bound_is_an_honest_refusal() {
        let spool = spool();
        for index in 0..SPOOL_MAX_ROWS {
            spool
                .insert(&format!("cid-{index}"), "main", "hello", 1_000)
                .expect("insert within the bound");
        }
        let refused = spool
            .insert("cid-over", "main", "hello", 1_000)
            .expect_err("the bound refuses");
        assert!(matches!(refused, SpoolError::Full(SPOOL_MAX_ROWS)));
    }

    #[test]
    fn rows_past_retention_are_purged() {
        let spool = spool();
        spool.insert("cid-1", "main", "old", 1_000).expect("insert");
        let now = 1_000 + 8 * 24 * 60 * 60 * 1_000;
        assert_eq!(spool.purge(now).expect("purge"), 1);
        assert_eq!(spool.count().expect("count"), 0);
    }
}
