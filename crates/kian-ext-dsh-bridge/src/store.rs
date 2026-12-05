//! Durable bridge state: SQLite (WAL) rows, the generation marker, the
//! exclusive-seq cursor discipline and retention pruning (CHANNEL-DSH section
//! 3.4, section 9).
//!
//! The bridge keeps one append-only seq space shared by both directions; an
//! in row is a message DSH sent us, an out row is a message we were asked to
//! send. The adapter owns the cursor; the bridge only answers pages, never
//! rewinds a cursor it did not mint, and reports a gap instead of pretending
//! pruned rows never existed.

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, params};
use thiserror::Error;

use crate::config::Retention;

/// since_seq=0 replays at most this many trailing rows (CHANNEL-DSH section
/// 3.2: the bounded catchup window; not a config key).
pub const CATCHUP_ROWS: u64 = 200;

/// The direction a row travels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// DSH to the kernel (the adapter's GET /v1/updates).
    In,
    /// The kernel to DSH (POST /v1/send).
    Out,
}

impl Direction {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::In => "in",
            Self::Out => "out",
        }
    }
}

/// Which directions a page covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// GET /v1/updates: inbound rows only.
    In,
    /// GET /v1/panel/updates: the panel timeline, both directions.
    Both,
}

impl Scope {
    const fn predicate(self) -> &'static str {
        match self {
            Self::In => "direction = 'in'",
            Self::Both => "1 = 1",
        }
    }
}

/// One durable row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub seq: u64,
    pub direction: Direction,
    pub conversation: String,
    pub text: String,
    pub created_at_ms: i64,
    pub client_id: Option<String>,
    pub event_id: Option<String>,
    pub message_id: Option<String>,
}

/// One page of rows plus its exclusive cursor.
#[derive(Debug, Clone)]
pub struct Page {
    pub rows: Vec<Row>,
    pub next_seq: u64,
    pub has_more: bool,
    pub gap: bool,
}

/// The outcome of an inbound insert (POST /v1/panel/send).
#[derive(Debug, Clone)]
pub struct InRecord {
    pub seq: u64,
    pub event_id: String,
    pub created_at_ms: i64,
    pub deduplicated: bool,
}

/// The outcome of an outbound insert (POST /v1/send).
#[derive(Debug, Clone)]
pub struct OutRecord {
    pub seq: u64,
    pub message_id: String,
    pub created_at_ms: i64,
    pub deduplicated: bool,
}

/// What health reports for the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Queue {
    pub in_pending: u64,
    pub out_pending: u64,
    pub oldest_in_missing_since_ms: Option<i64>,
}

/// The bridge store. One connection behind a mutex: the bridge is a
/// low-traffic daemon and every write is a short transaction.
#[derive(Debug)]
pub struct Store {
    conn: Mutex<Connection>,
    state_dir: PathBuf,
    generation: String,
    retention: Retention,
    in_total: AtomicU64,
    out_total: AtomicU64,
    position: AtomicU64,
}

impl Store {
    /// Opens (or creates) the database in state_dir, applies the pragmas and
    /// schema, resolves the generation marker and prunes expired rows.
    pub fn open(state_dir: &Path, retention: Retention, now_ms: i64) -> Result<Self, StoreError> {
        std::fs::create_dir_all(state_dir)?;
        let db_path = state_dir.join("bridge.db");
        let conn = Connection::open(&db_path)?;
        conn.busy_timeout(Duration::from_millis(5_000))?;
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")?;
        conn.execute_batch(SCHEMA)?;

        let file_generation = read_generation_file(state_dir);
        let meta_generation: Option<String> = conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'generation'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        let generation = match (file_generation, meta_generation) {
            (Some(file), Some(meta)) if file == meta => file,
            (None, Some(meta)) if !meta.is_empty() => {
                persist_generation_file(state_dir, &meta)?;
                meta
            }
            _ => mint_generation(state_dir, &conn)?,
        };

        let in_total = read_meta_counter(&conn, "in_total")?;
        let out_total = read_meta_counter(&conn, "out_total")?;
        let position = read_position(&conn)?;

        let store = Self {
            conn: Mutex::new(conn),
            state_dir: state_dir.to_path_buf(),
            generation,
            retention,
            in_total: AtomicU64::new(in_total),
            out_total: AtomicU64::new(out_total),
            position: AtomicU64::new(position),
        };
        store.prune(now_ms)?;
        Ok(store)
    }

    /// The bridge generation (identifies this database instance).
    #[must_use]
    pub fn generation(&self) -> &str {
        &self.generation
    }

    /// The database path.
    #[must_use]
    pub fn database_path(&self) -> PathBuf {
        self.state_dir.join("bridge.db")
    }

    /// The bridge position: the highest seq this database has ever served
    /// (durable across pruning via the AUTOINCREMENT high-water mark).
    #[must_use]
    pub fn position(&self) -> u64 {
        self.position.load(Ordering::SeqCst)
    }

    /// Database-lifetime inbound row counter.
    #[must_use]
    pub fn in_total(&self) -> u64 {
        self.in_total.load(Ordering::SeqCst)
    }

    /// Database-lifetime outbound row counter.
    #[must_use]
    pub fn out_total(&self) -> u64 {
        self.out_total.load(Ordering::SeqCst)
    }

    /// Inserts an outbound row, or returns the recorded row for a known
    /// client_id (dedupe survives restart because it is the unique index).
    pub fn insert_out(
        &self,
        client_id: &str,
        conversation: &str,
        text: &str,
        created_at_ms: i64,
    ) -> Result<OutRecord, StoreError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let existing: Option<(i64, String, i64)> = tx
            .query_row(
                "SELECT seq, message_id, created_at_ms FROM bridge_rows WHERE direction = 'out' AND client_id = ?1",
                params![client_id],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?;
        if let Some((seq, message_id, created_at_ms)) = existing {
            return Ok(OutRecord {
                seq: u64_from(seq),
                message_id,
                created_at_ms,
                deduplicated: true,
            });
        }
        let message_id = format!("dsh/{client_id}");
        tx.execute(
            "INSERT INTO bridge_rows (direction, conversation, text, created_at_ms, client_id, message_id) VALUES ('out', ?1, ?2, ?3, ?4, ?5)",
            params![conversation, text, created_at_ms, client_id, message_id],
        )?;
        let seq = u64_from(tx.last_insert_rowid());
        let out_total = bump_meta_counter(&tx, "out_total")?;
        tx.commit()?;
        self.out_total.store(u64_from(out_total), Ordering::SeqCst);
        self.advance_position(seq);
        Ok(OutRecord {
            seq,
            message_id,
            created_at_ms,
            deduplicated: false,
        })
    }

    /// Inserts an inbound row (minting and persisting its event_id), or
    /// returns the recorded row when the panel supplied a known client_id.
    pub fn insert_in(
        &self,
        conversation: &str,
        text: &str,
        client_id: Option<&str>,
        created_at_ms: i64,
    ) -> Result<InRecord, StoreError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        if let Some(client_id) = client_id {
            let existing: Option<(i64, String, i64)> = tx
                .query_row(
                    "SELECT seq, event_id, created_at_ms FROM bridge_rows WHERE direction = 'in' AND client_id = ?1",
                    params![client_id],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    },
                )
                .optional()?;
            if let Some((seq, event_id, created_at_ms)) = existing {
                return Ok(InRecord {
                    seq: u64_from(seq),
                    event_id,
                    created_at_ms,
                    deduplicated: true,
                });
            }
        }
        let event_id = uuid::Uuid::new_v4().to_string();
        tx.execute(
            "INSERT INTO bridge_rows (direction, conversation, text, created_at_ms, client_id, event_id) VALUES ('in', ?1, ?2, ?3, ?4, ?5)",
            params![conversation, text, created_at_ms, client_id, event_id],
        )?;
        let seq = u64_from(tx.last_insert_rowid());
        let in_total = bump_meta_counter(&tx, "in_total")?;
        tx.commit()?;
        self.in_total.store(u64_from(in_total), Ordering::SeqCst);
        self.advance_position(seq);
        Ok(InRecord {
            seq,
            event_id,
            created_at_ms,
            deduplicated: false,
        })
    }

    /// Answers one page for an exclusive cursor.
    ///
    /// since_seq=0 replays the trailing CATCHUP_ROWS rows (the tail window is
    /// the whole contract, not a missing prefix, so no gap). A cursor ahead of
    /// the bridge position (database replaced under the adapter) and a cursor
    /// that predates pruned rows both answer gap=true. Rows of the other
    /// direction are simply not in the page: they are neither a gap nor a
    /// reason to stall an exclusive cursor that legitimately skips over them.
    pub fn page(&self, scope: Scope, since_seq: u64, limit: u64) -> Result<Page, StoreError> {
        let limit = limit.max(1);
        let position = self.position();
        let (gap, lower) = if since_seq == 0 {
            (false, self.tail_lower_bound(scope)?)
        } else {
            let pruned_through = self.pruned_through(scope)?;
            (
                since_seq > position || since_seq < pruned_through,
                since_seq,
            )
        };

        let conn = self.lock()?;
        let sql = format!(
            "SELECT seq, direction, conversation, text, created_at_ms, client_id, event_id, message_id FROM bridge_rows WHERE seq > ?1 AND {} ORDER BY seq ASC LIMIT ?2",
            scope.predicate()
        );
        let mut stmt = conn.prepare(&sql)?;
        let mut fetched = stmt.query(params![i64_from(lower), i64_from(limit + 1)])?;
        let mut rows = Vec::new();
        while let Some(row) = fetched.next()? {
            rows.push(map_row(row)?);
        }
        let has_more = u64_from(rows.len() as i64) > limit;
        if has_more {
            rows.truncate(usize_from(limit));
        }
        let next_seq = match rows.last() {
            Some(row) => row.seq,
            None if gap => position,
            None => since_seq,
        };
        Ok(Page {
            rows,
            next_seq,
            has_more,
            gap,
        })
    }

    /// Current queue depth for health: unserved rows and the timestamp of the
    /// oldest unserved inbound row.
    pub fn queue(&self, last_served_in: u64, last_served_out: u64) -> Result<Queue, StoreError> {
        let conn = self.lock()?;
        let in_pending: i64 = conn.query_row(
            "SELECT COUNT(*) FROM bridge_rows WHERE direction = 'in' AND seq > ?1",
            params![i64_from(last_served_in)],
            |row| row.get(0),
        )?;
        let out_pending: i64 = conn.query_row(
            "SELECT COUNT(*) FROM bridge_rows WHERE direction = 'out' AND seq > ?1",
            params![i64_from(last_served_out)],
            |row| row.get(0),
        )?;
        let oldest_in_missing_since_ms: Option<i64> = conn.query_row(
            "SELECT MIN(created_at_ms) FROM bridge_rows WHERE direction = 'in' AND seq > ?1",
            params![i64_from(last_served_in)],
            |row| row.get::<_, Option<i64>>(0),
        )?;
        Ok(Queue {
            in_pending: u64_from(in_pending),
            out_pending: u64_from(out_pending),
            oldest_in_missing_since_ms,
        })
    }

    /// Applies the retention policy: prune rows older than the direction's
    /// horizon, then cap each direction to max_rows_per_direction newest rows.
    pub fn prune(&self, now_ms: i64) -> Result<(), StoreError> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        for (direction, cutoff) in [
            (Direction::In, self.retention.in_cutoff_ms(now_ms)),
            (Direction::Out, self.retention.out_cutoff_ms(now_ms)),
        ] {
            let aged: i64 = tx.query_row(
                "SELECT COALESCE(MAX(seq), 0) FROM bridge_rows WHERE direction = ?1 AND created_at_ms < ?2",
                params![direction.as_str(), cutoff],
                |row| row.get(0),
            )?;
            record_pruned(&tx, direction, u64_from(aged))?;
            tx.execute(
                "DELETE FROM bridge_rows WHERE direction = ?1 AND created_at_ms < ?2",
                params![direction.as_str(), cutoff],
            )?;
        }
        for direction in [Direction::In, Direction::Out] {
            let cap = self.retention.max_rows_per_direction;
            let capped: i64 = tx.query_row(
                "SELECT COALESCE(MAX(seq), 0) FROM bridge_rows WHERE direction = ?1 AND seq IN (SELECT seq FROM bridge_rows WHERE direction = ?1 ORDER BY seq DESC LIMIT -1 OFFSET ?2)",
                params![direction.as_str(), i64::from(cap)],
                |row| row.get(0),
            )?;
            record_pruned(&tx, direction, u64_from(capped))?;
            cap_direction(&tx, direction.as_str(), cap)?;
        }
        tx.commit()?;
        Ok(())
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Connection>, StoreError> {
        self.conn.lock().map_err(|_| StoreError::Poisoned)
    }

    fn advance_position(&self, seq: u64) {
        let current = self.position.load(Ordering::SeqCst);
        if seq > current {
            self.position.store(seq, Ordering::SeqCst);
        }
    }

    fn tail_lower_bound(&self, scope: Scope) -> Result<u64, StoreError> {
        let conn = self.lock()?;
        let sql = format!(
            "SELECT seq FROM bridge_rows WHERE {} ORDER BY seq DESC LIMIT 1 OFFSET ?1",
            scope.predicate()
        );
        let seq: Option<i64> = conn
            .query_row(&sql, params![i64_from(CATCHUP_ROWS)], |row| row.get(0))
            .optional()?;
        Ok(seq.map_or(0, u64_from))
    }

    fn pruned_through(&self, scope: Scope) -> Result<u64, StoreError> {
        let conn = self.lock()?;
        let read = |key: &str| -> Result<u64, StoreError> {
            let value: Option<String> = conn
                .query_row(
                    "SELECT value FROM meta WHERE key = ?1",
                    params![key],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(value
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0))
        };
        match scope {
            Scope::In => read("pruned_in_through"),
            Scope::Both => Ok(read("pruned_in_through")?.max(read("pruned_out_through")?)),
        }
    }
}

fn record_pruned(
    tx: &rusqlite::Transaction<'_>,
    direction: Direction,
    deleted_through: u64,
) -> Result<(), StoreError> {
    if deleted_through == 0 {
        return Ok(());
    }
    let key = match direction {
        Direction::In => "pruned_in_through",
        Direction::Out => "pruned_out_through",
    };
    tx.execute(
        "INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value = MAX(CAST(value AS INTEGER), CAST(excluded.value AS INTEGER))",
        params![key, deleted_through.to_string()],
    )?;
    Ok(())
}

fn cap_direction(
    tx: &rusqlite::Transaction<'_>,
    direction: &str,
    cap: u32,
) -> Result<(), StoreError> {
    tx.execute(
        "DELETE FROM bridge_rows WHERE seq IN (SELECT seq FROM bridge_rows WHERE direction = ?1 ORDER BY seq DESC LIMIT -1 OFFSET ?2)",
        params![direction, i64::from(cap)],
    )?;
    Ok(())
}

fn read_position(conn: &Connection) -> Result<u64, StoreError> {
    let newest: i64 =
        conn.query_row("SELECT COALESCE(MAX(seq), 0) FROM bridge_rows", [], |row| {
            row.get(0)
        })?;
    let high_water: i64 = conn
        .query_row(
            "SELECT seq FROM sqlite_sequence WHERE name = 'bridge_rows'",
            [],
            |row| row.get(0),
        )
        .optional()?
        .unwrap_or(0);
    Ok(u64_from(newest.max(high_water)))
}

fn read_meta_counter(conn: &Connection, key: &str) -> Result<u64, StoreError> {
    let value: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key = ?1",
            params![key],
            |row| row.get(0),
        )
        .optional()?;
    Ok(value.and_then(|raw| raw.parse::<u64>().ok()).unwrap_or(0))
}

fn bump_meta_counter(tx: &rusqlite::Transaction<'_>, key: &str) -> Result<i64, StoreError> {
    tx.execute(
        "INSERT INTO meta (key, value) VALUES (?1, '1') ON CONFLICT(key) DO UPDATE SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT)",
        params![key],
    )?;
    let value: String = tx.query_row(
        "SELECT value FROM meta WHERE key = ?1",
        params![key],
        |row| row.get(0),
    )?;
    Ok(value.parse::<i64>().unwrap_or(0))
}

fn read_generation_file(state_dir: &Path) -> Option<String> {
    let raw = std::fs::read_to_string(state_dir.join("generation")).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn mint_generation(state_dir: &Path, conn: &Connection) -> Result<String, StoreError> {
    let generation = uuid::Uuid::new_v4().to_string();
    conn.execute(
        "INSERT INTO meta (key, value) VALUES ('generation', ?1) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![generation],
    )?;
    persist_generation_file(state_dir, &generation)?;
    Ok(generation)
}

fn persist_generation_file(state_dir: &Path, generation: &str) -> Result<(), StoreError> {
    let path = state_dir.join("generation");
    let tmp = state_dir.join("generation.tmp");
    std::fs::write(&tmp, format!("{generation}\n"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
    }
    std::fs::rename(&tmp, &path)?;
    Ok(())
}

fn map_row(row: &rusqlite::Row<'_>) -> Result<Row, rusqlite::Error> {
    let direction: String = row.get(1)?;
    let direction = if direction == Direction::In.as_str() {
        Direction::In
    } else {
        Direction::Out
    };
    Ok(Row {
        seq: u64_from(row.get::<_, i64>(0)?),
        direction,
        conversation: row.get(2)?,
        text: row.get(3)?,
        created_at_ms: row.get(4)?,
        client_id: row.get(5)?,
        event_id: row.get(6)?,
        message_id: row.get(7)?,
    })
}

fn u64_from(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

fn usize_from(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

fn i64_from(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS bridge_rows (
    seq           INTEGER PRIMARY KEY AUTOINCREMENT,
    direction     TEXT    NOT NULL CHECK (direction IN ('in', 'out')),
    conversation  TEXT    NOT NULL,
    text          TEXT    NOT NULL,
    created_at_ms INTEGER NOT NULL,
    client_id     TEXT,
    event_id      TEXT,
    message_id    TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS bridge_rows_out_client_id
    ON bridge_rows (client_id) WHERE direction = 'out';
CREATE UNIQUE INDEX IF NOT EXISTS bridge_rows_in_client_id
    ON bridge_rows (client_id) WHERE direction = 'in' AND client_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS bridge_rows_direction_seq
    ON bridge_rows (direction, seq);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
";

/// Every reason a store operation can fail.
#[derive(Debug, Error)]
pub enum StoreError {
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("state directory: {0}")]
    Io(#[from] std::io::Error),
    #[error("bridge store mutex poisoned")]
    Poisoned,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("kian-dsh-store-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        dir
    }

    fn open(dir: &Path) -> Store {
        Store::open(dir, Retention::default(), 1_000_000_000_000).expect("store")
    }

    #[test]
    fn the_database_is_in_wal_mode() {
        let dir = temp_dir();
        let store = open(&dir);
        let conn = store.lock().expect("lock");
        let mode: String = conn
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .expect("pragma");
        assert_eq!(mode.to_lowercase(), "wal");
    }

    #[test]
    fn the_generation_survives_reopen_and_stays_stable() {
        let dir = temp_dir();
        let first = open(&dir).generation().to_string();
        let file = std::fs::read_to_string(dir.join("generation")).expect("generation file");
        assert_eq!(file.trim(), first);
        let second = open(&dir).generation().to_string();
        assert_eq!(first, second);
    }

    #[test]
    fn a_replaced_database_mints_a_new_generation() {
        let dir = temp_dir();
        let first = open(&dir).generation().to_string();
        for name in ["bridge.db", "bridge.db-wal", "bridge.db-shm"] {
            let _ = std::fs::remove_file(dir.join(name));
        }
        let second = open(&dir).generation().to_string();
        assert_ne!(first, second);
    }

    #[test]
    fn outbound_dedupe_returns_the_recorded_row() {
        let dir = temp_dir();
        let store = open(&dir);
        let first = store
            .insert_out("c1", "main", "hello", 1_000)
            .expect("insert");
        assert!(!first.deduplicated);
        assert_eq!(first.message_id, "dsh/c1");
        let again = store
            .insert_out("c1", "main", "hello again", 2_000)
            .expect("insert");
        assert!(again.deduplicated);
        assert_eq!(again.seq, first.seq);
        assert_eq!(again.created_at_ms, first.created_at_ms);
        assert_eq!(store.out_total(), 1);
    }

    #[test]
    fn page_cursors_are_exclusive_and_gap_honest() {
        let dir = temp_dir();
        let store = open(&dir);
        for index in 0..5 {
            store
                .insert_in("main", &format!("m{index}"), None, 1_000 + index)
                .expect("insert");
        }
        let page = store.page(Scope::In, 2, 2).expect("page");
        assert_eq!(page.next_seq, 4);
        assert!(page.has_more);
        assert!(!page.gap);
        let page = store.page(Scope::In, 4, 10).expect("page");
        assert_eq!(page.next_seq, 5);
        assert!(!page.has_more);
        let ahead = store.page(Scope::In, 99, 10).expect("page");
        assert!(ahead.gap);
        assert!(ahead.rows.is_empty());
        assert_eq!(ahead.next_seq, 5);
    }

    #[test]
    fn a_row_of_the_other_direction_does_not_fake_a_gap() {
        let dir = temp_dir();
        let store = open(&dir);
        store.insert_in("main", "hello", None, 1_000).expect("in");
        store.insert_out("c1", "main", "reply", 1_100).expect("out");
        let page = store.page(Scope::In, 2, 10).expect("page");
        assert!(!page.gap, "an interleaved out row is not a gap");
        assert!(page.rows.is_empty());
        assert_eq!(page.next_seq, 2);
        store.insert_in("main", "next", None, 1_200).expect("in");
        let page = store.page(Scope::In, 2, 10).expect("page");
        assert!(!page.gap);
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0].text, "next");
        assert_eq!(page.next_seq, 3);
    }

    #[test]
    fn pruned_through_survives_reopen_and_answers_a_gap() {
        let dir = temp_dir();
        {
            let store = open(&dir);
            for index in 0..3 {
                store
                    .insert_in("main", &format!("m{index}"), None, 1_000)
                    .expect("insert");
            }
            store.prune(1_000_000_000_000).expect("prune");
        }
        let store = open(&dir);
        let page = store.page(Scope::In, 1, 10).expect("page");
        assert!(page.gap);
        assert_eq!(page.next_seq, store.position());
        let resumed = store.page(Scope::In, page.next_seq, 10).expect("page");
        assert!(!resumed.gap);
    }

    #[test]
    fn since_zero_replays_the_trailing_catchup_window() {
        let dir = temp_dir();
        let store = open(&dir);
        for index in 0..(CATCHUP_ROWS + 5) {
            store
                .insert_in("main", &format!("m{index}"), None, 1_000)
                .expect("insert");
        }
        let page = store.page(Scope::In, 0, 500).expect("page");
        assert_eq!(u64::try_from(page.rows.len()).expect("len"), CATCHUP_ROWS);
        assert!(!page.gap);
        assert_eq!(page.rows[0].seq, 6);
    }

    #[test]
    fn pruning_answers_a_gap_for_a_predating_cursor() {
        let dir = temp_dir();
        let store = open(&dir);
        for index in 0..3 {
            store
                .insert_in("main", &format!("m{index}"), None, 1_000)
                .expect("insert");
        }
        store.prune(1_000_000_000_000).expect("prune");
        let page = store.page(Scope::In, 1, 10).expect("page");
        assert!(page.gap);
        assert_eq!(page.next_seq, 3);
        let retained = store.page(Scope::In, 0, 10).expect("page");
        assert!(retained.rows.is_empty());
    }

    #[test]
    fn the_row_cap_keeps_the_newest_rows_per_direction() {
        let dir = temp_dir();
        let retention = Retention {
            in_days: 7,
            out_days: 30,
            max_rows_per_direction: 2,
        };
        let store = Store::open(&dir, retention, 1_000).expect("store");
        for index in 0..5 {
            store
                .insert_in("main", &format!("in{index}"), None, 1_000)
                .expect("insert");
            store
                .insert_out(&format!("o{index}"), "main", "out", 1_000)
                .expect("insert");
        }
        store.prune(1_000).expect("prune");
        let queue = store.queue(0, 0).expect("queue");
        assert_eq!(queue.in_pending, 2);
        assert_eq!(queue.out_pending, 2);
    }
}
