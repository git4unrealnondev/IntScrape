use std::{collections::HashMap, future::Future, path::Path, sync::Arc};

use log::info;
use shared_types::{DbSettingsObj, FileInternal, HashesSupported};
use smol_str::SmolStr;
use tokio::sync::{Mutex, RwLock};
use turso::{
    Builder, Database, Result,
    transaction::{DropBehavior, Transaction, TransactionBehavior},
};

use crate::DB_VERSION;
use crate::plugins::PluginManager;

mod api;
mod cache;
mod dead_url;
mod file;
mod ipc;
mod jobs;
mod main;
mod migrations;
mod namespace;
mod processing;
mod relationship;
mod relationship_store;
mod schema_current;
mod search;
mod slurp;
mod sql;
pub mod system_jobs;
mod tag;

#[cfg(test)]
mod bench;
#[cfg(test)]
mod vecprobe;

pub const SYSTEM_DATABASE_BACKUP_SITE: &str = "SYSTEM_BACKUP";
pub const SYSTEM_DATABASE_SLURP_SITE: &str = "SYSTEM_DB_SLURP";
pub const SYSTEM_FILE_SIZE_SITE: &str = "SYSTEM_FILE_SIZE";
pub const SYSTEM_FILE_HASH_SITE: &str = "SYSTEM_FILE_HASH";
pub const SYSTEM_FILE_IMPORT_SITE: &str = "SYSTEM_FILE_IMPORT";
pub const SYSTEM_STORAGE_CHECK_SITE: &str = "SYSTEM_STORAGE_CHECK";
pub const SYSTEM_STORAGE_CHECK_FILENAME_MODE: &str = "filename";
pub const SYSTEM_STORAGE_CHECK_REDOWNLOAD_MODE: &str = "redownload";
/// Generic job that asks the site plugins to re-home tags filed under the
/// wrong namespace (e.g. a `<Site>_General` tag that belongs in
/// `<Site>_Species`). The base stays site-agnostic: `param[0]` is the target
/// site name (empty = every site), and the work is delegated to whichever
/// plugin registered the `namespace_fix` callback.
pub const SYSTEM_NAMESPACE_FIX_SITE: &str = "SYSTEM_NAMESPACE_FIX";
/// Periodic freelist reclamation: runs `VACUUM` when the database would
/// otherwise sit on bloated freelist pages. Auto-registered at boot unless
/// the `SYSTEM_vacuum_enabled` setting is `false`.
pub const SYSTEM_VACUUM_SITE: &str = "SYSTEM_VACUUM";

/// Maximum rows per generated SQL batch. Turso supports up to 32766 bound
/// variables per statement; the widest batch currently uses seven variables
/// per row (Jobs), so 4600 leaves a small safety margin below that ceiling.
pub(crate) const SQL_CHUNK_SIZE: usize = 4600;

#[derive(Debug, Default, PartialEq)]
pub struct SourceUrlFileStatus {
    pub file: Option<FileInternal>,
    pub dead: bool,
}

pub fn hashes_supported_to_inner(hash: &HashesSupported) -> (&str, &String) {
    match hash {
        HashesSupported::Md5(md5) => ("MD5", md5),
        HashesSupported::Sha1(hash) => ("SHA1", hash),
        HashesSupported::Sha256(hash) => ("SHA256", hash),
        HashesSupported::Sha512(hash) => ("SHA512", hash),
        // HashesSupported::IPFSCID(hash) => ("IPFSCID", hash),
        // HashesSupported::IPFSCID1(hash) => ("IPFSCID1", hash),
        HashesSupported::ImageHash(hash) => ("ImageHash", hash),
    }
}

pub fn hashes_supported_to_key(hash: &HashesSupported) -> (String, String) {
    let (algorithm, digest) = hashes_supported_to_inner(hash);
    (algorithm.to_string(), canonical_digest(algorithm, digest))
}

/// Canonical hex casing for a digest of the given algorithm.
///
/// The codebase's convention (see `web::manager::DownloadHasher::finish`
/// and `hash_bytes`) is: MD5 digests are lowercase hex, while SHA-1,
/// SHA-256 and SHA-512 digests are uppercase hex — files on disk are
/// named with the uppercase SHA-512, and the storage check uppercases
/// filename stems before lookup. Nothing in the database layer enforced
/// that convention, so any lowercase digest that reached `FileHashes`
/// (a slurped library, a plugin-supplied identifying hash, a pre-v13
/// secondary row) was stored verbatim. Before schema v13 that was
/// invisible: `File.hash` (always the manager's uppercase digest) was
/// what every read returned. Since v13 the reads join `FileHashes`,
/// so a lowercase row there is now what `file_get`,
/// `file_hashes_get_all_sha512` and friends return.
///
/// Canonicalizing at the database boundary restores the pre-v13
/// observable behaviour. Only full-length hex digests for a known
/// algorithm are transformed: short test fixtures ("aaa", "abc123"),
/// base64 image hashes, IPFS CIDs and other non-hex values pass
/// through unchanged.
pub fn canonical_digest(algorithm: &str, digest: &str) -> String {
    // Single source of truth lives on `HashesSupported` so the main
    // software can normalize plugin-supplied hashes on ingestion with
    // the same rules the database boundary enforces here.
    HashesSupported::canonical_digest(algorithm, digest)
}

#[allow(dead_code)]
const TAG_CACHE_LIMIT: usize = 100_000;

/// Process-global slurp liveness, mirrored from [`TursoDatabase::set_slurping`]
/// so the static [`TursoDatabase::write_tx_behavior`] can consult it without an
/// instance handle. A slurp running under the WAL fast lane rejects
/// `CONCURRENT` transactions ("only supported when MVCC is enabled"), so write
/// paths must fall back to `BEGIN IMMEDIATE` for the import's duration and
/// interleave with the slurp's own short per-batch transactions.
static SLURP_ACTIVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
/// used for the internal tag db structures
pub struct TagDb {
    pub id: i64,
    pub name: SmolStr,
    pub namespace_id: i64,
}

pub struct TursoDatabase {
    db: Database,
    db_path: String,
    namespace_cache: Arc<RwLock<HashMap<String, u64>>>,
    namespace_cache_reverse: Arc<RwLock<HashMap<u64, String>>>,
    file_storage_location_cache: Arc<RwLock<HashMap<String, u64>>>,
    setting_cache: Arc<RwLock<HashMap<String, DbSettingsObj>>>,
    plugin_manager: Arc<parking_lot::RwLock<Option<Arc<PluginManager>>>>,
    should_exit: Arc<std::sync::atomic::AtomicBool>,
    slurping: Arc<std::sync::atomic::AtomicBool>,
    /// Set while a slurp wants exclusive write access so the IPC accept loop
    /// stops accepting new connections and drains in-flight handlers.
    ipc_paused: Arc<std::sync::atomic::AtomicBool>,
    /// Number of IPC request handler tasks currently running against this
    /// database. The slurp waits for this to reach zero before beginning a
    /// BEGIN IMMEDIATE transaction so no UI request pins a read snapshot.
    ipc_active: Arc<std::sync::atomic::AtomicUsize>,
    /// Serializes the tiny `Tags.count` maintenance writes that follow
    /// relationship inserts. Concurrent scrapers bump the same popular tag's
    /// count row, which is the hottest write-write conflict in the system;
    /// count deltas are deferred out of the phases' write transactions and
    /// folded in one short transaction at a time through this lock.
    tag_count_lock: Arc<Mutex<()>>,
    /// Next unused `File` id. Since schema v13 the SHA-512 digest lives in
    /// `FileHashes`, so `file_add_bulk` no longer has `File.hash`'s UNIQUE
    /// constraint to arbitrate dedupe races or to correlate a newly inserted
    /// row with its hash via `RETURNING` — it assigns ids itself from this
    /// counter (initialised from `MAX(id)` at boot) and inserts the
    /// `FileHashes` row with the same id in the caller's transaction.
    next_file_id: std::sync::atomic::AtomicU64,
    /// Pool of reusable Turso connections (see `ConnectionPool`).
    connection_pool: Arc<ConnectionPool>,
}

/// Pool of idle Turso connections, checked out by
/// [`TursoDatabase::connect`] and returned on drop.
///
/// Most DB traffic is small requests (one point lookup per IPC call), and
/// opening a fresh Turso connection per request (~230µs measured for
/// connect+trivial query) plus re-preparing every statement dominated
/// those paths. Reusing connections also keeps Turso's per-connection
/// statement cache (`prepare_cached`) warm across requests. The pool
/// never blocks: a checkout with an empty pool creates a new connection,
/// so the pool grows to peak concurrency and then reuses. A connection
/// returned with an open transaction is discarded rather than pooled —
/// a pooled connection must never carry a dangling transaction into its
/// next user.
struct ConnectionPool {
    idle: std::sync::Mutex<Vec<turso::Connection>>,
    max_idle: usize,
    db: turso::Database,
}

impl ConnectionPool {
    fn checkout(&self) -> Option<turso::Connection> {
        self.idle.lock().ok()?.pop()
    }

    fn checkin(&self, conn: turso::Connection) {
        if self.max_idle == 0 {
            return;
        }
        // Only autocommit-clean connections are reusable. Anything else
        // (dangling transaction, busy statement) is dropped for real.
        if !matches!(conn.is_autocommit(), Ok(true)) {
            return;
        }
        if let Ok(mut idle) = self.idle.lock()
            && idle.len() < self.max_idle
        {
            idle.push(conn);
        }
    }

    /// Drops every idle pooled connection. Journal-mode changes are
    /// database-wide and can be rejected while other connections hold
    /// the database open, so mode switches drain first (checked-out
    /// connections are unaffected — they simply won't be pooled again
    /// until they next check in).
    fn drain_idle(&self) {
        if let Ok(mut idle) = self.idle.lock() {
            idle.clear();
        }
    }

    fn new_connection(&self) -> Result<turso::Connection> {
        let conn = self.db.connect()?;
        let _ = conn.busy_timeout(std::time::Duration::from_secs(1));
        Ok(conn)
    }
}

/// A pooled Turso connection. Derefs to `turso::Connection` so existing
/// call sites (`query`, `prepare_cached`, `transaction_with_behavior`,
/// passing `&conn` where `&Connection` is expected) work unchanged.
/// Dropping it returns it to the pool (see `ConnectionPool::checkin`).
pub struct PooledConnection {
    conn: Option<turso::Connection>,
    pool: Arc<ConnectionPool>,
}

impl std::ops::Deref for PooledConnection {
    type Target = turso::Connection;

    fn deref(&self) -> &Self::Target {
        self.conn
            .as_ref()
            .expect("PooledConnection used after take")
    }
}

impl std::ops::DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn
            .as_mut()
            .expect("PooledConnection used after take")
    }
}

impl PooledConnection {
    /// Begin a transaction with the given behavior, intercepting
    /// `Connection::transaction_with_behavior` (inherent methods win
    /// over the `DerefMut` target) so every pooled transaction gets
    /// `DropBehavior::Ignore`.
    ///
    /// Turso's default is to roll back a dropped-unfinished transaction
    /// on the *next* use of the connection (`maybe_handle_dangling_tx`).
    /// That cleanup only clears its flag after a *successful* rollback,
    /// so when the transaction has already ended on its own — a COMMIT
    /// that lost an MVCC conflict and rolled back internally, a
    /// statement that auto-rolled-back — the cleanup `ROLLBACK` fails
    /// with "cannot rollback - no transaction is active" and the flag
    /// survives: every later query on that pooled connection fails the
    /// same way forever (observed as the jobs poller logging that error
    /// every second). With `Ignore`, a dropped-unfinished transaction
    /// leaves its underlying transaction open, so `checkin` discards
    /// the connection (autocommit is false) instead of pooling a
    /// poisoned one; explicit commit/rollback paths are unaffected,
    /// and a transaction that already ended pools cleanly with no
    /// dangling flag to replay.
    pub async fn transaction_with_behavior(
        &mut self,
        behavior: TransactionBehavior,
    ) -> Result<Transaction<'_>> {
        let mut tx = self
            .conn
            .as_mut()
            .expect("PooledConnection used after take")
            .transaction_with_behavior(behavior)
            .await?;
        tx.set_drop_behavior(DropBehavior::Ignore);
        Ok(tx)
    }

    /// Begin a default-behavior transaction; see
    /// [`Self::transaction_with_behavior`] for why the drop behavior
    /// is forced to `Ignore` on pooled connections.
    pub async fn transaction(&mut self) -> Result<Transaction<'_>> {
        let mut tx = self
            .conn
            .as_mut()
            .expect("PooledConnection used after take")
            .transaction()
            .await?;
        tx.set_drop_behavior(DropBehavior::Ignore);
        Ok(tx)
    }

    /// Drop the connection for real instead of returning it to the
    /// pool. Use after an operation failed with a transaction error:
    /// the connection's transaction state is then unknown (it may
    /// carry a dangling rollback that would fail every later query),
    /// so reusing it would fail every subsequent operation.
    pub fn discard(mut self) {
        // Taking the inner connection drops (closes) it without the
        // Drop impl's checkin, which then sees `None` and does nothing.
        let _ = self.conn.take();
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.pool.checkin(conn);
        }
    }
}

impl TursoDatabase {
    /// Re-runs a complete database operation from a fresh connection until it
    /// succeeds or returns a non-MVCC error. The operation must include its
    /// full transaction when it needs one; retrying a partially executed
    /// transaction would reuse a stale snapshot.
    pub(in crate::db) async fn retry_mvcc<T, F, Fut>(&self, mut operation: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        // Cap the retry storm. The MVCC conflict is expected to clear within a
        // few attempts; if it does not, the conflicting writer is holding the
        // transaction open and infinite retrying only burns CPU on the shared
        // tokio runtime, starving the network layer (observed as stalled TLS
        // handshakes against the scraper endpoints). Give up and surface the
        // error after a bounded number of attempts so callers can log and move
        // on instead of saturating every worker thread forever.
        const MAX_MVCC_RETRIES: u32 = 8;
        let mut attempts = 0u32;
        loop {
            match operation().await {
                Ok(value) => return Ok(value),
                Err(error) if Self::is_concurrency_conflict(&error) => {
                    attempts += 1;
                    if attempts >= MAX_MVCC_RETRIES {
                        log::warn!(
                            "MVCC transaction still conflicted after {MAX_MVCC_RETRIES} retries; giving up: {error}"
                        );
                        return Err(error);
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub(in crate::db) fn is_concurrency_conflict(error: &turso::Error) -> bool {
        let message = error.to_string().to_ascii_lowercase();
        matches!(error, turso::Error::Busy(_) | turso::Error::BusySnapshot(_))
            || message.contains("busy")
            // Intentionally no bare "conflict" substring match: deterministic
            // SQL errors mention the word too ("ON CONFLICT clause does not
            // match any PRIMARY KEY or UNIQUE constraint"), and retrying those
            // eight times just delays a real error report.
            || message.contains("write conflict")
            || message.contains("snapshot conflict")
            // A COMMIT that lost an MVCC conflict can surface as a
            // transaction-state error instead of BusySnapshot: Limbo
            // already ended the transaction, so the crate's cleanup
            // ROLLBACK (or a further COMMIT) is rejected with "cannot
            // commit/rollback - no transaction is active". That is a
            // conflict in everything but name — retrying on a fresh
            // connection is the correct response, and these messages
            // do not occur for deterministic SQL errors.
            || message.contains("cannot commit - no transaction is active")
            || message.contains("cannot rollback - no transaction is active")
    }

    /// The journal mode the database is served in. Defaults to `mvcc` so
    /// `TransactionBehavior::Concurrent` is available; WAL allowed only one
    /// writer, which made CONCURRENT a no-op even where it was correct.
    /// `INTSCRAPE_JOURNAL_MODE` overrides it (set `wal` for A/B and rollback).
    /// Read at both boot sites because `check_db` re-applies the mode after
    /// `create_db`, and the two must agree or the db lands on whichever ran last.
    pub(in crate::db) fn serving_journal_mode() -> String {
        std::env::var("INTSCRAPE_JOURNAL_MODE")
            .ok()
            .map(|mode| mode.trim().to_ascii_lowercase())
            .filter(|mode| !mode.is_empty())
            .unwrap_or_else(|| "mvcc".to_string())
    }

    /// Behavior for the contended DML-only write paths (scraper phases, job
    /// claim, tag writes). These run from many tasks at once and touch rows
    /// other writers also touch, so CONCURRENT lets them proceed in parallel
    /// and resolve write-write conflicts at commit instead of queueing for the
    /// single writer lock.
    ///
    /// Every statement in these transactions must be idempotent: CONCURRENT
    /// re-runs the whole transaction body when the commit loses a conflict.
    /// `INTSCRAPE_WRITE_TX` overrides this for rollback/benchmarks.
    pub(in crate::db) fn write_tx_behavior() -> TransactionBehavior {
        // An explicit env override always wins.
        if let Some(behavior) = Self::behavior_from_env("INTSCRAPE_WRITE_TX") {
            return behavior;
        }
        // While a slurp holds the WAL fast lane, MVCC `CONCURRENT`
        // transactions are rejected outright; scrape writes run as short
        // `BEGIN IMMEDIATE` transactions instead and take their turns between
        // the slurp's per-batch commits. When no slurp is running (the
        // destination back in MVCC), `CONCURRENT` resumes.
        if SLURP_ACTIVE.load(std::sync::atomic::Ordering::SeqCst) {
            TransactionBehavior::Immediate
        } else {
            TransactionBehavior::Concurrent
        }
    }

    /// Behavior for write paths that must not run concurrently: DDL (banned in
    /// CONCURRENT), the slurp's bulk import, and `tag_counts_apply`, which is
    /// already serialized behind `tag_count_lock` on purpose — CONCURRENT
    /// would give it conflict-retry latency with no parallelism to trade for.
    pub(in crate::db) fn serialized_tx_behavior() -> TransactionBehavior {
        Self::behavior_from_env("INTSCRAPE_SERIALIZED_TX").unwrap_or(TransactionBehavior::Immediate)
    }

    fn behavior_from_env(var: &str) -> Option<TransactionBehavior> {
        match std::env::var(var)
            .ok()?
            .trim()
            .to_ascii_uppercase()
            .as_str()
        {
            "CONCURRENT" => Some(TransactionBehavior::Concurrent),
            "IMMEDIATE" => Some(TransactionBehavior::Immediate),
            "DEFERRED" => Some(TransactionBehavior::Deferred),
            "EXCLUSIVE" => Some(TransactionBehavior::Exclusive),
            other => {
                log::warn!("Ignoring unknown {var}={other}");
                None
            }
        }
    }

    /// Reads the database's current journal mode from the header ("wal",
    /// "mvcc", "delete", ...). `None` when the mode cannot be read.
    pub(in crate::db) async fn journal_mode(&self) -> Option<String> {
        let Ok(conn) = self.connect() else {
            return None;
        };
        let mut actual = String::new();
        if conn
            .pragma_query("journal_mode", |row| {
                actual = row.get::<String>(0).unwrap_or_default();
                Ok(())
            })
            .await
            .is_err()
        {
            return None;
        }
        Some(actual)
    }

    /// Sets the database's journal mode and confirms the resulting mode. The
    /// pragma is database-wide, so a busy pool connection can reject the
    /// change; returning false lets the caller keep running (under the
    /// previous mode) rather than abort.
    pub(in crate::db) async fn try_set_journal_mode(&self, mode: &str) -> bool {
        // Idle pooled connections hold the database open and can make the
        // database-wide pragma fail; drop them first so the change only
        // has to contend with connections actually in use.
        self.connection_pool.drain_idle();
        let Ok(conn) = self.connect() else {
            return false;
        };
        match conn
            .pragma_update("journal_mode", &format!("'{mode}'"))
            .await
        {
            Ok(_) => {}
            Err(error) => {
                log::warn!("Turso journal_mode={mode} rejected: {error}");
                return false;
            }
        }
        match self.journal_mode().await {
            Some(actual) => actual.eq_ignore_ascii_case(mode),
            None => false,
        }
    }

    /// Applies the MVCC checkpoint threshold, and reports the value actually
    /// in force.
    ///
    /// Under MVCC a row's history lives in the logical log until a checkpoint
    /// materializes it into the b-tree, so a page with many uncheckpointed
    /// versions costs more to read. The engine's default is
    /// `DEFAULT_LOG_CHECKPOINT_THRESHOLD` (4,120,000 bytes of log), which at
    /// production write rates lets a popular tag's version chain grow for a
    /// long time before anything reclaims it.
    ///
    /// Measured on a 20k-row posting list (see `db_bench_mvcc_history`):
    ///
    /// | `mvcc_checkpoint_threshold` | per-row read | worst observed |
    /// |---|---|---|
    /// | default (4,120,000) | 3.21 us | 430 ms at 100k churn rows |
    /// | 200,000 | 0.66 us | 41 ms at 100k churn rows |
    ///
    /// So the default costs ~5x the read latency per row and ~10x at the
    /// tail. The threshold is *bytes of logical log*, not rows, so it is
    /// lowered here in proportion to the write rate rather than picked as a
    /// fixed constant: the value is what production sets, and `0` keeps the
    /// engine's default so an operator can disable the tuning.
    ///
    /// `INTSCRAPE_MVCC_CHECKPOINT_THRESHOLD` overrides the value (bytes);
    /// `0` restores the engine default.
    pub(in crate::db) async fn apply_mvcc_checkpoint_threshold(&self) -> i64 {
        let threshold = Self::mvcc_checkpoint_threshold();
        let conn = match self.connect() {
            Ok(conn) => conn,
            Err(error) => {
                log::error!("Could not connect to set mvcc_checkpoint_threshold: {error}");
                return threshold;
            }
        };
        // `-1` is the engine's "disabled" value; sending it through the
        // pragma keeps the knob honest for an operator who wants it off.
        let value = if threshold == 0 {
            // Leave the engine's default alone; just report it.
            match conn.query("PRAGMA mvcc_checkpoint_threshold;", ()).await {
                Ok(mut rows) => match rows.next().await {
                    Ok(Some(row)) => row.get::<i64>(0).unwrap_or(-1),
                    _ => -1,
                },
                Err(error) => {
                    log::error!("Could not read mvcc_checkpoint_threshold: {error}");
                    -1
                }
            }
        } else {
            match conn
                .execute_batch(&format!("PRAGMA mvcc_checkpoint_threshold = {threshold};"))
                .await
            {
                Ok(_) => threshold,
                Err(error) => {
                    log::error!("Could not set mvcc_checkpoint_threshold = {threshold}: {error}");
                    -1
                }
            }
        };
        if value > 0 && value != threshold {
            log::info!("mvcc_checkpoint_threshold in force: {value} (requested {threshold})");
        }
        value
    }

    /// The checkpoint threshold this build wants, in bytes of logical log.
    ///
    /// A production-scaled database writes relationships continuously, and
    /// the version chains that build up on the popular tags are what make a
    /// posting-list read degrade. 200,000 bytes measured as the knee: below
    /// it the read cost stops tracking the churn entirely, and above it the
    /// tail climbs fast. Set to 0 to keep the engine default.
    fn mvcc_checkpoint_threshold() -> i64 {
        const DEFAULT: i64 = 200_000;
        match std::env::var("INTSCRAPE_MVCC_CHECKPOINT_THRESHOLD")
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
        {
            Some(0) => 0,
            Some(value) => value.max(0),
            None => DEFAULT,
        }
    }

    /// Checks out a pooled Turso connection (see `ConnectionPool`), with a
    /// short busy timeout installed on new connections.
    ///
    /// Without a busy handler, an `IMMEDIATE` writer that meets another
    /// writer's lock fails instantly with `Busy`, and callers either abort
    /// the operation or (via `retry_mvcc`) re-run the whole transaction
    /// from scratch — expensive for the large phase transactions. A 1s
    /// busy timeout makes the engine wait in place for the lock instead,
    /// which is far cheaper than a rerun under congestion. MVCC snapshot
    /// conflicts (`BusySnapshot`, the `Concurrent` path) are a different
    /// error and are still surfaced to `retry_mvcc` for handling.
    ///
    /// Idle pool size defaults to 32 (matching the IPC concurrency cap)
    /// and can be overridden with `INTSCRAPE_DB_POOL_SIZE` (`0` disables
    /// pooling, restoring connect-per-request).
    pub(crate) fn connect(&self) -> Result<PooledConnection> {
        if let Some(conn) = self.connection_pool.checkout() {
            return Ok(PooledConnection {
                conn: Some(conn),
                pool: Arc::clone(&self.connection_pool),
            });
        }
        Ok(PooledConnection {
            conn: Some(self.connection_pool.new_connection()?),
            pool: Arc::clone(&self.connection_pool),
        })
    }

    /// Creates a db at the path
    pub async fn new(db_path: &Path) -> Arc<Self> {
        Self::new_with_exit(db_path, Arc::new(std::sync::atomic::AtomicBool::new(false))).await
    }

    /// Creates a db at the path, honoring a shared exit flag for system jobs.
    pub async fn new_with_exit(
        db_path: &Path,
        should_exit: Arc<std::sync::atomic::AtomicBool>,
    ) -> Arc<Self> {
        let create_db = !db_path.exists();

        let db = Builder::new_local(&db_path.to_string_lossy())
            .experimental_vacuum(true)
            //.experimental_without_rowid(true)
            .experimental_materialized_views(true)
            .experimental_index_method(true)
            // At production scale (millions of files/relationships) the
            // MVCC logical log is the main SSD-write amplifier. Without
            // this flag, MVCC checkpoints are forced to Truncate mode,
            // which stalls/fails while readers hold snapshots (exactly
            // the congested case: slurp/backup checkpoints running
            // alongside live IPC readers). With it, Passive checkpoints
            // can reclaim already-committed log segments while readers
            // are active, so the existing wal_checkpoint calls (shutdown,
            // slurp batches, backups) keep working under load. This is
            // the flag Turso's own checkpoint benchmarks use; in a
            // no-reader test it is neutral, its benefit is under
            // concurrent readers.
            .experimental_mvcc_passive_checkpoint(true)
            .build()
            .await
            .unwrap();

        // Serve the database in MVCC journal mode. The scraper phases and the
        // other contended write paths run TransactionBehavior::Concurrent, and
        // CONCURRENT requires MVCC (`only supported when MVCC is enabled`).
        // MVCC also lets several writers be open at once instead of queueing
        // behind one writer lock, which is the point of the change.
        //
        // This replaced the WAL journal (commit 178aba4), which was chosen
        // when a 24k-row relationship write cost ~22s to commit under MVCC.
        // Measured on turso 0.8.1 that same write commits in ~0.8s under MVCC
        // (vs ~0.03s under WAL): group commit and batched logical-log commits
        // closed most of the gap, and MVCC executes the bulk insert itself
        // faster. `INTSCRAPE_JOURNAL_MODE=wal` restores the old mode.
        //
        // The mode has to be picked here, before create_db, because schema
        // creation runs under the serving journal and the modes are not freely
        // interconvertible afterwards. If the mode cannot be enabled, fall back
        // to MVCC so the db still opens, and surface the failure.
        let journal_mode = Self::serving_journal_mode();
        if let Ok(conn) = db.connect() {
            match conn
                .pragma_update("journal_mode", &format!("'{journal_mode}'"))
                .await
            {
                Ok(_) => {}
                Err(error) => {
                    log::error!(
                        "Failed to enable journal_mode={journal_mode}; falling back to MVCC: {error}"
                    );
                    let _ = conn.pragma_update("journal_mode", "'mvcc'").await;
                }
            }
        }

        // Initialise the file-id counter from the current maximum. A fresh
        // database has no `File` table yet (created just below), in which
        // case the query fails and the counter correctly starts at 1.
        let mut next_file_id_value: u64 = 1;
        if let Ok(conn) = db.connect()
            && let Ok(mut rows) = conn
                .query("SELECT COALESCE(MAX(id), 0) FROM File;", ())
                .await
            && let Ok(Some(row)) = rows.next().await
            && let Ok(max) = row.get::<i64>(0)
        {
            next_file_id_value = (max.max(0) as u64) + 1;
        }

        let db_for_pool = db.clone();
        let out = TursoDatabase {
            db,
            db_path: db_path.to_string_lossy().to_string(),
            namespace_cache: Arc::new(RwLock::new(HashMap::new())),
            namespace_cache_reverse: Arc::new(RwLock::new(HashMap::new())),
            file_storage_location_cache: Arc::new(RwLock::new(HashMap::new())),
            setting_cache: Arc::new(RwLock::new(HashMap::new())),
            plugin_manager: Arc::new(parking_lot::RwLock::new(None)),
            should_exit,
            slurping: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            ipc_paused: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            ipc_active: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            tag_count_lock: Arc::new(Mutex::new(())),
            next_file_id: std::sync::atomic::AtomicU64::new(next_file_id_value),
            connection_pool: Arc::new(ConnectionPool {
                idle: std::sync::Mutex::new(Vec::new()),
                max_idle: std::env::var("INTSCRAPE_DB_POOL_SIZE")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(32),
                db: db_for_pool,
            }),
        };

        if create_db {
            let _ = out.create_db().await;
        }

        out.check_db().await.unwrap();

        // Register the recurring vacuum job (no-op when the
        // SYSTEM_vacuum_enabled setting is "false" or a vacuum job is
        // already queued).
        out.ensure_vacuum_job().await;

        Arc::new(out)
    }

    /// Installs a plugin manager handle used for regex tag registration.
    pub fn set_plugin_manager(&self, plugin_manager_add: Arc<PluginManager>) {
        *self.plugin_manager.write() = Some(plugin_manager_add);
    }

    /// Whether a shared shutdown flag has been tripped.
    pub fn should_exit(&self) -> bool {
        self.should_exit.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Whether a database slurp is currently running. Background pollers use
    /// this to stay out of the destination database while the import streams
    /// in: a long-lived reader snapshot prevents WAL truncation, so every
    /// checkpoint has to re-sync an ever-growing WAL (measured as slow insert
    /// batches climbing from ~1.5s to ~3.2s across a run).
    pub fn is_slurping(&self) -> bool {
        self.slurping.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn set_slurping(&self, slurping: bool) {
        self.slurping
            .store(slurping, std::sync::atomic::Ordering::SeqCst);
        SLURP_ACTIVE.store(slurping, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether the IPC server should refuse new connections so a slurp can
    /// take the writer lock without contending with UI requests.
    pub fn ipc_is_paused(&self) -> bool {
        self.ipc_paused.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Marks an IPC request handler task as in flight.
    pub(crate) fn ipc_task_started(&self) {
        self.ipc_active
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Marks an IPC request handler task as finished.
    pub(crate) fn ipc_task_finished(&self) {
        self.ipc_active
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Number of IPC handler tasks currently in flight. The vacuum job
    /// uses this (with the running-jobs table) as its idleness signal.
    pub(crate) fn ipc_active_count(&self) -> usize {
        self.ipc_active.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Blocks the IPC accept loop from taking new connections, then waits for
    /// every in-flight request handler to finish. Kept for callers that need a
    /// hard exclusive window; the slurp no longer uses it (it now runs
    /// alongside live IPC traffic through short per-batch transactions).
    #[allow(dead_code)]
    pub(crate) async fn ipc_pause(&self) {
        self.ipc_paused
            .store(true, std::sync::atomic::Ordering::SeqCst);
        while self.ipc_active.load(std::sync::atomic::Ordering::SeqCst) != 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// Lets the IPC accept loop resume accepting connections.
    #[allow(dead_code)]
    pub(crate) async fn ipc_resume(&self) {
        self.ipc_paused
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Checks the db on first boot, manages updates
    async fn check_db(&self) -> Result<()> {
        let mut connection = self.connect()?;

        // Load the settings cache up front so we can tell whether an upgrade
        // is pending and choose the journal mode for it. Reading is
        // mode-agnostic, so this is safe before the boot pragma below.
        self.load_cache().await?;

        // An upgrade is the one phase that benefits from a different journal
        // mode. Migrations run before the IPC accept loop starts -- single
        // writer, no readers -- so MVCC's concurrency is unused, while its
        // in-memory version store (one full-payload version per inserted row,
        // held until commit) is exactly what made a 14->15 upgrade OOM at
        // ~170 GB. WAL has no such store: the page cache spills to the WAL
        // file, so memory is bounded by cache size regardless of transaction
        // size, and bulk writes are faster. A rejected switch falls back to
        // the serving mode and the migration proceeds either way.
        let serving_mode = Self::serving_journal_mode();
        let switched_to_wal =
            self.setting_get_cache(&"SYSTEM_VERSION".to_string())
                .await
                .and_then(|setting| setting.num)
                .map(|version| version < DB_VERSION)
                .unwrap_or(false)
                && serving_mode != "wal";
        let migration_mode = if switched_to_wal {
            "wal"
        } else {
            serving_mode.as_str()
        };

        // Set the journal mode in autocommit: turso refuses a change *out of*
        // mvcc from inside a transaction ("cannot change out of mvcc mode from
        // within a transaction"), so this has to run before the setup
        // transaction below opens. Drain idle pooled connections first so the
        // database-wide pragma only contends with this connection. A rejected
        // switch falls back to the serving mode; the migration proceeds either
        // way.
        self.connection_pool.drain_idle();
        if let Err(error) = connection
            .pragma_update("journal_mode", &format!("'{migration_mode}'"))
            .await
        {
            log::error!("Failed to enable journal_mode={migration_mode}: {error}");
            let _ = connection
                .pragma_update("journal_mode", &format!("'{serving_mode}'"))
                .await;
        }

        // Boot setup runs in its own short transaction, committed before the
        // migration loop. Each migration step below then runs in its own
        // transaction (see the loop), so a bulk-copy migration's MVCC version
        // store is bounded to one step instead of the whole upgrade.
        {
            let conn = connection.transaction().await?;

            // Resetting is_running to false on every boot, mirroring the legacy
            // database so a crash never leaves a job stuck as "running".
            self.jobs_reset_isrunning_sql(&conn).await?;

            conn.commit().await?;
        }

        loop {
            // Every arm must either advance the stored version or return:
            // a `loop` that simply falls through (missing setting, missing
            // `num`, or an unhandled version) re-reads the same value forever
            // and pins a core at 100% for the life of the process.
            let Some(setting) = self.setting_get_cache(&"SYSTEM_VERSION".to_string()).await else {
                return Err(turso::Error::Error(
                    "SYSTEM_VERSION is missing; cannot verify db schema version".to_string(),
                ));
            };
            let Some(version_num) = setting.num else {
                return Err(turso::Error::Error(format!(
                    "SYSTEM_VERSION has no numeric value; cannot verify db schema version (db reports {:?})",
                    setting.param
                )));
            };
            if version_num == DB_VERSION {
                break;
            }
            if version_num > DB_VERSION {
                return Err(turso::Error::Error(format!(
                    "Db schema version {version_num} is newer than this binary's {DB_VERSION}; \
                     upgrade IntScrape or restore a matching database"
                )));
            }

            info!(
                "Starting upgrade from version: {} to: {}",
                version_num,
                version_num + 1
            );

            match version_num {
                0..=5 => {
                    info!(
                        "Could not upgrade from version: {} not yet implimented.",
                        version_num
                    );
                    return Err(turso::Error::Error(
                        "Cannot upgrade from legacy db. check logs".to_string(),
                    ));
                }
                14 => {
                    // The 14->15 backfill commits in ~1m-row chunks (one
                    // transaction per chunk) so its memory stays bounded even
                    // in the MVCC fallback, and so it cannot be nested inside
                    // an outer transaction. It runs its own autocommit
                    // statements on the raw connection; see
                    // `update_db_14_to_15`.
                    self.update_db_14_to_15(&connection).await?;
                }
                _ => {
                    // Every other step is atomic in a single transaction that
                    // commits here, so a crash mid-upgrade restarts from the
                    // last committed step rather than re-running the whole
                    // upgrade in one transaction.
                    let conn = connection.transaction().await?;
                    match version_num {
                        6 => self.update_db_6_to_7(&conn).await?,
                        7 => self.update_db_7_to_8(&conn).await?,
                        8 => self.update_db_8_to_9(&conn).await?,
                        9 => self.update_db_9_to_10(&conn).await?,
                        10 => self.update_db_10_to_11(&conn).await?,
                        11 => self.update_db_11_to_12(&conn).await?,
                        12 => self.update_db_12_to_13(&conn).await?,
                        13 => self.update_db_13_to_14(&conn).await?,
                        15 => self.update_db_15_to_16(&conn).await?,
                        16 => self.update_db_16_to_17(&conn).await?,
                        17 => self.update_db_17_to_18(&conn).await?,
                        18 => self.update_db_18_to_19(&conn).await?,
                        _ => {
                            return Err(turso::Error::Error(format!(
                                "No upgrade path from db schema version {version_num} to {DB_VERSION}"
                            )));
                        }
                    }
                    conn.commit().await?;
                }
            }
        }

        // Restore the serving journal mode after an upgrade that ran in WAL.
        // Done on the same connection (idle, autocommit) so the database-wide
        // pragma does not contend with a second connection. A failure here is
        // non-fatal: the next boot re-applies the serving mode at the top of
        // `check_db`.
        if switched_to_wal {
            match connection
                .pragma_update("journal_mode", &format!("'{serving_mode}'"))
                .await
            {
                Ok(_) => log::info!(
                    "Migration: restored journal_mode={serving_mode} after the upgrade."
                ),
                Err(error) => log::warn!(
                    "Migration: could not restore journal_mode={serving_mode} after the upgrade: \
                     {error}; the next boot re-applies it."
                ),
            }
        }

        // Apply the MVCC checkpoint threshold once the connection is back in
        // the serving (mvcc) mode. It is an MVCC-only pragma: under WAL -- the
        // mode an upgrade runs in, or an operator's `INTSCRAPE_JOURNAL_MODE=wal`
        // -- it errors with "MVCC not enabled", so it is skipped unless the
        // serving mode is mvcc. Left at the engine's default, a popular tag's
        // version chain grows for a long time before anything reclaims it, and
        // a posting-list read degrades as it grows (measured at 3.2 us/row
        // default vs 0.66 us/row tuned, and 430 ms vs 41 ms at the tail).
        if serving_mode == "mvcc" {
            self.apply_mvcc_checkpoint_threshold().await;
        }

        // Popular-tag FTS shadow: create/index on first boot or upgrade,
        // verify-only on steady boots. Runs here (every boot, after the boot
        // transaction commits) because `create_db` only fires for a brand-new
        // file. Failures are surfaced so a broken search index is never
        // invisible.
        //
        // This call is load-bearing, not just a repair path. It is what drops
        // a stray full-table FTS index on `Tags`: without it, every tag insert
        // pays a Tantivy segment build (the `save metas` line in the log) and
        // runs ~2.6x slower. It needs its own connection because turso only
        // permits the DDL it issues inside an exclusive transaction.
        match self.connect() {
            Ok(connection) => {
                if let Err(error) = self.table_ensure_tags_popular(&connection).await {
                    log::error!("Failed to ensure popular-tag FTS shadow: {error}");
                }
            }
            Err(error) => {
                log::error!("Failed to connect while ensuring popular-tag FTS shadow: {error}");
            }
        }

        Ok(())
    }

    /// Handles creation of db
    async fn create_db(&self) -> Result<()> {
        let mut connection = self.connect()?;

        let conn = connection.transaction().await?;
        self.table_create_tags(&conn).await;
        self.table_create_filestoragelocations(&conn).await;
        self.table_create_filehash(&conn).await;
        self.table_create_file(&conn).await;
        self.table_create_settings(&conn).await;
        self.table_create_dead_urls(&conn).await;
        self.table_create_parents(&conn).await?;
        self.table_create_namespace(&conn).await;
        // The flat relationship table (schema v15). A fresh database needs it
        // created here as well as in the 14->15 migration, or the first
        // relationship write fails with "no such table: Relationship".
        self.table_create_relationship(&conn).await;
        self.table_create_jobs(&conn).await;

        self.discover_initial_settings(&conn).await?;

        conn.commit().await?;

        Ok(())
    }

    /// Bakes in the same defaults the legacy database starts with, minus the
    /// removed audit-log setting. The audit-trail tables were dropped, so no
    /// `SYSTEM_audit_log_enabled` entry is created here.
    async fn discover_initial_settings(&self, conn: &Transaction<'_>) -> Result<()> {
        self.setting_set(
            conn,
            DbSettingsObj {
                name: "SYSTEM_VERSION".into(),
                description: Some("Current version that the DB is on.".into()),
                num: Some(DB_VERSION),
                param: None,
            },
        )
        .await?;
        self.setting_set(
            conn,
            DbSettingsObj {
                name: "SYSTEM_API_URL".into(),
                description: Some("Current way for external hosts to connect".into()),
                num: None,
                param: Some("127.0.0.1:3030".into()),
            },
        )
        .await?;
        self.setting_set(
            conn,
            DbSettingsObj {
                name: "SYSTEM_DEFAULT_USER_AGENT".into(),
                description: Some(
                    "The default user agent to use when connecting to a site.".into(),
                ),
                num: None,
                param: Some("IntScrape V1.0".into()),
            },
        )
        .await?;
        self.setting_set(
            conn,
            DbSettingsObj {
                name: "SYSTEM_tag_count_popular_division".into(),
                description: Some(
                    "defines the division between popular tags an non popular tags".into(),
                ),
                num: Some(5),
                param: None,
            },
        )
        .await?;
        self.setting_set(
            conn,
            DbSettingsObj {
                name: "SYSTEM_tag_count_popular_division_old".into(),
                description: Some(
                    "defines the division between popular tags an non popular tags. If different then new number then start migration inside of db".into(),
                ),
                num: Some(5),
                param: None,
            },
        )
        .await?;
        Ok(())
    }

    /// Manages the DB shutdown
    pub async fn shutdown(&self) {
        let conn = match self.connect() {
            Ok(conn) => conn,
            Err(error) => {
                log::error!("Failed to open connection while shutting down: {error}");
                return;
            }
        };

        // `PRAGMA wal_checkpoint(TRUNCATE)` returns a result row, so it has to
        // be drained through `query` instead of `execute`.
        if let Err(error) = conn.query("PRAGMA wal_checkpoint(TRUNCATE);", ()).await {
            log::error!("Failed to checkpoint WAL file during shutdown: {error}");
        }
    }

    /// Loads the database into the cache
    async fn load_cache(&self) -> Result<()> {
        let conn = self.connect()?;

        self.namespace_load(&conn).await?;
        self.settings_load(&conn).await?;
        self.file_storage_location_load(&conn).await?;

        Ok(())
    }
}
