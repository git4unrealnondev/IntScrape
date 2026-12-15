use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use walkdir::WalkDir;

use bytes::Bytes;
use rayon::prelude::*;
use shared_types::{
    DEFAULT_PRIORITY, DbJobRecreation, DbJobsObj, FileAction, FileInternal, HashesSupported,
    PluginJob, ScraperParam, Url,
};
use strum::IntoEnumIterator;
use turso::Connection;

use crate::backup_path::dated_backup_destination;
use crate::db::{
    SQL_CHUNK_SIZE, SYSTEM_DATABASE_BACKUP_SITE, SYSTEM_DATABASE_SLURP_SITE, SYSTEM_FILE_HASH_SITE,
    SYSTEM_FILE_IMPORT_SITE, SYSTEM_FILE_SIZE_SITE, SYSTEM_NAMESPACE_FIX_SITE, SYSTEM_VACUUM_SITE,
    SYSTEM_STORAGE_CHECK_FILENAME_MODE, SYSTEM_STORAGE_CHECK_REDOWNLOAD_MODE, SYSTEM_STORAGE_CHECK_SITE,
};
use crate::web::manager::hash_bytes;

use super::TursoDatabase;

/// Namespace whose tag *name* is the URL a file was downloaded from.
const SOURCE_URL_NAMESPACE: &str = "source_url";

/// Rows per page for the storage walk.
///
/// This bounds both the file rows held in memory and the per-file tag fan-out
/// `file_ids_get_tags` returns for source-URL resolution, so it is deliberately
/// well below `SQL_CHUNK_SIZE`: a popular-missing-file page would otherwise
/// pull every tag of every file in the page just to find one `source_url` tag
/// each. The page loop is cheap (an indexed keyset range scan per page), and
/// the real cost of the walk is the filesystem probe per file either way.
const REDOWNLOAD_SCAN_PAGE: usize = 512;

/// Files per database round trip for the storage check. Each chunk costs one
/// batched filename lookup (plus one more for the files that need hashing),
/// so this is the unit the whole walk is metered in.
const STORAGE_CHECK_BATCH: usize = 1000;

/// Files per database batch during a directory import. Each batch is one
/// `namespace_ensure_set` + one `process_scraper_chunk_human` (three chunked
/// transactions total), so this bounds the transaction size while amortizing
/// the per-transaction cost that made per-file imports crawl under contention.
const IMPORT_BATCH_SIZE: usize = 1000;

/// Files between WAL checkpoints during a directory import.
///
/// Each batch already commits, but a commit only appends to the WAL. The import
/// job runs for hours, and nothing folds those frames into the main database
/// until shutdown/slurp/backup, so the WAL grows for the whole job (2.7 GB by
/// the end of a 150k-file run) and the final checkpoint has to write all of it
/// at once. Checking in every batch keeps the fold small and the WAL bounded.
/// `INTSCRAPE_IMPORT_CHECKPOINT_FILES` overrides this; `0` disables it.
const IMPORT_CHECKPOINT_EVERY: usize = 1000;

fn import_checkpoint_every() -> usize {
    std::env::var("INTSCRAPE_IMPORT_CHECKPOINT_FILES")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(IMPORT_CHECKPOINT_EVERY)
}

/// Outcome of one storage-check (cleanup) run.
#[derive(Default, Debug)]
pub(crate) struct StorageCheckSummary {
    checked: usize,
    already_correct: usize,
    moved_to_correct_place: usize,
    hashed: usize,
    dumpstered: usize,
    failures: usize,
}

/// Emit a progress line for every `step` files checked in filename mode.
/// `next_log` is the next count that should be reported; it advances past
/// every milestone the summary has reached so a single large chunk can cross
/// several at once.
fn log_filename_progress(summary: &StorageCheckSummary, next_log: &mut usize, filename_only: bool) {
    if !filename_only {
        return;
    }
    const STEP: usize = 100;
    while summary.checked >= *next_log {
        log::info!("Storage check (filename): {} filenames checked", next_log);
        *next_log += STEP;
    }
}

/// Generic, resumable progress tracker for a system job that walks a large,
/// deterministically-ordered collection (files, rows, ...).
///
/// It persists a single monotonically-advancing cursor — the number of items
/// already processed — in a `SYSTEM_scan_progress_<job_id>` setting, so an
/// interrupted scan resumes at the cursor instead of re-walking from the top.
/// It also emits a progress log line every `log_every` items.
///
/// This is deliberately site- and plugin-agnostic: any system job that walks a
/// collection in a stable order can drive it. The cursor is an item *count*,
/// so a caller resumes by skipping the first `cursor()` items.
pub(crate) struct ScanProgress {
    name: String,
    cursor: u64,
    log_every: u64,
    since_log: u64,
}

impl ScanProgress {
    /// Loads (or initialises) the progress for `job_id`. `log_every` is the
    /// number of items between progress log lines (clamped to at least 1).
    pub(crate) async fn load(db: &TursoDatabase, job_id: u64, log_every: u64) -> Self {
        let name = format!("SYSTEM_scan_progress_{job_id}");
        let cursor = db
            .setting_get_sync(&name)
            .await
            .and_then(|setting| setting.param)
            .and_then(|param| param.trim().parse::<u64>().ok())
            .unwrap_or(0);
        Self {
            name,
            cursor,
            log_every: log_every.max(1),
            since_log: 0,
        }
    }

    /// The number of items already processed; the caller skips this many.
    pub(crate) fn cursor(&self) -> u64 {
        self.cursor
    }

    /// Records that processing reached `index` (an absolute item position /
    /// running count) and emits a progress line every `log_every` items.
    ///
    /// Advances the log counter by the number of items moved since the last
    /// call (not by one), so the cadence is correct regardless of how many
    /// items each call covers — `step` is called once per batch, not per item.
    pub(crate) fn step(&mut self, index: u64, context: &str) {
        let advanced = index.saturating_sub(self.cursor);
        self.cursor = index;
        self.since_log += advanced;
        if self.since_log >= self.log_every {
            log::info!(
                "{context}: {} item(s) processed, now at {}.",
                self.since_log,
                self.cursor
            );
            self.since_log = 0;
        }
    }

    /// Persists the current cursor in place. Call at section boundaries and
    /// before any early return so an interrupted scan can resume.
    pub(crate) async fn checkpoint(&self, db: &TursoDatabase) {
        db.setting_set_sync(&shared_types::DbSettingsObj {
            name: self.name.clone(),
            description: Some("Resumable system-job scan cursor (item count)".into()),
            num: None,
            param: Some(self.cursor.to_string()),
        })
        .await;
    }

    /// Removes the cursor setting once the whole scan has completed, so the
    /// next run starts fresh and no stale progress row is left behind.
    pub(crate) async fn finish(&self, db: &TursoDatabase) {
        db.setting_remove_sync(&self.name).await;
    }
}

impl TursoDatabase {
    pub async fn run_system_job(&self, job: &DbJobsObj) -> bool {
        if self.should_exit() {
            return false;
        }

        // A slurp no longer pauses the poller or the IPC server; its write side
        // is short BEGIN IMMEDIATE batches that other jobs interleave with.
        // Only a second slurp (claimed in the race window before the first one
        // raised the flag) defers — a concurrent bulk import would fight over
        // the Tags_slurp staging table and the per-stage cursors.
        if self.is_slurping() && job.config.site.as_str() == SYSTEM_DATABASE_SLURP_SITE {
            log::warn!(
                "Deferring system job {} because another database slurp is running",
                job.id
            );
            return false;
        }

        let success = match job.config.site.as_str() {
            SYSTEM_DATABASE_BACKUP_SITE => self.run_backup_job(job).await,
            SYSTEM_DATABASE_SLURP_SITE => self.run_slurp_job(job).await,
            SYSTEM_FILE_IMPORT_SITE => self.run_import_job(job).await,
            SYSTEM_FILE_SIZE_SITE => match self.update_missing_file_sizes().await {
                Ok(_) => true,
                Err(error) => {
                    log::error!("File-size system job {} failed: {error}", job.id);
                    false
                }
            },
            SYSTEM_FILE_HASH_SITE => match self.hash_missing_file_hashes().await {
                Ok(_) => true,
                Err(error) => {
                    log::error!("File-hash system job {} failed: {error}", job.id);
                    false
                }
            },
            SYSTEM_STORAGE_CHECK_SITE => self.run_storage_check_job(job).await,
            SYSTEM_NAMESPACE_FIX_SITE => self.run_namespace_fix_job(job).await,
            SYSTEM_VACUUM_SITE => self.run_vacuum_job(job).await,
            _ => return false,
        };

        if self.should_exit() {
            return false;
        }

        self.complete_system_job(job).await;
        success
    }

    /// Registers the recurring vacuum job if none is queued and the
    /// `SYSTEM_vacuum_enabled` setting is not `false`. Called once at
    /// database open; the job then reschedules itself via its
    /// `AlwaysTime` recreation. Interval (seconds) comes from
    /// `SYSTEM_vacuum_interval_secs` at registration time (default a day).
    pub(crate) async fn ensure_vacuum_job(&self) {
        let enabled = self
            .setting_get_sync("SYSTEM_vacuum_enabled")
            .await
            .and_then(|setting| setting.param);
        if enabled.as_deref().map(str::trim) == Some("false") {
            return;
        }
        if self
            .jobs_get_all()
            .await
            .iter()
            .any(|job| job.config.site == SYSTEM_VACUUM_SITE)
        {
            return;
        }
        let interval = self
            .setting_get_sync("SYSTEM_vacuum_interval_secs")
            .await
            .and_then(|setting| setting.param)
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|seconds| *seconds > 0)
            .unwrap_or(86_400);
        self.jobs_add_single(PluginJob {
            time: crate::helper_functions::get_sys_time_in_secs(),
            reptime: interval,
            priority: 1,
            recreation: Some(DbJobRecreation::AlwaysTime(interval, None)),
            site: SYSTEM_VACUUM_SITE.to_string(),
            param: Vec::new(),
            user_data: BTreeMap::new(),
        })
        .await;
        log::info!(
            "Registered recurring vacuum job every {interval}s \
             (disable with SYSTEM_vacuum_enabled=false)"
        );
    }

    async fn pragma_i64(&self, conn: &Connection, name: &str) -> i64 {
        match conn.query(&format!("PRAGMA {name};"), ()).await {
            Ok(mut rows) => match rows.next().await {
                Ok(Some(row)) => row.get::<i64>(0).unwrap_or(-1),
                _ => -1,
            },
            Err(_) => -1,
        }
    }

    /// True when nothing else is using the database: no other job is
    /// running and no IPC handler is in flight.
    async fn vacuum_db_is_idle(&self, self_job_id: u64) -> bool {
        if self.ipc_active_count() > 0 {
            return false;
        }
        !self
            .jobs_get_all()
            .await
            .iter()
            .any(|job| job.id != self_job_id && job.isrunning)
    }

    /// Periodic idle maintenance. Turso 0.8.4 cannot do a safe unattended
    /// full `VACUUM` from a pooled daemon (MVCC vacuum panics while other
    /// connections hold table versions, incremental autovacuum has no
    /// builder flag, and `freelist_count` is a stub returning 0), so the
    /// job only: runs when idle (no running jobs, no in-flight IPC), folds
    /// the MVCC log with a TRUNCATE checkpoint, and logs the page count so
    /// bloat growth is visible. Actual file shrinkage is the operator-run
    /// `tasks database vacuum` path (daemon stopped, single connection).
    async fn run_vacuum_job(&self, job: &DbJobsObj) -> bool {
        if !self.vacuum_db_is_idle(job.id).await {
            log::info!(
                "Vacuum job {}: database busy (ipc_active={}); deferring",
                job.id,
                self.ipc_active_count()
            );
            return true;
        }
        let conn = match self.connect() {
            Ok(conn) => conn,
            Err(error) => {
                log::error!("Vacuum job {}: connect failed: {error}", job.id);
                return false;
            }
        };
        let pages = self.pragma_i64(&conn, "page_count").await;
        if let Err(error) = conn.pragma_query("wal_checkpoint(TRUNCATE)", |_row| Ok(())).await {
            log::error!("Vacuum job {}: checkpoint failed: {error}", job.id);
            return false;
        }
        log::info!(
            "Vacuum job {}: checkpointed idle database ({pages} pages); \
             run `intscrape tasks database vacuum` with the daemon stopped to reclaim file space",
            job.id
        );
        true
    }

    /// Offline full VACUUM: checkpoint-truncate, then VACUUM on a fresh
    /// connection after draining pooled idle connections. Refuses while
    /// IPC handlers are in flight; intended to run from the CLI with the
    /// daemon stopped (single-connection vacuum is the only mode Turso's
    /// MVCC vacuum survives — see `run_vacuum_job`). Returns
    /// (pages_before, pages_after).
    pub async fn vacuum_offline(&self) -> Result<(i64, i64), Box<dyn std::error::Error>> {
        if self.ipc_active_count() > 0 {
            return Err(
                "refusing to vacuum while IPC requests are in flight; stop the daemon first"
                    .into(),
            );
        }
        self.connection_pool.drain_idle();
        let conn = self.connect()?;
        let pages_before = self.pragma_i64(&conn, "page_count").await;
        conn.pragma_query("wal_checkpoint(TRUNCATE)", |_row| Ok(()))
            .await?;
        self.vacuum(&conn).await?;
        let pages_after = self.pragma_i64(&conn, "page_count").await;
        Ok((pages_before, pages_after))
    }

    async fn run_backup_job(&self, job: &DbJobsObj) -> bool {
        let Some(ScraperParam::Normal(destination)) = job.config.param.first() else {
            log::error!("Database backup job {} has no destination path", job.id);
            self.complete_system_job(job).await;
            return false;
        };
        let destination = dated_backup_destination(destination, SystemTime::now());
        match self.backup_db_to(Path::new(&destination)).await {
            Ok(()) => {
                log::info!("Database backup job {} wrote {}", job.id, destination);
                true
            }
            Err(error) => {
                log::error!(
                    "Database backup job {} failed for {}: {error}",
                    job.id,
                    destination
                );
                false
            }
        }
    }

    /// Imports every file under a directory into the db as a system job.
    ///
    /// `param[0]` is the directory to walk; an optional `param[1]` selects the
    /// `copy` / `move` / `hardlink` file action (defaults to `copy`). Files are
    /// hashed and placed like downloads, then recorded in batches: one
    /// `process_scraper_chunk_human` per `IMPORT_BATCH_SIZE` files instead of
    /// three transactions per file. That amortization is the difference between
    /// a crawl and a fast import on a busy, write-contended server.
    async fn run_import_job(&self, job: &DbJobsObj) -> bool {
        let Some(ScraperParam::Normal(location)) = job.config.param.first() else {
            log::error!("File-import job {} has no directory", job.id);
            self.complete_system_job(job).await;
            return false;
        };

        let action = match job.config.param.get(1) {
            Some(ScraperParam::Normal(value)) if value.eq_ignore_ascii_case("move") => {
                FileAction::Move
            }
            Some(ScraperParam::Normal(value)) if value.eq_ignore_ascii_case("hardlink") => {
                FileAction::HardLink
            }
            _ => FileAction::Copy,
        };

        let location_path = Path::new(location);
        if !location_path.is_dir() {
            log::error!(
                "File-import job {} directory does not exist or is not a directory: {}",
                job.id,
                location
            );
            self.complete_system_job(job).await;
            return false;
        }

        let started = std::time::Instant::now();

        // Collect the file set first so imports run in bounded batches, each
        // recorded with a single transaction group instead of one per file.
        let mut files: Vec<PathBuf> = Vec::new();
        for entry in WalkDir::new(location_path).into_iter() {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    log::warn!(
                        "File-import job {} could not read a path under {}: {error}",
                        job.id,
                        location
                    );
                    continue;
                }
            };
            if entry.file_type().is_file() {
                files.push(entry.path().to_path_buf());
            }
        }

        let total = files.len();
        log::info!(
            "File-import job {} starting: directory={}, action={:?}, {} files",
            job.id,
            location,
            action,
            total
        );

        let mut imported = 0usize;
        let mut failed = 0usize;
        let mut processed = 0usize;
        let checkpoint_every = import_checkpoint_every();
        let mut next_checkpoint = checkpoint_every;

        for batch in files.chunks(IMPORT_BATCH_SIZE) {
            if self.should_exit() {
                log::warn!(
                    "File-import job {} aborting: {processed} of {total} files processed",
                    job.id
                );
                self.truncate_import_wal(job.id).await;
                return false;
            }

            let (ok, bad) = self.import_files_batch(batch, action).await;
            imported += ok;
            failed += bad;
            processed += batch.len();

            if checkpoint_every > 0 && processed >= next_checkpoint {
                self.checkpoint_import_wal(job.id, processed).await;
                while next_checkpoint <= processed {
                    next_checkpoint += checkpoint_every;
                }
            }

            log::info!(
                "File-import job {} progress: {processed}/{total} files, {imported} imported, {failed} failed",
                job.id
            );
        }

        if checkpoint_every > 0 {
            self.truncate_import_wal(job.id).await;
        }

        log::info!(
            "File-import job {} finished in {:?}: {imported} imported, {failed} failed ({} files) from {}",
            job.id,
            started.elapsed(),
            total,
            location
        );
        failed == 0
    }

    /// Folds committed WAL frames into the main database during a long import.
    ///
    /// `PASSIVE` never blocks readers or the writer: it copies whatever frames
    /// are not pinned by a snapshot and leaves the rest for the next call. That
    /// keeps the WAL bounded while the concurrent scraper is running.
    async fn checkpoint_import_wal(&self, job_id: u64, processed: usize) {
        let Ok(conn) = self.connect() else {
            log::warn!("File-import job {job_id}: could not connect to checkpoint the WAL");
            return;
        };

        let started = std::time::Instant::now();
        let mut busy = -1i64;
        let mut log_frames = -1i64;
        let mut copied = -1i64;
        if let Err(error) = conn
            .pragma_query("wal_checkpoint(PASSIVE)", |row| {
                busy = row.get::<i64>(0).unwrap_or(-1);
                log_frames = row.get::<i64>(1).unwrap_or(-1);
                copied = row.get::<i64>(2).unwrap_or(-1);
                Ok(())
            })
            .await
        {
            log::warn!("File-import job {job_id}: WAL checkpoint failed: {error}");
            return;
        }

        log::info!(
            "File-import job {job_id}: WAL checkpoint at {processed} files in {} ms \
             (busy={busy}, log_frames={log_frames}, copied={copied})",
            started.elapsed().as_millis()
        );
    }

    /// Best-effort `TRUNCATE` after an import so the next job starts with an
    /// empty WAL instead of inheriting this job's frames.
    async fn truncate_import_wal(&self, job_id: u64) {
        let Ok(conn) = self.connect() else {
            return;
        };

        let started = std::time::Instant::now();
        let mut busy = -1i64;
        let mut log_frames = -1i64;
        let mut copied = -1i64;
        if let Err(error) = conn
            .pragma_query("wal_checkpoint(TRUNCATE)", |row| {
                busy = row.get::<i64>(0).unwrap_or(-1);
                log_frames = row.get::<i64>(1).unwrap_or(-1);
                copied = row.get::<i64>(2).unwrap_or(-1);
                Ok(())
            })
            .await
        {
            log::warn!("File-import job {job_id}: final WAL truncate failed: {error}");
            return;
        }

        log::info!(
            "File-import job {job_id}: final WAL truncate in {} ms \
             (busy={busy}, log_frames={log_frames}, copied={copied})",
            started.elapsed().as_millis()
        );
    }

    async fn run_slurp_job(&self, job: &DbJobsObj) -> bool {
        let Some(ScraperParam::Normal(source)) = job.config.param.first() else {
            log::error!("Database slurp job {} has no source path", job.id);
            return false;
        };

        match self.db_slurp_blocking(Path::new(source)) {
            Ok((namespaces, tags, files)) => {
                log::info!(
                    "Database slurp job {} imported {} namespaces, {} tags, and {} files",
                    job.id,
                    namespaces,
                    tags,
                    files
                );
                true
            }
            Err(error) => {
                log::error!("Database slurp job {} failed: {error}", job.id);
                false
            }
        }
    }

    /// Dispatches the `SYSTEM_STORAGE_CHECK_SITE` family by its mode param:
    ///
    /// - `redownload` — queue recovery jobs for DB files missing from disk.
    /// - `filename` — cleanup pass that trusts file names only (stored files
    ///   are named by their SHA-512): known files are moved into place,
    ///   everything else goes to the dumpster without ever hashing content.
    /// - default (no param) — cleanup pass that first tries the file name,
    ///   then hashes whatever the name could not resolve.
    async fn run_storage_check_job(&self, job: &DbJobsObj) -> bool {
        let mode = match job.config.param.first() {
            Some(ScraperParam::Normal(mode)) => mode.clone(),
            _ => String::new(),
        };

        match mode.as_str() {
            SYSTEM_STORAGE_CHECK_REDOWNLOAD_MODE => match self.redownload_missing_files().await {
                Ok(summary) => {
                    log::info!(
                        "Redownload system job {} queued {} recovery job(s): {} missing file(s), \
                             {} without a source URL, {} with no plugin for their URL",
                        job.id,
                        summary.queued_jobs,
                        summary.missing_files,
                        summary.no_source_url,
                        summary.no_plugin,
                    );
                    true
                }
                Err(error) => {
                    log::error!("Redownload system job {} failed: {error}", job.id);
                    false
                }
            },
            SYSTEM_STORAGE_CHECK_FILENAME_MODE => self.run_cleanup_job(job, true).await,
            "" => self.run_cleanup_job(job, false).await,
            other => {
                log::warn!(
                    "Storage-check system job {} has unknown mode {other:?}; ignoring",
                    job.id,
                );
                false
            }
        }
    }

    /// Delegates the namespace-fix sweep to the site plugins.
    ///
    /// The base is site-agnostic: `param[0]` names the target site (empty =
    /// every site), and the actual "which namespace is the dumping ground"
    /// knowledge lives in the plugin. The plugin registers a `namespace_fix`
    /// callback (see the e6 plugin) that does the per-site work through the
    /// generic `tag_move_id_to_id` IPC primitive.
    async fn run_namespace_fix_job(&self, job: &DbJobsObj) -> bool {
        let site = match job.config.param.first() {
            Some(ScraperParam::Normal(site)) => site.clone(),
            _ => String::new(),
        };

        let Some(plugin_manager) = self.plugin_manager() else {
            log::error!("Namespace-fix system job {} has no plugin manager", job.id);
            self.complete_system_job(job).await;
            return false;
        };

        let callback = shared_types::CallbackInfoInput {
            vers: 0,
            data_name: vec!["site".to_string()],
            data: vec![shared_types::CallbackCustomDataReturning::String(site.clone())],
        };

        let result = plugin_manager.external_plugin_call(&"namespace_fix".to_string(), &callback);
        let moved = result
            .get("moved")
            .and_then(|value| match value {
                shared_types::CallbackCustomDataReturning::U64(moved) => Some(*moved),
                _ => None,
            })
            .unwrap_or(0);

        log::info!(
            "Namespace-fix system job {} ({}) re-homed {} relationship(s).",
            job.id,
            if site.is_empty() { "all sites" } else { site.as_str() },
            moved
        );
        true
    }

    async fn run_cleanup_job(&self, job: &DbJobsObj, filename_only: bool) -> bool {
        match self.storage_check_files(job.id, filename_only).await {
            Ok(_) => true,
            Err(error) => {
                log::error!("Storage check system job {} failed: {error}", job.id);
                false
            }
        }
    }

    /// Cleanup pass over every storage root: files the database knows are
    /// moved to their correct partitioned place if they are misplaced, and
    /// files the database does not know are moved into the dumpster (the
    /// `dumpster` directory next to the default storage location, preserving
    /// each file's path relative to its storage root).
    ///
    /// Stored files are named by their SHA-512, so each file is first checked
    /// by name — one batched DB lookup per chunk and no hashing at all for
    /// the (overwhelmingly common) healthy case. Only files the name cannot
    /// resolve are hashed, and only in `filename_only` mode are they hashed
    /// never at all: they go straight to the dumpster.
    pub(crate) async fn storage_check_files(
        &self,
        job_id: u64,
        filename_only: bool,
    ) -> Result<StorageCheckSummary, Box<dyn Error + Send + Sync>> {
        let conn = self.connect()?;
        let storage = self.file_storage_get_all(&conn).await?;
        if storage.is_empty() {
            log::warn!("Storage check found no storage locations recorded; nothing to check");
            return Ok(StorageCheckSummary::default());
        }
        let (default_base, _) = self.file_download_location_get(&conn).await?;
        let dumpster_root = default_base.with_file_name("dumpster");

        // Deterministic root order for reproducible walks/logs.
        let mut roots: Vec<(u64, String)> = storage.into_iter().collect();
        roots.sort_unstable();
        let storage_map: HashMap<u64, String> = roots.iter().cloned().collect();

        // Resumable cursor over the whole walk. The cursor counts *completed
        // top-level folders* (the immediate subdirectories of a storage root),
        // not files: an interrupted run resumes at the first folder it has not
        // finished and never descends into the folders already done. A
        // near-complete run therefore jumps straight to the remaining folders
        // instead of re-walking the whole tree. Loose files at a root are few
        // and are always rechecked. `summary.checked` still counts files, for
        // reporting.
        let mut progress = ScanProgress::load(self, job_id, 100).await;
        let resume_folders = progress.cursor();
        let mut folder_index: u64 = 0;

        let mut summary = StorageCheckSummary::default();
        let mut next_filename_log: usize = 100;
        let mut completed = true;
        'roots: for (_, root) in &roots {
            if self.should_exit() {
                completed = false;
                break;
            }
            let root_path = Path::new(root);

            // Split the immediate children of this root into loose files (always
            // processed) and top-level folders (the resume unit), each in name
            // order. Reading a single directory level keeps memory tiny no
            // matter how large or deep the tree is. Walk errors are tallied.
            let mut walk_errors = 0usize;
            let mut loose: Vec<PathBuf> = Vec::new();
            let mut dirs: Vec<PathBuf> = Vec::new();
            for entry in WalkDir::new(root_path)
                .max_depth(1)
                .sort_by_file_name()
                .into_iter()
                .filter_map(|entry| match entry {
                    Ok(entry) => Some(entry),
                    Err(_) => {
                        walk_errors += 1;
                        None
                    }
                })
            {
                let path = entry.path();
                // Skip the root itself and the dumpster subtree (when it happens
                // to live inside the root), so dumped files are not re-dumped.
                if path == root_path || path.starts_with(&dumpster_root) {
                    continue;
                }
                if entry.file_type().is_dir() {
                    dirs.push(path.to_path_buf());
                } else if entry.file_type().is_file() {
                    loose.push(path.to_path_buf());
                }
            }

            // Loose files: rechecked every run (normally there are none).
            for chunk in loose.chunks(STORAGE_CHECK_BATCH) {
                if self.should_exit() {
                    completed = false;
                    break 'roots;
                }
                self.storage_check_chunk(
                    &conn,
                    &storage_map,
                    root_path,
                    chunk,
                    filename_only,
                    &dumpster_root,
                    &mut summary,
                )
                .await?;
                summary.checked += chunk.len();
                log_filename_progress(&summary, &mut next_filename_log, filename_only);
            }

            // Top-level folders in name order. Folders before the cursor were
            // completed by a previous run: skip them without descending. Stop at
            // the first folder this run cannot finish.
            for dir in &dirs {
                if folder_index < resume_folders {
                    folder_index += 1;
                    continue;
                }
                if self.should_exit() {
                    completed = false;
                    break 'roots;
                }

                // Stream this folder's files in bounded-memory batches.
                let mut chunk: Vec<PathBuf> = Vec::with_capacity(STORAGE_CHECK_BATCH);
                let walker = WalkDir::new(dir)
                    .sort_by_file_name()
                    .into_iter()
                    .filter_map(|entry| match entry {
                        Ok(entry) => Some(entry),
                        Err(_) => {
                            walk_errors += 1;
                            None
                        }
                    })
                    .filter(|entry| entry.file_type().is_file())
                    .map(|entry| entry.path().to_path_buf())
                    .filter(|path| !path.starts_with(&dumpster_root));
                for path in walker {
                    if self.should_exit() {
                        completed = false;
                        break 'roots;
                    }
                    chunk.push(path);
                    if chunk.len() < STORAGE_CHECK_BATCH {
                        continue;
                    }
                    self.storage_check_chunk(
                        &conn,
                        &storage_map,
                        root_path,
                        &chunk,
                        filename_only,
                        &dumpster_root,
                        &mut summary,
                    )
                    .await?;
                    summary.checked += chunk.len();
                    log_filename_progress(&summary, &mut next_filename_log, filename_only);
                    chunk.clear();
                }
                if !completed {
                    // Exited mid-folder: leave the cursor on this folder so the
                    // whole folder is redone on the next run.
                    break;
                }
                if !chunk.is_empty() {
                    self.storage_check_chunk(
                        &conn,
                        &storage_map,
                        root_path,
                        &chunk,
                        filename_only,
                        &dumpster_root,
                        &mut summary,
                    )
                    .await?;
                    summary.checked += chunk.len();
                    log_filename_progress(&summary, &mut next_filename_log, filename_only);
                }

                // Folder fully scanned: advance and persist the resume cursor.
                folder_index += 1;
                progress.step(folder_index, "Storage check (folders)");
                progress.checkpoint(self).await;
            }

            summary.failures += walk_errors;
        }

        if completed {
            // Whole walk finished: clear the resume cursor so the next run
            // starts fresh.
            progress.finish(self).await;
        } else {
            // Stopped early (shutdown): keep the cursor for the next run.
            log::info!(
                "Storage check stopped early at {} file(s); will resume on next run.",
                progress.cursor()
            );
        }

        log::info!(
            "Storage check finished: {} checked, {} already correct, {} moved into place, \
             {} hashed, {} to dumpster, {} failure(s).",
            summary.checked,
            summary.already_correct,
            summary.moved_to_correct_place,
            summary.hashed,
            summary.dumpstered,
            summary.failures,
        );
        Ok(summary)
    }

    #[allow(clippy::too_many_arguments)]
    async fn storage_check_chunk(
        &self,
        conn: &Connection,
        storage_map: &HashMap<u64, String>,
        root: &Path,
        paths: &[PathBuf],
        filename_only: bool,
        dumpster_root: &Path,
        summary: &mut StorageCheckSummary,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        // 1. Filename quick check: one batched lookup for the whole chunk.
        let stems: Vec<String> = paths
            .iter()
            .filter_map(|path| sha512_filename_stem(path))
            .collect();
        let by_hash = if stems.is_empty() {
            HashMap::new()
        } else {
            self.lookup_files_by_hash(conn, &stems).await?
        };

        let mut to_hash: Vec<&PathBuf> = Vec::new();
        for path in paths {
            match sha512_filename_stem(path).and_then(|stem| by_hash.get(&stem)) {
                Some(file) => {
                    let file = file.clone();
                    if storage_check_move_to_expected(path, storage_map, &file, filename_only) {
                        summary.moved_to_correct_place += 1;
                    } else {
                        summary.already_correct += 1;
                    }
                }
                None if filename_only => {
                    if move_to_dumpster(path, root, dumpster_root) {
                        summary.dumpstered += 1;
                    } else {
                        summary.failures += 1;
                    }
                }
                None => to_hash.push(path),
            }
        }

        if to_hash.is_empty() {
            return Ok(());
        }

        // 2. Hash fallback: hash whatever the name could not resolve, then
        // batch-lookup the computed hashes the same way.
        let mut computed: Vec<(&PathBuf, String)> = Vec::new();
        for path in to_hash {
            match crate::web::manager::hash_file_sha512(path) {
                Ok(hash) => {
                    summary.hashed += 1;
                    computed.push((path, hash));
                }
                Err(error) => {
                    log::error!("Storage check could not hash {}: {error}", path.display());
                    summary.failures += 1;
                }
            }
        }
        if computed.is_empty() {
            return Ok(());
        }
        let hashes: Vec<String> = computed.iter().map(|(_, hash)| hash.clone()).collect();
        let found = self.lookup_files_by_hash(conn, &hashes).await?;
        for (path, hash) in &computed {
            match found.get(hash) {
                Some(file) => {
                    let file = file.clone();
                    if storage_check_move_to_expected(path, storage_map, &file, filename_only) {
                        summary.moved_to_correct_place += 1;
                    } else {
                        summary.already_correct += 1;
                    }
                }
                None => {
                    if move_to_dumpster(path, root, dumpster_root) {
                        summary.dumpstered += 1;
                    } else {
                        summary.failures += 1;
                    }
                }
            }
        }

        Ok(())
    }

    /// Batched file lookup by SHA-512 digest: primary `File.hash` first,
    /// then the `SHA512` identifying hash in `FileHashes` for files whose
    /// primary hash is something else (e.g. slurp-imported rows).
    async fn lookup_files_by_hash(
        &self,
        conn: &Connection,
        hashes: &[String],
    ) -> Result<HashMap<String, FileInternal>, Box<dyn Error + Send + Sync>> {
        let mut out = self.files_get_by_hash(conn, hashes).await?;
        let keys: Vec<(String, String)> = hashes
            .iter()
            .map(|hash| ("SHA512".to_string(), hash.clone()))
            .collect();
        for ((_, digest), file) in self.hashes_files_get(conn, &keys).await? {
            out.entry(digest).or_insert(file);
        }
        Ok(out)
    }

    /// Queues a plugin scrape job for every file recorded in the database whose
    /// file is no longer present on disk.
    ///
    /// The recovery jobs are ordinary `ScraperParam::Url` jobs carrying the
    /// `INTSCRAPE_REDOWNLOAD` marker, so the normal scheduler applies the
    /// owning plugin's rate limiter and download handling, and `web::manager`
    /// skips `url_dump` and re-hashing for them. This job only has to answer
    /// "which recorded files are gone, and where did they come from".
    ///
    /// Walks `File` in keyset pages so memory is bounded by `REDOWNLOAD_SCAN_PAGE`
    /// rather than by library size, and probes the filesystem on the blocking
    /// pool so a multi-million-file walk cannot stall the async runtime.
    ///
    /// Note this does not dedupe against recovery jobs enqueued by an earlier
    /// run: `Jobs` is unique on `(time, reptime, site, param)` and `time` is
    /// the current second, so a repeated run inserts fresh rows. That matches
    /// the legacy backend's behaviour; suppressing them would need a query the
    /// "no custom SQL" constraint rules out here.
    pub(crate) async fn redownload_missing_files(
        &self,
    ) -> Result<RedownloadSummary, Box<dyn Error + Send + Sync>> {
        let conn = self.connect()?;

        // One entry per configured storage root; tiny, and read once.
        let storage = self.file_storage_get_all(&conn).await?;
        if storage.is_empty() {
            log::warn!("Redownload job found no storage locations recorded; nothing to check");
            return Ok(RedownloadSummary::default());
        }

        // Cloned once so the blocking walk owns it; the guard would otherwise be
        // held across every page's `spawn_blocking`.
        let Some(plugin_manager) = self.plugin_manager.read().clone() else {
            log::warn!("Redownload job cannot run: plugin manager is not initialized");
            return Ok(RedownloadSummary::default());
        };

        let mut summary = RedownloadSummary::default();
        let mut after_id = 0u64;

        loop {
            if self.should_exit() {
                log::info!("Redownload job stopping early on shutdown flag");
                break;
            }

            let page = self
                .file_get_page(&conn, after_id, REDOWNLOAD_SCAN_PAGE)
                .await?;
            if page.is_empty() {
                break;
            }
            after_id = page.last().and_then(|file| file.id).unwrap_or(after_id);

            // Probing storage is filesystem I/O, one stat per file per storage
            // root: offload the whole page rather than blocking a runtime
            // worker on it.
            let roots = storage.clone();
            let missing = tokio::task::spawn_blocking(move || {
                page.into_iter()
                    .filter(|file| !file_present_in_storage(file, &roots))
                    .collect::<Vec<FileInternal>>()
            })
            .await
            .map_err(|error| format!("redownload storage walk panicked: {error}"))?;

            if missing.is_empty() {
                continue;
            }
            summary.missing_files += missing.len() as u64;

            // Batched existing lookup: every tag of every missing file in this
            // page, resolved in one union query rather than per file.
            let missing_ids: HashSet<u64> = missing.iter().filter_map(|file| file.id).collect();
            let tags_by_file = self.file_ids_get_tags(&conn, &missing_ids).await?;

            let mut seen_in_page: HashSet<u64> = HashSet::new();
            let mut jobs: Vec<PluginJob> = Vec::with_capacity(missing.len());
            for file in &missing {
                let Some(file_id) = file.id else {
                    continue;
                };
                // A file can carry more than one `source_url` tag; one recovery
                // job per file is enough.
                if !seen_in_page.insert(file_id) {
                    continue;
                }

                let Some(source_url) = tags_by_file
                    .get(&file_id)
                    .and_then(|tags| {
                        tags.iter()
                            .find(|tag| tag.namespace.name == SOURCE_URL_NAMESPACE)
                    })
                    .map(|tag| tag.name.clone())
                else {
                    summary.no_source_url += 1;
                    continue;
                };

                let Some(site) = plugin_manager.site_for_url(&source_url) else {
                    summary.no_plugin += 1;
                    continue;
                };

                jobs.push(redownload_job(file, source_url, site));
            }

            if !jobs.is_empty() {
                // One chunked statement per page, autocommitted: the page is
                // already the transaction unit, so no enclosing transaction
                // (and no hand-written BEGIN/COMMIT) is needed.
                self.jobs_bulk_add_sql(&conn, &jobs).await?;
                summary.queued_jobs += jobs.len() as u64;
            }
        }

        Ok(summary)
    }

    async fn backup_db_to(
        &self,
        destination: &Path,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let conn = self.connect()?;
        let _ = conn.query("PRAGMA wal_checkpoint(TRUNCATE);", ()).await;
        if let Some(parent) = destination.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::copy(&self.db_path, destination)?;
        Ok(())
    }

    pub async fn update_missing_file_sizes(
        &self,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let connection = self.connect()?;
        let storage = self.file_storage_get_all(&connection).await?;

        let mut last_file_id = 0;
        loop {
            if self.should_exit() {
                break;
            }

            let mut rows = connection
                .query(
                    &format!(
                        "SELECT f.id, fh.digest, f.extension, f.storage_id
                         FROM File f
                         JOIN FileHashes fh
                           ON fh.file_id = f.id AND fh.algorithm = 'SHA512'
                         WHERE f.size_bytes IS NULL AND f.id > ?1
                         ORDER BY f.id
                         LIMIT {}",
                        SQL_CHUNK_SIZE,
                    ),
                    (last_file_id as i64,),
                )
                .await?;

            let batch: Vec<(u64, String, String, u64)> = {
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push((
                        row.get::<i64>(0)? as u64,
                        row.get(1)?,
                        row.get(2)?,
                        row.get::<i64>(3)? as u64,
                    ));
                }
                out
            };

            if batch.is_empty() {
                break;
            }

            last_file_id = batch.last().map(|(id, _, _, _)| *id).unwrap_or(0);

            let updates: Vec<(u64, u64)> = batch
                .iter()
                .filter_map(|(id, hash, extension, storage_id)| {
                    let file = shared_types::FileInternal {
                        id: Some(*id),
                        hash: hash.clone(),
                        extension: extension.clone(),
                        storage_id: *storage_id,
                        size_bytes: None,
                    };
                    let path = storage
                        .get(storage_id)
                        .and_then(|base| super::file::file_on_disk(&file, base))
                        .or_else(|| {
                            storage
                                .iter()
                                .find(|(sid, _)| **sid != *storage_id)
                                .and_then(|(_, base)| super::file::file_on_disk(&file, base))
                        })?;
                    std::fs::metadata(path).ok().map(|m| (*id, m.len()))
                })
                .collect();

            if !updates.is_empty() {
                loop {
                    match self.file_sizes_update(&connection, &updates).await {
                        Ok(()) => break,
                        Err(error) if Self::is_concurrency_conflict(&error) => {
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
            }

            log::info!(
                "File-size system has processed files through id: {}",
                last_file_id,
            );
        }

        Ok(())
    }

    pub async fn hash_missing_file_hashes(
        &self,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let connection = self.connect()?;

        let algorithms: Vec<(&'static str, HashesSupported)> = HashesSupported::iter()
            .map(|hash| match hash {
                HashesSupported::Md5(_) => ("MD5", HashesSupported::Md5(String::new())),
                HashesSupported::Sha1(_) => ("SHA1", HashesSupported::Sha1(String::new())),
                HashesSupported::Sha256(_) => ("SHA256", HashesSupported::Sha256(String::new())),
                HashesSupported::Sha512(_) => ("SHA512", HashesSupported::Sha512(String::new())),
                // HashesSupported::IPFSCID(_) => ("IPFSCID", HashesSupported::IPFSCID(String::new())),
                // HashesSupported::IPFSCID1(_) => {
                //     ("IPFSCID1", HashesSupported::IPFSCID1(String::new()))
                // }
                HashesSupported::ImageHash(_) => {
                    ("ImageHash", HashesSupported::ImageHash(String::new()))
                }
            })
            .collect();

        let mut last_file_id = 0;
        loop {
            if self.should_exit() {
                break;
            }

            log::info!(
                "System file hasher has processed files through id: {}",
                last_file_id,
            );

            let mut rows = connection
                .query(
                    &format!(
                        "SELECT id FROM File f
                         WHERE NOT EXISTS (
                             SELECT 1 FROM FileHashes fh WHERE fh.file_id = f.id
                         ) AND id > ?1
                         ORDER BY id
                         LIMIT {}",
                        SQL_CHUNK_SIZE,
                    ),
                    (last_file_id as i64,),
                )
                .await?;

            let file_ids: Vec<u64> = {
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row.get::<i64>(0)? as u64);
                }
                out
            };

            if file_ids.is_empty() {
                break;
            }

            // Guarded by the `is_empty` break above.
            if let Some(last) = file_ids.last() {
                last_file_id = *last;
            }

            if self.should_exit() {
                break;
            }

            // Resolve every path in one bulk call: the storage map and
            // `SYSTEM_file_location` setting are loaded once for the whole
            // chunk instead of once per file (which was a full
            // `FileStorageLocations` scan per file).
            let file_paths: Vec<(u64, String)> = self
                .file_get_physical_path_bulk(&connection, &file_ids)
                .await
                .unwrap_or_default();

            let pending: Vec<(u64, String, String)> = tokio::task::spawn_blocking({
                let algorithms = algorithms.clone();
                move || {
                    file_paths
                        .par_iter()
                        .flat_map(|(file_id, path)| {
                            let bytes = match std::fs::read(path) {
                                Ok(bytes) => Bytes::from(bytes),
                                Err(error) => {
                                    log::warn!("Cannot read file {file_id} while hashing: {error}");
                                    return Vec::new();
                                }
                            };
                            algorithms
                                .iter()
                                .map(|(algorithm, kind)| {
                                    (
                                        *file_id,
                                        (*algorithm).to_string(),
                                        hash_bytes(&bytes, kind).0,
                                    )
                                })
                                .collect::<Vec<_>>()
                        })
                        .collect()
                }
            })
            .await?;

            if !pending.is_empty() {
                let tuples: Vec<(u64, &str, &str)> = pending
                    .iter()
                    .filter(|(_, _, digest)| !digest.is_empty())
                    .map(|(id, algo, digest)| (*id, algo.as_str(), digest.as_str()))
                    .collect();
                if !tuples.is_empty() {
                    loop {
                        match self.file_hashes_add_bulk(&connection, &tuples).await {
                            Ok(()) => break,
                            Err(error) if Self::is_concurrency_conflict(&error) => {
                                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                            }
                            Err(error) => return Err(error.into()),
                        }
                    }
                }
                log::info!("File-hash system updated {} files", pending.len(),);
            }
        }

        Ok(())
    }
}

/// What one redownload run did, for aggregate logging.
///
/// Counters rather than one log line per file: a storage walk can cover
/// millions of rows, and `agents.md` requires per-item logging to stay out of
/// these paths.
#[derive(Default)]
pub(crate) struct RedownloadSummary {
    missing_files: u64,
    queued_jobs: u64,
    no_source_url: u64,
    no_plugin: u64,
}

/// Whether a file's bytes are still present under any configured storage root.
///
/// Checks the file's own `storage_id` root first (the overwhelmingly common
/// case), then the rest, because a library restored from a backup or moved
/// between roots will not be where the database says it is.
fn file_present_in_storage(file: &FileInternal, roots: &HashMap<u64, String>) -> bool {
    if let Some(own_root) = roots.get(&file.storage_id)
        && super::file::file_on_disk(file, own_root).is_some()
    {
        return true;
    }
    roots
        .values()
        .any(|root| super::file::file_on_disk(file, root).is_some())
}

/// The file-name stem if it looks like a SHA-512 digest (128 hex chars,
/// normalised to the uppercase form stored files are named with). Anything
/// else cannot be a stored file's name and skips the quick check.
fn sha512_filename_stem(path: &Path) -> Option<String> {
    let stem = path.file_stem()?.to_str()?;
    if stem.len() == 128 && stem.chars().all(|c| c.is_ascii_hexdigit()) {
        Some(stem.to_ascii_uppercase())
    } else {
        None
    }
}

/// Where a known file belongs on disk: its storage root, hash-partitioned
/// exactly like `super::file::file_on_disk` resolves it. Returns `None` for
/// rows whose hash is too short to partition (legacy short hashes).
fn expected_storage_path(base: &Path, file: &FileInternal) -> Option<PathBuf> {
    if file.hash.len() <= 6 {
        return None;
    }
    let mut path = base.to_path_buf();
    path.push(&file.hash[0..2]);
    path.push(&file.hash[2..4]);
    path.push(&file.hash[4..6]);
    path.push(&file.hash);
    Some(path.with_added_extension(&file.extension))
}

/// Moves a file to its correct place if it is misplaced. Returns whether a
/// move happened; a file already in place (or whose target exists) reports
/// `false`. Copy-then-remove like the legacy backend, so it works across
/// filesystems; the target is never overwritten.
fn storage_check_move_to_expected(
    path: &Path,
    storage_map: &HashMap<u64, String>,
    file: &FileInternal,
    filename_only: bool,
) -> bool {
    let Some(base) = storage_map.get(&file.storage_id) else {
        log::warn!(
            "Storage check: no storage root recorded for file {}, leaving {} in place",
            file.hash,
            path.display()
        );
        return false;
    };
    let base = Path::new(base);
    let target = if filename_only {
        // The legacy filename mode kept the original file name.
        if file.hash.len() <= 6 {
            return false;
        }
        let Some(file_name) = path.file_name() else {
            return false;
        };
        base.join(&file.hash[0..2])
            .join(&file.hash[2..4])
            .join(&file.hash[4..6])
            .join(file_name)
    } else {
        let Some(target) = expected_storage_path(base, file) else {
            return false;
        };
        target
    };
    move_file_to(path, &target)
}

/// Moves a file the database does not know into the dumpster, preserving
/// its path relative to its storage root so files from different roots (or
/// with colliding names) cannot clobber each other.
fn move_to_dumpster(path: &Path, root: &Path, dumpster_root: &Path) -> bool {
    let relative = path
        .strip_prefix(root)
        .unwrap_or_else(|_| path.file_name().map(Path::new).unwrap_or(path));
    move_file_to(path, &dumpster_root.join(relative))
}

/// Copy-then-remove move that never overwrites an existing target.
/// Returns whether the file was moved.
fn move_file_to(path: &Path, target: &Path) -> bool {
    if path == target || !path.exists() || target.exists() {
        return false;
    }
    let Some(parent) = target.parent() else {
        return false;
    };
    if std::fs::create_dir_all(parent).is_ok()
        && std::fs::copy(path, target).is_ok()
        && std::fs::remove_file(path).is_ok()
    {
        log::info!("Moved file: {} to: {}", path.display(), target.display());
        true
    } else {
        log::error!(
            "Storage check failed to move {} to {}",
            path.display(),
            target.display()
        );
        false
    }
}

/// Builds the recovery job for one missing file.
///
/// Pure so the job shape can be asserted without a plugin manager: the
/// `INTSCRAPE_REDOWNLOAD*` `user_data` keys are a contract with
/// `web::manager`, not an implementation detail.
fn redownload_job(file: &FileInternal, source_url: String, site: String) -> PluginJob {
    PluginJob {
        time: crate::helper_functions::get_sys_time_in_secs(),
        reptime: 0,
        // Recovery jobs jump the queue, matching the legacy backend: a
        // recorded-but-absent file is a real loss to repair.
        priority: DEFAULT_PRIORITY,
        recreation: None,
        site,
        param: vec![ScraperParam::Url(Url {
            url: source_url,
            local_modifiers: Vec::new(),
        })],
        user_data: {
            let mut user_data = std::collections::BTreeMap::new();
            user_data.insert("INTSCRAPE_REDOWNLOAD".to_string(), "true".to_string());
            if let Some(file_id) = file.id {
                user_data.insert(
                    "INTSCRAPE_REDOWNLOAD_FILE_ID".to_string(),
                    file_id.to_string(),
                );
            }
            user_data.insert("INTSCRAPE_REDOWNLOAD_HASH".to_string(), file.hash.clone());
            user_data.insert(
                "INTSCRAPE_REDOWNLOAD_STORAGE_ID".to_string(),
                file.storage_id.to_string(),
            );
            user_data
        },
    }
}

pub fn is_system_job(job: &DbJobsObj) -> bool {
    matches!(
        job.config.site.as_str(),
        SYSTEM_DATABASE_BACKUP_SITE
            | SYSTEM_DATABASE_SLURP_SITE
            | SYSTEM_FILE_IMPORT_SITE
            | SYSTEM_FILE_SIZE_SITE
            | SYSTEM_FILE_HASH_SITE
            | SYSTEM_STORAGE_CHECK_SITE
            | SYSTEM_NAMESPACE_FIX_SITE
    ) || matches!(
        job.config.recreation,
        Some(DbJobRecreation::AlwaysTime(_, _))
    ) && job.config.site.starts_with("SYSTEM_")
}

#[cfg(test)]
#[path = "tests/system_jobs.rs"]
mod tests;
