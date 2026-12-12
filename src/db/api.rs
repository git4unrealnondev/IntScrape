//! Public async surface on `TursoDatabase` mirroring the legacy `MainDatabase`
//! IPC/consumer API. The `#[export_ipc]` attribute ultimately lives on the
//! `pub` methods here so the generated client and runtime call sites can be
//! re-pointed at turso without a shared-type change.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use shared_types::helpers::collect_namespaces;
use shared_types::{
    DbSettingsObj, FileAction, FileInternal, FileManager, FileTagAction, GenericNamespaceObj,
    HashesSupported, PluginJob, PluginTag, Tag,
};
use turso::Result;

use crate::db::hashes_supported_to_key;
use crate::db::TursoDatabase;

// Thread-local runtime for blocking sync wrappers. Each thread that needs to
// call an async turso method synchronously gets its own lightweight runtime.
thread_local! {
    static BLOCK_RT: std::cell::RefCell<tokio::runtime::Runtime> = {
        std::cell::RefCell::new(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("failed to create blocking runtime"),
        )
    };
}

/// Runs an async future to completion on a thread-local blocking runtime.
///
/// Safe to call from any thread. When invoked from inside a tokio
/// multi-thread runtime (e.g. a CLI task on a worker), the worker is parked
/// via `block_in_place` first so a fresh runtime may drive the future
/// without tripping tokio's "Cannot start a runtime from within a runtime"
/// guard.
pub(in crate::db) fn block_on<F: std::future::Future>(future: F) -> F::Output {
    match tokio::runtime::Handle::try_current() {
        // A worker thread inside a multi-thread runtime: yield to the blocking
        // pool, then run the future on the thread-local runtime.
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| BLOCK_RT.with(|rt| rt.borrow().block_on(future)))
        }
        // On non-runtime threads (spawn_blocking, raw threads, tests) drive the
        // future directly. Single-thread runtimes cannot be blocked on, so a
        // runtime worker there must use the async API instead.
        _ => BLOCK_RT.with(|rt| rt.borrow().block_on(future)),
    }
}

impl TursoDatabase {
    ///
    /// Looks up files by their secondary hashes. Returns a map of
    /// (algorithm, digest) to the resolved file, omitting any hash that does
    /// not match a known file.
    ///
    pub async fn hashes_files_get_sync(
        &self,
        hashes: &[HashesSupported],
    ) -> HashMap<(String, String), FileInternal> {
        if hashes.is_empty() {
            return HashMap::new();
        }

        let conn = match self.db.connect() {
            Ok(conn) => conn,
            Err(error) => {
                log::error!("Failed to connect while resolving hashes: {error}");
                return HashMap::new();
            }
        };

        let keys: Vec<(String, String)> = hashes.iter().map(hashes_supported_to_key).collect();
        match self.hashes_files_get(&conn, &keys).await {
            Ok(found) => found,
            Err(error) => {
                log::error!("Failed to resolve hashes: {error}");
                HashMap::new()
            }
        }
    }

    ///
    /// Gets a file by its id.
    ///
    pub async fn file_id_get(&self, file_id: u64) -> Option<FileInternal> {
        let conn = match self.db.connect() {
            Ok(conn) => conn,
            Err(error) => {
                log::error!("Failed to connect while fetching file {file_id}: {error}");
                return None;
            }
        };
        match self.file_get(&conn, &file_id).await {
            Ok(file) => Some(file),
            Err(error) => {
                log::debug!("File {file_id} not found: {error}");
                None
            }
        }
    }

    ///
    /// Resolves the fully partitioned on-disk location for a hash/extension,
    /// returning the path and the storage-location id. Mirrors the legacy
    /// `file_download_location_get_sync`.
    ///
    pub async fn file_download_location_get_sync(
        &self,
        hash: &str,
        ext: &str,
    ) -> Option<(PathBuf, u64)> {
        if hash.len() <= 6 {
            return None;
        }

        let conn = match self.db.connect() {
            Ok(conn) => conn,
            Err(error) => {
                log::error!("Failed to connect while resolving download location: {error}");
                return None;
            }
        };

        let (base, path_id) = match self.file_download_location_get(&conn).await {
            Ok(location) => location,
            Err(error) => {
                log::error!("Failed to resolve download location: {error}");
                return None;
            }
        };

        let mut path_buf = base;
        path_buf.push(&hash[0..2]);
        path_buf.push(&hash[2..4]);
        path_buf.push(&hash[4..6]);
        path_buf.push(hash);
        Some((path_buf.with_extension(ext), path_id))
    }

    ///
    /// The plugin manager the host loaded at startup, if any. Used by the
    /// CLI runner (`tasks login`) and by system jobs.
    ///
    pub fn plugin_manager(&self) -> Option<std::sync::Arc<crate::plugins::PluginManager>> {
        self.plugin_manager.read().clone()
    }

    ///
    /// Synchronous wrapper for `file_download_location_get_sync` — used from
    /// non-tokio threads (e.g. the Rayon file processing pool).
    ///
    pub fn file_download_location_get_sync_blocking(
        &self,
        hash: &str,
        ext: &str,
    ) -> Option<(PathBuf, u64)> {
        block_on(self.file_download_location_get_sync(hash, ext))
    }

    ///
    /// Imports one file from `path` into the library: hashes it, records it in
    /// the DB exactly like a downloaded file (SHA-512 primary hash plus
    /// MD5/SHA1/SHA256 identifying hashes, so hash-based dedupe and lookups
    /// work), then places it at its storage location (copy / move / hardlink
    /// per `action`). Recording before placing means a `move` never deletes the
    /// source before the file is durably in the database. Re-importing the same
    /// file is idempotent.
    ///
    /// Returns `Err(message)` with a human-readable reason on failure.
    ///
    pub async fn import_file(
        &self,
        path: &Path,
        action: FileAction,
    ) -> std::result::Result<(), String> {
        let Some((base, storage_id)) = self.import_storage_root().await else {
            return Err("no file storage location configured".into());
        };

        // Hash first (no filesystem writes), then record in the DB, and only
        // then place/move the file — so a `move` never deletes the source
        // before the file is durably in the database.
        let (file_manager, source_path_tag, storage_path) =
            hash_import_file(path, &base, storage_id)?;

        self.record_import_batch(HashMap::from([(file_manager, vec![source_path_tag])]))
            .await?;

        place_import_file(path, &storage_path, action)
    }

    /// Resolves the storage root path and its id once, so a batched import
    /// does not re-query it per file.
    async fn import_storage_root(&self) -> Option<(PathBuf, u64)> {
        let conn = self.db.connect().ok()?;
        self.file_download_location_get(&conn).await.ok()
    }

    /// Records a batch of prepared files (and their tags) in the database.
    ///
    /// One `namespace_ensure_set` plus one `process_scraper_chunk_human`, so
    /// the whole batch costs three chunked transactions instead of three per
    /// file — the dominant cost under write contention.
    async fn record_import_batch(
        &self,
        map: HashMap<FileManager, Vec<FileTagAction>>,
    ) -> std::result::Result<(), String> {
        if map.is_empty() {
            return Ok(());
        }

        // Namespace creation (row + Relationship_{id} partition) is DDL, which
        // turso only permits inside an exclusive transaction. Ensure it exists
        // up front, while nothing else is open, so the concurrent tag-add
        // transaction in `process_scraper_chunk_human` stays DML-only.
        let all_tags: Vec<FileTagAction> = map.values().flatten().cloned().collect();
        if let Err(error) = self.namespace_ensure_set(&collect_namespaces(&all_tags)).await {
            return Err(format!("failed to ensure import namespaces: {error}"));
        }

        if !self
            .process_scraper_chunk_human(map)
            .await
            .map_err(|error| error.to_string())?
        {
            return Err("database failed to record the imported files".into());
        }

        Ok(())
    }

    /// Prepares, records, and places a batch of files.
    ///
    /// Ordering is deliberately **hash → record in the DB → place/move**, so
    /// the database knows about every file before any `move` deletes its
    /// source. Hashing is pure (no writes); the whole batch is recorded with
    /// one transaction group; only then are files placed into storage. A
    /// record failure leaves every source untouched (safe to retry), and a
    /// placement failure after a successful record is logged — the file is
    /// already in the DB and its source is preserved, so re-importing heals it.
    ///
    /// Returns `(imported, failed)`.
    pub async fn import_files_batch(
        &self,
        files: &[PathBuf],
        action: FileAction,
    ) -> (usize, usize) {
        if files.is_empty() {
            return (0, 0);
        }

        let Some((base, storage_id)) = self.import_storage_root().await else {
            log::error!("File import has no storage location configured");
            return (0, files.len());
        };

        // Phase 1: hash every file and resolve its storage path. No DB writes,
        // no filesystem writes — sources are never touched here.
        let mut prepared: Vec<PreparedImport> = Vec::new();
        let mut map: HashMap<FileManager, Vec<FileTagAction>> = HashMap::new();
        let mut failed = 0usize;
        let hash_started = std::time::Instant::now();

        for path in files {
            match hash_import_file(path, &base, storage_id) {
                Ok((file_manager, tag, storage_path)) => {
                    // Merge tags when the same content is imported from
                    // multiple paths (same FileManager, different source_path).
                    map.entry(file_manager).or_default().push(tag);
                    prepared.push(PreparedImport {
                        source: path.clone(),
                        storage_path,
                    });
                }
                Err(error) => {
                    failed += 1;
                    log::error!("Failed to import {}: {error}", path.display());
                }
            }
        }
        let hash_elapsed = hash_started.elapsed();

        // Phase 2: record every file in the DB before placing any of them. If
        // this fails, no source has been touched, so the batch is safe to retry.
        let recorded = prepared.len();
        let record_started = std::time::Instant::now();
        let record_result = self.record_import_batch(map).await;
        let record_elapsed = record_started.elapsed();
        if let Err(error) = record_result {
            log::error!("Failed to record import batch of {recorded} file(s): {error}");
            return (0, failed + recorded);
        }

        // Phase 3: now that the files are durably recorded, place them. A
        // placement failure leaves the source intact (the DB already has the
        // file), so a re-import finishes the job.
        let place_started = std::time::Instant::now();
        for item in &prepared {
            if let Err(error) = place_import_file(&item.source, &item.storage_path, action) {
                log::error!(
                    "Recorded {} in the DB but failed to place it: {error}",
                    item.source.display()
                );
            }
        }
        let place_elapsed = place_started.elapsed();

        log::info!(
            "Import batch: {} files ({} recorded, {} failed) — hash {} ms, record {} ms, place {} ms",
            files.len(),
            recorded,
            failed,
            hash_elapsed.as_millis(),
            record_elapsed.as_millis(),
            place_elapsed.as_millis()
        );

        (recorded, failed)
    }

    ///
    /// SQL search is backed by the FTS index; there is no in-memory LRU cache
    /// to refresh on turso, so this is a no-op kept for compatibility.
    ///
    pub fn refresh_tag_search_cache(&self) {}

    ///
    /// Sets a setting, mirroring the legacy sync IPC.
    ///
    pub async fn setting_set_sync(&self, setting: &DbSettingsObj) -> bool {
        match self
            .retry_mvcc(|| async {
                let conn = self.connect()?;
                self.setting_set(&conn, setting.clone()).await
            })
            .await
        {
            Ok(()) => true,
            Err(error) => {
                log::error!("Failed to set setting '{}': {error}", setting.name);
                false
            }
        }
    }

    ///
    /// Lists every setting currently held in the settings cache.
    ///
    pub async fn settings_get_all_sync(&self) -> Vec<DbSettingsObj> {
        let setting_guard = self.setting_cache.read().await;
        let mut settings: Vec<DbSettingsObj> = setting_guard.values().cloned().collect();
        settings.sort_by(|a, b| a.name.cmp(&b.name));
        settings
    }

    ///
    /// Gets a setting by name.
    ///
    pub async fn setting_get_sync(&self, name: &str) -> Option<DbSettingsObj> {
        let conn = match self.db.connect() {
            Ok(conn) => conn,
            Err(error) => {
                log::error!("Failed to connect while getting setting '{name}': {error}");
                return None;
            }
        };
        match self.setting_get_sql(&conn, name).await {
            Ok(Some(setting)) => Some(setting),
            Ok(None) => None,
            Err(error) => {
                log::error!("Failed to get setting '{name}': {error}");
                None
            }
        }
    }

    ///
    /// Synchronous wrapper for `setting_set_sync` — used from sync plugin
    /// login helpers.
    ///
    pub fn setting_set_sync_blocking(&self, setting: &DbSettingsObj) -> bool {
        block_on(self.setting_set_sync(setting))
    }

    /// Removes a setting by name from both the database and the cache.
    pub async fn setting_remove_sync(&self, name: &str) -> bool {
        match self
            .retry_mvcc(|| async {
                let conn = self.connect()?;
                self.setting_remove_sql(&conn, name).await
            })
            .await
        {
            Ok(()) => {
                self.setting_remove_cache(name).await;
                true
            }
            Err(error) => {
                log::error!("Failed to remove setting '{name}': {error}");
                false
            }
        }
    }

    ///
    /// Synchronous wrapper for `setting_get_sync` — used from sync plugin
    /// login helpers.
    ///
    pub fn setting_get_sync_blocking(&self, name: &str) -> Option<DbSettingsObj> {
        block_on(self.setting_get_sync(name))
    }

    ///
    /// Adds tag actions without creating file/tag relationships.
    ///
    pub async fn tag_actions_add(&self, tag_actions: &[FileTagAction]) -> bool {
        if tag_actions.is_empty() {
            return true;
        }

        // Ensure all referenced namespaces exist (see put_tags_to_file) so
        // this transaction stays DML-only.
        let namespace_set = collect_namespaces(tag_actions);
        if let Err(error) = self.namespace_ensure_set(&namespace_set).await {
            log::error!("Failed to pre-ensure namespaces for tag actions: {error}");
            return false;
        }

        loop {
            let mut conn = match self.connect() {
                Ok(conn) => conn,
                Err(error) => {
                    log::error!("Failed to connect while adding tag actions: {error}");
                    return false;
                }
            };
            // CONCURRENT: tag writes arrive from the UI and the scrapers at the
            // same time and touch the same popular-tag rows. CONCURRENT lets the
            // transactions overlap instead of queueing for one writer lock.
            // `tag_action_bulk_add` is idempotent (INSERT OR IGNORE), so the
            // re-run-on-conflict CONCURRENT performs is safe.
            let tx = match conn
                .transaction_with_behavior(Self::write_tx_behavior())
                .await
            {
                Ok(tx) => tx,
                Err(error) => {
                    if Self::is_concurrency_conflict(&error) {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        continue;
                    }
                    log::error!("Failed to begin tag-actions transaction: {error}");
                    return false;
                }
            };
            match self.tag_action_bulk_add(&tx, tag_actions).await {
                Ok(_) => {}
                Err(error) if Self::is_concurrency_conflict(&error) => {
                    // `tx` drops and rolls back.
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    continue;
                }
                Err(error) => {
                    log::error!("Failed to add tag actions: {error}");
                    return false;
                }
            }
            match tx.commit().await {
                Ok(_) => return true,
                Err(error) if Self::is_concurrency_conflict(&error) => {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
                Err(error) => {
                    log::error!("Failed to commit tag actions: {error}");
                    return false;
                }
            }
        }
    }

    ///
    /// Synchronous wrapper for `hashes_files_get_sync` — used from
    /// non-tokio threads (e.g. the heavy processing pool).
    ///
    pub fn hashes_files_get_sync_blocking(
        &self,
        hashes: &[HashesSupported],
    ) -> HashMap<(String, String), FileInternal> {
        block_on(self.hashes_files_get_sync(hashes))
    }

    ///
    /// Synchronous wrapper for `tag_actions_add` — used by plugin callbacks
    /// that run outside the tokio runtime.
    ///
    pub fn tag_actions_add_sync(&self, tag_actions: &[FileTagAction]) -> bool {
        block_on(self.tag_actions_add(tag_actions))
    }

    ///
    /// Resolves the file id that owns a given tag, if any.
    ///
    pub async fn tag_get_file_id(&self, tag: &Tag) -> Option<u64> {
        let conn = match self.db.connect() {
            Ok(conn) => conn,
            Err(error) => {
                log::error!("Failed to connect while resolving tag file id: {error}");
                return None;
            }
        };
        match self.tag_get_file_id_sql(&conn, tag).await {
            Ok(Some(file_id)) => Some(file_id),
            Ok(None) => None,
            Err(error) => {
                log::error!("Failed to resolve tag file id: {error}");
                None
            }
        }
    }

    ///
    /// Batched skip-if lookup for a scraped page: for the whole page's
    /// `(namespace, tag)` pair set, resolves which tags already belong to an
    /// existing file. Keys that do not resolve are absent, which the caller
    /// reads as "no skip" ("no dedup found"), never as "drop the file".
    /// Errors log and return an empty map for the same reason.
    ///
    pub async fn tag_skip_files_get(
        &self,
        keys: &std::collections::HashSet<(String, String)>,
    ) -> HashMap<(String, String), FileInternal> {
        let conn = match self.db.connect() {
            Ok(conn) => conn,
            Err(error) => {
                log::error!("Failed to connect while resolving skip tags: {error}");
                return HashMap::new();
            }
        };
        match self.tag_skip_files_sql(&conn, keys).await {
            Ok(map) => map,
            Err(error) => {
                log::error!("Failed to resolve skip tags: {error}");
                HashMap::new()
            }
        }
    }

    ///
    /// Adds a single job — sync wrapper for non-async contexts (plugins).
    ///
    pub fn jobs_add_single_sync(&self, job: PluginJob) -> u64 {
        block_on(self.jobs_add_single(job))
    }

    ///
    /// Legacy maintenance action, now backed by the storage-check system job
    /// implementation: the cleanup modes walk storage and dumpster unknown
    /// files, `Redownload` queues recovery jobs for files missing from disk,
    /// and `Print` (list missing files) remains unsupported.
    ///
    pub fn fix_internal_files(
        &self,
        action: &crate::cli::cli_structs::CheckFilesEnum,
    ) -> std::result::Result<(), Box<dyn std::error::Error>> {
        use crate::cli::cli_structs::CheckFilesEnum;
        match action {
            CheckFilesEnum::StorageCheck => {
                block_on(self.storage_check_files(0, false))
                    .map_err(|error| format!("storage check failed: {error}"))?;
            }
            CheckFilesEnum::StorageCheckFileName => {
                block_on(self.storage_check_files(0, true))
                    .map_err(|error| format!("storage check failed: {error}"))?;
            }
            CheckFilesEnum::Redownload => {
                block_on(self.redownload_missing_files())
                    .map_err(|error| format!("redownload check failed: {error}"))?;
            }
            CheckFilesEnum::Print => {
                log::warn!("fix_internal_files Print (list missing files) is not supported");
            }
        }
        Ok(())
    }

    ///
    /// Legacy roaring-bitmap rebuild. Search on turso is SQL/FTS backed, so this
    /// is a no-op kept for CLI parity.
    ///
    pub fn recache_roaring_db(&self) {
        log::warn!("recache_roaring_db is not supported on the turso backend");
    }
}

/// Hashes one file and places it at its content-addressed storage location,
/// returning the `FileManager` and its `source_path` tag. Pure I/O + hashing
/// with no database writes, so callers can prepare many files and record them
/// in a single batched transaction.
///
/// `base`/`storage_id` come from one up-front `import_storage_root` so a batch
/// resolves the storage root only once.
/// A file that has been hashed and had its storage path resolved, but has NOT
/// yet been placed. Keeping placement separate from hashing is what lets the
/// import record every file in the database *before* any `move` deletes its
/// source.
struct PreparedImport {
    source: PathBuf,
    storage_path: PathBuf,
}

/// Hashes one file and resolves its content-addressed storage path, returning
/// the `FileManager`, its `source_path` tag, and the path it belongs at. Pure
/// hashing with no filesystem writes and no database access.
fn hash_import_file(
    path: &Path,
    base: &Path,
    storage_id: u64,
) -> std::result::Result<(FileManager, FileTagAction, PathBuf), String> {
    use std::fs::File;

    let file = File::open(path).map_err(|error| error.to_string())?;
    let size_bytes = file.metadata().map_err(|error| error.to_string())?.len();
    if size_bytes == 0 {
        return Err("empty file".into());
    }

    // Hash the whole file in memory (same approach as the CLI importer).
    let mmap = unsafe { memmap2::Mmap::map(&file).map_err(|error| error.to_string())? };
    let bytes = bytes::Bytes::from(mmap.to_vec());
    drop(mmap);

    let hash = |kind: &HashesSupported| crate::web::manager::hash_bytes(&bytes, kind).0;
    let md5 = hash(&HashesSupported::Md5(String::new()));
    let sha1 = hash(&HashesSupported::Sha1(String::new()));
    let sha256 = hash(&HashesSupported::Sha256(String::new()));
    let sha512 = hash(&HashesSupported::Sha512(String::new()));

    let extension = path
        .extension()
        .map(|ext| ext.to_string_lossy().into_owned())
        .filter(|ext| !ext.is_empty())
        .unwrap_or_else(|| "bin".to_string());

    // Content-addressed path: base/[0..2]/[2..4]/[4..6]/[full_hash].[ext],
    // matching `file_download_location_get_sync`.
    let mut storage_path = base.to_path_buf();
    storage_path.push(&sha512[0..2]);
    storage_path.push(&sha512[2..4]);
    storage_path.push(&sha512[4..6]);
    storage_path.push(&sha512);
    let storage_path = storage_path.with_extension(&extension);

    let mut file_manager = FileManager {
        internal: FileInternal {
            id: None,
            hash: sha512.clone(),
            extension,
            storage_id,
            size_bytes: Some(size_bytes),
        },
        identifying_hashes: vec![
            HashesSupported::Md5(md5),
            HashesSupported::Sha1(sha1),
            HashesSupported::Sha256(sha256),
            HashesSupported::Sha512(sha512),
        ],
    };
    file_manager.normalize_hashes();

    // Record where the file came from, mirroring the `source_url` tag a
    // downloaded file gets: namespace `source_path`, tag name = the path.
    let source_path_tag = FileTagAction::add(vec![PluginTag {
        tag: Tag {
            name: path.to_string_lossy().into_owned(),
            namespace: GenericNamespaceObj {
                name: "source_path".into(),
                description: Some("A source path for a file".into()),
            },
        },
        ..Default::default()
    }]);

    Ok((file_manager, source_path_tag, storage_path))
}

/// Places one file at its content-addressed storage path (copy / move /
/// hardlink per `action`). A file already stored is left alone, and a `move`
/// deletes the source only here — i.e. only after the caller has recorded the
/// file in the database.
fn place_import_file(
    source: &Path,
    storage_path: &Path,
    action: FileAction,
) -> std::result::Result<(), String> {
    // A file already stored is left alone; the DB insert is idempotent, so
    // re-imports are always safe.
    let already_stored = storage_path.exists()
        && std::fs::canonicalize(source).ok().as_deref()
            == std::fs::canonicalize(storage_path).ok().as_deref();
    if !already_stored {
        if !storage_path.exists() {
            let parent = storage_path
                .parent()
                .ok_or("storage path has no parent directory")?;
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
            match action {
                FileAction::Copy => {
                    std::fs::copy(source, storage_path).map_err(|error| error.to_string())?;
                }
                FileAction::Move => {
                    if std::fs::rename(source, storage_path).is_err() {
                        std::fs::copy(source, storage_path)
                            .map_err(|error| error.to_string())?;
                        std::fs::remove_file(source).map_err(|error| error.to_string())?;
                    }
                }
                FileAction::HardLink => {
                    std::fs::hard_link(source, storage_path)
                        .map_err(|error| error.to_string())?;
                }
            }
        } else if matches!(action, FileAction::Move) {
            // Already stored: a move still means the source goes away.
            std::fs::remove_file(source).map_err(|error| error.to_string())?;
        }
    }

    Ok(())
}

const _: () = {
    fn _assert_result(_: Result<()>) {}
};
