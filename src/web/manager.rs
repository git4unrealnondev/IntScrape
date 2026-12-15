use file_format::FileFormat;
use hex::encode_upper;
use image_hasher::{BitOrder, HasherConfig};
use rayon::ThreadPool;
use sha2::Digest;
use std::{
    collections::{HashMap, HashSet},
    env::temp_dir,
    io::{Cursor, Write},
    mem::discriminant,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use strum::IntoEnumIterator;
use tempfile::NamedTempFile;
use url::Url;

use bytes::Bytes;
use log::info;
use priority_semaphore::{Permit, Priority, PrioritySemaphore};
use reqwest::{Client, StatusCode};
use sha2::{Sha256, Sha512};
use shared_types::{
    DbJobRecreation, DbJobsObj, DbSettingsObj, FileInternal, FileManager, FileObject, FileSource,
    FileTagAction, GenericNamespaceObj, HashesSupported, LoginNeed, LoginType, Plugin,
    PluginProperties, PluginTag, ScraperDataReturn, ScraperParam, ScraperReturn, SkipIf, Tag,
    TagOperation,
};
use std::error::Error;
use tokio::{
    fs::File,
    io::AsyncWriteExt,
    sync::{Mutex, RwLock},
    task::JoinSet,
};

// How many files should we download concurrently
const MAX_CONCURRENT_DOWNLOADS: usize = 5;

// How many jobs can we run simultainously
const MAX_CONCURRENT_JOBS: usize = 10;

// How many per-page file tasks the JoinSet may hold at once. Bounds resident
// task state when a single page returns thousands of files; the transfer
// semaphore stays the actual concurrency gate.
const MAX_PER_PAGE_TASKS: usize = 64;

// Files are not committed one transaction at a time: each transfer task
// buffers its landed file in a per-job map and one `process_scraper` call
// commits the whole buffer. Committing per file serialized the page behind
// the flush lock and issued one transaction per file — millions of files
// meant millions of sequential commits.
//
// 128 comes from the release-mode `db_bench_flush_batch_sweep` run: per-file
// cost bottoms out there (165us/file vs 337 at 32) and jumps past 256, where
// the buffer crosses SQL_CHUNK_SIZE and the phases split into extra chunked
// statements per transaction.
const FLUSH_BATCH_SIZE: usize = 128;

// The page's job/tag accumulators are drained and committed once they grow
// past this instead of holding everything until the job finishes.
//
// 256 (down from 512): the same sweep shows the job upsert path flat ~90us
// per job up to 256 and collapsing at 512 (551us/job), so the old value sat
// right on the cliff.
const ACCUMULATOR_DRAIN_SIZE: usize = 256;

/// Setting key controlling whether a job whose listing URL returns 404 on
/// every attempt (a paginated listing that has been walked to the end) is
/// dropped from the database or kept to retry on the next boot.
///
/// Default (unset) is to KEEP the job: tags/files already committed stay put
/// and nothing is silently discarded when the retries run out. Set this
/// setting to a truthy value (`"1"`, `"true"`, ...) to restore the old
/// behavior of dropping the job once a listing is confirmed exhausted.
const DROP_ON_EXHAUSTED_LISTING_SETTING: &str = "SYSTEM_drop_on_exhausted_listing";

/// Whether a job whose URL returned 404 on every attempt is dropped
/// (removed) instead of kept for the next boot: either the global
/// setting says drop everything, or the plugin marked this job
/// `drop_on_404` when it emitted it from `url_dump` (chan thread jobs
/// do; catalog/listing jobs don't).
fn should_drop_exhausted_404(global_drop: bool, job_drop_on_404: bool) -> bool {
    global_drop || job_drop_on_404
}

/// Buffers a file's tag list into the per-page flush batch.
///
/// This MUST merge (entry + append), never overwrite: the same physical file
/// can land in the batch more than once per page — e.g. two page entries
/// pointing at the same URL/hash, or a fresh download (`File`) followed by a
/// dedup hit (`AlreadyPresent`) for the same file. `HashMap::insert` would
/// silently drop the first entry's tags, which is exactly how file↔tag
/// relationships were being lost on re-walks.
fn buffer_file_tags(
    batch: &mut HashMap<FileManager, Vec<FileTagAction>>,
    key: FileManager,
    tag_list: &mut Vec<FileTagAction>,
) {
    batch.entry(key).or_default().append(tag_list);
}

/// Per-page write state: the landed-file flush buffer plus the page's
/// standalone job/tag accumulators.
///
/// Everything here is `Arc`-shared because per-file transfer tasks run on
/// their own and commit into the same page state. The file flush lock still
/// serializes a page's commits so its files cannot race each other for the
/// same new tag rows; one lock cycle commits a whole batch.
#[derive(Clone)]
struct PageState {
    files: Arc<tokio::sync::Mutex<HashMap<FileManager, Vec<FileTagAction>>>>,
    jobs: Arc<Mutex<Vec<ScraperDataReturn>>>,
    tags: Arc<Mutex<Vec<PluginTag>>>,
    /// Files actually committed (returned `Some`) by this page.
    committed_files: Arc<AtomicU64>,
    /// Files skipped because their source URL is already in `dead_urls`.
    dead_skips: Arc<AtomicU64>,
}

impl PageState {
    fn new() -> Self {
        Self {
            files: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            jobs: Arc::new(Mutex::new(Vec::new())),
            tags: Arc::new(Mutex::new(Vec::new())),
            committed_files: Arc::new(AtomicU64::new(0)),
            dead_skips: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Number of files currently waiting in the flush buffer.
    async fn buffered_file_count(&self) -> usize {
        self.files.lock().await.len()
    }

    /// Number of jobs/tags waiting in the accumulators.
    async fn counts(&self) -> (usize, usize) {
        (self.jobs.lock().await.len(), self.tags.lock().await.len())
    }

    /// Merges a landed file and its tag list into the flush buffer. This
    /// MUST merge, never overwrite: the same physical file can land more
    /// than once per page (duplicate page entries, a fresh download followed
    /// by an `AlreadyPresent` dedup hit), and `HashMap::insert` would
    /// silently drop the first landing's tags. See `buffer_file_tags`.
    async fn buffer_file(&self, key: FileManager, tag_list: &mut Vec<FileTagAction>) {
        let mut batch = self.files.lock().await;
        buffer_file_tags(&mut batch, key, tag_list);
    }

    /// Commits the file buffer only once it reached `FLUSH_BATCH_SIZE`.
    /// Below the threshold this is a cheap no-op (the files stay buffered for
    /// the page-end tail flush or a later batch). The size check happens
    /// under the buffer lock; the actual commit is `flush_files`.
    async fn flush_files_if_full(
        &self,
        db: Arc<TursoDatabase>,
        plugin_name: &str,
        job_id: u64,
        should_remove_job: &AtomicBool,
    ) -> bool {
        {
            let batch = self.files.lock().await;
            if batch.len() < FLUSH_BATCH_SIZE {
                return true;
            }
        }
        self.flush_files(
            db,
            plugin_name,
            job_id,
            should_remove_job,
            "File flush failed; keeping job to retry on next boot.",
        )
        .await
    }

    /// Commits the whole file buffer with one `process_scraper` call. An
    /// empty buffer is a successful no-op. The buffer lock is held only long
    /// enough to take the batch; the commit runs without it.
    ///
    /// On failure the batch is gone — that is not destructive: the next
    /// boot re-walks the page and the file dedupes against what did land.
    /// The job is kept (`should_remove_job` cleared) so that re-walk
    /// actually happens.
    ///
    /// The lock used to be held across the commit, which made every
    /// `buffer_file` on the page queue behind a whole transaction instead of
    /// behind a map operation. Measured with `page_state_lock_bench`: at a
    /// ~5 ms commit, a concurrent `buffer_file` waited 3.058 ms against an
    /// uncontended 0.001 ms, and that stall recurs every `FLUSH_BATCH_SIZE`
    /// files. Releasing before the commit drops it to 0.001 ms. At a ~0 ms
    /// commit the two shapes are indistinguishable, so the change only pays
    /// where commits are slow — which is the case the batching exists for.
    async fn flush_files(
        &self,
        db: Arc<TursoDatabase>,
        plugin_name: &str,
        job_id: u64,
        should_remove_job: &AtomicBool,
        failure_reason: &str,
    ) -> bool {
        let batch = {
            let mut guard = self.files.lock().await;
            if guard.is_empty() {
                return true;
            }
            std::mem::take(&mut *guard)
        };
        let ok = db
            .process_scraper(batch, Vec::new(), format!("scraper: {plugin_name}"))
            .await;
        if !ok {
            log::error!(
                "Worker: {} JobId: {} -- {}",
                plugin_name,
                job_id,
                failure_reason
            );
            should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
        }
        ok
    }

    /// Queues standalone scrape jobs, draining them to the db once the
    /// accumulator grows past `ACCUMULATOR_DRAIN_SIZE` so a job that walks
    /// millions of files does not hold every job it has ever seen in memory.
    async fn push_jobs<I: IntoIterator<Item = ScraperDataReturn>>(
        &self,
        db: Arc<TursoDatabase>,
        jobs: I,
        plugin_name: &str,
        job_id: u64,
        should_remove_job: &AtomicBool,
    ) -> bool {
        let mut guard = self.jobs.lock().await;
        guard.extend(jobs);
        if guard.len() < ACCUMULATOR_DRAIN_SIZE {
            return true;
        }
        let drained = std::mem::take(&mut *guard);
        drop(guard);
        let ok = db
            .process_scraper(HashMap::new(), drained, format!("scraper: {plugin_name}"))
            .await;
        if !ok {
            log::error!(
                "Worker: {} JobId: {} -- Database issue while saving drained scrape jobs; keeping job to retry on next boot.",
                plugin_name,
                job_id,
            );
            should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
        }
        ok
    }

    /// Queues standalone relationship tags, draining them to the db once the
    /// accumulator grows past `ACCUMULATOR_DRAIN_SIZE` (same rationale as
    /// `push_jobs`).
    async fn push_tags<I: IntoIterator<Item = PluginTag>>(
        &self,
        db: Arc<TursoDatabase>,
        tags: I,
        plugin_name: &str,
        job_id: u64,
        should_remove_job: &AtomicBool,
    ) -> bool {
        let mut guard = self.tags.lock().await;
        guard.extend(tags);
        if guard.len() < ACCUMULATOR_DRAIN_SIZE {
            return true;
        }
        let drained = std::mem::take(&mut *guard);
        drop(guard);
        let ok = db
            .tag_actions_add(&[FileTagAction {
                operation: TagOperation::Add,
                tags: drained,
            }])
            .await;
        if !ok {
            log::error!(
                "Worker: {} JobId: {} -- Database issue while saving drained scrape tags; keeping job to retry on next boot.",
                plugin_name,
                job_id,
            );
            should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
        }
        ok
    }
}

// How many times should we retry to download a file
const MAX_DOWNLOAD_RETRIES: u8 = 3;

// How many times before we accept the file as correct
const HASH_MISMATCH_ACCEPT_THRESHOLD: u8 = 3;

fn retry_delay(attempt: u8) -> Duration {
    let backoff_seconds = 1u64 << attempt.min(4);
    Duration::from_secs(backoff_seconds) + Duration::from_millis(rand::random::<u64>() % 500)
}

pub(in crate::web) fn is_retryable_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::REQUEST_TIMEOUT
            | StatusCode::TOO_EARLY
            | StatusCode::TOO_MANY_REQUESTS
            | StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
    )
}

use crate::{
    db::TursoDatabase,
    helper_functions::{self, get_sys_time_in_secs, memory_manage},
    plugins::PluginManager,
    web::{
        FileReturn,
        downloading::{MAX_URL_RETRY, TextDownload},
    },
};
use crate::{
    db::{SourceUrlFileStatus, hashes_supported_to_key},
    web::ratelimit::RatelimitManager,
};

enum TrackedFile {
    Temp(tempfile::NamedTempFile),
}

#[derive(Clone)]
struct ComputedCoreHashes {
    md5: String,
    sha1: String,
    sha256: String,
    sha512: String,
}

struct DownloadedFile {
    temp_file: NamedTempFile,
    core_hashes: ComputedCoreHashes,
}

fn finalize_core_hashes(hashers: Vec<DownloadHasher>) -> ComputedCoreHashes {
    let mut iter = hashers.into_iter();
    let next = |iter: &mut std::vec::IntoIter<DownloadHasher>| {
        iter.next()
            .map(|hasher| hasher.finish().unwrap_or_default())
            .unwrap_or_default()
    };
    ComputedCoreHashes {
        md5: next(&mut iter),
        sha1: next(&mut iter),
        sha256: next(&mut iter),
        sha512: next(&mut iter),
    }
}

fn core_hasher_set() -> Vec<DownloadHasher> {
    [
        HashesSupported::Md5(String::new()),
        HashesSupported::Sha1(String::new()),
        HashesSupported::Sha256(String::new()),
        HashesSupported::Sha512(String::new()),
    ]
    .iter()
    .map(DownloadHasher::new)
    .collect()
}

/// Streams a file once computing the core hash set (MD5, SHA1, SHA256, SHA512).
/// Used for in-memory byte sources that never passed through
/// [`download_file`](`Scraper::download_file`).
fn hash_file_core(path: &std::path::Path) -> std::io::Result<ComputedCoreHashes> {
    use std::io::Read;
    const STREAM_BUFFER_SIZE: usize = 256 * 1024;
    let mut hashers = core_hasher_set();
    let mut reader =
        std::io::BufReader::with_capacity(STREAM_BUFFER_SIZE, std::fs::File::open(path)?);
    let mut buffer = vec![0u8; STREAM_BUFFER_SIZE];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        for hasher in hashers.iter_mut() {
            hasher.update(&buffer[..read]);
        }
    }
    Ok(finalize_core_hashes(hashers))
}

/// Streams a file once computing only its SHA-512. Used by the storage check
/// so misplaced files are never buffered whole into RAM.
pub fn hash_file_sha512(path: &std::path::Path) -> std::io::Result<String> {
    use std::io::Read;
    const STREAM_BUFFER_SIZE: usize = 256 * 1024;
    let mut hasher = sha2::Sha512::new();
    let mut reader =
        std::io::BufReader::with_capacity(STREAM_BUFFER_SIZE, std::fs::File::open(path)?);
    let mut buffer = vec![0u8; STREAM_BUFFER_SIZE];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(encode_upper(hasher.finalize()))
}

/// Computes an image perceptual hash from the file on disk, decoding from a
/// buffered reader rather than loading the whole file into memory.
fn image_hash_from_path(path: &std::path::Path) -> Option<String> {
    let hasher = HasherConfig::new()
        .hash_alg(image_hasher::HashAlg::Median)
        .bit_order(BitOrder::MsbFirst)
        .preproc_dct()
        .to_hasher();
    let mut image_reader =
        image::ImageReader::new(std::io::BufReader::new(std::fs::File::open(path).ok()?));
    image_reader = image_reader.with_guessed_format().ok()?;
    let decode = image_reader.decode().ok()?;
    Some(hasher.hash_image(&decode).to_base64())
}

#[derive(Clone)]
enum DownloadHasher {
    Md5(md5::Context),
    Sha1(sha1::Sha1),
    Sha256(Sha256),
    Sha512(Sha512),
    //  IpfsCid(Vec<u8>),
    //  IpfsCid1(Vec<u8>),
    ImageHash(Vec<u8>),
}

impl DownloadHasher {
    fn new(hash: &HashesSupported) -> Self {
        match hash {
            HashesSupported::Md5(_) => Self::Md5(md5::Context::new()),
            HashesSupported::Sha1(_) => Self::Sha1(sha1::Sha1::new()),
            HashesSupported::Sha256(_) => Self::Sha256(Sha256::new()),
            HashesSupported::Sha512(_) => Self::Sha512(Sha512::new()),
            //    HashesSupported::IPFSCID(_) => Self::IpfsCid(Vec::new()),
            //   HashesSupported::IPFSCID1(_) => Self::IpfsCid1(Vec::new()),
            HashesSupported::ImageHash(_) => Self::ImageHash(Vec::new()),
        }
    }

    fn update(&mut self, bytes: &[u8]) {
        match self {
            Self::Md5(hasher) => hasher.consume(bytes),
            Self::Sha1(hasher) => hasher.update(bytes),
            Self::Sha256(hasher) => hasher.update(bytes),
            Self::Sha512(hasher) => hasher.update(bytes),
            // Self::IpfsCid(store) => store.append(&mut bytes.to_vec()),
            // Self::IpfsCid1(store) => store.append(&mut bytes.to_vec()),
            Self::ImageHash(store) => store.append(&mut bytes.to_vec()),
        }
    }

    fn finish(self) -> Option<String> {
        match self {
            Self::Md5(hasher) => Some(format!("{:x}", hasher.finalize())),
            Self::Sha1(hasher) => Some(encode_upper(hasher.finalize())),
            Self::Sha256(hasher) => Some(encode_upper(hasher.finalize())),
            Self::Sha512(hasher) => Some(encode_upper(hasher.finalize())),
            // Self::IpfsCid(storage) => ipfs_cid::generate_cid_v0(&storage).ok(),
            // Self::IpfsCid1(storage) => ipfs_cid::generate_cid_v1(&storage).ok(),
            Self::ImageHash(storage) => {
                let hasher = HasherConfig::new()
                    .hash_alg(image_hasher::HashAlg::Median)
                    .bit_order(BitOrder::MsbFirst)
                    .preproc_dct()
                    .to_hasher();
                if let Ok(img) = image::ImageReader::new(Cursor::new(storage)).with_guessed_format()
                    && let Ok(decode) = img.decode()
                {
                    return Some(hasher.hash_image(&decode).to_base64());
                }
                None
            }
        }
    }
}

impl TrackedFile {
    // A helper method to easily extract the path reference
    fn path(&self) -> &std::path::Path {
        match self {
            Self::Temp(f) => f.path(),
        }
    }
}

pub(in crate::web) struct Scraper {
    pub(in crate::web) job: DbJobsObj,
    pub(in crate::web) ratelimiter: Arc<RatelimitManager>,
    pub(in crate::web) plugin_manager: Arc<PluginManager>,
    pub(in crate::web) plugin: Plugin,
    pub(in crate::web) download_manager: Arc<DownloadsManager>,
    pub(in crate::web) text_client: Arc<Client>,
    pub(in crate::web) file_client: Arc<Client>,
}

/// The page-level dedup lookups resolved in one batch each before the page's
/// per-file tasks are spawned: source-URL status, known secondary hashes, and
/// the tags a `skip_if` relationship currently belongs to. The per-file task
/// answers all three "is this already in the database" questions from memory.
struct PageDedup<'a> {
    source_files: &'a HashMap<String, SourceUrlFileStatus>,
    hash_files: &'a HashMap<(String, String), FileInternal>,
    skip_files: &'a HashMap<(String, String), FileInternal>,
}

/// Owned form of [`PageDedup`], produced by `prefetch_page_dedup` before the
/// page's per-file tasks spawn; each task borrows its view out of an `Arc`
/// of this.
struct PageDedupOwned {
    source_files: HashMap<String, SourceUrlFileStatus>,
    hash_files: HashMap<(String, String), FileInternal>,
    skip_files: HashMap<(String, String), FileInternal>,
}

#[derive(Clone, Debug)]
struct InternalStorage {
    plugin: Plugin,
    job_storage: Vec<DbJobsObj>,
    #[allow(dead_code)]
    completed_job_storage: Vec<DbJobsObj>,
    ratelimiter: Arc<RatelimitManager>,
    job_limiter: Arc<PrioritySemaphore>,
    //Stores file urls that we're downloading
    #[allow(dead_code)]
    file_urls: HashSet<String>,
}

pub struct DownloadsManager {
    pub db: Arc<TursoDatabase>,
    plugin_manager: Arc<PluginManager>,
    jobs: RwLock<HashMap<String, InternalStorage>>,
    downloading_urls: RwLock<HashSet<String>>,
    heavy_processing_pool: Arc<ThreadPool>,
    //job_limiter: Arc<Semaphore>,
    should_exit: Arc<AtomicBool>,
    active_file_processing: Arc<AtomicUsize>,
    // Reqwest clients are shared per-plugin (keyed by plugin name + text/file
    // target) so concurrent jobs reuse one connection pool instead of each job
    // opening its own pool of up to 100 idle connections per host.
    client_cache: RwLock<HashMap<(String, bool), Arc<Client>>>,
}

struct FileProcessingGuard {
    active: Arc<AtomicUsize>,
}

impl Drop for FileProcessingGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Converts a job's `u64` priority into the semaphore's signed priority.
///
/// Ordering is preserved (higher job priority is still granted first), with
/// anything past `i32::MAX` — far beyond any real job priority — clamped to the
/// top rather than wrapping to the bottom, which would invert it.
pub(crate) fn semaphore_priority(job_priority: u64) -> Priority {
    i32::try_from(job_priority).unwrap_or(Priority::MAX)
}

/// Takes one download slot, or gives up if shutdown is requested first.
///
/// Bounds concurrent network transfers and nothing else. Waiters are granted in
/// descending job priority (FIFO within a priority), so a high-priority job's
/// transfers are not stuck behind a low-priority job's.
///
/// A task can wait here for a long time when transfers are backed up, so
/// shutdown is raced against the acquisition rather than checked only before
/// it — a task parked here forever would keep `active_file_processing`
/// non-zero and make `downloads_complete()` never return.
///
/// Free-standing because it needs no scraper state, which also lets the test
/// drive the real acquisition rather than a copy of it.
pub(crate) async fn acquire_transfer_permit(
    semaphore: &Arc<PrioritySemaphore>,
    should_exit: &std::sync::atomic::AtomicBool,
    priority: Priority,
) -> Option<Permit> {
    tokio::select! {
        permit = semaphore.acquire(priority) => permit.ok(),
        _ = async {
            while !should_exit.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        } => None,
    }
}

impl Scraper {
    pub async fn new(
        job: DbJobsObj,
        ratelimiter: Arc<RatelimitManager>,
        plugin_manager: Arc<PluginManager>,
        plugin: Plugin,
        download_manager: Arc<DownloadsManager>,
    ) -> Arc<Self> {
        // Use the per-plugin shared clients so concurrent jobs of the same
        // plugin reuse one connection pool each for texts and files.
        let text_client = download_manager.get_client(&plugin, true).await;
        let file_client = download_manager.get_client(&plugin, false).await;

        let scraper = Self {
            job,
            ratelimiter,
            plugin_manager,
            plugin,
            download_manager,
            text_client,
            file_client,
        };

        scraper.into()
    }

    ///
    /// Handles scraping logic
    ///
    pub async fn run_scraper(self: Arc<Self>) -> Result<(), Box<dyn Error>> {
        let plugin_manager = self.plugin_manager.clone();
        let job = self.job.config.clone();
        let plugin = self.plugin.clone();
        let plugin_name = self.plugin.name.clone();
        let job_id = self.job.id;
        let is_redownload = self
            .job
            .config
            .user_data
            .contains_key("INTSCRAPE_REDOWNLOAD");
        // CSV-dump import jobs and redownload jobs both carry a direct file
        // URL in `param`, so both skip url_dump expansion and the text
        // download of that URL. They differ only in dedup (below): redownload
        // bypasses hash/source dedup, CSV import keeps it so an already
        // present file just gets its tags attached.
        let has_direct_file_url = is_redownload
            || self
                .job
                .config
                .user_data
                .contains_key(shared_types::helpers::CSV_IMPORT);

        let default_scraper_data = ScraperDataReturn {
            drop_on_404: false,
            job,
            skip_conditions: vec![],
        };

        let scraper_data_return = if has_direct_file_url {
            // Recovery/import jobs already contain the file URL. Let the
            // plugin's parser decide how to handle it without running
            // url_dump or downloading the URL as a text page first.
            Arc::new(vec![default_scraper_data])
        } else {
            match tokio::task::spawn_blocking(move || {
                plugin_manager.url_dump(&default_scraper_data, &plugin)
            })
            .await
            {
                Ok(Ok(good_data)) => Arc::new(good_data),
                Ok(Err(e)) => {
                    log::error!(
                        "DownloadManager: While getting a dump of URL's to do {} had an error {:?}",
                        plugin_name,
                        e
                    );
                    self.download_manager
                        .remove_job(&self.plugin, &self.job, false)
                        .await;
                    return Err("Scrap data had an error. Check logs".into());
                }
                Err(e) => return Err(format!("Url Dump had error: {e}").into()),
            }
        };

        let should_remove_job = Arc::new(AtomicBool::new(true));

        // Whether an exhausted listing (404 on every attempt) drops the job.
        // Default is keep: only a truthy setting restores the old drop.
        let drop_on_exhausted_listing = self
            .download_manager
            .db
            .setting_get_sync(DROP_ON_EXHAUSTED_LISTING_SETTING)
            .await
            .map(|setting| {
                setting
                    .param
                    .map(|value| {
                        matches!(
                            value.to_lowercase().as_str(),
                            "1" | "true" | "yes" | "on"
                        )
                    })
                    .unwrap_or(false)
                    || setting.num.is_some_and(|num| num != 0)
            })
            .unwrap_or(false);

        // Sets the max number of concurrent downloads
        let mut max_concurrent_downloads = MAX_CONCURRENT_DOWNLOADS;

        // Sets the concurrent number of items that can be downloaded at once
        for property in &self.plugin.properties {
            if let PluginProperties::ThreadNum(thread_num) = property {
                max_concurrent_downloads =
                    (*thread_num).try_into().unwrap_or(MAX_CONCURRENT_DOWNLOADS);
                break;
            }
        }

        // Priority-ordered so a high-priority job's transfers are not stuck
        // behind a low-priority job's when both are queued for a slot.
        let semaphore = Arc::new(PrioritySemaphore::new(max_concurrent_downloads));
        let plugin_handles_text = self
            .plugin
            .properties
            .iter()
            .any(|property| matches!(property, PluginProperties::NoTextDownload));

        'scraperloop: for scrap_data in scraper_data_return.iter() {
            // Per-page write state: buffered file flushes plus the page's
            // standalone job/tag accumulators. Transfer tasks and the drain
            // points below all commit through it.
            let state = PageState::new();

            if self
                .clone()
                .download_manager
                .should_exit
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                // Never remove a still-queued job on shutdown; it retries
                // on the next boot.
                should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
                break;
            }

            // Should skip processing a job if a skipif exists
            if self
                .download_manager
                .db
                .clone()
                .should_skip_processing_job(scrap_data.skip_conditions.clone())
                .await
            {
                continue 'scraperloop;
            }

            for param in scrap_data.job.param.iter() {
                if self
                    .download_manager
                    .should_exit
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    log::error!(
                        "Worker: {} JobId: {} -- STOPPING JOB {} will retry next boot.",
                        plugin_name,
                        job_id,
                        "due to CTRL-C handler"
                    );
                    should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
                    break 'scraperloop;
                }

                let text_result = if has_direct_file_url {
                    scrap_data.job.param.iter().find_map(|param| match param {
                        ScraperParam::Url(url) => {
                            Some(TextDownload::Success(String::new(), url.url.clone()))
                        }
                        _ => None,
                    })
                } else if plugin_handles_text {
                    match param {
                        ScraperParam::Url(url) => {
                            Some(TextDownload::Success(String::new(), url.url.clone()))
                        }
                        ScraperParam::UrlPost(url) => {
                            Some(TextDownload::Success(String::new(), url.url.clone()))
                        }
                        _ => None,
                    }
                } else {
                    let scraper = self.clone();
                    let param_clone = param.clone();
                    let priority = self.job.config.priority;
                    tokio::spawn(async move { scraper.dltext(param_clone, priority).await })
                        .await
                        .ok()
                };

                /*
                 * A url that outlives its retries ends the whole job rather than
                 * just that url. Paginated plugins emit a url per page, so once
                 * one page is a confirmed dead end every remaining page in the
                 * job is the same dead end; walking them one at a time is what
                 * turned a single exhausted listing into thousands of requests.
                 */
                let text_result = match text_result {
                    Some(result) => result,
                    None => {
                        // The spawned download task panicked, so the url's fate
                        // is unknown. Keep the job for the next boot.
                        log::error!(
                            "Worker: {} JobId: {} -- STOPPING JOB because its text download task did not complete.",
                            plugin_name,
                            job_id,
                        );
                        should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
                        break 'scraperloop;
                    }
                };

                // URL only, never the full param debug: local modifiers can
                // carry a (previously bloated) Cookie header, and dumping
                // them turned one log line into kilobytes.
                let param_url = match param {
                    ScraperParam::Url(u) => u.url.clone(),
                    ScraperParam::UrlPost(u) => u.url.clone(),
                    other => format!("{other:?}"),
                };
                let (text, source_url) = match text_result {
                    // A param that was never a url. Move on without ending the
                    // job, exactly as before.
                    TextDownload::Skipped => continue,
                    TextDownload::Success(text, source_url) => (text, source_url),
                    TextDownload::NotFound => {
                        // A 404 on every attempt means a paginated listing has
                        // been walked to its end, or a one-shot URL (thread
                        // page) is gone for good. By default we KEEP the job so
                        // nothing already committed is silently dropped when the
                        // retries run out; it simply re-walks next boot. The
                        // job is dropped when the global
                        // SYSTEM_drop_on_exhausted_listing setting is truthy, or
                        // when the plugin marked this job drop_on_404 at dump
                        // time (chan: deleted threads drop, catalogs keep).
                        if should_drop_exhausted_404(
                            drop_on_exhausted_listing,
                            scrap_data.drop_on_404,
                        ) {
                            log::warn!(
                                "Worker: {} JobId: {} -- STOPPING JOB because the url {param_url} returned 404 on all {} attempts.",
                                plugin_name,
                                job_id,
                                MAX_URL_RETRY,
                            );
                            should_remove_job.store(true, std::sync::atomic::Ordering::Relaxed);
                        } else {
                            log::info!(
                                "Worker: {} JobId: {} -- url {param_url} returned 404 on all {} attempts (listing exhausted); keeping job to retry next boot.",
                                plugin_name,
                                job_id,
                                MAX_URL_RETRY,
                            );
                            should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
                        }
                        break 'scraperloop;
                    }
                    TextDownload::Failed => {
                        log::error!(
                            "Worker: {} JobId: {} -- STOPPING JOB because the url {param_url} outlived its retries. It will retry next boot.",
                            plugin_name,
                            job_id,
                        );
                        should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
                        break 'scraperloop;
                    }
                };

                let local_scrap_data = scrap_data.clone();
                let scraper = self.clone();
                // Keep the parsed url for the result handlers below; the parse
                // itself moves the url into the blocking task.
                let parsed_source_url = source_url.clone();
                let mut data_all = tokio::task::spawn_blocking(move || {
                    scraper.plugin_manager.parser_call(
                        &text,
                        &source_url,
                        &local_scrap_data,
                        &scraper.plugin,
                    )
                })
                .await
                .unwrap_or_else(|error| {
                    log::error!(
                        "Worker: {} JobId: {} -- parser task panicked: {error}",
                        plugin_name,
                        job_id,
                    );
                    vec![ScraperReturn::Nothing]
                });

                // Catch to prevent bad data from entering loop
                if data_all.is_empty() {
                    data_all.push(ScraperReturn::Nothing);
                }

                for data in data_all {
                    if self
                        .download_manager
                        .should_exit
                        .load(std::sync::atomic::Ordering::SeqCst)
                    {
                        log::error!(
                            "Worker: {} JobId: {} -- STOPPING JOB {} will retry next boot.",
                            plugin_name,
                            job_id,
                            "due to CTRL-C handler"
                        );
                        should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
                        break 'scraperloop;
                    }

                    match data {
                        // File data thats actionable
                        ScraperReturn::Data(mut scraper_object) => {
                            // Central hash normalization: plugins emit
                            // site-verbatim digests and are not responsible
                            // for casing. Normalize every incoming
                            // `HashesSupported` once here so dedup,
                            // download verification and storage all see
                            // the canonical form. Rebuilds the file set
                            // so it hashes the normalized digests.
                            scraper_object.normalize_hashes();
                            if scraper_object.files.is_empty()
                                && scraper_object.tags.is_empty()
                                && scraper_object.jobs.is_empty()
                            {
                                log::info!(
                                    "Worker: {} JobId: {} -- STOPPING JOB due to files, tags & jobs being empty inside of a valid scraperreturn data object.",
                                    plugin_name,
                                    job_id,
                                );

                                break 'scraperloop;
                            }

                            // Adds jobs from scraper into the list to process,
                            // draining the accumulators to the db once they
                            // grow past the threshold so a job that walks
                            // millions of files does not hold every tag and
                            // job it has ever seen in memory.
                            {
                                let should_remove_job = should_remove_job.clone();
                                state
                                    .push_jobs(
                                        self.download_manager.db.clone(),
                                        scraper_object.jobs,
                                        &plugin_name,
                                        job_id,
                                        &should_remove_job,
                                    )
                                    .await;
                            }
                            {
                                let should_remove_job = should_remove_job.clone();
                                state
                                    .push_tags(
                                        self.download_manager.db.clone(),
                                        scraper_object.tags,
                                        &plugin_name,
                                        job_id,
                                        &should_remove_job,
                                    )
                                    .await;
                            }

                            // Resolve the page's dedup maps in one batched
                            // lookup each instead of per-file DB round trips;
                            // the per-file tasks answer all their "already in
                            // db" questions from memory.
                            let dedup_owned =
                                self.prefetch_page_dedup(&scraper_object.files).await?;
                            let existing_source_files = Arc::new(dedup_owned.source_files);
                            let existing_hash_files = Arc::new(dedup_owned.hash_files);
                            let existing_skip_files = Arc::new(dedup_owned.skip_files);

                            let mut set = JoinSet::new();
                            for mut file in scraper_object.files {
                                let scraper = self.clone();
                                let existing_source_files = existing_source_files.clone();
                                let existing_hash_files = existing_hash_files.clone();
                                let existing_skip_files = existing_skip_files.clone();
                                let state_clone = state.clone();
                                let should_remove_job_clone = should_remove_job.clone();
                                let semaphore_clone = semaphore.clone();
                                let plugin_name = plugin_name.clone();
                                scraper
                                    .download_manager
                                    .active_file_processing
                                    .fetch_add(1, Ordering::SeqCst);
                                set.spawn(async move {
                                    let _processing_guard = FileProcessingGuard {
                                        active: scraper
                                            .download_manager
                                            .active_file_processing
                                            .clone(),
                                    };
                                    // Handle for this file's flush. Cloned up
                                    // front because the download call below
                                    // moves `scraper`.
                                    let scraper_for_commit = scraper.clone();
                                    let mut download_issue = false;
                                    let mut jobs = Vec::new();

                                    // The download semaphore is handed to
                                    // `file_download_logic`, which takes it
                                    // only around the network transfer.
                                    //
                                    // It used to be acquired here, before
                                    // the spawn, and held for the whole
                                    // task. That conflated "how many
                                    // transfers may be open" with "how much
                                    // per-file work is in flight": a permit
                                    // was held across the plugin skip-If
                                    // lookups and across the whole
                                    // post-download Rayon stage, so slow
                                    // non-network work throttled the
                                    // connection count and vice versa.
                                    //
                                    // Dispatch is no longer gated here
                                    // either. Per-task state is a
                                    // `FileObject` (a url plus its tag
                                    // list), and the two stages that
                                    // actually allocate — the transfer's
                                    // chunk buffer and the post-download
                                    // whole-file buffer — stay bounded by
                                    // this semaphore and by the Rayon pool
                                    // respectively.
                                    let dedup = PageDedup {
                                        source_files: &existing_source_files,
                                        hash_files: &existing_hash_files,
                                        skip_files: &existing_skip_files,
                                    };
                                    let mut dead = false;
                                    let file_result = scraper
                                         .file_download_logic(
                                             &mut file,
                                             &mut jobs,
                                             &mut download_issue,
                                             &mut dead,
                                             &dedup,
                                             semaphore_clone,
                                         )
                                        .await.map_err(|err| err.to_string());
                                    if dead {
                                        state_clone
                                            .dead_skips
                                            .fetch_add(1, Ordering::SeqCst);
                                    }
                                    match file_result
                                    {
                                        Ok(Some(filereturn)) => {
                                            state_clone
                                                .committed_files
                                                .fetch_add(1, Ordering::SeqCst);
                                            // Adds jobs from the on_download callback
                                            state_clone.jobs.lock().await.extend(jobs);

                                            // Route the result into the page's
                                            // flush buffer (merge, never
                                            // overwrite) and flush when the
                                            // buffer reaches FLUSH_BATCH_SIZE.
                                            scraper_for_commit
                                                .commit_file_return(
                                                    filereturn,
                                                    &mut file,
                                                    &state_clone,
                                                    &plugin_name,
                                                    job_id,
                                                    &should_remove_job_clone,
                                                )
                                                .await;
                                        }
                                        Ok(None) => {
                                            log::error!(
                                                "Worker: {} JobId: {} -- File download did not complete: {}",
                                                plugin_name,
                                                job_id,
                                                file.source.as_ref().map_or("missing source", |source| match source {
                                                    FileSource::Url(url) => url.as_str(),
                                                    FileSource::Bytes(_) => "in-memory bytes",
                                                }),
                                            );
                                        }
                                        Err(err) => {
                                            log::error!(
                                                "Worker: {} JobId: {} -- File: {:?} had err {}",
                                                plugin_name,
                                                job_id,
                                                file,
                                                err
                                            );
                                        }
                                    }

                                    if download_issue {
                                        should_remove_job_clone
                                            .store(false, std::sync::atomic::Ordering::Relaxed);
                                    }
                                });

                                while matches!(set.try_join_next(), Some(Ok(()))) {
                                    // Explicitly drains finished tasks to release internal tracking heap allocations
                                }

                                // Sliding window: a page can return thousands of
                                // files, and spawning every task up front would
                                // hold every FileObject, its tag list, and each
                                // task's cloned state resident until the page's
                                // last transfer even though only
                                // `max_concurrent_downloads` of them may move at
                                // once. Waiting for one completion keeps at most
                                // MAX_PER_PAGE_TASKS spawned; the transfer
                                // semaphore remains the only concurrency gate.
                                //
                                // An Err (a task panicked) is ignored here for
                                // parity with the trailing drain below: per-file
                                // failures are logged inside the task itself.
                                if set.len() >= MAX_PER_PAGE_TASKS {
                                    let _ = set.join_next().await;
                                }
                            }
                            //set.join_all().await;
                            while set.join_next().await.is_some() {}
                        }
                        // No objects were returned. IE no files
                        ScraperReturn::Nothing => {
                            log::info!(
                                "Worker: {} JobId: {} -- STOPPING JOB due to getting NOTHING from {parsed_source_url}",
                                plugin_name,
                                job_id,
                            );
                            break 'scraperloop;
                        }
                        // Some sort of site issue. Will retry on next db boot
                        ScraperReturn::Stop(stop_reason) => {
                            log::error!(
                                "Worker: {} JobId: {} -- STOPPING JOB {} will retry next boot.",
                                plugin_name,
                                job_id,
                                stop_reason
                            );
                            should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
                            break 'scraperloop;
                        }
                        ScraperReturn::Fatal(fatal_error) => {
                            // A Fatal is the plugin saying the site's state is
                            // unsalvageable for this run. The job must survive so
                            // it can retry on the next boot: this used to panic
                            // via todo!(), which unwound past the Err handler below,
                            // left the job flagged isrunning in the database, and
                            // blocked every other queued job for the plugin until
                            // restart.
                            log::error!(
                                "Worker: {} JobId: {} -- FATAL from {}: {}. Keeping job to retry on next boot.",
                                plugin_name,
                                job_id,
                                parsed_source_url,
                                fatal_error
                            );
                            should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
                            break 'scraperloop;
                        }
                        ScraperReturn::RetryLater(later_duration) => {
                            let mut job = self.job.clone();
                            job.isrunning = false;
                            job.config.time = helper_functions::get_sys_time_in_secs();
                            job.config.reptime = later_duration;
                            let _ = self.download_manager.db.jobs_update(&job).await;
                            should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
                            break 'scraperloop;
                        }
                    }
                }
            }

            // A page that produced no files but only hit dead URLs is itself a
            // dead end: every file it referenced is already known-dead. Mark
            // the page's own URL(s) dead so the job is not recursively re-added
            // (the e6 parser re-emits a per-post job for any post with no file,
            // and a dead-only post never gets one, so without this the same post
            // is re-queued forever).
            let committed_files = state.committed_files.load(Ordering::SeqCst);
            let dead_skips = state.dead_skips.load(Ordering::SeqCst);
            if committed_files == 0 && dead_skips > 0 {
                let mut urls = Vec::new();
                for param in &self.job.config.param {
                    match param {
                        ScraperParam::Url(u) => urls.push(u.url.clone()),
                        ScraperParam::UrlPost(u) => urls.push(u.url.clone()),
                        _ => {}
                    }
                }
                for url in urls {
                    self.download_manager
                        .db
                        .dead_url_add_async(url)
                        .await;
                }
            }

            // Do all our happy db stuff down here :D
            //
            // Files are flushed in batches as they land (see
            // `commit_file_return`), so what is left at page end is the tail
            // of the flush buffer, the page's own tag set and the next-round
            // jobs. This runs on EVERY exit path — including the `break`s
            // above — because it sits after the loop, not inside it.
            {
                let should_remove_job = should_remove_job.clone();
                state
                    .flush_files(
                        self.download_manager.db.clone(),
                        &plugin_name,
                        job_id,
                        &should_remove_job,
                        "Final file flush failed; keeping job to retry on next boot.",
                    )
                    .await;
            }

            let job_list = Arc::try_unwrap(state.jobs)
                .expect("Arc reference leak")
                .into_inner();

            let tags = Arc::try_unwrap(state.tags)
                .expect("Arc reference leak")
                .into_inner();

            let audit_reason = format!("scraper: {plugin_name}");

            let db_process_ok = self
                .download_manager
                .db
                .tag_actions_add(&[FileTagAction {
                    operation: TagOperation::Add,
                    tags,
                }])
                .await
                && self
                    .download_manager
                    .db
                    .clone()
                    .process_scraper(HashMap::new(), job_list, audit_reason)
                    .await;

            if !db_process_ok {
                // Do not remove the job when the database could not persist
                // the scrape result; it will be retried on the next boot.
                log::error!(
                    "Worker: {} JobId: {} -- Database issue while saving scrape results; keeping job to retry on next boot.",
                    plugin_name,
                    job_id,
                );
                should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
            }
        }
        if self.manage_recreation().await {
            should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
            if let Some(internal_storage) = self
                .download_manager
                .jobs
                .write()
                .await
                .get_mut(&self.plugin.name)
            {
                internal_storage.job_storage.retain(|f| *f != self.job);
            }
        }

        // The job may have finished, but if a shutdown was requested while it
        // was running, never drop it from the queue -- retry on the next boot.
        if self
            .download_manager
            .should_exit
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            should_remove_job.store(false, std::sync::atomic::Ordering::Relaxed);
        }

        // Removes job if we need to
        self.download_manager
            .remove_job(
                &self.plugin,
                &self.job,
                should_remove_job.load(std::sync::atomic::Ordering::Relaxed),
            )
            .await;

        // Runs regex on new tags added in previous steps.
        // NOTE RUNS GLOBALLY so if ANY job adds tags to be checked then this will run them
        let _ = tokio::task::spawn_blocking(move || {
            self.plugin_manager.callback_tag_regex();
        })
        .await;

        /* if  {
          /*  // Updates internal jobs cache
            if let Some(_internal_storage) = self
                .download_manager
                .jobs
                .write()
                .await
                .get_mut(&self.plugin.name)
            {
                // internal_storage
                //     .completed_job_storage
                //     .push(self.job.clone());
            }*/


        }*/

        // Cleans up memory
        memory_manage();
        Ok(())
    }

    async fn manage_recreation(&self) -> bool {
        if let Some(recreation) = self.job.config.recreation.clone()
            && let DbJobRecreation::AlwaysTime(timestamp, count) = recreation
        {
            let mut job = self.job.clone();
            job.config.time = get_sys_time_in_secs();
            job.config.reptime = timestamp;
            job.isrunning = false;
            if let Some(mut count) = count {
                if count >= 1 {
                    count -= 1;
                } else {
                    return false;
                }
                job.config.recreation = Some(DbJobRecreation::AlwaysTime(timestamp, Some(count)));
            }

            let _ = self.download_manager.db.jobs_update(&job).await;
            return true;
        }
        false
    }

    ///
    /// Checks the internal storage to see if we should download a file
    ///
    async fn should_download_file(&self, url: &str) -> bool {
        self.download_manager
            .downloading_urls
            .write()
            .await
            .insert(url.to_string())
    }

    async fn release_download_file(&self, url: &str) {
        self.download_manager
            .downloading_urls
            .write()
            .await
            .remove(url);
    }

    async fn download_file(
        self: Arc<Self>,
        file_url: &str,
        hash: &[HashesSupported],
        temp_dir: &std::path::Path,
    ) -> Option<DownloadedFile> {
        let mut cnt = 0;
        let mut last_mismatch_hashes: Option<Vec<String>> = None;
        let mut repeated_mismatch_count = 0;

        let url = match Url::parse(file_url) {
            Ok(u) => u,
            Err(err) => {
                log::error!("Error while parsing url {file_url} {err:?}");
                return None;
            }
        };

        // Sets the amount of times to retry a hash before its accepted as the default
        let mut hash_download_retry_number = None;
        for property in self.plugin.properties.iter() {
            if let PluginProperties::HashDownloadRetry(retry_num) = property {
                hash_download_retry_number = Some(*retry_num);
                break;
            }
        }

        'main_loop: loop {
            if self
                .download_manager
                .should_exit
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                break;
            }
            // Rate limiting
            self.ratelimiter.wait(self.job.config.priority).await;

            info!(
                "Scraper: {} JobId: {} -- Downloading url: {}",
                self.plugin.name, self.job.id, file_url
            );

            // Media downloads use the bare file client, so any login cookies
            // from the job params have to be attached here or gated files
            // (e.g. registered-users-only submissions) will fail.
            let mut request = self.file_client.get(url.clone());
            // Shared helper dedupes by cookie name (last wins), so jobs
            // persisted before login params stopped being written to the
            // DB — which may carry the same cookie many times over — still
            // send one copy of each.
            if let Some(cookie) =
                shared_types::helpers::cookie_header_from_params(&self.job.config.param)
            {
                request = request.header(reqwest::header::COOKIE, cookie);
            }

            let mut response = match request.send().await {
                Ok(res) => res,
                Err(err) => {
                    log::error!(
                        "Scraper: {} JobId: {} While processing url: {} found err {:?}",
                        self.plugin.name,
                        self.job.id,
                        file_url,
                        err
                    );
                    if cnt >= MAX_DOWNLOAD_RETRIES {
                        break;
                    }
                    tokio::time::sleep(retry_delay(cnt)).await;
                    cnt += 1;
                    continue;
                }
            };
            if let Err(err) = response.error_for_status_ref() {
                let status = err.status();
                if status == Some(StatusCode::NOT_FOUND) || status == Some(StatusCode::GONE) {
                    log::error!(
                        "Scraper: {} JobId: {} While processing url: {} got a 404 error adding dead_url to db.",
                        self.plugin.name,
                        self.job.id,
                        file_url,
                    );
                    let db = self.download_manager.db.clone();
                    db.dead_url_add_async(file_url.to_string()).await;
                } else if status.is_some_and(is_retryable_status) && cnt < MAX_DOWNLOAD_RETRIES {
                    log::error!(
                        "Scraper: {} JobId: {} Got retryable error {:?}; retrying",
                        self.plugin.name,
                        self.job.id,
                        err
                    );
                    tokio::time::sleep(retry_delay(cnt)).await;
                    cnt += 1;
                    continue 'main_loop;
                } else {
                    log::error!(
                        "Scraper: {} JobId: {} Got permanent error {:?}",
                        self.plugin.name,
                        self.job.id,
                        err
                    );
                }

                break 'main_loop;
            }

            let content_length_header = response.content_length();

            // Build unique temp file path
            let temp_file = match tempfile::NamedTempFile::new_in(temp_dir) {
                Ok(file) => file,
                Err(error) => {
                    log::error!("Failed to create temporary file: {error:?}");
                    return None;
                }
            };
            let temp_file_path = temp_file.path().to_path_buf();

            let mut file = match File::create(&temp_file_path).await {
                Ok(f) => f,
                Err(err) => {
                    log::error!("Failed to create temporary file: {err:?}");
                    return None;
                }
            };

            let mut downloaded_bytes_count = 0;
            let mut stream_failed = false;
            // Incrementally hash while streaming so the file never has to be
            // re-read for verification after the download completes. Declared
            // variants are used for verification; the core set is reused by the
            // processing stage so files are hashed exactly once.
            let mut verify_hashers: Vec<DownloadHasher> =
                hash.iter().map(DownloadHasher::new).collect();
            let mut core_hashers: Vec<DownloadHasher> = core_hasher_set();
            // Stream network chunks straight to disk (Constantly uses ~8KB to 64KB max per active task)
            loop {
                if self
                    .download_manager
                    .should_exit
                    .load(std::sync::atomic::Ordering::SeqCst)
                {
                    let _ = tokio::fs::remove_file(&temp_file).await;
                    return None;
                }
                let chunk = tokio::select! {
                    chunk = response.chunk() => chunk,
                    _ = async {
                        while !self
                            .download_manager
                            .should_exit
                            .load(std::sync::atomic::Ordering::SeqCst)
                        {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    } => {
                        let _ = tokio::fs::remove_file(&temp_file).await;
                        return None;
                    }
                };
                match chunk {
                    Ok(Some(chunk)) => {
                        downloaded_bytes_count += chunk.len();

                        if let Err(err) = file.write_all(&chunk).await {
                            log::error!("Failed to write chunk to disk: {err:?}");
                            stream_failed = true;
                            break;
                        }
                        for hasher in verify_hashers.iter_mut() {
                            hasher.update(&chunk);
                        }
                        for hasher in core_hashers.iter_mut() {
                            hasher.update(&chunk);
                        }
                    }
                    Ok(None) => break, // Finished downloading successfully
                    Err(err) => {
                        log::error!(
                            "Scraper: {} JobId: {} Stream chunk error: {:?}",
                            self.plugin.name,
                            self.job.id,
                            err
                        );
                        stream_failed = true;
                        break;
                    }
                }
            }

            if let Err(err) = file.flush().await {
                log::error!("Failed to flush temporary file: {err:?}");
                let _ = tokio::fs::remove_file(&temp_file).await;
                if cnt >= MAX_DOWNLOAD_RETRIES {
                    break;
                }
                tokio::time::sleep(retry_delay(cnt)).await;
                cnt += 1;
                continue;
            }

            if stream_failed {
                let _ = tokio::fs::remove_file(&temp_file).await;
                if cnt >= MAX_DOWNLOAD_RETRIES {
                    break;
                }
                tokio::time::sleep(retry_delay(cnt)).await;
                cnt += 1;
                continue;
            }

            let size_matches = match content_length_header {
                Some(expected) => downloaded_bytes_count as u64 == expected,
                None => true,
            };

            let core_hashes = finalize_core_hashes(core_hashers);

            if !size_matches {
                log::error!(
                    "Scraper: {} JobId: {} Mismatched length. Downloaded {} Expected {:?}",
                    self.plugin.name,
                    self.job.id,
                    downloaded_bytes_count,
                    content_length_header
                );
                let _ = tokio::fs::remove_file(&temp_file).await;
            } else if verify_hashers.is_empty() {
                // No declared hashes to verify against.
                return Some(DownloadedFile {
                    temp_file,
                    core_hashes,
                });
            } else {
                let actual_hashes = verify_hashers
                    .into_iter()
                    .map(|hasher| hasher.finish().unwrap_or_default())
                    .collect::<Vec<_>>();
                let hash_matches = hash
                    .iter()
                    .zip(&actual_hashes)
                    .all(|(expected, actual)| hashes_match(expected, actual));

                if hash_matches {
                    return Some(DownloadedFile {
                        temp_file,
                        core_hashes,
                    });
                }

                let mismatch_detail = hash
                    .iter()
                    .zip(&actual_hashes)
                    .filter(|(expected, actual)| !hashes_match(expected, actual))
                    .map(|(expected, actual)| {
                        let (algorithm, _) = crate::db::hashes_supported_to_inner(expected);
                        format!(
                            "{algorithm} expected={} actual={actual}",
                            expected_hash(expected)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("; ");

                if last_mismatch_hashes.as_ref() == Some(&actual_hashes) {
                    repeated_mismatch_count += 1;
                } else {
                    last_mismatch_hashes = Some(actual_hashes);
                    repeated_mismatch_count = 1;
                }

                if repeated_mismatch_count
                    >= hash_download_retry_number.unwrap_or(HASH_MISMATCH_ACCEPT_THRESHOLD)
                {
                    log::warn!(
                        "Scraper: {} JobId: {} Hash mismatch repeated {} times; accepting stable download. {}",
                        self.plugin.name,
                        self.job.id,
                        repeated_mismatch_count,
                        mismatch_detail
                    );
                    return Some(DownloadedFile {
                        temp_file,
                        core_hashes,
                    });
                }

                log::warn!(
                    "Scraper: {} JobId: {} Hash mismatch detected. Retrying. Attempt: {} {}",
                    self.plugin.name,
                    self.job.id,
                    cnt + 1,
                    mismatch_detail
                );
                let _ = tokio::fs::remove_file(&temp_file).await;
            }

            if cnt >= MAX_DOWNLOAD_RETRIES {
                break;
            }
            if self
                .download_manager
                .should_exit
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                break;
            }
            tokio::time::sleep(retry_delay(cnt)).await;
            cnt += 1;
        }

        None
    }

    ///
    /// Downloads a singular file
    ///
    /// Routes a finished file's result into the page's flush buffer and
    /// flushes if the buffer reached `FLUSH_BATCH_SIZE`.
    ///
    /// - `File`: the file just downloaded; its row does not exist yet, so it
    ///   is buffered under its computed identity for `process_scraper` to
    ///   insert and attach tags to.
    /// - `AlreadyPresent`: the file row already exists (URL or hash dedup
    ///   hit), but this scrape may carry fresh tags for it. The tag list is
    ///   buffered against the existing row — `file_add_bulk` no-ops on the
    ///   existing hash, so no duplicate row is made. This is what keeps
    ///   file↔tag relationships alive across page re-walks.
    /// - `InDownloadQueue`: another task is already transferring this URL;
    ///   buffering nothing here is correct, the transferring task owns the
    ///   file's persistence.
    ///
    /// Returns whether the (possibly triggered) flush succeeded.
    async fn commit_file_return(
        &self,
        filereturn: FileReturn,
        file: &mut FileObject,
        state: &PageState,
        plugin_name: &str,
        job_id: u64,
        should_remove_job: &AtomicBool,
    ) -> bool {
        let key = match filereturn {
            FileReturn::File(fileinternal) => fileinternal,
            FileReturn::AlreadyPresent(existing) => FileManager {
                internal: existing,
                identifying_hashes: file.hash.clone(),
            },
            FileReturn::InDownloadQueue => return true,
        };
        state.buffer_file(key, &mut file.tag_list).await;

        state
            .flush_files_if_full(
                self.download_manager.db.clone(),
                plugin_name,
                job_id,
                should_remove_job,
            )
            .await
    }

    /// Resolves the page-level dedup maps in one batch each before the
    /// page's per-file tasks are spawned, so each task answers its "is this
    /// already in the database" questions from memory: source-URL status,
    /// known identifying hashes, and the files a `skip_if` relationship
    /// currently belongs to.
    async fn prefetch_page_dedup(
        &self,
        files: &HashSet<FileObject>,
    ) -> Result<PageDedupOwned, Box<dyn Error>> {
        let existing_source_files = self
            .download_manager
            .db
            .clone()
            .source_url_files_get(
                files
                    .iter()
                    .filter_map(|file| match &file.source {
                        Some(FileSource::Url(url)) => Some(url.clone()),
                        _ => None,
                    })
                    .collect::<HashSet<_>>(),
            )
            .await;

        // Resolve hash dedup once per chunk instead of one DB round trip per
        // hash per file.
        let db = self.download_manager.db.clone();
        let chunk_hashes = files
            .iter()
            .flat_map(|file| file.hash.iter())
            .cloned()
            .collect::<Vec<_>>();
        let (result_sender, result_receiver) = tokio::sync::oneshot::channel();
        self.download_manager.heavy_processing_pool.spawn(move || {
            let _ = result_sender.send(db.hashes_files_get_sync_blocking(&chunk_hashes));
        });
        let existing_hash_files = result_receiver
            .await
            .map_err(|_| std::io::Error::other("hash lookup task failed"))?;

        // Resolve the page's skip-if tags in one batched lookup instead of
        // two DB round trips plus a fresh connection per tag per file.
        let skip_keys = files
            .iter()
            .flat_map(|file| file.skip_if.iter())
            .filter_map(|skip| match skip {
                SkipIf::FileTagRelationship(tag) => {
                    Some((tag.namespace.name.clone(), tag.name.clone()))
                }
                _ => None,
            })
            .collect::<HashSet<_>>();
        let existing_skip_files = self
            .download_manager
            .db
            .tag_skip_files_get(&skip_keys)
            .await;

        Ok(PageDedupOwned {
            source_files: existing_source_files,
            hash_files: existing_hash_files,
            skip_files: existing_skip_files,
        })
    }

    async fn file_download_logic(
        self: Arc<Self>,
        file: &mut FileObject,
        jobs: &mut Vec<ScraperDataReturn>,
        download_issue: &mut bool,
        dead: &mut bool,
        dedup: &PageDedup<'_>,
        download_semaphore: Arc<PrioritySemaphore>,
    ) -> Result<Option<FileReturn>, Box<dyn Error>> {
        let plugin_manager = self.download_manager.plugin_manager.clone();
        let self_clone = self.clone();
        let should_exit = self.download_manager.should_exit.clone();
        let is_redownload = self
            .job
            .config
            .user_data
            .contains_key("INTSCRAPE_REDOWNLOAD");

        // Defense in depth: ingestion already normalized hashes, but
        // re-normalizing is idempotent, so no caller can slip a
        // non-canonical `HashesSupported` past dedup/verification.
        file.normalize_hashes();

        if should_exit.load(Ordering::SeqCst) {
            info!(
                "Scraper: {} JobId: {} -- Skipping file because shutdown was requested.",
                self.plugin.name, self.job.id
            );
            return Ok(None);
        }

        if let Some(file_url) = file.source.as_ref().and_then(|source| match source {
            FileSource::Url(file_url) => Some(file_url.clone()),
            FileSource::Bytes(_) => None,
        }) {
            Self::add_source_url_tag(file, &file_url);
        }

        // Skips downloading file IF we have tag x associated with file_id.
        //
        // The page's whole skip-tag set was resolved by one batched lookup
        // before these tasks were spawned (`tag_skip_files_get`), so this is a
        // map read; absence of the key means no matching file and the check
        // falls through, exactly as the old sequential
        // `tag_get_file_id` + `file_id_get` pair did.
        for skip in &file.skip_if {
            if should_exit.load(Ordering::SeqCst) {
                info!(
                    "Scraper: {} JobId: {} -- Skipping file because shutdown was requested.",
                    self.plugin.name, self.job.id
                );
                return Ok(None);
            }
            if let SkipIf::FileTagRelationship(tag) = skip
                && let Some(file_internal) = dedup
                    .skip_files
                    .get(&(tag.namespace.name.clone(), tag.name.clone()))
            {
                info!(
                    "Scraper: {} JobId: {} Skipping file_id {} because TAG: {:?} already in db.",
                    self.plugin.name,
                    self.job.id,
                    file_internal.id.unwrap_or(0),
                    tag
                );
                // This is a plugin "skip if some file has tag X" rule, not a
                // dedup hit on THIS file — attaching this file's tag list to
                // the matched file would mislink, so the whole file (and its
                // tags) is dropped, same as the legacy behavior.
                return Ok(None);
            }
        }

        // Check the source URL before doing hash lookups.
        if !is_redownload
            && let Some(file_url) = file.source.as_ref().and_then(|source| match source {
                FileSource::Url(file_url) => Some(file_url),
                FileSource::Bytes(_) => None,
            })
            && let Some(source_status) = dedup.source_files.get(file_url)
        {
            if source_status.dead {
                info!(
                    "Scraper: {} JobId: {} Skipping dead URL: {}",
                    self.plugin.name, self.job.id, file_url
                );
                *dead = true;
                return Ok(None);
            }

            let Some(file_internal) = source_status.file.as_ref() else {
                info!(
                    "Scraper: {} JobId: {} -- Skipping URL with no associated file: {}",
                    self.plugin.name, self.job.id, file_url
                );
                return Ok(None);
            };
            info!(
                "Scraper: {} JobId: {} Skipping file_id {} because URL: {} already in db.",
                self.plugin.name,
                self.job.id,
                file_internal.id.unwrap_or(0),
                file_url
            );
            // Dedup hit: the file row exists, but this scrape may carry new
            // tags for it. Hand the existing row back so the flush path can
            // attach the tag list to it instead of losing the relationships.
            return Ok(Some(FileReturn::AlreadyPresent(file_internal.clone())));
        }

        // Associates file hashes with a file object
        for hash in file.hash.iter().filter(|_| !is_redownload) {
            if should_exit.load(Ordering::SeqCst) {
                info!(
                    "Scraper: {} JobId: {} -- Skipping file because shutdown was requested.",
                    self.plugin.name, self.job.id
                );
                return Ok(None);
            }
            let hash_key = hashes_supported_to_key(hash);
            if let Some(file_internal) = dedup.hash_files.get(&hash_key) {
                info!(
                    "Scraper: {} JobId: {} Skipping file_id {} because hash: {:?} already in db.",
                    self.plugin.name,
                    self.job.id,
                    file_internal.id.unwrap_or(0),
                    hash
                );
                // Dedup hit on an identifying hash: hand the existing row back
                // so the scraped tag list still lands as relationships (see
                // the URL dedup arm above).
                return Ok(Some(FileReturn::AlreadyPresent(file_internal.clone())));
            }
        }

        // Download or fetch file via its disk path reference
        let (temp_file, computed_core_hashes) = match file.source {
            None => {
                log::warn!(
                    "Scraper: {} JobId: {} -- Skipping file with no source.",
                    self.plugin.name,
                    self.job.id
                );
                return Ok(None);
            }
            Some(ref url_source) => {
                match url_source {
                    FileSource::Url(file_url) => {
                        if self.should_download_file(file_url).await {
                            // The download semaphore is held for the transfer
                            // and nothing else. Acquiring it here rather than
                            // at dispatch keeps a slow skip-If lookup or a slow
                            // post-download processing stage from consuming a
                            // connection slot.
                            let Some(transfer_permit) = acquire_transfer_permit(
                                &download_semaphore,
                                &should_exit,
                                semaphore_priority(self.job.config.priority),
                            )
                            .await
                            else {
                                info!(
                                    "Scraper: {} JobId: {} -- Skipping file because shutdown was requested while waiting for a download slot.",
                                    self.plugin.name, self.job.id
                                );
                                self.release_download_file(file_url).await;
                                return Ok(None);
                            };

                            // Calls disk streaming download helper
                            let downloaded = self_clone
                                .download_file(file_url, &file.hash, temp_dir().as_path())
                                .await;

                            // Released before any post-download work: from here
                            // on the file is on disk and the next transfer may
                            // start. The post-download stage is bounded by the
                            // Rayon pool rather than a permit.
                            drop(transfer_permit);
                            self.release_download_file(file_url).await;
                            if let Some(downloaded) = downloaded {
                                let computed = downloaded.core_hashes;
                                (TrackedFile::Temp(downloaded.temp_file), Some(computed))
                            } else {
                                *download_issue = true;
                                log::error!(
                                    "Scraper: {} JobId: {} -- Download failed after retries: {}",
                                    self.plugin.name,
                                    self.job.id,
                                    file_url
                                );
                                return Ok(None);
                            }
                        } else {
                            log::info!(
                                "Worker: {} JobId: {} -- Skipping file download of url: {} due to already being in download queue.",
                                self.plugin.name,
                                self.job.id,
                                file_url
                            );
                            return Ok(Some(FileReturn::InDownloadQueue));
                        }
                    }
                    // If bytes are fed instantly, spill them out to a temporary file right away
                    // to maintain identical architectural tracking shapes.
                    FileSource::Bytes(file_bytes) => {
                        if should_exit.load(Ordering::SeqCst) {
                            info!(
                                "Scraper: {} JobId: {} -- Skipping in-memory file because shutdown was requested.",
                                self.plugin.name, self.job.id
                            );
                            return Ok(None);
                        }
                        let mut temp_file = tempfile::NamedTempFile::new_in(temp_dir())?;
                        temp_file.write_all(file_bytes)?;
                        (TrackedFile::Temp(temp_file), None)
                    }
                }
            }
        };

        let mut tags_owned = file.tag_list.clone();
        let mut jobs_owned = jobs.clone();
        let file_hash_owned = Arc::new(std::sync::Mutex::new(file.hash.clone()));

        let file_hash_local = file_hash_owned.clone();

        let temp_file_path = temp_file.path().to_path_buf();
        let processing_file_path = temp_file_path.clone();
        // The `processing_limiter` permit used to be taken here and moved into
        // the Rayon task, capping that stage at MAX_CONCURRENT_PROCESSING (20)
        // regardless of the pool's real width. It was removed as redundant:
        // `heavy_processing_pool` is already a bounded ThreadPool (Rayon
        // defaults to one thread per core), so the semaphore only throttled
        // work the pool was built to size. The shutdown poll it also carried
        // is unchanged and still abandons a file waiting for a pool thread.
        if should_exit.load(Ordering::SeqCst) {
            info!(
                "Scraper: {} JobId: {} -- Skipping file because shutdown was requested before processing.",
                self.plugin.name, self.job.id
            );
            return Ok(None);
        }
        let processing_pool = self.download_manager.heavy_processing_pool.clone();
        let db = self.download_manager.db.clone();
        let should_exit_for_processing = should_exit.clone();
        let (result_sender, result_receiver) = tokio::sync::oneshot::channel();

        // Run CPU-heavy hashing and plugin callbacks on the bounded Rayon pool.
        processing_pool.spawn(move || {
            let result = (|| {
                if should_exit_for_processing.load(Ordering::SeqCst) {
                    return Err("shutdown requested".to_string());
                }

                // Detect the format from a bounded header read instead of loading
                // the entire file into memory.
                let format = {
                    let format_file = std::fs::File::open(&processing_file_path)
                        .map_err(|error| format!("failed to open temporary file: {error}"))?;
                    FileFormat::from_reader(format_file).unwrap_or_default()
                };
                let extension = format.extension().to_string();
                let is_image = format.media_type().starts_with("image/");
                let file_len = std::fs::metadata(&processing_file_path)
                    .map(|meta| meta.len())
                    .unwrap_or(0);

                if should_exit_for_processing.load(Ordering::SeqCst) {
                    return Err("shutdown requested".to_string());
                }

                // Files downloaded from a URL arrive with core hashes already
                // computed while streaming. Only in-memory byte sources need a
                // (buffered) hashing pass here, so files are never read twice.
                let (md5_hash, sha1_hash, sha256_hash, sha512_hash) = match computed_core_hashes {
                    Some(computed) => (
                        computed.md5,
                        computed.sha1,
                        computed.sha256,
                        computed.sha512,
                    ),
                    None => {
                        let computed = hash_file_core(&processing_file_path)
                            .map_err(|error| format!("failed to hash temporary file: {error}"))?;
                        (
                            computed.md5,
                            computed.sha1,
                            computed.sha256,
                            computed.sha512,
                        )
                    }
                };

                {
                    let mut hash_guard = file_hash_local.lock().unwrap_or_else(|e| e.into_inner());
                    hash_guard.push(HashesSupported::Sha512(sha512_hash.clone()));
                }

                let file_download_location =
                    db.file_download_location_get_sync_blocking(&sha512_hash, &extension);

                if should_exit_for_processing.load(Ordering::SeqCst) {
                    return Err("shutdown requested".to_string());
                }

                // Callback plugins require the whole file in memory, so only buffer
                // it for them when at least one callback is actually registered.
                if plugin_manager.has_download_callbacks() {
                    let bytes = Bytes::from(
                        std::fs::read(&processing_file_path)
                            .map_err(|error| format!("failed to read temporary file: {error}"))?,
                    );
                    plugin_manager.callback_on_download(&bytes, &mut tags_owned, &mut jobs_owned);
                }

                // Adds hash for other types onto hash if they dont exist
                for hash_type in HashesSupported::iter() {
                    /*  if matches!(
                        hash_type,
                    //    HashesSupported::IPFSCID(_) | HashesSupported::IPFSCID1(_)
                    ) {
                        continue;
                    }*/

                    if should_exit_for_processing.load(Ordering::SeqCst) {
                        return Err("shutdown requested".to_string());
                    }

                    // Check if the file's list contains this specific variant type
                    let exists = file_hash_local
                        .clone()
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .iter()
                        .any(|f_h| discriminant(f_h) == discriminant(&hash_type));

                    if exists {
                        continue;
                    }

                    // Missing variants are filled from the precomputed core hashes so
                    // the file is only read once. Image hashes are only computed for
                    // actual images; non-image files could never decode anyway.
                    let Some(hash_string) = (match &hash_type {
                        HashesSupported::Md5(_) => Some(md5_hash.clone()),
                        HashesSupported::Sha1(_) => Some(sha1_hash.clone()),
                        HashesSupported::Sha256(_) => Some(sha256_hash.clone()),
                        HashesSupported::Sha512(_) => Some(sha512_hash.clone()),
                        HashesSupported::ImageHash(_) if is_image => {
                            let h = image_hash_from_path(&processing_file_path);
                            if let Some(ref digest) = h {
                                // Push into image-dedup's live in-memory cache (O(1)) so
                                // new downloads are visible to IPC callers immediately.
                                let _ = plugin_manager.external_plugin_call(
                                    &"dedup_add".to_string(),
                                    &shared_types::CallbackInfoInput {
                                        vers: 1,
                                        data_name: vec!["digest".into(), "file_id".into()],
                                        data: vec![
                                            shared_types::CallbackCustomDataReturning::String(digest.clone()),
                                            shared_types::CallbackCustomDataReturning::U64(0),
                                        ],
                                    },
                                );
                            }
                            h
                        }
                        HashesSupported::ImageHash(_) => None,
                        //  HashesSupported::IPFSCID(_) | HashesSupported::IPFSCID1(_) => None,
                    }) else {
                        continue;
                    };

                    let new_hash = match &hash_type {
                        HashesSupported::Md5(_) => HashesSupported::Md5(hash_string),
                        HashesSupported::Sha1(_) => HashesSupported::Sha1(hash_string),
                        HashesSupported::Sha256(_) => HashesSupported::Sha256(hash_string),
                        HashesSupported::Sha512(_) => HashesSupported::Sha512(hash_string),
                        // HashesSupported::IPFSCID(_) => HashesSupported::IPFSCID(hash_string),
                        // HashesSupported::IPFSCID1(_) => HashesSupported::IPFSCID1(hash_string),
                        HashesSupported::ImageHash(_) => HashesSupported::ImageHash(hash_string),
                    };

                    {
                        let mut hash_guard =
                            file_hash_local.lock().unwrap_or_else(|e| e.into_inner());
                        hash_guard.push(new_hash);
                    }
                }

                // 4. Save file out to its designated destination location path context
                if should_exit_for_processing.load(Ordering::SeqCst) {
                    return Err("shutdown requested".to_string());
                }
                if let Some((file_storage_path, storage_id_db)) = file_download_location
                    && let Some(parent_dir) = file_storage_path.parent()
                {
                    std::fs::create_dir_all(parent_dir)
                        .map_err(|error| format!("failed to create storage directory: {error}"))?;

                    let staging_path = file_storage_path.with_extension("part");
                    if std::fs::rename(&processing_file_path, &staging_path).is_err() {
                        std::fs::copy(&processing_file_path, &staging_path)
                            .map_err(|error| format!("failed to stage file: {error}"))?;
                    }
                    std::fs::rename(&staging_path, &file_storage_path)
                        .map_err(|error| format!("failed to finalize file: {error}"))?;
                    let storage_id = storage_id_db;
                    Ok::<_, String>((
                        sha512_hash,
                        extension,
                        Some(storage_id),
                        tags_owned,
                        jobs_owned,
                        Some(file_len),
                    ))
                } else {
                    Err("no file storage location configured".to_string())
                }
            })();
            let _ = result_sender.send(result);
        });

        let processed = result_receiver
            .await
            .map_err(|_| "file processing task failed: processing pool stopped");
        // The temp file is no longer needed after the processing task completes.
        // This also covers storage/callback errors instead of relying only on Drop.
        let _ = tokio::fs::remove_file(&temp_file_path).await;
        let processed = match processed {
            Ok(Ok(processed)) => processed,
            Ok(Err(_error)) if should_exit.load(Ordering::SeqCst) => {
                info!(
                    "Scraper: {} JobId: {} -- Skipping file because shutdown was requested during processing.",
                    self.plugin.name, self.job.id
                );
                return Ok(None);
            }
            Ok(Err(error)) => return Err(error.into()),
            Err(error) => return Err(error.into()),
        };

        if should_exit.load(Ordering::SeqCst) {
            info!(
                "Scraper: {} JobId: {} -- Skipping processed file because shutdown was requested.",
                self.plugin.name, self.job.id
            );
            return Ok(None);
        }

        let (hash, extension, storage_id_result, final_tags, final_jobs, size_bytes) = processed;

        file.tag_list = final_tags;
        *jobs = final_jobs;

        let storage_id = match storage_id_result {
            Some(id) => id,
            None => {
                log::error!(
                    "Scraper: {} JobId: {} -- File processing completed without a storage location.",
                    self.plugin.name,
                    self.job.id
                );
                return Ok(None);
            }
        };

        let mut file_manager = FileManager {
            internal: FileInternal {
                id: None,
                hash,
                extension,
                storage_id,
                size_bytes,
            },
            identifying_hashes: file_hash_owned
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
        };
        // Central normalization: the plugin-supplied identifying
        // hashes are canonical regardless of site casing; the computed
        // SHA-512 above is already canonical, so this is a no-op for it.
        file_manager.normalize_hashes();

        Ok(Some(FileReturn::File(file_manager)))
    }

    fn add_source_url_tag(file: &mut FileObject, file_url: &str) {
        let already_present = file.tag_list.iter().any(|action| {
            action.tags.iter().any(|plugin_tag| {
                plugin_tag.tag.name == file_url && plugin_tag.tag.namespace.name == "source_url"
            })
        });
        if already_present {
            return;
        }

        file.tag_list.push(FileTagAction {
            operation: TagOperation::Add,
            tags: vec![PluginTag {
                tag: Tag {
                    name: file_url.to_string(),
                    namespace: GenericNamespaceObj {
                        name: "source_url".into(),
                        description: Some("A source for a file".into()),
                    },
                },
                ..Default::default()
            }],
        });
    }
}

impl DownloadsManager {
    pub fn new(
        db: Arc<TursoDatabase>,
        plugin_manager: Arc<PluginManager>,
        heavy_processing_pool: Arc<ThreadPool>,
        should_exit: Arc<AtomicBool>,
    ) -> Arc<Self> {
        let dm = Self {
            db,
            plugin_manager,
            jobs: HashMap::new().into(),
            downloading_urls: HashSet::new().into(),
            heavy_processing_pool,
            //job_limiter: Arc::new(Semaphore::new(3)),
            should_exit,
            active_file_processing: Arc::new(AtomicUsize::new(0)),
            client_cache: HashMap::new().into(),
        };

        dm.into()
    }

    /// Returns a shared reqwest client for the given plugin and download target.
    ///
    /// All jobs of a plugin reuse one client (and its connection pool) instead of
    /// each job building its own client with a fresh pool. This stops concurrent
    /// jobs from accumulating hundreds of idle keep-alives toward the same host,
    /// which caused connection bursts and stale-connection resets against
    /// Cloudflare-fronted endpoints (e.g. rule34).
    pub async fn get_client(&self, plugin: &Plugin, is_text_download: bool) -> Arc<Client> {
        {
            let guard = self.client_cache.read().await;
            if let Some(client) = guard.get(&(plugin.name.clone(), is_text_download)) {
                return client.clone();
            }
        }

        let modifiers = plugin
            .properties
            .iter()
            .filter_map(|property| match property {
                PluginProperties::Modifier(target) => Some(target.clone()),
                _ => None,
            })
            .collect::<Vec<_>>();
        let client = Arc::new(Scraper::client_create(modifiers, is_text_download));

        self.client_cache
            .write()
            .await
            .insert((plugin.name.clone(), is_text_download), client.clone());
        client
    }
    ///
    /// Loads the logins in from the DB and inserts them into the job parameters.
    ///
    fn load_logins(&self, plugin: &Plugin) -> Vec<ScraperParam> {
        let mut out = Vec::new();

        for property in &plugin.properties {
            if let PluginProperties::Login((_loginneed, logintype)) = property
                && let LoginType::Cookie(name, _) = logintype
                && let Some(api_key) = self
                    .db
                    .setting_get_sync_blocking(&format!("PLUGIN_{}_{}_COOKIE", plugin.name, name))
            {
                out.push(ScraperParam::Login(LoginType::Cookie(
                    name.clone(),
                    Some(api_key.param.clone().unwrap_or_default()),
                )));
            }
        }

        if let Some(api_key) = self
            .db
            .setting_get_sync_blocking(&format!("PLUGIN_{}_API_KEY", plugin.name))
            && let Some(api_pass) = self
                .db
                .setting_get_sync_blocking(&format!("PLUGIN_{}_API_PASS", plugin.name))
        {
            out.push(ScraperParam::Login(LoginType::Api(
                api_key.param.clone().unwrap_or_default(),
                api_pass.param,
            )));
        }

        out
    }

    ///
    /// Clears a job from the system
    ///
    pub async fn remove_job(&self, plugin: &Plugin, job: &DbJobsObj, should_remove_db: bool) {
        // If all jobs are finished then remove plugin from db
        let mut remove_plugin = false;

        if let Some(internal_storage) = self.jobs.write().await.get_mut(&plugin.name) {
            internal_storage.job_storage.retain(|f| f.id != job.id);
            if should_remove_db {
                let _ = self.db.job_remove(job).await;
            }
            if internal_storage.job_storage.is_empty() {
                remove_plugin = true;
            }
        }

        if remove_plugin {
            self.jobs.write().await.remove(&plugin.name);

            // Rebuild counts and entries once the final queued job has finished.
            self.db.refresh_tag_search_cache();
        }
    }

    ///
    /// Returns status of any Plugins or such
    ///
    pub async fn all_jobs_complete(&self) -> bool {
        let jobs = self.jobs.read().await;
        jobs.is_empty()
    }

    /// Number of jobs a site currently holds in memory, queued or running.
    ///
    /// Running jobs stay in `job_storage` (with `isrunning` set) until they
    /// finish, so this is the full backlog the in-memory pipeline still has
    /// to work through. Used by the spawner to only poll the database when a
    /// site is close to running dry.
    pub async fn in_memory_job_count(&self, plugin_name: &str) -> usize {
        self.jobs
            .read()
            .await
            .get(plugin_name)
            .map(|storage| storage.job_storage.len())
            .unwrap_or(0)
    }

    pub async fn downloads_complete(&self) -> bool {
        let durl = self.downloading_urls.read().await;
        let afp = self.active_file_processing.load(Ordering::SeqCst);
        durl.is_empty() && afp == 0
    }

    ///
    /// Adds jobs into internal structure
    ///
    pub async fn add_jobs(
        self: &Arc<Self>,
        jobs: HashMap<shared_types::Plugin, Vec<shared_types::DbJobsObj>>,
    ) {
        let mut jobs_guard = self.jobs.write().await;

        for (plugin, job_storage) in &jobs {
            if let Some(internal_storage) = jobs_guard.get_mut(&plugin.name) {
                // Check if the worker loop had previously died/retired by verifying if storage was empty
                let needs_resurrection = internal_storage.job_storage.is_empty();

                // Track existing ids in a `HashSet` so the dedup is O(1) per
                // incoming job instead of an O(N) scan (O(N^2) per batch).
                let mut existing_ids: HashSet<u64> =
                    internal_storage.job_storage.iter().map(|j| j.id).collect();
                for new_job in job_storage {
                    if existing_ids.insert(new_job.id) {
                        internal_storage.job_storage.push(new_job.clone());
                    }
                }

                // If the thread broke out and retired earlier, spawn a fresh task loop to consume the new jobs
                if needs_resurrection && !internal_storage.job_storage.is_empty() {
                    info!(
                        "DownloadManager: Resurrecting worker loop for active site: {}",
                        plugin.name
                    );
                    let manager_clone = self.clone();
                    let scraper_name = plugin.name.clone();
                    tokio::task::spawn(async move {
                        manager_clone.spawn_scraper(scraper_name).await;
                    });
                }
            } else {
                // Sets up ratelimit for job
                let mut ratelimit = None;
                for properties in &plugin.properties {
                    if let PluginProperties::Ratelimit(num, duration) = properties {
                        info!(
                            "DownloadManager: Creating Ratelimiter with properties: {num} tries per: {duration:?}"
                        );

                        ratelimit = Some(RatelimitManager::new(*num, *duration));
                    }
                }
                if ratelimit.is_none() {
                    info!(
                        "DownloadManager: Creating Ratelimiter with properties: {} tries per: {:?}",
                        1,
                        Duration::from_secs(1)
                    );
                    ratelimit = Some(RatelimitManager::default());
                }

                // Check if we need to load login data
                let _ = self.handle_login_db(plugin);

                let max_concurrent_jobs = plugin
                    .properties
                    .iter()
                    .find_map(|property| match property {
                        PluginProperties::JobNum(job_num) => (*job_num).try_into().ok(),
                        _ => None,
                    })
                    .unwrap_or(MAX_CONCURRENT_JOBS);

                // NOTE: login params are injected per-dispatch in
                // `spawn_scraper`, not here. Injecting them into the stored
                // job_storage as well stacked a second copy on top of the
                // dispatch-time copy on every run, and any later
                // `jobs_update` persisted the duplicates back to the DB, so
                // login cookies accumulated without bound across boots.

                jobs_guard.insert(
                    plugin.name.clone(),
                    InternalStorage {
                        plugin: plugin.clone(),
                        job_storage: job_storage.clone(),
                        ratelimiter: Arc::new(ratelimit.unwrap_or_default()),
                        // Same priority ordering as the download gate: a
                        // high-priority job must be able to start even
                        // when the slots are taken by low-priority work.
                        job_limiter: Arc::new(PrioritySemaphore::new(max_concurrent_jobs)),
                        completed_job_storage: vec![],
                        file_urls: HashSet::new(),
                    },
                );

                let manager_clone = self.clone();
                let scraper_name = plugin.name.clone();
                tokio::task::spawn(async move {
                    manager_clone.spawn_scraper(scraper_name).await;
                });
            }
        }
    }

    ///
    /// Handles loading in login information into the db
    ///
    fn handle_login_db(self: &Arc<Self>, plugin: &Plugin) -> Result<(), Box<dyn Error>> {
        let _stored = prompt_plugin_login(&self.db, plugin, false, false);

        // Optional logins are never prompted for at startup (they are not
        // needed for most jobs). Point the user at the CLI adder instead.
        let missing_optional = plugin
            .properties
            .iter()
            .filter_map(|p| match p {
                PluginProperties::Login((LoginNeed::Optional, login_type)) => Some(login_type),
                _ => None,
            })
            .any(|login_type| {
                login_setting_keys(plugin, login_type)
                    .iter()
                    .any(|k| self.db.setting_get_sync_blocking(k).is_none())
            });
        if missing_optional {
            println!(
                "{}: an optional login is not set; run `intscrape tasks login {}` to add one.",
                plugin.name,
                plugin.name.to_ascii_lowercase()
            );
        }

        Ok(())
    }

    ///
    /// Handles the scraper code that runs
    ///
    async fn spawn_scraper(self: &Arc<Self>, scraper_name: String) {
        loop {
            let mut guard = self.jobs.write().await;

            let Some(scraper_internal) = guard.get_mut(&scraper_name) else {
                // The storage for this site was deleted entirely. Kill this worker task.
                info!(
                    "DownloadManager: Internal storage for {scraper_name} removed. Killing worker loop."
                );
                break;
            };

            // 1. If there are literally no jobs tracked in memory, kill this thread.
            if scraper_internal.job_storage.is_empty() {
                info!(
                    "DownloadManager: No jobs remaining in memory for {scraper_name}. Retiring worker loop."
                );
                break;
            }

            // 2. Start the highest-priority idle job. Older jobs win priority ties.
            let job_to_run = if let Some(idx) = scraper_internal
                .job_storage
                .iter()
                .enumerate()
                .filter(|(_, job)| !job.isrunning)
                .max_by(|(_, left), (_, right)| {
                    left.config
                        .priority
                        .cmp(&right.config.priority)
                        .then_with(|| right.config.time.cmp(&left.config.time))
                        .then_with(|| right.id.cmp(&left.id))
                })
                .map(|(idx, _)| idx)
            {
                let job = &mut scraper_internal.job_storage[idx];
                job.isrunning = true;
                Some((
                    job.clone(),
                    scraper_internal.plugin.clone(),
                    scraper_internal.ratelimiter.clone(),
                ))
            } else {
                None
            };

            // Explicitly drop the guard before doing any async work or sleeping
            drop(guard);

            if let Some((mut job, plugin, ratelimiter)) = job_to_run {
                let job_limiter = {
                    let guard = self.jobs.read().await;
                    let Some(internal_storage) = guard.get(&scraper_name) else {
                        break;
                    };
                    internal_storage.job_limiter.clone()
                };
                // Priority is read before the permit is taken because the job
                // is moved into `Scraper::new` further down.
                let job_priority = semaphore_priority(job.config.priority);
                let job_permit = match job_limiter.acquire(job_priority).await {
                    Ok(permit) => permit,
                    Err(error) => {
                        log::error!("Job limiter closed; dropping job {}: {error}", job.id);
                        break;
                    }
                };

                info!("DownloadManager: Setting job {} to running status.", job.id);
                // Reset the in-download-queue tracking for the new job. The
                // only way an entry can outlive its download is a task that
                // panicked between insert and release; rather than leaking
                // that URL forever (every future encounter would be skipped
                // as InDownloadQueue), the set is rebuilt from scratch each
                // time a job is pulled in.
                self.downloading_urls.write().await.clear();
                if !self.db.job_set_is_running(&job).await {
                    log::error!("Skipping job {} because it could not be claimed", job.id);
                    drop(job_permit);
                    continue;
                }

                let job_id = job.id;
                let scraper_name = scraper_name.clone();

                // Idempotent: a job that was persisted with its logins
                // (`jobs_update` used to write them back to the DB) already
                // carries them, and pushing another copy on every dispatch
                // is what made cookies accumulate across boots. Replace any
                // existing entry for the same login (e.g. a cookie of the
                // same name) with the freshly loaded value instead.
                for logins in self.load_logins(&plugin) {
                    let same_login = |existing: &ScraperParam| match (existing, &logins) {
                        (
                            ScraperParam::Login(LoginType::Cookie(a, _)),
                            ScraperParam::Login(LoginType::Cookie(b, _)),
                        ) => a == b,
                        _ => existing == &logins,
                    };
                    job.config.param.retain(|p| !same_login(p));
                    job.config.param.push(logins);
                }

                let scraper = Scraper::new(
                    job,
                    ratelimiter,
                    self.plugin_manager.clone(),
                    plugin,
                    self.clone(),
                )
                .await;

                tokio::task::spawn(async move {
                    let _job_permit = job_permit;
                    let error_message = match scraper.clone().run_scraper().await {
                        Ok(()) => None,
                        Err(err) => Some(err.to_string()),
                    };
                    if let Some(error_message) = error_message {
                        log::error!(
                            "Worker: {} JobId: {} scraper had err: {}",
                            scraper_name,
                            job_id,
                            error_message
                        );
                        let mut retry_job = scraper.job.clone();
                        retry_job.isrunning = false;
                        retry_job.config.time = get_sys_time_in_secs();
                        let _ = scraper.download_manager.db.jobs_update(&retry_job).await;
                    }
                });
            } else {
                // All jobs are currently actively running. Wait a bit for them to finish.
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
        }
    }
}

/// Setting keys a login type is stored under.
fn login_setting_keys(plugin: &Plugin, login_type: &LoginType) -> Vec<String> {
    match login_type {
        LoginType::Cookie(name, _) => vec![format!("PLUGIN_{}_{}_COOKIE", plugin.name, name)],
        LoginType::ApiNamespaced(ns, _, _) => {
            vec![format!("PLUGIN_{}_{}_API_NS", plugin.name, ns)]
        }
        LoginType::Api(_, _) => vec![
            format!("PLUGIN_{}_API_KEY", plugin.name),
            format!("PLUGIN_{}_API_PASS", plugin.name),
        ],
        _ => vec![],
    }
}

fn read_login_line(prompt: &str) -> String {
    print!("{prompt}");
    let _ = std::io::stdout().flush();
    let mut buf = String::new();
    let _ = std::io::stdin().read_line(&mut buf);
    while buf.ends_with(['\n', '\r']) {
        buf.pop();
    }
    buf
}

/// Prompts for a plugin's logins and stores them in the settings DB.
/// `include_optional` also covers `LoginNeed::Optional` logins (cookies,
/// API keys); `overwrite` re-prompts for values that already exist.
/// Returns how many setting values were stored.
/// Imports session cookies for a plugin from a Netscape-format
/// cookies.txt file (curl/wget style), storing each cookie the plugin
/// declares under `PLUGIN_{name}_{cookie}_COOKIE`.
/// Returns how many cookies were stored.
pub(crate) fn import_cookies_txt(
    db: &TursoDatabase,
    plugin: &Plugin,
    path: &str,
) -> Result<usize, String> {
    let wanted: Vec<String> = plugin
        .properties
        .iter()
        .filter_map(|p| match p {
            PluginProperties::Login((_, LoginType::Cookie(name, _))) => Some(name.clone()),
            _ => None,
        })
        .collect();
    if wanted.is_empty() {
        return Err(format!("{} declares no cookie logins.", plugin.name));
    }

    let text = std::fs::read_to_string(path).map_err(|e| format!("Could not read {path}: {e}"))?;

    // Domain aliases that look like hosts (e.g. `furaffinity.net`).
    let aliases: Vec<String> = plugin
        .properties
        .iter()
        .filter_map(|p| match p {
            PluginProperties::Sites(sites) => Some(
                sites
                    .iter()
                    .map(|s| s.to_ascii_lowercase())
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .filter(|s| s.contains('.'))
        .collect();

    let mut stored = 0usize;
    for line in text.lines() {
        let line = line.strip_prefix("#HttpOnly_").unwrap_or(line);
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 7 {
            continue;
        }
        let domain = fields[0].trim_start_matches('.').to_ascii_lowercase();
        let name = fields[5];
        let value = fields[6..].join(" ");
        if !wanted.iter().any(|w| w == name) {
            continue;
        }
        if !aliases.iter().any(|a| {
            domain == *a || domain.ends_with(&format!(".{a}")) || a.ends_with(&format!(".{domain}"))
        }) {
            continue;
        }
        db.setting_set_sync_blocking(&DbSettingsObj {
            name: format!("PLUGIN_{}_{}_COOKIE", plugin.name, name),
            description: Some("Cookie for site..".into()),
            num: None,
            param: Some(value),
        });
        println!("Stored cookie '{}' for {}.", name, plugin.name);
        stored += 1;
    }

    if stored == 0 {
        return Err(format!(
            "No matching cookies found in {path} (plugin wants: {}).",
            wanted.join(", ")
        ));
    }
    Ok(stored)
}

pub(crate) fn prompt_plugin_login(
    db: &TursoDatabase,
    plugin: &Plugin,
    include_optional: bool,
    overwrite: bool,
) -> usize {
    let exists = |key: &str| db.setting_get_sync_blocking(key).is_some();
    let mut stored = 0usize;

    for property in &plugin.properties {
        let PluginProperties::Login((login_need, login_type)) = property else {
            continue;
        };
        if *login_need == LoginNeed::Optional && !include_optional {
            continue;
        }

        match login_type {
            LoginType::Api(key, _api) => {
                let setting_key = format!("PLUGIN_{}_API_KEY", plugin.name);
                if overwrite || !exists(&setting_key) {
                    if !key.is_empty() {
                        println!("{key}");
                    }
                    let user_name = read_login_line("Api Key: ");
                    let user_pass = read_login_line("Password: ");
                    db.setting_set_sync_blocking(&DbSettingsObj {
                        name: format!("PLUGIN_{}_API_KEY", plugin.name),
                        description: Some("API Login for site.".into()),
                        num: None,
                        param: Some(user_name),
                    });
                    db.setting_set_sync_blocking(&DbSettingsObj {
                        name: format!("PLUGIN_{}_API_PASS", plugin.name),
                        description: Some("API Login for site.".into()),
                        num: None,
                        param: Some(user_pass),
                    });
                    stored += 2;
                }
            }
            LoginType::ApiNamespaced(ns, key, _api) => {
                let setting_key = format!("PLUGIN_{}_{}_API_NS", plugin.name, ns);
                if overwrite || !exists(&setting_key) {
                    if let Some(help) = key.as_deref().or(_api.as_deref()) {
                        println!("{help}");
                    }
                    let user_name = read_login_line("Api Key: ");
                    let user_pass = read_login_line("Password: ");
                    db.setting_set_sync_blocking(&DbSettingsObj {
                        name: setting_key,
                        description: Some("API Login for site.".into()),
                        num: None,
                        param: Some(user_name),
                    });
                    stored += 1;
                    let _ = user_pass;
                }
            }
            LoginType::Cookie(cookie_name, help_text) => {
                let setting_key = format!("PLUGIN_{}_{}_COOKIE", plugin.name, cookie_name);
                if overwrite || !exists(&setting_key) {
                    if let Some(help) = help_text {
                        println!("{help}");
                    }
                    let value = read_login_line("Cookie: ");
                    db.setting_set_sync_blocking(&DbSettingsObj {
                        name: setting_key,
                        description: Some("Cookie for site..".into()),
                        num: None,
                        param: Some(value),
                    });
                    stored += 1;
                }
            }
            _ => {}
        }
    }

    stored
}

pub fn expected_hash(hash: &HashesSupported) -> &str {
    match hash {
        HashesSupported::Md5(value)
        | HashesSupported::Sha1(value)
        | HashesSupported::Sha256(value)
        | HashesSupported::Sha512(value) => value,
        // HashesSupported::IPFSCID(value) => value,
        // HashesSupported::IPFSCID1(value) => value,
        HashesSupported::ImageHash(value) => value,
    }
}

/// Returns true when the computed `actual` digest matches the plugin-declared
/// `expected` digest, ignoring hex casing and surrounding whitespace.
///
/// Plugin digests are normalized on ingestion via
/// `FileObject::normalize_hashes` (see [`HashesSupported::canonical_digest`]:
/// MD5 lowercase, SHA-1/256/512 uppercase), so this is defense-in-depth for
/// callers that build a `HashesSupported` outside the parser path — a
/// case-sensitive comparison here once turned a casing-only difference into
/// a stable-but-wrong "hash mismatch" that re-downloaded the file three
/// times before accepting it as stable. An empty declared digest means
/// "no expectation".
fn hashes_match(expected: &HashesSupported, actual: &str) -> bool {
    use crate::db::hashes_supported_to_inner;
    let (algorithm, expected_str) = hashes_supported_to_inner(expected);
    if expected_str.trim().is_empty() {
        return true;
    }
    HashesSupported::canonical_digest(algorithm, expected_str)
        == HashesSupported::canonical_digest(algorithm, actual)
}

/// Hashes the bytes and compares it to what the scraper should of recieved.
pub fn hash_bytes(bytes: &Bytes, hash: &HashesSupported) -> (String, bool) {
    match hash {
        HashesSupported::Md5(expected_str) => {
            let digest = md5::compute(bytes);
            let computed = format!("{digest:x}");
            let dune = hashes_match(hash, &computed);
            if !dune && !expected_str.is_empty() {
                info!("Parser returned: {expected_str} Got: {computed}");
            }
            (computed, dune)
        }
        HashesSupported::Sha1(expected_str) => {
            let mut hasher = sha1::Sha1::new();
            hasher.update(bytes);
            let hastring = encode_upper(hasher.finalize());
            let dune = hashes_match(hash, &hastring);
            if !dune && !expected_str.is_empty() {
                info!("Parser returned: {expected_str} Got: {hastring}");
            }
            (hastring, dune)
        }
        HashesSupported::Sha256(expected_str) => {
            let mut hasher = Sha256::new();
            hasher.update(bytes);
            let hastring = encode_upper(hasher.finalize());
            let dune = hashes_match(hash, &hastring);
            if !dune && !expected_str.is_empty() {
                info!("Parser returned: {expected_str} Got: {hastring}");
            }
            (hastring, dune)
        }
        HashesSupported::Sha512(expected_str) => {
            let hasher = Sha512::digest(bytes);
            let hastring = encode_upper(hasher);
            let dune = hashes_match(hash, &hastring);
            if !dune && !expected_str.is_empty() {
                info!("Parser returned: {expected_str} Got: {hastring}");
            }
            (hastring, dune)
        }
        _ => {
            let mut dl_hasher = DownloadHasher::new(hash);
            dl_hasher.update(bytes);
            if let Some(hsh) = dl_hasher.finish() {
                let dune = hashes_match(hash, &hsh);
                (hsh, dune)
            } else {
                ("".to_string(), false)
            }
        }
    }
}

#[cfg(test)]
mod tests;
