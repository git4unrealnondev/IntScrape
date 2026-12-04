use std::{
    collections::{HashMap, HashSet},
    error::Error,
    fs::create_dir_all,
    io::{BufReader, Cursor},
    path::{Path, PathBuf},
    sync::{LazyLock, Mutex},
};

use rayon::iter::{IntoParallelRefIterator, ParallelIterator};
use shared_types::{
    CallbackCustomData, CallbackReturn, FileTagAction, GenericNamespaceObj, GlobalCallbacks,
    PLUGIN_BATCH_SIZE, PluginTag, Tag,
};

use thumbnailer::{ThumbnailSize, create_thumbnails_dynamic};

static PLUGIN_NAME: &str = "File-Thumbnailer";
static SIZE_THUMBNAIL_X: u32 = 250;
static SIZE_THUMBNAIL_Y: u32 = 250;

/// Logs a thumbnail error over IPC only the first time the exact message
/// appears in this process run. Unsupported formats can be a large fraction
/// of scanned files; logging every one over the single IPC channel floods
/// the host log and adds a round trip per file.
static LOGGED_THUMBNAIL_ERRORS: LazyLock<Mutex<HashSet<String>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

fn log_once_thumbnail(message: String) {
    let mut logged = LOGGED_THUMBNAIL_ERRORS.lock().unwrap();
    if logged.insert(message.clone()) {
        let _ = client::log_silent(message);
    }
}

///
/// Will determine how long the video will be before attempting to take another frame.
///
#[derive(Clone)]
pub enum VideoSpacing {
    Frame(u32),      // X frames of a video before trying to take a frame
    Duration(usize), // Number of ms before attempting to take a frame
}

/// Runs the on_start code
fn handle_on_start() -> Result<(), Box<dyn Error>> {
    let should_run = match client::setting_get("PLUGIN_Thumbnail_ShouldRun".into())? {
        None => true,
        Some(setting) => setting.param.map(|param| param != "False").unwrap_or(true),
    };

    if !should_run {
        return Ok(());
    }

    // Filters by file id
    let mut total_file_ids = client::get_file_ids_all()?;

    match client::namespace_get("file_thumbnail".to_string()) {
        Ok(Some(ns_id)) => {
            if let Ok(namespace_file_ids) = client::get_namespace_file_ids(ns_id) {
                total_file_ids.retain(|f| !namespace_file_ids.contains(f));
            }
        }
        Ok(None) => {
            let _ = client::namespace_set(GenericNamespaceObj {
                name: "file_thumbnail".into(),
                description: Some("A thumbnail hash.".into()),
            });
        }
        Err(e) => {
            return Err(e);
        }
    }

    let mut completed = true;

    let mut total_file_ids_iter = total_file_ids.iter();

    loop {
        // Collect a small chunk of file IDs (e.g., 1000 items) into memory at a time
        let batch: Vec<_> = total_file_ids_iter
            .by_ref()
            .take(PLUGIN_BATCH_SIZE as usize)
            .collect();

        if batch.is_empty() {
            break;
        }

        let processed = batch
            .par_iter()
            .try_fold(Vec::new, |mut pending, file_id| {
                let should_stop = client::should_exit();
                if should_stop.is_err() || should_stop.is_ok_and(|stop| stop) {
                    return Err(());
                }

                // Note: file_id is &&FileId because batch contains references from .iter()
                if let Ok(Some(file_path)) = client::get_file_path(**file_id) {
                    let reader = std::fs::File::open(&file_path)
                        .map(BufReader::new)
                        .map_err(|error| format!("{error}"))
                        .and_then(generate_thumbnails);
                    match reader {
                        Ok(tags) => {
                            let tags = tags.into_iter().collect();
                            pending.push((**file_id, tags));
                        }
                        Err(error) => {
                            log_once_thumbnail(format!("{PLUGIN_NAME}: Recieved Error {error}"));
                        }
                    }
                }

                Ok(pending)
            })
            .try_reduce(Vec::new, |mut left, mut right| {
                left.append(&mut right);
                Ok(left)
            });

        let pending = match processed {
            Ok(pending) => pending,
            Err(()) => {
                completed = false;
                break;
            }
        };

        if !pending.is_empty() {
            let tags_by_file = pending.into_iter().collect();
            if client::put_tags_to_files(tags_by_file).is_err() {
                completed = false;
                break;
            }
        }
    }

    if completed {
        let _ = client::setting_set(shared_types::DbSettingsObj {
            name: "PLUGIN_Thumbnail_ShouldRun".into(),
            description: Some("Should the plugin thumbnail run on_start".into()),
            num: None,
            param: Some("False".into()),
        });
        let _ = client::log_silent(format!(
            "{PLUGIN_NAME}: Has finished on_start calculating thumbnails."
        ));
    }

    Ok(())
}

#[unsafe(no_mangle)]
pub fn on_start() {
    // A panicking plugin must not unwind across the FFI boundary into the
    // host (which builds with panic = "abort").
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(on_start_impl));
}

#[unsafe(no_mangle)]
fn on_start_impl() {
    if let Ok(thumbnail_path) = process_thumb_location() {
        let _ = client::log_silent(format!(
            "{PLUGIN_NAME}: Will download thumbnails to: {}",
            thumbnail_path.to_string_lossy()
        ));
    }

    let _ = handle_on_start();
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer
/// that outlives the call (see `shared_types::plugin_ffi::decode`);
/// `req..req + req_len` must be valid for the call. The wrapper
/// null-checks, decodes inside `catch_unwind`, and returns an empty
/// result on failure instead of panicking.
pub unsafe extern "C" fn file_thumbnail_generate_thumbnail_fid(
    req: *const u8,
    req_len: usize,
) -> shared_types::CVec<u8> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(callback) = (unsafe {
            shared_types::plugin_ffi::decode::<shared_types::CallbackInfoInput>(req, req_len)
        }) else {
            return std::collections::HashMap::new();
        };
        file_thumbnail_generate_thumbnail_fid_impl(&callback)
    }));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&std::collections::HashMap::<
            String,
            shared_types::CallbackCustomDataReturning,
        >::new()),
    }
}

#[unsafe(no_mangle)]
fn file_thumbnail_generate_thumbnail_fid_impl(
    callback: &shared_types::CallbackInfoInput,
) -> HashMap<String, shared_types::CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    let index = callback.data_name.iter().position(|x| x == "file_id");
    if let Some(index) = index
        && callback.data.len() > index
        && let Some(custom_data) = callback.data.get(index)
        && let shared_types::CallbackCustomDataReturning::U64(file_id) = custom_data
    {
        let tags = client::namespace_get("file_thumbnail".into())
            .ok()
            .flatten()
            .and_then(|namespace_id| client::get_tags_filtered(*file_id, namespace_id).ok())
            .unwrap_or_default();

        let thumbnail_tags =
            client::get_tag_id_bulk(tags.iter().copied().collect()).unwrap_or_default();
        if let Ok(thumbpath) = process_thumb_location() {
            for thumbnail_id in tags {
                let Some(thumbnail_tag) = thumbnail_tags.get(&thumbnail_id) else {
                    continue;
                };
                if let Some(path) = thumbnail_path(&thumbpath, &thumbnail_tag.name)
                    && path.is_file()
                {
                    out.insert(
                        "ReturnPath".to_string(),
                        shared_types::CallbackCustomDataReturning::String(
                            path.to_string_lossy().into_owned(),
                        ),
                    );
                }
            }
        }

        if !out.is_empty() {
            return out;
        }

        let Some(Ok(file_path)) = client::get_file_path(*file_id).transpose() else {
            return out;
        };
        let tags = match std::fs::File::open(&file_path)
            .map(BufReader::new)
            .map_err(|error| format!("{error}"))
            .and_then(generate_thumbnails)
        {
            Ok(tags) => tags,
            Err(error) => {
                log_once_thumbnail(format!("{PLUGIN_NAME}: Recieved Error {error}"));
                HashSet::new()
            }
        };
        let tags: Vec<FileTagAction> = tags.iter().cloned().collect();

        if let Ok(thumbpath) = process_thumb_location() {
            for tag_action in &tags {
                for tag in &tag_action.tags {
                    if let Some(path) = thumbnail_path(&thumbpath, &tag.tag.name)
                        && path.is_file()
                    {
                        out.insert(
                            "ReturnPath".to_string(),
                            shared_types::CallbackCustomDataReturning::String(
                                path.to_string_lossy().into_owned(),
                            ),
                        );
                        break;
                    }
                }
                if out.contains_key("ReturnPath") {
                    break;
                }
            }
        }
        let _ = client::put_tags_to_file(*file_id, tags);
    }

    out
}

fn thumbnail_path(base: &Path, hash: &str) -> Option<PathBuf> {
    if hash.len() < 6 || !hash.is_ascii() {
        return None;
    }

    Some(
        base.join(&hash[0..2])
            .join(&hash[2..4])
            .join(&hash[4..6])
            .join(format!("{hash}.webp")),
    )
}

#[unsafe(no_mangle)]
fn get_plugin_info() -> shared_types::CVec<u8> {
    // The host consumes this via `plugin_ffi::take` (see `src/plugins.rs`):
    // a bitcode encoding of `Vec<Plugin>` in an owned byte buffer.
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(get_plugin_info_impl));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&Vec::<shared_types::Plugin>::new()),
    }
}

fn get_plugin_info_impl() -> Vec<shared_types::Plugin> {
    vec![shared_types::Plugin {
        name: "file_thumbnail".into(),
        callbacks: vec![
            GlobalCallbacks::Start(shared_types::StartupThreadType::Spawn),
            GlobalCallbacks::Download,
            GlobalCallbacks::Callback(shared_types::CallbackInfo {
                func: "file_thumbnail_generate_thumbnail_fid".to_string(),
                vers: 0,
                data_name: vec!["file_id".into()],
                data: vec![CallbackCustomData::U64],
            }),
        ],
        ..Default::default()
    }]
}

/// Gets default folder to dump thumbnails into
fn process_thumb_location() -> Result<PathBuf, Box<dyn Error>> {
    if client::setting_get("PLUGIN_thumbnail_location".into())?.is_none_or(|f| f.param.is_none())
        && let Ok(Some(local_file_setting)) = client::setting_get("SYSTEM_file_location".into())
    {
        let good_param = local_file_setting
            .param
            .ok_or("Cannot get param from sytem")?;

        // Gets the location and puts it next to the default file downloading spot
        let path = Path::new(&good_param);
        let path_canon = path.canonicalize()?;
        let mut path_final = path_canon
            .parent()
            .ok_or("Cannot strip parent dir")?
            .to_path_buf();
        // The API and WebUI containers share the plural mount point.
        path_final.push("thumbnails");

        // Makes the dir
        create_dir_all(&path_final)?;

        let _ = client::setting_set(shared_types::DbSettingsObj {
            name: "PLUGIN_thumbnail_location".into(),
            description: Some("Where thumbnails get stored".into()),
            num: None,
            param: Some(path_final.to_string_lossy().to_string()),
        });
    } else {
        if let Ok(Some(setting)) = client::setting_get("PLUGIN_thumbnail_location".into()) {
            let good_param = setting.param.ok_or("Cannot get param from sytem")?;

            return Ok(Path::new(&good_param).to_path_buf());
        }
    }

    Err("Could not find final path".into())
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer
/// that outlives the call (see `shared_types::plugin_ffi::decode`);
/// `req..req + req_len` must be valid for the call. The wrapper
/// null-checks, decodes inside `catch_unwind`, and returns an empty
/// result on failure instead of panicking.
pub unsafe extern "C" fn on_download(req: *const u8, req_len: usize) -> shared_types::CVec<u8> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // Raw file bytes: ptr+len is the C ABI for a byte slice the
        // plugin must not retain beyond the call.
        let bytes = if req.is_null() {
            &[][..]
        } else {
            unsafe { std::slice::from_raw_parts(req, req_len) }
        };
        on_download_impl(bytes)
    }));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&shared_types::CallbackReturn::default()),
    }
}

#[unsafe(no_mangle)]
fn on_download_impl(bytes: &[u8]) -> CallbackReturn {
    match generate_thumbnails(BufReader::new(Cursor::new(bytes))) {
        Ok(tags) => CallbackReturn {
            tags,
            ..Default::default()
        },
        Err(error) => {
            log_once_thumbnail(format!("{PLUGIN_NAME}: Recieved Error {error}"));
            CallbackReturn::default()
        }
    }
}

/// Generates a thumbnail from any readable source, streaming the media
/// straight through instead of buffering the whole file in memory.
fn generate_thumbnails(
    reader: impl std::io::BufRead + std::io::Seek,
) -> Result<HashSet<FileTagAction>, String> {
    let mut tags = HashSet::new();
    let thumb = create_thumbnails_dynamic(
        reader,
        &ThumbnailSize::Custom((SIZE_THUMBNAIL_X, SIZE_THUMBNAIL_Y)),
    )
    .map_err(|error| format!("{error:?}"))?;
    let thumbpath = process_thumb_location().map_err(|error| error.to_string())?;
    let (thumb_path, thumb_hash) = make_thumbnail_path(&thumbpath, &thumb);
    let thpath = thumb_path
        .join(thumb_hash.clone())
        .with_added_extension("webp");
    let pa = thpath.to_string_lossy().to_string();

    std::fs::write(&pa, &thumb).map_err(|error| format!("{error}"))?;
    tags.insert(FileTagAction {
        operation: shared_types::TagOperation::Set,
        tags: vec![PluginTag {
            tag: Tag {
                name: thumb_hash.to_string(),
                namespace: GenericNamespaceObj {
                    name: "file_thumbnail".to_string(),
                    description: Some("A thumbnail hash.".into()),
                },
            },
            ..Default::default()
        }],
    });

    Ok(tags)
}

fn make_thumbnail_path(dbloc: &PathBuf, imgdata: &Vec<u8>) -> (PathBuf, String) {
    use sha2::Digest;
    use sha2::Sha256;
    use std::fs::create_dir_all;
    let mut hasher = Sha256::new();
    hasher.update(imgdata);
    let hash = hasher
        .finalize()
        .iter()
        .map(|byte| format!("{:02X}", byte))
        .collect::<String>();

    // `dbloc` is the constant thumbnail base, already resolved and created by
    // `process_thumb_location`, so the old per-file `canonicalize(dbloc)` (up to
    // twice) and `exists(base)` syscalls on that constant path are dropped.
    // `create_dir_all` is idempotent, so it both creates and "checks" the dir.
    let folderpath = dbloc
        .join(&hash[0..2])
        .join(&hash[2..4])
        .join(&hash[4..6]);
    if let Err(err) = create_dir_all(&folderpath) {
        panic!("Faled to make path at: {} {}", dbloc.to_string_lossy(), err);
    }

    (folderpath, hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thumbnail_path_is_hash_partitioned_and_created() {
        let base = tempfile::tempdir().unwrap();
        let dbloc = base.path().to_path_buf();
        let data = b"thumbnail-bytes".to_vec();

        let (folder, hash) = make_thumbnail_path(&dbloc, &data);

        // 32-byte SHA-256 rendered as 64 uppercase hex chars.
        assert_eq!(hash.len(), 64);
        assert!(hash.chars().all(|c| c.is_ascii_hexdigit()));
        // Partitioned as base/xx/yy/zz, and the leaf directory now exists.
        let expected = dbloc.join(&hash[0..2]).join(&hash[2..4]).join(&hash[4..6]);
        assert_eq!(folder, expected);
        assert!(folder.is_dir());
    }

    #[test]
    fn thumbnail_path_is_deterministic_and_content_sensitive() {
        let base = tempfile::tempdir().unwrap();
        let dbloc = base.path().to_path_buf();

        let (folder_a, hash_a) = make_thumbnail_path(&dbloc, &b"same".to_vec());
        let (folder_b, hash_b) = make_thumbnail_path(&dbloc, &b"same".to_vec());
        assert_eq!(hash_a, hash_b);
        assert_eq!(folder_a, folder_b);

        let (_, hash_c) = make_thumbnail_path(&dbloc, &b"different".to_vec());
        assert_ne!(hash_a, hash_c);
    }

    /// Pre-change path builder: `canonicalize(dbloc)` up to twice plus an
    /// `exists(base)` per file. Kept only to time against the new one.
    fn legacy_make_thumbnail_path(dbloc: &PathBuf, imgdata: &Vec<u8>) -> (PathBuf, String) {
        use sha2::Digest;
        use sha2::Sha256;
        use std::fs::canonicalize;
        use std::fs::create_dir_all;
        let mut hasher = Sha256::new();
        hasher.update(imgdata);
        let hash = hasher
            .finalize()
            .iter()
            .map(|byte| format!("{:02X}", byte))
            .collect::<String>();
        if canonicalize(dbloc).is_err() {
            create_dir_all(dbloc).unwrap();
        }
        let folderpath = canonicalize(dbloc)
            .unwrap()
            .join(&hash[0..2])
            .join(&hash[2..4])
            .join(&hash[4..6]);
        if let Ok(path) = std::fs::exists(folderpath.clone())
            && path
        {
            return (folderpath, hash);
        }
        if let Err(err) = create_dir_all(folderpath.clone()) {
            panic!("Faled to make path at: {} {}", dbloc.to_string_lossy(), err);
        }
        (folderpath, hash)
    }

    /// Perf guard (run with `--ignored --nocapture`, release for real numbers):
    /// times the old per-file `canonicalize` path builder against the new one.
    #[test]
    #[ignore]
    fn bench_thumbnail_path_scale() {
        use std::time::Instant;
        let n = 2_000usize;

        let base_old = tempfile::tempdir().unwrap();
        let dbloc_old = base_old.path().to_path_buf();
        let t = Instant::now();
        for i in 0..n {
            let data = format!("thumb-{i}").into_bytes();
            let _ = legacy_make_thumbnail_path(&dbloc_old, &data);
        }
        let old_e = t.elapsed();

        let base_new = tempfile::tempdir().unwrap();
        let dbloc_new = base_new.path().to_path_buf();
        let t = Instant::now();
        for i in 0..n {
            let data = format!("thumb-{i}").into_bytes();
            let _ = make_thumbnail_path(&dbloc_new, &data);
        }
        let new_e = t.elapsed();

        println!(
            "make_thumbnail_path x{n}: OLD (canonicalize) {old_e:?} | NEW {new_e:?} | {:.1}×",
            old_e.as_secs_f64() / new_e.as_secs_f64().max(1e-9)
        );
        assert!(new_e.as_secs() < 30, "thumbnail path took too long: {new_e:?}");
    }
}
