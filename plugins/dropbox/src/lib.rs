//! Dropbox shared-link scraper for single files and folders.
//!
//! Both link shapes end up as individual file downloads:
//! - Single files (`/scl/fi/…`, legacy `/s/…`) are rewritten to `dl=1` and
//!   handed to the host's download pipeline as `FileSource::Url`.
//! - Folders (`/scl/fo/…`, legacy `/sh/…`) cannot be enumerated over plain
//!   HTTP: Dropbox renders the listing through an internal, authenticated
//!   API. So the share page is opened in a headless Chrome (via
//!   `chromiumoxide`, which launches the browser itself — no separate
//!   WebDriver binary), the rendered grid's per-file `/scl/fi/…?dl=0` links
//!   are collected, rewritten to `dl=1`, and each becomes its own
//!   `FileObject` with MEGA-style metadata (name / size / source url plus a
//!   snapshot relation and a per-file `skip_if`).
//!
//! Folder listing needs a Chrome/Chromium binary on the host. Set
//! `INTSCRAPE_CHROME` to point at a specific executable if auto-detection
//! fails.
//!
//! Regex tag scanning mirrors MEGA: any tag whose text carries a Dropbox share
//! url queues a scrape and records the url as a `Dropbox_source_url` relation.

use std::{
    collections::{BTreeMap, HashSet},
    error::Error,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use chromiumoxide::{
    browser::{Browser, BrowserConfig},
    cdp::browser_protocol::browser::{SetDownloadBehaviorBehavior, SetDownloadBehaviorParams},
};
use futures::StreamExt;
use regex::Regex;
use shared_types::{
    CallbackReturn, DEFAULT_PRIORITY, DbSettingsObj, DownloadModifiers, FileObject, FileSource,
    FileTagAction, ModifierTarget, TargetModifier,
    GenericNamespaceObj, GlobalCallbacks, Plugin, PluginJob, PluginProperties, PluginTag,
    RelationContext, ScraperDataReturn, ScraperObject, ScraperParam, ScraperReturn, SearchType,
    SkipIf, StartupThreadType, Tag, TagOperation, Url,
};

const SITE: &str = "dropbox";
const STARTUP_SETTING: &str = "PLUGIN_Dropbox_ShouldCheckTags";
const MIGRATE_SETTING: &str = "PLUGIN_Dropbox_ShouldMigrateNames";

const NS_HANDLE: &str = "Dropbox_handle";
const NS_NAME: &str = "Dropbox_name";
const NS_PATH: &str = "Dropbox_path";
const NS_SOURCE_URL: &str = "Dropbox_source_url";
const NS_SNAPSHOT: &str = "Dropbox_system_timestamp";

const DROPBOX_NAMESPACES: &[&str] = &[NS_HANDLE, NS_NAME, NS_PATH, NS_SOURCE_URL, NS_SNAPSHOT];

/// Matches a Dropbox share url up to the next whitespace / quote / angle
/// bracket. Path shape (file vs folder) is decided in code, not the regex, so a
/// single pattern covers `/scl/fi`, `/scl/fo`, legacy `/s` and legacy `/sh`.
const DROPBOX_URL_REGEX: &str =
    r#"(?i)\bhttps?://(?:www\.)?dropbox\.com/(?:scl/(?:fi|fo)|s|sh)/[^\s<>"']+"#;

const USER_AGENT: &str = "Mozilla/5.0 (X11; Linux x86_64; rv:153.0) Gecko/20100101 Firefox/153.0";

/// How long to wait for the grid to render before giving up on a folder.
const GRID_TIMEOUT_SECS: u64 = 90;
/// Scroll passes used to trigger Dropbox's lazy-loaded grid rows.
const SCROLL_PASSES: usize = 12;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    File,
    Folder,
}

fn namespace(name: &str) -> GenericNamespaceObj {
    GenericNamespaceObj {
        name: name.into(),
        description: Some("Dropbox shared-link metadata".into()),
    }
}

fn tag(namespace_name: &str, value: impl Into<String>) -> Tag {
    Tag {
        namespace: namespace(namespace_name),
        name: value.into(),
    }
}

fn now_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|time| time.as_millis())
        .unwrap_or(0)
}

fn log_silent(message: String) {
    let _ = client::log_silent(message);
}

/// Trims trailing punctuation a pasted link typically gets wrapped in and
/// normalizes a scheme-less host, returning the cleaned url.
fn clean_url(raw: &str) -> String {
    // Tags copied out of HTML often carry `&amp;` instead of `&`; left as-is the
    // query is parsed as a param named `amp;st` and the link breaks.
    let mut url = raw
        .trim()
        .replace("&amp;", "&")
        .replace("&#38;", "&")
        .replace("&#x26;", "&");
    if url.starts_with("//") {
        url = format!("https:{url}");
    }
    while url.ends_with(|c: char| ",.)\"'`]>;".contains(c)) {
        url.pop();
    }
    url
}

/// Finds and normalizes the first Dropbox share url inside arbitrary text.
fn normalize_dropbox_url(raw: &str) -> Option<String> {
    let re = Regex::new(DROPBOX_URL_REGEX).ok()?;
    let matched = re.find(raw)?.as_str();
    let url = clean_url(matched);
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return None;
    }
    Some(url)
}

/// Pulls the first Dropbox share url out of a job's params.
fn public_url(params: &[ScraperParam]) -> Option<String> {
    params.iter().find_map(|param| match param {
        ScraperParam::Url(url) => normalize_dropbox_url(&url.url),
        ScraperParam::Normal(value) => normalize_dropbox_url(value),
        _ => None,
    })
}

/// Decides whether a normalized url points at a single file or a folder.
fn classify(url: &str) -> Option<Kind> {
    let lower = url.to_ascii_lowercase();
    let path = lower.split("dropbox.com/").nth(1)?;
    if path.starts_with("scl/fi/") || path.starts_with("s/") {
        return Some(Kind::File);
    }
    // `/scl/fo/{folder}/{secureHash}` is a folder share (2 segments); a
    // per-file link is `/scl/fo/{folder}/{fileid}/{name}` (3+ segments). The
    // query string is stripped so it never inflates the count.
    let rest = |prefix: &str| -> usize {
        path[prefix.len()..]
            .split(['?', '#'])
            .next()
            .unwrap_or("")
            .split('/')
            .filter(|seg| !seg.is_empty())
            .count()
    };
    if path.starts_with("scl/fo/") {
        return Some(if rest("scl/fo/") >= 3 {
            Kind::File
        } else {
            Kind::Folder
        });
    }
    if path.starts_with("sh/") {
        return Some(if rest("sh/") >= 3 {
            Kind::File
        } else {
            Kind::Folder
        });
    }
    None
}

/// Forces `dl=1` in the query so Dropbox serves the file instead of the preview
/// page.
fn with_dl(url: &str) -> String {
    if let Some(qpos) = url.find('?') {
        let (base, query) = url.split_at(qpos);
        let kept: Vec<&str> = query[1..]
            .split('&')
            .filter(|pair| !pair.starts_with("dl="))
            .collect();
        let mut rebuilt = kept.join("&");
        if !rebuilt.is_empty() {
            rebuilt.push('&');
        }
        rebuilt.push_str("dl=1");
        format!("{base}?{rebuilt}")
    } else {
        format!("{url}?dl=1")
    }
}

fn is_url_dead(url: &str) -> bool {
    client::dead_url_get(vec![url.to_string()])
        .ok()
        .and_then(|map| map.get(url).copied())
        .unwrap_or(false)
}

fn queued_job(url: &str) -> PluginJob {
    PluginJob {
        time: 0,
        reptime: 0,
        priority: DEFAULT_PRIORITY,
        recreation: None,
        site: SITE.into(),
        param: vec![ScraperParam::Url(Url {
            url: url.into(),
            local_modifiers: Vec::new(),
        })],
        user_data: BTreeMap::new(),
    }
}

// ---------------------------------------------------------------------------
// FFI entry points
// ---------------------------------------------------------------------------

#[unsafe(no_mangle)]
fn get_plugin_info() -> shared_types::CVec<u8> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(get_plugin_info_impl));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&Vec::<shared_types::Plugin>::new()),
    }
}

fn get_plugin_info_impl() -> Vec<Plugin> {
    vec![Plugin {
        name: SITE.into(),
        properties: vec![
            PluginProperties::Sites(vec![
                SITE.into(),
                "dropbox.com".into(),
                "www.dropbox.com".into(),
                "dl.dropboxusercontent.com".into(),
            ]),
            PluginProperties::Ratelimit(1, std::time::Duration::from_secs(1)),
            // One file at a time: matches a browser and avoids tripping Dropbox's
            // per-link throttling (the main download pipeline still does the work).
            PluginProperties::ThreadNum(1),
            PluginProperties::JobNum(1),
            // Dropbox files (large video) routinely take longer than the host's
            // 2-minute default; without this they time out and retry forever and
            // look "hung" even though the link is fine.
            PluginProperties::Modifier(TargetModifier {
                target: ModifierTarget::Media,
                modifier: DownloadModifiers::Timeout(Some(std::time::Duration::from_secs(1800))),
            }),
            PluginProperties::NoTextDownload,
        ],
        callbacks: vec![
            GlobalCallbacks::Start(StartupThreadType::Spawn),
            GlobalCallbacks::Tag((
                SearchType::Regex(DROPBOX_URL_REGEX.into()),
                vec![],
                DROPBOX_NAMESPACES
                    .iter()
                    .map(|name| (*name).into())
                    .chain(std::iter::once("source_url".to_string()))
                    .collect(),
            )),
        ],
    }]
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer that
/// outlives the call; `req..req + req_len` must be valid for the call.
pub unsafe extern "C" fn on_regex(req: *const u8, req_len: usize) -> shared_types::CVec<u8> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        type OnRegexInput = (String, String, shared_types::Tag, u64);
        let Some((matched, full_tag, tag_source, tag_source_id)) =
            (unsafe { shared_types::plugin_ffi::decode::<OnRegexInput>(req, req_len) })
        else {
            return shared_types::CallbackReturn::default();
        };
        on_regex_impl(&matched, &full_tag, &tag_source, tag_source_id)
    }));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&shared_types::CallbackReturn::default()),
    }
}

#[unsafe(no_mangle)]
fn on_regex_impl(
    matched: &str,
    _full_tag: &str,
    tag_source: &Tag,
    _tag_source_id: u64,
) -> CallbackReturn {
    if tag_source.namespace.name.starts_with("Dropbox_") {
        return CallbackReturn::default();
    }

    let Some(url) = normalize_dropbox_url(matched) else {
        return CallbackReturn::default();
    };
    let Some(kind) = classify(&url) else {
        return CallbackReturn::default();
    };
    // A `dl=1` per-file link is already a direct download target (produced by a
    // folder listing or another plugin); never re-queue it as a folder scrape.
    if kind == Kind::File && url.to_ascii_lowercase().contains("dl=1") {
        return CallbackReturn::default();
    }
    // A folder share with no `rlkey` can't be listed headlessly (Dropbox will
    // demand sign-in); skip it instead of queueing a doomed folder scrape.
    if kind == Kind::Folder && !url.to_ascii_lowercase().contains("rlkey=") {
        return CallbackReturn::default();
    }

    if let Err(error) = client::jobs_add_single(queued_job(&url)) {
        log_silent(format!("DROPBOX: failed to queue tag source job: {error}"));
    }

    let source_url_tag = PluginTag {
        tag: tag(NS_SOURCE_URL, url),
        relates_to: Some(RelationContext {
            tag: tag_source.clone(),
            ..Default::default()
        }),
        ..Default::default()
    };

    let mut tags = HashSet::new();
    tags.insert(FileTagAction {
        operation: TagOperation::Add,
        tags: vec![source_url_tag],
    });

    CallbackReturn {
        tags,
        ..Default::default()
    }
}

#[unsafe(no_mangle)]
pub fn on_start() {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(on_start_impl));
}

#[unsafe(no_mangle)]
fn on_start_impl() {
    if let Err(error) = handle_on_start() {
        log_silent(format!("DROPBOX: startup tag scan failed: {error}"));
    }
    if let Err(error) = handle_migrate_names() {
        log_silent(format!("DROPBOX: name migration failed: {error}"));
    }
}

/// One-shot: rename already-stored percent-encoded `Dropbox_name`/`Dropbox_path`
/// tags to their decoded form. Uses `tag_move_id_to_id` so every relationship
/// (file→tag and tag→handle) is preserved; the emptied source tag is reaped by
/// the host's empty-tag cleanup. Gated by its own setting (runs unless "False").
fn handle_migrate_names() -> Result<(), Box<dyn Error>> {
    if client::setting_get(MIGRATE_SETTING.into())?
        .and_then(|setting| setting.param)
        .as_deref()
        == Some("False")
    {
        return Ok(());
    }

    let mut moved = 0usize;
    for ns_name in ["Dropbox_name", "Dropbox_path"] {
        match migrate_namespace(ns_name) {
            Ok(count) => moved += count,
            Err(error) => {
                log_silent(format!("DROPBOX: name migration for {ns_name} failed: {error}"))
            }
        }
    }
    if moved > 0 {
        log_silent(format!("DROPBOX: decoded {moved} existing name/path tag(s)"));
    }

    client::setting_set(DbSettingsObj {
        name: MIGRATE_SETTING.into(),
        description: Some(
            "Whether the dropbox plugin should decode existing name/path tags".into(),
        ),
        num: None,
        param: Some("False".into()),
    })?;

    Ok(())
}

fn migrate_namespace(ns_name: &str) -> Result<usize, Box<dyn Error>> {
    let Some(ns_id) = client::namespace_get(ns_name.to_string())? else {
        return Ok(0);
    };
    let tag_ids = client::get_tag_ids_namespace_id(ns_id)?;
    let tags = client::get_tag_id_bulk(tag_ids)?;

    let mut moves: Vec<(u64, u64)> = Vec::new();
    for (enc_id, enc_tag) in tags {
        let decoded = percent_decode(&enc_tag.name);
        if decoded.is_empty() || decoded == enc_tag.name {
            continue;
        }
        let find_dec = || -> Result<Option<u64>, Box<dyn Error>> {
            Ok(client::tags_by_exact_name(decoded.clone())?
                .into_iter()
                .find(|(_, ns, _)| ns == ns_name)
                .map(|(id, _, _)| id))
        };
        let dec_id = match find_dec()? {
            Some(id) => id,
            None => {
                // Create the decoded tag on a file that has the encoded one.
                let file_ids = client::relationship_get_fileid(enc_id)?;
                let Some(file_id) = file_ids.into_iter().next() else {
                    continue;
                };
                client::put_tags_to_file(
                    file_id,
                    vec![FileTagAction {
                        operation: TagOperation::Add,
                        tags: vec![PluginTag {
                            tag: tag(ns_name, decoded.clone()),
                            ..Default::default()
                        }],
                    }],
                )?;
                find_dec()?.ok_or("failed to create decoded tag")?
            }
        };
        if dec_id != enc_id {
            moves.push((enc_id, dec_id));
        }
    }

    let mut moved = 0usize;
    for (from, to) in moves {
        moved += client::tag_move_id_to_id(from, to)?;
    }
    Ok(moved)
}

fn handle_on_start() -> Result<(), Box<dyn Error>> {
    // "False" means "already scanned, don't run". Anything else (absent or
    // "True") runs; the scan sets it back to "False" when done. Set it to
    // "True" (or clear it) to force a fresh scan.
    if client::setting_get(STARTUP_SETTING.into())?
        .and_then(|setting| setting.param)
        .as_deref()
        == Some("False")
    {
        return Ok(());
    }

    let re = Regex::new(DROPBOX_URL_REGEX)?;
    let tags = client::get_tag_id_bulk(client::get_tag_ids_all()?)?;
    let mut queued = HashSet::new();
    let mut failures = 0usize;

    for (tag_id, tag) in tags
        .iter()
        .filter(|(_, tag)| !tag.namespace.name.starts_with("Dropbox_"))
    {
        for matched in re.find_iter(&tag.name).map(|m| m.as_str()) {
            let Some(url) = normalize_dropbox_url(matched) else {
                continue;
            };
            log_silent(format!(
                "DROPBOX: on_start tag_len={} matched={matched:?} normalized={url:?}",
                tag.name.len()
            ));
            if classify(&url).is_none() || !queued.insert(url.clone()) {
                continue;
            }
            let callback_return = on_regex_impl(&url, &tag.name, tag, *tag_id);
            for job in callback_return.jobs {
                if let Err(error) = client::jobs_add_single(job.job) {
                    failures += 1;
                    log_silent(format!("DROPBOX: could not queue {url}: {error}"));
                }
            }
        }
    }
    if failures > 0 {
        log_silent(format!("DROPBOX: {failures} startup job(s) failed to queue"));
    }

    client::setting_set(DbSettingsObj {
        name: STARTUP_SETTING.into(),
        description: Some("Whether the dropbox plugin should scan existing tags on startup".into()),
        num: None,
        param: Some("False".into()),
    })?;

    Ok(())
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer that
/// outlives the call; `req..req + req_len` must be valid for the call.
pub unsafe extern "C" fn url_dump(req: *const u8, req_len: usize) -> shared_types::CVec<u8> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(data) = (unsafe {
            shared_types::plugin_ffi::decode::<shared_types::ScraperDataReturn>(req, req_len)
        }) else {
            return Vec::new();
        };
        url_dump_impl(&data)
    }));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&Vec::<shared_types::ScraperDataReturn>::new()),
    }
}

#[unsafe(no_mangle)]
pub fn url_dump_impl(data: &ScraperDataReturn) -> Vec<ScraperDataReturn> {
    if public_url(&data.job.param).is_some() {
        return vec![data.clone()];
    }

    let re = match Regex::new(DROPBOX_URL_REGEX) {
        Ok(re) => re,
        Err(_) => return Vec::new(),
    };
    let mut out = Vec::new();
    let mut queued = HashSet::new();
    for param in &data.job.param {
        let ScraperParam::Normal(text) = param else {
            continue;
        };
        for matched in re.find_iter(text).map(|m| m.as_str()) {
            let Some(url) = normalize_dropbox_url(matched) else {
                continue;
            };
            if classify(&url).is_none() || !queued.insert(url.clone()) || is_url_dead(&url) {
                continue;
            }
            out.push(ScraperDataReturn {
                job: queued_job(&url),
                skip_conditions: vec![],
            });
        }
    }
    out
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer that
/// outlives the call; `req..req + req_len` must be valid for the call.
pub unsafe extern "C" fn parser_call(req: *const u8, req_len: usize) -> shared_types::CVec<u8> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(input) = (unsafe {
            shared_types::plugin_ffi::decode::<shared_types::ParserCallInput>(req, req_len)
        }) else {
            return vec![shared_types::ScraperReturn::Stop(
                "undecodable parser_call request".to_string(),
            )];
        };
        parser_call_impl(&input.text, &input.source_url, &input.data)
    }));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&vec![shared_types::ScraperReturn::Stop(
            "plugin panicked".to_string(),
        )]),
    }
}

#[unsafe(no_mangle)]
pub fn parser_call_impl(
    _text: &str,
    source_url: &str,
    data: &ScraperDataReturn,
) -> Vec<ScraperReturn> {
    let Some(url) = public_url(&data.job.param) else {
        return vec![ScraperReturn::Nothing];
    };
    let Some(kind) = classify(&url) else {
        return vec![ScraperReturn::Nothing];
    };

    if is_url_dead(&url) {
        return vec![ScraperReturn::Nothing];
    }

    match kind {
        Kind::File => single_file(&url),
        Kind::Folder => folder(&url, source_url),
    }
}

// ---------------------------------------------------------------------------
// Single files
// ---------------------------------------------------------------------------

fn single_file(share_url: &str) -> Vec<ScraperReturn> {
    let download_url = with_dl(share_url);
    let handle_tag = tag(NS_HANDLE, download_url.clone());
    let snapshot = now_millis().to_string();
    let snapshot_tag = tag(NS_SNAPSHOT, snapshot.clone());

    let relates = |value: Tag| PluginTag {
        tag: value,
        relates_to: Some(RelationContext {
            tag: handle_tag.clone(),
            limit_to: Some(snapshot_tag.clone()),
            ..Default::default()
        }),
        ..Default::default()
    };

    let file = FileObject {
        source: Some(FileSource::Url(download_url)),
        hash: vec![],
        tag_list: vec![FileTagAction {
            operation: TagOperation::Add,
            tags: vec![
                PluginTag {
                    tag: handle_tag.clone(),
                    relates_to: Some(RelationContext {
                        tag: snapshot_tag.clone(),
                        limit_to: Some(snapshot_tag.clone()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                relates(tag(NS_SOURCE_URL, share_url)),
                relates(tag(NS_SNAPSHOT, snapshot)),
            ],
        }],
        skip_if: vec![SkipIf::FileTagRelationship(handle_tag)],
    };

    vec![ScraperReturn::Data(ScraperObject {
        files: HashSet::from([file]),
        ..Default::default()
    })]
}

// ---------------------------------------------------------------------------
// Folders (headless Chrome listing + per-file downloads)
// ---------------------------------------------------------------------------

fn folder(share_url: &str, source_url: &str) -> Vec<ScraperReturn> {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            return vec![ScraperReturn::Stop(format!(
                "DROPBOX: runtime build failed: {error}"
            ))];
        }
    };

    let result = runtime.block_on(browser_folder_urls(share_url));

    match result {
        Ok(urls) => {
            let files = build_folder_files(&urls, share_url, source_url);
            if files.is_empty() {
                return vec![ScraperReturn::Nothing];
            }
            vec![ScraperReturn::Data(ScraperObject {
                files: files.into_iter().collect(),
                ..Default::default()
            })]
        }
        Err(error) => {
            let message = error.to_string();
            let lower = message.to_ascii_lowercase();
            if lower.contains("login required") {
                log_silent(format!(
                    "DROPBOX: {share_url} requires Dropbox sign-in; the folder can't be listed headlessly"
                ));
                return vec![ScraperReturn::Stop(
                    "DROPBOX: this folder requires Dropbox sign-in (identity check); make the share link public to list it".into(),
                )];
            }
            if lower.contains("no access") || lower.contains("404") || lower.contains("not found") {
                let _ = client::dead_url_add(share_url.to_string());
                return vec![ScraperReturn::Nothing];
            }
            if lower.contains("timeout")
                || lower.contains("timed out")
                || lower.contains("oneshot")
                || lower.contains("cancel")
            {
                return vec![ScraperReturn::RetryLater(1800)];
            }
            log_silent(format!("DROPBOX: folder listing failed for {share_url}: {message}"));
            vec![ScraperReturn::Stop(format!(
                "DROPBOX: STOPPING due to error {message}"
            ))]
        }
    }
}

/// Launches headless Chrome, opens the share page and returns the `dl=1`
/// download url for every file in the rendered grid.
async fn browser_folder_urls(share_url: &str) -> Result<Vec<String>, Box<dyn Error>> {
    let profile_dir = unique_temp_dir()?;
    std::fs::create_dir_all(&profile_dir)?;
    let download_dir = unique_temp_dir()?;
    std::fs::create_dir_all(&download_dir)?;

    let mut builder = BrowserConfig::builder()
        .window_size(1600, 1200)
        .no_sandbox()
        .arg("--disable-dev-shm-usage")
        .arg("--disable-gpu")
        .user_data_dir(&profile_dir)
        .arg(format!("--user-agent={USER_AGENT}"));
    if let Ok(path) = std::env::var("INTSCRAPE_CHROME") {
        if !path.is_empty() {
            builder = builder.chrome_executable(path);
        }
    }
    let config = builder.build().map_err(|e| format!("chrome config: {e}"))?;

    let (mut browser, mut handler) = Browser::launch(config).await?;
    let handler_task = tokio::spawn(async move { while handler.next().await.is_some() {} });

    let result = collect_folder_urls(&browser, share_url, &download_dir).await;
    let _ = browser.close().await;
    let _ = handler_task.await;
    let _ = std::fs::remove_dir_all(&profile_dir);
    let _ = std::fs::remove_dir_all(&download_dir);

    result
}

async fn collect_folder_urls(
    browser: &Browser,
    share_url: &str,
    download_dir: &PathBuf,
) -> Result<Vec<String>, Box<dyn Error>> {
    let page = browser.new_page(share_url).await?;
    page.wait_for_navigation().await?;

    // Route any stray downloads into the temp dir so they never touch the host.
    page.execute(SetDownloadBehaviorParams {
        behavior: SetDownloadBehaviorBehavior::Allow,
        download_path: Some(download_dir.to_string_lossy().to_string()),
        events_enabled: Some(true),
        browser_context_id: None,
    })
    .await?;

    wait_for_grid(&page, GRID_TIMEOUT_SECS).await?;

    // Accept the cookie banner if it is up.
    let _ = page
        .evaluate(
            r#"(() => {
                const b = document.querySelector('[data-testid="accept_all_cookies_button"]');
                if (b) { b.click(); return true; }
                return false;
            })()"#,
        )
        .await;

    // Scroll to trigger Dropbox's lazy-loaded rows, then collect the links.
    for _ in 0..SCROLL_PASSES {
        let _ = page
            .evaluate("window.scrollTo(0, document.body.scrollHeight)")
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(800)).await;
    }

    let joined = page
        .evaluate(
            r#"[...new Set([...document.querySelectorAll('[data-testid="grid-link"]')].map(e => e.href))].join("\n")"#,
        )
        .await
        .ok()
        .and_then(|v| v.into_value::<String>().ok())
        .unwrap_or_default();

    let mut urls = Vec::new();
    let mut seen = HashSet::new();
    for line in joined.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(normalized) = normalize_dropbox_url(line) {
            if seen.insert(normalized.clone()) {
                urls.push(with_dl(&normalized));
            }
        }
    }

    if urls.is_empty() {
        let diag = page
            .evaluate(
                r#"(() => {
                    const grid = document.querySelector('[data-testid="sl-grid-body"]');
                    const hrefs = [...document.querySelectorAll('a[href]')].map(a => a.getAttribute('href')).slice(0, 25);
                    const testids = [...new Set([...document.querySelectorAll('[data-testid]')].map(e => e.getAttribute('data-testid')))].slice(0, 60);
                    const cards = [...document.querySelectorAll('[data-testid="grid-link"]')].map(e => e.getAttribute('href')).slice(0, 10);
                    return JSON.stringify({gridHtml: grid ? grid.outerHTML.slice(0, 1500) : null, hrefs, testids, cards});
                })()"#,
            )
            .await
            .ok()
            .and_then(|v| v.into_value::<String>().ok());
        eprintln!("DROPBOX diagnostics = {diag:?}");
        return Err("no file links found in the rendered folder grid".into());
    }
    Ok(urls)
}

async fn wait_for_grid(page: &chromiumoxide::Page, timeout_secs: u64) -> Result<(), Box<dyn Error>> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(timeout_secs);
    loop {
        let state = page
            .evaluate(
                r#"(() => {
                    const grid = !!document.querySelector('[data-testid="sl-grid-body"]');
                    const files = document.querySelectorAll('a[href*="/scl/fi/"]').length;
                    const title = document.title;
                    const text = (document.body ? document.body.innerText : '').slice(0, 300);
                    return JSON.stringify({grid, files, title, text});
                })()"#,
            )
            .await
            .ok()
            .and_then(|v| v.into_value::<String>().ok());
        if let Some(state) = &state {
            let lower = state.to_ascii_lowercase();
            if lower.contains("don't have access")
                || lower.contains("no access")
                || lower.contains("you don't have access")
            {
                return Err("no access: the share link is expired or not public".into());
            }
            // Dropbox is asking viewers to sign in / confirm identity. A headless
            // profile can't, so the grid will never render; report it clearly.
            if lower.contains("log in to dropbox")
                || lower.contains("confirm your identity")
                || lower.contains("sign up for free")
                || lower.contains("create your account")
                || lower.contains("keep this file secure")
                || lower.contains("keep this folder secure")
            {
                return Err("login required: dropbox is asking viewers to sign in".into());
            }
            // Dropbox error pages (400/404, "Something went wrong") mean the link
            // is bad/expired, not a slow grid; fail fast and mark it dead.
            if lower.contains("something went wrong")
                || lower.contains("error (400")
                || lower.contains("error (404")
                || lower.contains("dropbox - 400")
                || lower.contains("dropbox - 404")
                || lower.contains("page not found")
            {
                return Err("no access: dropbox returned an error page".into());
            }
            if state.contains("\"grid\":true") || !state.contains("\"files\":0") {
                return Ok(());
            }
        }
        if tokio::time::Instant::now() >= deadline {
            eprintln!("DROPBOX grid wait timeout; page state = {state:?}");
            return Err("timed out waiting for the Dropbox file grid".into());
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

/// Decodes `%XX` escapes so metadata names read like `Asuna 2 - … + CV Added.mp4`
/// instead of `Asuna%202%20…%2B%20…mp4`. Raw `+` is left alone (path context).
fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push((hi * 16 + lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Builds one `FileObject` per file url with MEGA-style metadata.
fn build_folder_files(urls: &[String], share_url: &str, source_url: &str) -> Vec<FileObject> {
    let snapshot = now_millis().to_string();
    let snapshot_tag = tag(NS_SNAPSHOT, snapshot.clone());
    let source_tag_value = if source_url.is_empty() {
        share_url
    } else {
        source_url
    };

    let mut files = Vec::new();
    let mut seen = HashSet::new();

    for url in urls {
        if !seen.insert(url.clone()) {
            continue;
        }
        let path = url.split(['?', '#']).next().unwrap_or(url);
        let name = percent_decode(path.rsplit('/').next().unwrap_or(url));
        let handle_tag = tag(NS_HANDLE, url.clone());

        let relates = |value: Tag| PluginTag {
            tag: value,
            relates_to: Some(RelationContext {
                tag: handle_tag.clone(),
                limit_to: Some(snapshot_tag.clone()),
                ..Default::default()
            }),
            ..Default::default()
        };

        let tags = vec![
            PluginTag {
                tag: handle_tag.clone(),
                relates_to: Some(RelationContext {
                    tag: snapshot_tag.clone(),
                    limit_to: Some(snapshot_tag.clone()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            relates(tag(NS_SOURCE_URL, source_tag_value)),
            relates(tag(NS_NAME, name.clone())),
            relates(tag(NS_PATH, name)),
            relates(tag(NS_SNAPSHOT, snapshot.clone())),
        ];

        files.push(FileObject {
            source: Some(FileSource::Url(url.clone())),
            hash: vec![],
            tag_list: vec![FileTagAction {
                operation: TagOperation::Add,
                tags,
            }],
            skip_if: vec![SkipIf::FileTagRelationship(handle_tag)],
        });
    }

    files
}

fn unique_temp_dir() -> Result<PathBuf, Box<dyn Error>> {
    let pid = std::process::id();
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    Ok(std::env::temp_dir().join(format!("intscrape-dropbox-{pid}-{stamp}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_share_shapes() {
        assert_eq!(
            classify("https://www.dropbox.com/scl/fi/abc123/file.jpg?rlkey=x&dl=0"),
            Some(Kind::File)
        );
        assert_eq!(
            classify("https://www.dropbox.com/scl/fo/abc123/sub?rlkey=x&dl=0"),
            Some(Kind::Folder)
        );
        assert_eq!(
            classify("https://dropbox.com/s/abcd1234/pic.png?dl=0"),
            Some(Kind::File)
        );
        assert_eq!(
            classify("https://www.dropbox.com/sh/abcd1234/tok?dl=0"),
            Some(Kind::Folder)
        );
        assert_eq!(classify("https://example.com/scl/fi/x"), None);
        // Per-file links live under /scl/fo/ too but have 3 segments -> File.
        assert_eq!(
            classify("https://www.dropbox.com/scl/fo/gise0ez3ebyk0m9dnle05/ADEhkizD6tbHmLFNcqJNCdw/Marciana%20Ver.2%20EN.mp4?rlkey=e39c9e69cqcl1w9ry06e224zs&dl=1"),
            Some(Kind::File)
        );
        // The bare folder share (2 segments) stays a Folder.
        assert_eq!(
            classify("https://www.dropbox.com/scl/fo/gise0ez3ebyk0m9dnle05/AGtvgsR19NOBcV_tr0nj6C?rlkey=e39c9e69cqcl1w9ry06e224zs&dl=0"),
            Some(Kind::Folder)
        );
    }

    #[test]
    fn normalizes_and_trims() {
        assert_eq!(
            normalize_dropbox_url("look https://www.dropbox.com/scl/fi/abc/f.jpg?rlkey=k&dl=0)."),
            Some("https://www.dropbox.com/scl/fi/abc/f.jpg?rlkey=k&dl=0".to_string())
        );
        assert_eq!(normalize_dropbox_url("no link here"), None);
        assert_eq!(
            normalize_dropbox_url("https://www.dropbox.com/scl/fo/lrce6nory4d08sjvt3fji/AFbi4gn_sCvso_u1Vj1Xrcg?rlkey=7kr4e0lulcgc3shtubvtc3v0m&amp;st=5byulzep&amp;dl=0"),
            Some("https://www.dropbox.com/scl/fo/lrce6nory4d08sjvt3fji/AFbi4gn_sCvso_u1Vj1Xrcg?rlkey=7kr4e0lulcgc3shtubvtc3v0m&st=5byulzep&dl=0".to_string())
        );
        assert_eq!(
            normalize_dropbox_url("https://www.dropbox.com/scl/fo/lrce6nory4d08sjvt3fji/AFbi4gn_sCvso_u1Vj1Xrcg?rlkey=7kr4e0lulcgc3shtubvtc3v0m"),
            Some("https://www.dropbox.com/scl/fo/lrce6nory4d08sjvt3fji/AFbi4gn_sCvso_u1Vj1Xrcg?rlkey=7kr4e0lulcgc3shtubvtc3v0m".to_string())
        );
    }

    #[test]
    fn forces_dl_one() {
        assert_eq!(
            with_dl("https://www.dropbox.com/scl/fo/abc?rlkey=k&dl=0"),
            "https://www.dropbox.com/scl/fo/abc?rlkey=k&dl=1"
        );
        assert_eq!(
            with_dl("https://www.dropbox.com/scl/fi/abc/f.jpg"),
            "https://www.dropbox.com/scl/fi/abc/f.jpg?dl=1"
        );
    }

    #[test]
    fn percent_decodes_names() {
        assert_eq!(
            percent_decode("Asuna%202%20-%20Audio%20Fully%20Redone%20%2B%20CV%20Added.mp4"),
            "Asuna 2 - Audio Fully Redone + CV Added.mp4"
        );
    }

    #[test]
    fn builds_files_with_metadata() {
        let urls = vec![
            "https://www.dropbox.com/scl/fi/abc/pic.jpg?rlkey=k&dl=1".to_string(),
            "https://www.dropbox.com/scl/fi/def/clip.mp4?rlkey=k&dl=1".to_string(),
        ];
        let files = build_folder_files(&urls, "https://www.dropbox.com/scl/fo/x?rlkey=k", "");
        assert_eq!(files.len(), 2);
        let names: HashSet<String> = files
            .iter()
            .map(|f| {
                f.tag_list[0]
                    .tags
                    .iter()
                    .find(|t| t.tag.namespace.name == NS_NAME)
                    .map(|t| t.tag.name.clone())
                    .unwrap()
            })
            .collect();
        assert!(names.contains("pic.jpg"));
        assert!(names.contains("clip.mp4"));
    }

    #[test]
    #[ignore]
    fn live_folder_listing() {
        let url = std::env::var("DROPBOX_TEST_URL").expect("DROPBOX_TEST_URL");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let urls = runtime
            .block_on(browser_folder_urls(&url))
            .expect("folder urls");
        eprintln!("found {} file links", urls.len());
        for u in urls.iter().take(8) {
            eprintln!("  {u}");
        }
        assert!(!urls.is_empty());
    }
}
