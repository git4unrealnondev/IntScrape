//! Metadata-rich scraper for public and password-protected MEGA links.
//!
//! MEGA handles are recorded as the durable identity of a node.  The plugin
//! checks the handle tag before starting a transfer, so already-known nodes
//! never download their contents again.  Folder revision timestamps are used
//! as `RelationContext::limit_to` values for metadata relations.
//! Slop coded by GPT5.6-Luna with himan supervision

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    error::Error,
};

use chrono::{DateTime, Utc};
use futures::{StreamExt, stream};
use mega::{Client, ErrorCode, Node, Nodes};
use regex::Regex;
use shared_types::{
    CallbackCustomDataReturning, CallbackInfoInput, CallbackReturn, DbSettingsObj, FileObject,
    FileSource, FileTagAction, GenericNamespaceObj, GlobalCallbacks, PluginJob, PluginProperties,
    PluginTag, RelationContext, ScraperDataReturn, ScraperParam, ScraperReturn, SearchType, SkipIf,
    Tag, TagOperation, Url,
};

const SITE: &str = "meganz";
const NS_HANDLE: &str = "MEGA_handle";
const NS_NAME: &str = "MEGA_name";
const NS_SIZE: &str = "MEGA_size";
const NS_CREATED: &str = "MEGA_created_at";
const NS_MODIFIED: &str = "MEGA_modified_at";
const NS_PATH: &str = "MEGA_path";
const NS_PARENT: &str = "MEGA_parent_handle";
const NS_SOURCE_URL: &str = "MEGA_source_url";
const NS_SNAPSHOT: &str = "MEGA_system_timestamp";
const STARTUP_SETTING: &str = "PLUGIN_MegaNZ_ShouldCheckTags";
const MEGA_URL_REGEX: &str = r#"(?i)\bhttps?://(?:www\.)?(?:mega\.nz|mega\.co\.nz)/(?:file|folder)/[A-Za-z0-9_-]{8}#[A-Za-z0-9_-]{43}(?:/[^\s?#<>\"']*)?|\bhttps?://(?:www\.)?(?:mega\.nz|mega\.co\.nz)/#P![A-Za-z0-9_-]{20,}"#;
const DOWNLOAD_CONCURRENCY: usize = 2;
const MEGA_NAMESPACES: &[&str] = &[
    NS_HANDLE,
    NS_NAME,
    NS_SIZE,
    NS_CREATED,
    NS_MODIFIED,
    NS_PATH,
    NS_PARENT,
    NS_SOURCE_URL,
    NS_SNAPSHOT,
];

fn namespace(name: &str) -> GenericNamespaceObj {
    GenericNamespaceObj {
        name: name.into(),
        description: Some("MEGA node metadata".into()),
    }
}

fn tag(namespace_name: &str, value: impl Into<String>) -> Tag {
    Tag {
        namespace: namespace(namespace_name),
        name: value.into(),
    }
}

/// Returns the timestamp as a millisecond unix timestamp
fn timestamp(value: Option<DateTime<Utc>>) -> Option<String> {
    value.map(|date| date.timestamp_millis().to_string())
}

/// determine which datetime is newer
fn newest(first: Option<DateTime<Utc>>, second: Option<DateTime<Utc>>) -> Option<DateTime<Utc>> {
    match (first, second) {
        (Some(first), Some(second)) => Some(first.max(second)),
        (Some(first), None) => Some(first),
        (None, Some(second)) => Some(second),
        (None, None) => None,
    }
}

fn latest_system_timestamp(nodes: &Nodes) -> Option<DateTime<Utc>> {
    nodes.iter().fold(None, |latest, node| {
        newest(latest, newest(node.modified_at(), node.created_at()))
    })
}

fn node_path(nodes: &Nodes, node: &Node) -> String {
    let mut names = vec![node.name().to_owned()];
    let mut parent = node.parent().map(str::to_owned);

    while let Some(handle) = parent {
        let Some(parent_node) = nodes.get_node_by_handle(&handle) else {
            break;
        };
        names.push(parent_node.name().to_owned());
        parent = parent_node.parent().map(str::to_owned);
    }

    names.reverse();
    names.join("/")
}

fn metadata_tags(
    nodes: &Nodes,
    node: &Node,
    source_url: &str,
    system_timestamp: Option<DateTime<Utc>>,
) -> (Vec<FileTagAction>, Tag) {
    let snapshot_value = timestamp(system_timestamp).unwrap_or_else(|| "unknown".to_owned());

    let snapshot_tag = tag(NS_SNAPSHOT, snapshot_value.clone());
    let handle_tag = tag(NS_HANDLE, node.handle());

    let handle_plugin_tag = PluginTag {
        tag: handle_tag.clone(),
        relates_to: Some(RelationContext {
            tag: snapshot_tag.clone(),
            limit_to: Some(snapshot_tag.clone()),
            ..Default::default()
        }),
        ..Default::default()
    };

    let metadata_tag = |value: Tag| PluginTag {
        tag: value,
        relates_to: Some(RelationContext {
            tag: handle_tag.clone(),
            limit_to: Some(snapshot_tag.clone()),
            ..Default::default()
        }),
        ..Default::default()
    };

    let mut tags = vec![
        handle_plugin_tag,
        metadata_tag(tag(NS_SOURCE_URL, source_url)),
        metadata_tag(tag(NS_NAME, node.name())),
        metadata_tag(tag(NS_SIZE, node.size().to_string())),
        metadata_tag(tag(NS_PATH, node_path(nodes, node))),
        metadata_tag(tag(NS_SNAPSHOT, snapshot_value)),
    ];

    if let Some(value) = timestamp(node.created_at()) {
        tags.push(metadata_tag(tag(NS_CREATED, value)));
    }

    if let Some(value) = timestamp(node.modified_at()) {
        tags.push(metadata_tag(tag(NS_MODIFIED, value)));
    }

    if let Some(parent) = node.parent() {
        tags.push(metadata_tag(tag(NS_PARENT, parent)));
    }

    (
        vec![FileTagAction {
            operation: TagOperation::Add,
            tags,
        }],
        handle_tag,
    )
}

fn normalize_mega_url(raw: &str) -> Option<String> {
    let re = Regex::new(MEGA_URL_REGEX).ok()?;
    let matched = re.find(raw)?.as_str();
    let (base, _) = matched.split_once('#').unwrap_or((matched, ""));
    let lower = base.to_ascii_lowercase();
    let path = if let Some(idx) = lower.find("mega.nz/") {
        &base[idx + "mega.nz/".len()..]
    } else if let Some(idx) = lower.find("mega.co.nz/") {
        &base[idx + "mega.co.nz/".len()..]
    } else {
        return None;
    };
    if !lower.contains("/file/") && !lower.contains("/folder/") {
        return None;
    }
    if let Some((_, frag)) = matched.split_once('#') {
        let key = frag.split('/').next().unwrap_or(frag);
        Some(format!("https://mega.nz/{path}#{key}"))
    } else {
        Some(format!("https://mega.nz/{path}"))
    }
}

fn public_url(params: &[ScraperParam]) -> Option<String> {
    params.iter().find_map(|param| match param {
        ScraperParam::Url(url)
            if url.url.to_ascii_lowercase().contains("mega.nz/")
                || url.url.to_ascii_lowercase().contains("mega.co.nz/") =>
        {
            normalize_mega_url(&url.url)
        }
        ScraperParam::Normal(value)
            if value.to_ascii_lowercase().contains("mega.nz/")
                || value.to_ascii_lowercase().contains("mega.co.nz/") =>
        {
            normalize_mega_url(value)
        }
        _ => None,
    })
}

fn password(params: &[ScraperParam]) -> Option<String> {
    params.iter().find_map(|param| match param {
        ScraperParam::Normal(value) if !value.contains("mega.nz/") => Some(value.clone()),
        _ => None,
    })
}

fn collect_file_nodes(nodes: &Nodes, node: &Node, output: &mut Vec<String>) {
    if node.kind().is_file() {
        output.push(node.handle().to_owned());
        //let _ = client::log_silent(format!("MEGA: Found file handle {}", node.handle()));
        return;
    }
    if !node.kind().is_folder() && !node.kind().is_root() {
        return;
    }

    for child in nodes
        .iter()
        .filter(|candidate| candidate.parent() == Some(node.handle()))
    {
        collect_file_nodes(nodes, child, output);
    }
}

#[allow(clippy::too_many_arguments)] // internal helper; args are the mega client + request context
async fn collect_files(
    client: &Client,
    nodes: &Nodes,
    handles: &[String],
    source_url: &str,
    system_timestamp: Option<DateTime<Utc>>,
    output: &mut Vec<FileObject>,
    errors: &mut Vec<String>,
    bandwidth_error: &mut bool,
) {
    for batch in handles.chunks(DOWNLOAD_CONCURRENCY) {
        let results = stream::iter(batch.iter().map(|handle| async move {
            let Some(node) = nodes.get_node_by_handle(handle) else {
                return Err(format!(
                    "MEGA handle {handle}: node was not found in the fetched node set"
                ));
            };

            let file_path = node_path(nodes, node);
            let folder_path = node
                .parent()
                .and_then(|parent| nodes.get_node_by_handle(parent))
                .map(|parent| node_path(nodes, parent))
                .unwrap_or_else(|| "<root>".to_owned());

            let (tag_list, handle_tag) = metadata_tags(nodes, node, source_url, system_timestamp);

            // Existing files are not downloaded again. Their metadata is still
            // updated using the current snapshot relation graph.
            match client::get_tag_file_async(handle_tag.clone()).await {
                Ok(Some(existing_file)) => {
                    match existing_file.id {
                        Some(file_id) => {
                            if let Err(error) =
                                client::put_tags_to_file_async(file_id, tag_list).await
                            {
                                return Err(format!(
                                    "MEGA handle {handle}, path '{file_path}', \
                                 folder '{folder_path}': failed to update \
                                 metadata: {error}"
                                ));
                            }

                            let _ = client::log_silent_async(format!(
                                "MEGA: skipping handle {handle} because it exists \
                             in the database; updated metadata for path \
                             '{file_path}' in folder '{folder_path}'"
                            ))
                            .await;
                        }

                        None => {
                            return Err(format!(
                                "MEGA handle {handle}, path '{file_path}', \
                             folder '{folder_path}': existing database record \
                             has no file ID"
                            ));
                        }
                    }

                    return Ok(None);
                }

                Ok(None) => {}

                Err(error) => {
                    return Err(format!(
                        "MEGA handle {handle}, path '{file_path}', \
                     folder '{folder_path}': database lookup failed: {error}"
                    ));
                }
            }

            let _ = client::log_silent_async(format!(
                "MEGA: attempting download of handle {handle} with file path \
                 '{file_path}'"
            ))
            .await;

            let mut bytes = Vec::new();

            match client.download_node(node, &mut bytes).await {
                Ok(()) => {
                    let downloaded_size = bytes.len();

                    let _ = client::log_silent_async(format!(
                        "MEGA: downloaded handle {handle} with size \
                     {downloaded_size}"
                    ))
                    .await;

                    Ok(Some(FileObject {
                        source: Some(FileSource::Bytes(bytes)),
                        tag_list,
                        skip_if: vec![SkipIf::FileTagRelationship(handle_tag)],
                        ..Default::default()
                    }))
                }

                Err(error) => Err(format!(
                    "MEGA handle {handle}, path '{file_path}', \
                     folder '{folder_path}': download failed: {error}"
                )),
            }
        }))
        .buffer_unordered(DOWNLOAD_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;

        for result in results {
            match result {
                Ok(Some(file)) => output.push(file),
                Ok(None) => {}
                Err(error) => {
                    if is_bandwidth_error_message(&error) {
                        *bandwidth_error = true;
                    }
                    let _ = client::log_silent_async(format!("MEGA: {error}")).await;
                    errors.push(error);
                }
            }
        }

        if *bandwidth_error {
            break;
        }
    }
}

fn add_source_job(url: &str) -> Result<(), Box<dyn Error>> {
    client::jobs_add_single(PluginJob {
        time: 0,
        reptime: 0,
        priority: 10,
        recreation: None,
        site: SITE.into(),
        param: vec![ScraperParam::Url(Url {
            url: url.into(),
            local_modifiers: Vec::new(),
        })],
        user_data: BTreeMap::new(),
    })?;

    Ok(())
}

fn handle_on_start() -> Result<(), Box<dyn Error>> {
    if client::setting_get(STARTUP_SETTING.into())?.is_some() {
        return Ok(());
    }

    let url_regex = Regex::new(MEGA_URL_REGEX)?;
    let tags = client::get_tag_id_bulk(client::get_tag_ids_all()?)?;
    for (tag_id, tag) in tags
        .iter()
        .filter(|(_, tag)| !MEGA_NAMESPACES.contains(&tag.namespace.name.as_str()))
    {
        for matched in url_regex.find_iter(&tag.name) {
            dbg!(&matched.as_str(), &tag.name, &tag, &tag_id);
            let callback_return = on_regex_impl(matched.as_str(), &tag.name, tag, *tag_id);
            let tag_actions = callback_return.tags.into_iter().collect::<Vec<_>>();
            if !tag_actions.is_empty() && !client::tag_actions_add(tag_actions)? {
                return Err("failed to persist MEGA source tag relationship".into());
            }
            for job in callback_return.jobs {
                client::jobs_add_single(job.job)?;
            }
        }
    }

    client::setting_set(DbSettingsObj {
        name: STARTUP_SETTING.into(),
        description: Some("Whether the MEGA plugin should scan existing tags on startup".into()),
        num: None,
        param: Some("False".into()),
    })?;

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
    if let Err(error) = handle_on_start() {
        let _ = client::log_silent(format!("MEGA: startup tag scan failed: {error}"));
    }
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer
/// that outlives the call (see `shared_types::plugin_ffi::decode`);
/// `req..req + req_len` must be valid for the call. The wrapper
/// null-checks, decodes inside `catch_unwind`, and returns an empty
/// result on failure instead of panicking.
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
    if tag_source.namespace.name.starts_with("MEGA_") {
        return CallbackReturn::default();
    }

    // Never create a MEGA source tag from the full source tag. The callback
    // input must be the URL fragment matched by MEGA_URL_REGEX.
    let Some(normalized_url) = normalize_mega_url(matched) else {
        return CallbackReturn::default();
    };
    let matched = normalized_url.as_str();

    if let Err(error) = add_source_job(matched) {
        let _ = client::log_silent(format!("MEGA: failed to queue tag source job: {error}"));
    }

    let source_url_tag = PluginTag {
        tag: tag(NS_SOURCE_URL, matched),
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
        name: SITE.into(),
        properties: vec![
            PluginProperties::Sites(vec![SITE.into(), "mega.nz".into(), "mega".into()]),
            PluginProperties::Ratelimit(1, std::time::Duration::from_secs(1)),
            PluginProperties::ThreadNum(5),
            PluginProperties::JobNum(1),
            PluginProperties::NoTextDownload,
        ],
        callbacks: vec![
            GlobalCallbacks::Start(shared_types::StartupThreadType::Spawn),
            GlobalCallbacks::Tag((
                SearchType::Regex(MEGA_URL_REGEX.into()),
                vec![],
                MEGA_NAMESPACES.iter().map(|name| (*name).into()).collect(),
            )),
        ],
    }]
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer
/// that outlives the call (see `shared_types::plugin_ffi::decode`);
/// `req..req + req_len` must be valid for the call. The wrapper
/// null-checks, decodes inside `catch_unwind`, and returns an empty
/// result on failure instead of panicking.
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
    if let Some(url) = public_url(&data.job.param) {
        if let Ok(dead) = client::dead_url_get(vec![url.clone()])
            && dead.get(&url).is_some_and(|x| *x)
        {
            return Vec::new();
        }
        vec![data.clone()]
    } else {
        Vec::new()
    }
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer
/// that outlives the call (see `shared_types::plugin_ffi::decode`);
/// `req..req + req_len` must be valid for the call. The wrapper
/// null-checks, decodes inside `catch_unwind`, and returns an empty
/// result on failure instead of panicking.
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
#[allow(clippy::type_complexity)]
pub fn parser_call_impl(
    _text: &str,
    source_url: &str,
    data: &ScraperDataReturn,
) -> Vec<ScraperReturn> {
    let Some(url) = public_url(&data.job.param) else {
        return vec![ScraperReturn::Nothing];
    };

    // Asked for outside the runtime below on purpose: the IPC client drives its
    // own blocking call into the host, and nesting that inside the `block_on`
    // here would mean a runtime inside a runtime. Having no proxy is the normal
    // case, not an error.
    let route = working_proxy();

    let result =
        (|| -> Result<(Vec<FileObject>, Vec<String>, bool), Box<dyn std::error::Error>> {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;

            runtime.block_on(async {
                let mut builder = reqwest::Client::builder().use_rustls_tls().user_agent(
                    "Mozilla/5.0 (X11; Linux x86_64; rv:153.0) Gecko/20100101 Firefox/153.0",
                );
                if let Some(route) = &route {
                    builder = builder.proxy(route.proxy.clone());
                }
                let http = builder.build()?;

                let mega = Client::builder().build(http)?;

                let nodes = if let Some(password) = password(&data.job.param) {
                    mega.fetch_protected_nodes(&url, &password).await?
                } else {
                    mega.fetch_public_nodes(&url).await?
                };

                let mut handles = Vec::new();

                for root in nodes.roots() {
                    collect_file_nodes(&nodes, root, &mut handles);
                }

                let system_timestamp = latest_system_timestamp(&nodes);
                let mut files = Vec::new();
                let mut errors = Vec::new();
                let mut bandwidth_error = false;

                collect_files(
                    &mega,
                    &nodes,
                    &handles,
                    source_url,
                    system_timestamp,
                    &mut files,
                    &mut errors,
                    &mut bandwidth_error,
                )
                .await;

                Ok((files, errors, bandwidth_error))
            })
        })();

    // Feed the result back so the proxy ranking reflects what MEGA actually
    // did, rather than what a bare reachability check would have said.
    if let Some(route) = &route {
        let success = match &result {
            Ok(_) => true,
            Err(error) => !is_transport_error(error.as_ref()),
        };
        report_proxy(route, success);
    }

    match result {
        Err(error) => {
            if is_bandwidth_error(error.as_ref()) {
                return vec![ScraperReturn::RetryLater(3600)];
            }
            // If we're blocked IE bad folder then dont try it
            if let Some(pub_url) = public_url(&data.job.param)
                && is_mega_blocked(error.as_ref())
            {
                let _ = client::dead_url_add(pub_url.to_string());
            }
            if let Some(mega::Error::InvalidPublicUrlFormat) = error.downcast_ref::<mega::Error>() {
                vec![ScraperReturn::Nothing]
            } else {
                vec![ScraperReturn::Stop(format!(
                    "MEGA: STOPPING due to error {:?}",
                    error
                ))]
            }
        }

        Ok((files, errors, bandwidth_error)) => {
            let mut output = Vec::new();

            if !files.is_empty() {
                output.push(ScraperReturn::Data(shared_types::ScraperObject {
                    files: files.into_iter().collect::<HashSet<_>>(),
                    ..Default::default()
                }));
            }

            if bandwidth_error {
                let backoff = 3600;
                let _ = client::log_silent(format!(
                    "MEGA: bandwidth limit reached while processing {source_url}; retrying job in seconds: {backoff}."
                ));
                output.push(ScraperReturn::RetryLater(backoff));
            } else if !errors.is_empty() {
                let backoff = 3600;
                let _ = client::log_silent(format!(
                    "MEGA: Got error(s) {:?} while processing {source_url} will retry this job in seconds: {backoff}.",
                    errors
                ));
                output.push(ScraperReturn::RetryLater(backoff));
            }

            if output.is_empty() {
                output.push(ScraperReturn::Nothing);
            }

            output
        }
    }
}

fn is_mega_blocked(error: &(dyn Error + 'static)) -> bool {
    error
        .downcast_ref::<mega::Error>()
        .is_some_and(|mega_error| {
            matches!(
                mega_error,
                mega::Error::MegaError {
                    code: ErrorCode::EBLOCKED,
                    ..
                }
            )
        })
        || error
            .downcast_ref::<mega::Error>()
            .is_some_and(|mega_error| {
                matches!(
                    mega_error,
                    mega::Error::MegaError {
                        code: ErrorCode::ENOENT,
                        ..
                    }
                )
            })
}

fn is_bandwidth_error(error: &(dyn Error + 'static)) -> bool {
    matches!(
        error.downcast_ref::<mega::Error>(),
        Some(mega::Error::MegaError {
            code: ErrorCode::EOVERQUOTA,
        })
    ) || is_bandwidth_error_message(&error.to_string())
}

fn is_bandwidth_error_message(error: &str) -> bool {
    let error = error.to_ascii_lowercase();
    error.contains("over quota")
        || error.contains("509 bandwidth limit exceeded")
        || error.contains("bandwidth limit exceeded")
}

// ---------------------------------------------------------------------------
// proxy routing
//
// MEGA sits behind Cloudflare and rate-limits aggressively, so routing these
// scrapes through a proxy the user already has on file is worth doing. The
// `proxy` plugin owns the list and the ranking; this side only asks it for a
// route, uses it, and reports what happened.
// ---------------------------------------------------------------------------

/// A proxy route handed over by the `proxy` plugin.
struct ProxyRoute {
    /// The URL to send the report back under. The plugin matches on this, so it
    /// has to be the value it gave us rather than a re-encoding.
    url: String,
    /// Ready-to-use reqwest proxy.
    proxy: reqwest::Proxy,
}

/// Calls a callback on the `proxy` plugin.
///
/// Returns `None` when the IPC round trip fails. The host answers an
/// unregistered or unknown callback with an empty map rather than an error, so
/// an empty map is a valid answer meaning "no route", not a failure.
fn proxy_plugin_call(
    func: &str,
    args: Vec<(&str, CallbackCustomDataReturning)>,
) -> Option<HashMap<String, CallbackCustomDataReturning>> {
    let info = CallbackInfoInput {
        vers: 0,
        data_name: args.iter().map(|(name, _)| (*name).to_string()).collect(),
        data: args.into_iter().map(|(_, value)| value).collect(),
    };
    client::external_plugin_call(func.to_string(), info).ok()
}

/// Asks the `proxy` plugin for a proxy that should be working right now.
///
/// `None` means "connect directly": either the plugin has nothing to offer, the
/// plugin is not loaded, the entry it handed over is SOCKS, or its stored URL is
/// not a URL reqwest accepts.
fn working_proxy() -> Option<ProxyRoute> {
    let out = proxy_plugin_call(
        "proxy_get_proxy",
        vec![(
            "site",
            CallbackCustomDataReturning::String(SITE.to_string()),
        )],
    )?;

    let url = match out.get("proxy_url") {
        Some(CallbackCustomDataReturning::String(text)) => text.trim().to_string(),
        _ => String::new(),
    };
    if url.is_empty() {
        return None;
    }

    let kind = match out.get("proxy_type") {
        Some(CallbackCustomDataReturning::String(text)) => text.trim().to_ascii_lowercase(),
        _ => String::new(),
    };

    // `proxy_type` only matters when the stored URL has no scheme, which is the
    // usual shape for a scraped proxy list. With no scheme and no recognised
    // type, assume plain HTTP rather than dropping the route.
    let candidate = if url.contains("://") {
        url.clone()
    } else {
        let scheme = match kind.as_str() {
            "https" | "socks4" | "socks4a" | "socks5" | "socks5h" => kind,
            _ => "http".to_string(),
        };
        format!("{scheme}://{url}")
    };

    // SOCKS entries are skipped rather than attempted. This crate's reqwest is
    // built without the `socks` feature, so `Proxy::all` below would reject the
    // scheme anyway and land in the same direct connection — checking here makes
    // that an explicit decision and keeps the reason in the log. Reported back as
    // "no route", so the plugin is free to rank a non-SOCKS entry first next time.
    if is_socks(&candidate) {
        let _ = client::log_silent(format!(
            "MEGA: proxy plugin offered SOCKS proxy `{candidate}`, ignoring it \
             because this plugin has no SOCKS support; connecting directly"
        ));
        return None;
    }

    let proxy = reqwest::Proxy::all(&candidate).ok()?;
    Some(ProxyRoute { url, proxy })
}

/// Whether a proxy URL uses a SOCKS scheme.
///
/// The scheme is read off the URL rather than off `proxy_type`, because a fully
/// qualified URL carries its own scheme and the stored type is then only
/// advisory — a list can disagree with itself, and it is the URL reqwest will act
/// on that decides the question.
fn is_socks(candidate: &str) -> bool {
    let Some((scheme, _)) = candidate.split_once("://") else {
        return false;
    };
    matches!(
        scheme.trim().to_ascii_lowercase().as_str(),
        "socks4" | "socks4a" | "socks5" | "socks5h"
    )
}

/// Tells the `proxy` plugin how the request went so the ranking learns from it.
fn report_proxy(route: &ProxyRoute, success: bool) {
    let _ = proxy_plugin_call(
        "proxy_report",
        vec![
            (
                "proxy_url",
                CallbackCustomDataReturning::String(route.url.clone()),
            ),
            (
                "site",
                CallbackCustomDataReturning::String(SITE.to_string()),
            ),
            (
                "success",
                CallbackCustomDataReturning::U64(u64::from(success)),
            ),
        ],
    );
}

/// Whether a failure is the proxy's fault rather than MEGA's.
///
/// Only transport-level trouble counts against a proxy. A blocked folder, an
/// exceeded quota or a malformed link all mean the request arrived and got an
/// answer back, so the proxy did its job and reporting a failure there would
/// retire a good proxy over something MEGA decided.
fn is_transport_error(error: &(dyn Error + 'static)) -> bool {
    matches!(
        error.downcast_ref::<mega::Error>(),
        Some(mega::Error::ReqwestError { .. } | mega::Error::MaxRetriesReached)
    )
}

#[cfg(test)]
mod tests {
    use super::{is_socks, normalize_mega_url};

    #[test]
    fn test_normalize_mega_url() {
        let file_id = "AbCdEfGh";
        let file_key = "1234567890abcdefghijklmnopqrstuvwxyzABCDEFG";
        assert_eq!(file_key.len(), 43);
        assert_eq!(
            normalize_mega_url(&format!("https://mega.nz/file/{file_id}#{file_key}")),
            Some(format!("https://mega.nz/file/{file_id}#{file_key}"))
        );
        assert_eq!(
            normalize_mega_url(&format!(
                "http://www.mega.co.nz/folder/{file_id}#{file_key}/myfile.zip"
            )),
            Some(format!("https://mega.nz/folder/{file_id}#{file_key}"))
        );
        assert_eq!(
            normalize_mega_url(&format!(
                "check out https://mega.nz/file/{file_id}#{file_key}, cool!"
            )),
            Some(format!("https://mega.nz/file/{file_id}#{file_key}"))
        );
        // Partial / missing key is rejected
        assert_eq!(normalize_mega_url("https://mega.nz/file/AbCdEfGh"), None);
    }

    #[test]
    fn socks_schemes_are_skipped() {
        for scheme in ["socks4", "socks4a", "socks5", "socks5h"] {
            assert!(is_socks(&format!("{scheme}://1.2.3.4:1080")), "{scheme}");
        }
    }

    #[test]
    fn scheme_match_ignores_case_and_surrounding_space() {
        assert!(is_socks("SOCKS5://1.2.3.4:1080"));
        assert!(is_socks("socks5h://1.2.3.4:1080"));
    }

    #[test]
    fn non_socks_routes_are_kept() {
        for candidate in [
            "http://1.2.3.4:8080",
            "https://1.2.3.4:8080",
            // A host that merely looks like it carries a scheme is not one, and
            // `working_proxy` has already prefixed a default by this point.
            "1.2.3.4:8080",
        ] {
            assert!(!is_socks(candidate), "{candidate}");
        }
    }

    /// A public link's key fragment is user-pasted text, so its decoded length is
    /// not to be trusted. `fetch_public_nodes` used to feed it straight to the
    /// fixed-size AES-128 helpers, which panic on a short key rather than returning
    /// an error -- a 3-character fragment decodes to 2 bytes and aborted the scraper
    /// with `assertion left == right failed / left: 2, right: 16` inside
    /// `generic-array`, taking the whole blocking task with it.
    ///
    /// Every case here is rejected before the HTTP client is touched, which is what
    /// keeps this test hermetic: a regression that let one through would try to reach
    /// the network and fail loudly instead (this runtime deliberately has no timer
    /// driver). That means it exercises the real code path rather than re-deriving
    /// the check it is asserting.
    #[test]
    fn public_link_with_wrong_sized_key_is_rejected_before_any_request() {
        use mega::{Client, Error};

        /// A base64url-no-pad fragment that decodes to exactly `bytes` bytes.
        /// `"A"` is zero, so the trailing bits of the final group are always valid.
        fn fragment(bytes: usize) -> String {
            "A".repeat((4 * bytes).div_ceil(3))
        }

        // A folder key is 16 bytes and a file key is 32 bytes; anything else is not a
        // key at all. Note that a 16-byte fragment on a folder link is the *correct*
        // size and so must not appear here.
        let cases = [
            ("folder", 1, "1-byte key"),
            ("folder", 2, "2-byte key"),
            ("folder", 15, "15-byte key"),
            ("folder", 17, "17-byte key"),
            ("folder", 24, "24-byte key"),
            ("folder", 32, "file-sized key on a folder link"),
            ("file", 2, "2-byte key"),
            ("file", 16, "folder-sized key on a file link"),
            ("file", 31, "31-byte key"),
            ("file", 33, "33-byte key"),
        ];

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");

        let client = Client::builder()
            .build(reqwest::Client::new())
            .expect("client");

        for (kind, bytes, label) in cases {
            // `fetch_public_nodes` also accepts `<key>/<path>`, so cover that too.
            for suffix in ["", "/extra"] {
                let url = format!("https://mega.nz/{kind}/AbCdEf#{}{suffix}", fragment(bytes));

                let Err(err) = runtime.block_on(client.fetch_public_nodes(&url)) else {
                    panic!("{label} ({url}) should have been rejected as a malformed link");
                };

                assert!(
                    matches!(err, Error::InvalidPublicUrlFormat),
                    "{label} ({url}) should be rejected as a malformed link, got {err:?}"
                );
            }
        }
    }
}
