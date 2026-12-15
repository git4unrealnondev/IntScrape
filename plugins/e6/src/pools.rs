//! Pool provider callbacks for the webui's pool browser.
//!
//! Protocol (callback version 1), shared by every pool provider plugin:
//!
//! * `pool_sources()` — no args. Returns
//!   `{"pool_sources:<provider>": VString}` where each line is
//!   `source_id\tlabel`. One provider may own several sources.
//! * `pool_list(source)` — `source: String`. Returns
//!   `{"pools:<provider>": VString}` with lines
//!   `pool_id\tlabel\tcount` (count = member posts, downloaded or not).
//! * `pool_page(source, pool_id, offset, limit, options, kind)` —
//!   `source,pool_id,options,kind: String`, `offset,limit: U64`. `options` is
//!   `key=value;key=value`. Returns `files:<provider>` (`Vu64`, the ordered
//!   local file ids for this page), `total:<provider>` (`U64`, all
//!   resolvable files after options), and `options:<provider>` (`VString`
//!   schema lines `key\tlabel\tkind\tdefault\tchoices`, choices
//!   `|`-separated, kinds `select|bool|text|number`).
//!   `kind` selects the collection flavour: providers define their own,
//!   but the shared ones are `pool` (pool_id = pool id), `parent`
//!   (pool_id = anchor post id; the collection is its parent post) and
//!   `children` (pool_id = anchor post id; its child posts). The webui
//!   treats `kind`/`pool_id` as opaque and round-trips them.
//! * `file_collections(file_id)` — `file_id: U64`. Returns
//!   `{"collections:<provider>": VString}` with lines
//!   `kind\tsource\tid\tlabel` for every collection containing or
//!   attached to that file; the webui turns each line into a button in
//!   the file viewer. Kinds are provider-defined strings, so future
//!   shapes (comic chapters, series, …) need no protocol change: a
//!   provider offers its kinds here and serves them from `pool_page`.
//!
//! The daemon fans a call out to every plugin that registered the exact
//! callback shape and merges the returned maps, so keys are namespaced by
//! provider and a plugin only answers for sources it owns; other plugins
//! return an empty map for foreign sources. The provider sets both the
//! images and their order; the webui only pages and renders.
//!
//! e6 pools live in the DB as tag relations written by the pool parser in
//! `lib.rs`: for each pool version there is a `<Site>_Pool_Timestamp` tag
//! (`<pool_id>_<updated_ts>`), and `Parents` rows limited to it carrying
//! `<Site>_Pool_Position` tags (name = index) related to
//! `<Site>_Post_Id` tags, plus `<Site>_Pool_Name`. Pools ingested by
//! very old versions instead limit their position rows to the plain
//! `<Site>_Pool_Id` tag (no timestamp version); those are read too, with
//! a timestamp version always winning when both exist. Resolving a pool is
//! three bulk client calls: parents for the latest version tag, tag rows,
//! then files for the post tags. Only locally downloaded files are
//! returned.

use std::collections::{HashMap, HashSet};

use shared_types::{CallbackCustomDataReturning, CallbackInfoInput, Tag};

use super::{NsIdent, Site, nsobjplg};

const PROVIDER: &str = "e6";

fn empty_result() -> HashMap<String, CallbackCustomDataReturning> {
    HashMap::new()
}

fn input_string(input: &CallbackInfoInput, name: &str) -> String {
    let Some(position) = input.data_name.iter().position(|n| n == name) else {
        return String::new();
    };
    match input.data.get(position) {
        Some(CallbackCustomDataReturning::String(value)) => value.clone(),
        _ => String::new(),
    }
}

fn input_u64(input: &CallbackInfoInput, name: &str) -> u64 {
    let Some(position) = input.data_name.iter().position(|n| n == name) else {
        return 0;
    };
    match input.data.get(position) {
        Some(CallbackCustomDataReturning::U64(value)) => *value,
        _ => 0,
    }
}

/// Labels ride in tab-separated lines; keep them on one line.
fn sanitize(label: &str) -> String {
    label
        .chars()
        .map(|c| if c == '\t' || c == '\r' || c == '\n' { ' ' } else { c })
        .collect()
}

fn source_id(site: &Site) -> &'static str {
    match site {
        Site::E6 => "e621",
        Site::E926 => "e926",
        Site::E6AI => "e6ai",
        Site::Blep => "blep",
        Site::FloofGens => "floofgens",
    }
}

fn site_for_source(source: &str) -> Option<Site> {
    match source {
        "e621" => Some(Site::E6),
        "e926" => Some(Site::E926),
        "e6ai" => Some(Site::E6AI),
        "blep" => Some(Site::Blep),
        "floofgens" => Some(Site::FloofGens),
        _ => None,
    }
}

fn all_sites() -> Vec<Site> {
    vec![
        Site::E6,
        Site::E926,
        Site::E6AI,
        Site::Blep,
        Site::FloofGens,
    ]
}

struct PoolVersion {
    pool_id: String,
    updated_ts: i64,
    timestamp_tag_id: u64,
}

/// Groups `<pool_id>_<updated_ts>` timestamp tags to the latest version
/// per pool, newest first.
fn latest_versions(tags: &HashMap<u64, Tag>) -> Vec<PoolVersion> {
    let mut by_pool: HashMap<String, PoolVersion> = HashMap::new();
    for (tag_id, tag) in tags {
        let Some((pool_id, updated)) = tag.name.rsplit_once('_') else {
            continue;
        };
        let Ok(updated_ts) = updated.parse::<i64>() else {
            continue;
        };
        let candidate = PoolVersion {
            pool_id: pool_id.to_string(),
            updated_ts,
            timestamp_tag_id: *tag_id,
        };
        match by_pool.get(&candidate.pool_id) {
            Some(existing)
                if existing.updated_ts > candidate.updated_ts
                    || (existing.updated_ts == candidate.updated_ts
                        && existing.timestamp_tag_id > candidate.timestamp_tag_id) =>
            {
                continue;
            }
            _ => {
                by_pool.insert(candidate.pool_id.clone(), candidate);
            }
        }
    }
    let mut versions: Vec<PoolVersion> = by_pool.into_values().collect();
    versions.sort_by(|a, b| {
        b.updated_ts
            .cmp(&a.updated_ts)
            .then_with(|| a.pool_id.cmp(&b.pool_id))
    });
    versions
}

/// Latest pool versions for one site, or empty when the site has never
/// been ingested (no Pool_Timestamp namespace yet).
fn site_versions(site: &Site) -> Vec<PoolVersion> {
    let mut versions = Vec::new();
    let namespace = nsobjplg(&NsIdent::PoolTimestamp, site).name;
    if let Ok(Some(namespace_id)) = client::namespace_get(namespace)
        && let Ok(tag_ids) = client::get_tag_ids_namespace_id(namespace_id)
        && !tag_ids.is_empty()
        && let Ok(tags) = client::get_tag_id_bulk(tag_ids)
    {
        versions = latest_versions(&tags);
    }
    add_legacy_versions(&mut versions, site);
    versions
}

/// Appends legacy-scheme pools (position rows limited to the plain
/// Pool_Id tag, from before Pool_Timestamp versioning) that have no
/// timestamp version. Only Pool_Id tags actually used as Parents limits
/// count — Pool_Id tags merely referenced on files (recorded by post
/// parsing) are not ingested pools.
fn add_legacy_versions(versions: &mut Vec<PoolVersion>, site: &Site) {
    let namespace = nsobjplg(&NsIdent::PoolId, site).name;
    let Ok(Some(namespace_id)) = client::namespace_get(namespace) else {
        return;
    };
    let Ok(tag_ids) = client::get_tag_ids_namespace_id(namespace_id) else {
        return;
    };
    if tag_ids.is_empty() {
        return;
    }
    let Ok(present) = client::tag_parent_limit_ids(tag_ids.clone()) else {
        return;
    };
    if present.is_empty() {
        return;
    }
    let Ok(tags) = client::get_tag_id_bulk(tag_ids) else {
        return;
    };
    let existing: HashSet<&str> = versions.iter().map(|v| v.pool_id.as_str()).collect();
    versions.extend(legacy_pool_versions(&tags, &present, &existing));
    versions.sort_by(|a, b| {
        b.updated_ts
            .cmp(&a.updated_ts)
            .then_with(|| a.pool_id.cmp(&b.pool_id))
    });
}

/// Legacy-scheme versions from Pool_Id tag rows: only tags actually used
/// as Parents limits (`present`) with numeric names not already covered
/// by a timestamp version.
fn legacy_pool_versions(
    pool_id_tags: &HashMap<u64, Tag>,
    present: &HashSet<u64>,
    existing: &HashSet<&str>,
) -> Vec<PoolVersion> {
    pool_id_tags
        .iter()
        .filter(|(tag_id, tag)| {
            present.contains(tag_id)
                && tag.name.parse::<u64>().is_ok()
                && !existing.contains(tag.name.as_str())
        })
        .map(|(tag_id, tag)| PoolVersion {
            pool_id: tag.name.clone(),
            updated_ts: i64::MIN,
            timestamp_tag_id: *tag_id,
        })
        .collect()
}

#[derive(Default)]
struct PoolRows {
    name: Option<String>,
    /// (position, post tag id), ascending by position.
    entries: Vec<(u64, u64)>,
}

/// Reads one pool version's rows: the position→post entries and the name.
fn pool_rows(site: &Site, timestamp_tag_id: u64) -> PoolRows {
    let Ok(parents) = client::tag_parents_for_limit(timestamp_tag_id) else {
        return PoolRows::default();
    };
    let mut ids: HashSet<u64> = HashSet::new();
    for (tag_id, relate_tag_id, _) in &parents {
        ids.insert(*tag_id);
        ids.insert(*relate_tag_id);
    }
    let Ok(tagmap) = client::get_tag_id_bulk(ids) else {
        return PoolRows::default();
    };
    let position_ns = nsobjplg(&NsIdent::PoolPosition, site).name;
    let name_ns = nsobjplg(&NsIdent::PoolName, site).name;
    let post_ns = nsobjplg(&NsIdent::PostId, site).name;

    let mut rows = PoolRows::default();
    for (tag_id, relate_tag_id, _) in &parents {
        let (Some(tag), Some(relate)) = (tagmap.get(tag_id), tagmap.get(relate_tag_id))
        else {
            continue;
        };
        if tag.namespace.name == position_ns && relate.namespace.name == post_ns {
            if let Ok(position) = tag.name.parse::<u64>() {
                rows.entries.push((position, *relate_tag_id));
            }
        } else if tag.namespace.name == name_ns && rows.name.is_none() {
            rows.name = Some(tag.name.clone());
        }
    }
    if rows.name.is_none()
        && let Ok(relates) = client::tag_parents_for_relate(timestamp_tag_id)
    {
        // Legacy pools: Pool_Name rows relate to the Pool_Id tag with no
        // limit, so they don't show up in the for_limit pass above (for
        // legacy versions the limit tag IS the Pool_Id tag).
        let ids: HashSet<u64> = relates
            .iter()
            .flat_map(|(tag_id, relate_tag_id, _)| [*tag_id, *relate_tag_id])
            .collect();
        if let Ok(tagmap) = client::get_tag_id_bulk(ids) {
            rows.name = relates
                .iter()
                .filter_map(|(tag_id, _, _)| tagmap.get(tag_id))
                .find(|tag| tag.namespace.name == name_ns)
                .map(|tag| tag.name.clone());
        }
    }
    rows.entries.sort();
    rows
}

#[derive(Default)]
struct PoolOptions {
    reverse: bool,
    all_files: bool,
}

fn parse_options(encoded: &str) -> PoolOptions {
    let mut options = PoolOptions::default();
    for pair in encoded.split(';') {
        let Some((key, value)) = pair.split_once('=') else {
            continue;
        };
        match (key.trim(), value.trim()) {
            ("order", "reverse") => options.reverse = true,
            ("duplicates", "all") => options.all_files = true,
            _ => {}
        }
    }
    options
}

const OPTION_SCHEMA: &[&str] = &[
    "order\tOrder\tselect\tpool\tpool|reverse",
    "duplicates\tFiles per post\tselect\tfirst\tfirst|all",
];

/// Tag id of one site's post tag, if that post was ever ingested.
fn post_tag_id(site: &Site, post_id: &str) -> Option<u64> {
    let namespace = nsobjplg(&NsIdent::PostId, site).name;
    client::tags_by_exact_name(post_id.to_string())
        .ok()?
        .into_iter()
        .find(|(_, ns, _)| ns == &namespace)
        .map(|(tag_id, _, _)| tag_id)
}

/// Local files for post tags, in the given post order. `all_files` keeps
/// every file a post tag maps to (ascending); otherwise the lowest file
/// id per post wins, matching the pool resolution.
fn files_for_post_tags(ordered_post_tag_ids: &[u64], all_files: bool) -> Vec<u64> {
    if ordered_post_tag_ids.is_empty() {
        return Vec::new();
    }
    let wanted: HashSet<u64> = ordered_post_tag_ids.iter().copied().collect();
    let Ok(filemap) = client::relationship_get_fileid_many(wanted) else {
        return Vec::new();
    };
    let mut files = Vec::new();
    for post_tag_id in ordered_post_tag_ids {
        let Some(owned) = filemap.get(post_tag_id) else {
            continue;
        };
        if owned.is_empty() {
            continue;
        }
        let mut owned: Vec<u64> = owned.iter().copied().collect();
        owned.sort_unstable();
        if all_files {
            files.extend(owned);
        } else {
            files.push(owned[0]);
        }
    }
    files
}

fn apply_order(mut files: Vec<u64>, options: &PoolOptions) -> Vec<u64> {
    if options.reverse {
        files.reverse();
    }
    files
}

/// Post ids named by one relation namespace (`Parent`/`Children`) on an
/// anchor post, ascending. A post has at most one parent but many
/// children; both are stored as tags related to the anchor's post tag.
fn related_post_ids(site: &Site, anchor_post_id: &str, ident: &NsIdent) -> Vec<String> {
    let Some(anchor_tag_id) = post_tag_id(site, anchor_post_id) else {
        return Vec::new();
    };
    let Ok(parents) = client::tag_parents_for_relate(anchor_tag_id) else {
        return Vec::new();
    };
    let wanted_ns = nsobjplg(ident, site).name;
    let ids: HashSet<u64> = parents
        .iter()
        .flat_map(|(tag_id, relate_tag_id, _)| [*tag_id, *relate_tag_id])
        .collect();
    let Ok(tagmap) = client::get_tag_id_bulk(ids) else {
        return Vec::new();
    };
    let mut names: Vec<String> = parents
        .iter()
        .filter_map(|(tag_id, _, _)| tagmap.get(tag_id))
        .filter(|tag| tag.namespace.name == wanted_ns)
        .map(|tag| tag.name.clone())
        .collect();
    names.sort_by(|a, b| {
        a.parse::<u64>()
            .unwrap_or(u64::MAX)
            .cmp(&b.parse::<u64>().unwrap_or(u64::MAX))
            .then_with(|| a.cmp(b))
    });
    names.dedup();
    names
}

/// Full ordered file list for a pool after options, plus the pool's
/// display name. One bulk file lookup for the whole pool (pools are
/// bounded by their post count).
fn resolve_pool_files(
    site: &Site,
    pool_id: &str,
    options: &PoolOptions,
) -> (Option<String>, Vec<u64>) {
    let Some(version) = site_versions(site)
        .into_iter()
        .find(|version| version.pool_id == pool_id)
    else {
        return (None, Vec::new());
    };
    let rows = pool_rows(site, version.timestamp_tag_id);
    let name = rows.name.clone();
    if rows.entries.is_empty() {
        return (name, Vec::new());
    }
    let ordered: Vec<u64> = rows.entries.iter().map(|(_, tag)| *tag).collect();
    let files = apply_order(files_for_post_tags(&ordered, options.all_files), options);
    (name, files)
}

/// Resolves any collection kind this provider serves. `pool` is the site
/// pool named by `id`; `parent`/`children` are anchored on one post id.
fn resolve_collection_files(
    site: &Site,
    kind: &str,
    id: &str,
    options: &PoolOptions,
) -> (Option<String>, Vec<u64>) {
    match kind {
        "parent" => {
            let name = format!("Parent of post {id}");
            let Some(parent_id) = related_post_ids(site, id, &NsIdent::Parent)
                .into_iter()
                .next()
            else {
                return (Some(name), Vec::new());
            };
            let files = post_tag_id(site, &parent_id)
                .map(|tag_id| files_for_post_tags(&[tag_id], options.all_files))
                .unwrap_or_default();
            (Some(name), apply_order(files, options))
        }
        "children" => {
            let name = format!("Children of post {id}");
            let child_tag_ids: Vec<u64> = related_post_ids(site, id, &NsIdent::Children)
                .iter()
                .filter_map(|child_id| post_tag_id(site, child_id))
                .collect();
            let files = apply_order(
                files_for_post_tags(&child_tag_ids, options.all_files),
                options,
            );
            (Some(name), files)
        }
        _ => resolve_pool_files(site, id, options),
    }
}

/// Collections attached to one file: its site pools, its parent post
/// (when downloaded) and its child posts (when any are downloaded).
/// Attachment is via the file's `<Site>_Post_Id` tag(s); the relations
/// hang off that tag, so this is one tag lookup plus one parents query
/// per site tag on the file (usually zero or one).
fn file_collections_impl(
    input: &CallbackInfoInput,
) -> HashMap<String, CallbackCustomDataReturning> {
    let file_id = input_u64(input, "file_id");
    let Ok(tag_ids) = client::relationship_get_tagid(file_id) else {
        return empty_result();
    };
    if tag_ids.is_empty() {
        return empty_result();
    }
    let Ok(tagmap) = client::get_tag_id_bulk(tag_ids) else {
        return empty_result();
    };

    let mut lines = Vec::new();
    for site in all_sites() {
        let source = source_id(&site);
        let post_ns = nsobjplg(&NsIdent::PostId, &site).name;
        let post_tags: Vec<(u64, String)> = tagmap
            .iter()
            .filter(|(_, tag)| tag.namespace.name == post_ns)
            .map(|(tag_id, tag)| (*tag_id, tag.name.clone()))
            .collect();
        for (anchor_tag_id, post_id) in post_tags {
            let Ok(parents) = client::tag_parents_for_relate(anchor_tag_id) else {
                continue;
            };
            let mut ids: HashSet<u64> = HashSet::new();
            for (tag_id, relate_tag_id, limit_to) in &parents {
                ids.insert(*tag_id);
                ids.insert(*relate_tag_id);
                if let Some(limit_to) = limit_to {
                    ids.insert(*limit_to);
                }
            }
            let Ok(row_tags) = client::get_tag_id_bulk(ids) else {
                continue;
            };
            let parent_ns = nsobjplg(&NsIdent::Parent, &site).name;
            let children_ns = nsobjplg(&NsIdent::Children, &site).name;
            let position_ns = nsobjplg(&NsIdent::PoolPosition, &site).name;
            let timestamp_ns = nsobjplg(&NsIdent::PoolTimestamp, &site).name;
            let pool_id_ns = nsobjplg(&NsIdent::PoolId, &site).name;

            let names_in = |ns: &str| -> Vec<String> {
                parents
                    .iter()
                    .filter_map(|(tag_id, _, _)| row_tags.get(tag_id))
                    .filter(|tag| tag.namespace.name == ns)
                    .map(|tag| tag.name.clone())
                    .collect()
            };

            // Pools first (the primary browse affordance): group this
            // post's position rows by pool, latest version wins.
            let mut pools: HashMap<String, (i64, u64)> = HashMap::new();
            for (tag_id, _, limit_to) in &parents {
                let (Some(tag), Some(limit_tag_id), Some(limit_tag)) = (
                    row_tags.get(tag_id),
                    limit_to,
                    limit_to.and_then(|id| row_tags.get(&id)),
                ) else {
                    continue;
                };
                if tag.namespace.name != position_ns {
                    continue;
                }
                // Current pools limit to a Pool_Timestamp version tag;
                // older pools limit to the plain Pool_Id tag. A
                // timestamp version always wins over the legacy rows.
                let (pool_id, updated_ts) = if limit_tag.namespace.name == timestamp_ns {
                    let Some((prefix, updated)) = limit_tag.name.rsplit_once('_') else {
                        continue;
                    };
                    let Ok(ts) = updated.parse::<i64>() else {
                        continue;
                    };
                    (prefix.to_string(), ts)
                } else if limit_tag.namespace.name == pool_id_ns {
                    if limit_tag.name.parse::<u64>().is_err() {
                        continue;
                    }
                    (limit_tag.name.clone(), i64::MIN)
                } else {
                    continue;
                };
                let entry = pools.entry(pool_id).or_insert((i64::MIN, 0));
                if updated_ts > entry.0 {
                    *entry = (updated_ts, *limit_tag_id);
                }
            }
            let mut pool_lines: Vec<String> = pools
                .iter()
                .map(|(pool_id, (_, ts_tag_id))| {
                    let label = pool_rows(&site, *ts_tag_id)
                        .name
                        .unwrap_or_else(|| pool_id.clone());
                    format!(
                        "pool\t{source}\t{pool_id}\t{}",
                        sanitize(&label)
                    )
                })
                .collect();
            pool_lines.sort();
            lines.extend(pool_lines);

            // Parent: offer only when the parent post is downloaded.
            if let Some(parent_id) = names_in(&parent_ns).into_iter().next() {
                let has_file = post_tag_id(&site, &parent_id)
                    .map(|tag_id| !files_for_post_tags(&[tag_id], false).is_empty())
                    .unwrap_or(false);
                if has_file {
                    lines.push(format!("parent\t{source}\t{post_id}\tParent"));
                }
            }

            // Children: offer only when at least one child is downloaded.
            let child_ids = names_in(&children_ns);
            if !child_ids.is_empty() {
                let child_tag_ids: Vec<u64> = child_ids
                    .iter()
                    .filter_map(|child_id| post_tag_id(&site, child_id))
                    .collect();
                if !files_for_post_tags(&child_tag_ids, false).is_empty() {
                    lines.push(format!(
                        "children\t{source}\t{post_id}\tChildren ({})",
                        child_ids.len()
                    ));
                }
            }
        }
    }

    let mut map = HashMap::new();
    if !lines.is_empty() {
        map.insert(
            format!("collections:{PROVIDER}"),
            CallbackCustomDataReturning::VString(lines),
        );
    }
    map
}

fn pool_sources_impl() -> HashMap<String, CallbackCustomDataReturning> {
    let mut lines = Vec::new();
    for site in all_sites() {
        if !site_versions(&site).is_empty() {
            lines.push(format!(
                "{}\t{} pools",
                source_id(&site),
                site.to_string()
            ));
        }
    }
    let mut map = HashMap::new();
    if !lines.is_empty() {
        map.insert(
            format!("pool_sources:{PROVIDER}"),
            CallbackCustomDataReturning::VString(lines),
        );
    }
    map
}

fn pool_list_impl(input: &CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let Some(site) = site_for_source(&input_string(input, "source")) else {
        return empty_result();
    };
    let mut lines = Vec::new();
    for version in site_versions(&site) {
        let rows = pool_rows(&site, version.timestamp_tag_id);
        if rows.entries.is_empty() {
            continue;
        }
        let label = rows
            .name
            .clone()
            .unwrap_or_else(|| version.pool_id.clone());
        lines.push(format!(
            "{}\t{}\t{}",
            version.pool_id,
            sanitize(&label),
            rows.entries.len()
        ));
    }
    let mut map = HashMap::new();
    map.insert(
        format!("pools:{PROVIDER}"),
        CallbackCustomDataReturning::VString(lines),
    );
    map
}

fn pool_page_impl(input: &CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let Some(site) = site_for_source(&input_string(input, "source")) else {
        return empty_result();
    };
    let pool_id = input_string(input, "pool_id");
    let kind = input_string(input, "kind");
    let offset = input_u64(input, "offset") as usize;
    let limit = (input_u64(input, "limit") as usize).clamp(1, 5000);
    let options = parse_options(&input_string(input, "options"));

    let (pool_name, files) = resolve_collection_files(&site, &kind, &pool_id, &options);
    let total = files.len() as u64;
    let page: Vec<u64> = files.into_iter().skip(offset).take(limit).collect();

    let mut map = HashMap::new();
    map.insert(
        format!("files:{PROVIDER}"),
        CallbackCustomDataReturning::Vu64(page),
    );
    map.insert(
        format!("pool_name:{PROVIDER}"),
        CallbackCustomDataReturning::String(
            pool_name.unwrap_or_else(|| pool_id.clone()),
        ),
    );
    map.insert(
        format!("total:{PROVIDER}"),
        CallbackCustomDataReturning::U64(total),
    );
    map.insert(
        format!("options:{PROVIDER}"),
        CallbackCustomDataReturning::VString(
            OPTION_SCHEMA.iter().map(|line| line.to_string()).collect(),
        ),
    );
    map
}

/// Pool ids referenced by downloaded files but with no ingested
/// Pool_Timestamp version, ascending numeric. Referenced ids come from
/// the `<Site>_Pool_Id` tags post parsing now records on files.
fn missing_pool_ids(
    referenced: &HashSet<String>,
    ingested: &HashSet<String>,
) -> Vec<u64> {
    let mut missing: Vec<u64> = referenced
        .difference(ingested)
        .filter_map(|id| id.parse::<u64>().ok())
        .collect();
    missing.sort_unstable();
    missing.dedup();
    missing
}

/// Pool ids referenced on files for one site.
fn referenced_pool_ids(site: &Site) -> HashSet<String> {
    let namespace = nsobjplg(&NsIdent::PoolId, site).name;
    let Ok(Some(namespace_id)) = client::namespace_get(namespace) else {
        return Default::default();
    };
    let Ok(tag_ids) = client::get_tag_ids_namespace_id(namespace_id) else {
        return Default::default();
    };
    if tag_ids.is_empty() {
        return Default::default();
    }
    let Ok(tags) = client::get_tag_id_bulk(tag_ids) else {
        return Default::default();
    };
    tags.values().map(|tag| tag.name.clone()).collect()
}

/// Sites whose pools may be fetched from the web. E6AI shut down: its
/// historical DB pools stay browsable, but nothing reaches out to it.
fn pool_fetch_enabled(site: &Site) -> bool {
    !matches!(site, Site::E6AI)
}

/// On-start pool maintenance, once per process (the host invokes
/// `on_start` once per site entry sharing this library):
///
/// 1. Migrate legacy queued pool jobs: jobs queued before the DB gate
///    existed fetch `pools.json` for pools already ingested (wasted site
///    reach, ending in the parser's already-seen NOTHING stop). Those
///    are removed; genuinely missing pools are kept and noted so post
///    parses don't queue duplicates. E6AI pool jobs are always removed
///    (the site shut down; no web reachout), other sites only when
///    their `PLUGIN_<SITE>_PoolTimestamp_ShouldRun` setting is enabled.
/// 2. For enabled sites, diff referenced pool ids against ingested
///    Pool_Timestamp versions in the DB and queue a
///    `pools.json?search[id]=…` job through the job system for every
///    missing pool.
pub(crate) fn on_start_missing_pool_check() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static STARTED: AtomicBool = AtomicBool::new(false);
    if STARTED.swap(true, Ordering::SeqCst) {
        return;
    }
    let queued_jobs = client::jobs_get_all().unwrap_or_default();
    for site in all_sites() {
        let shutdown = !pool_fetch_enabled(&site);
        if !shutdown {
            let key = format!("PLUGIN_{site}_PoolTimestamp_ShouldRun");
            if !super::csv_import::setting_enabled(&key).unwrap_or(false) {
                continue;
            }
        }
        migrate_legacy_pool_jobs(&site, &queued_jobs);
        if !shutdown {
            if let Err(error) = queue_missing_pools(&site) {
                let _ = client::log_silent(format!(
                    "e6 pool timestamp check {site}: failed: {error}"
                ));
            }
        }
    }
}

/// Pool id from a queued `pools.json?search[id]=…` job URL (either the
/// raw or percent-encoded bracket spelling), if this URL is one.
fn pool_job_pool_id(url: &str) -> Option<u64> {
    let marker = ["search[id]=", "search%5Bid%5D="]
        .iter()
        .find_map(|marker| url.split_once(marker).map(|(_, rest)| rest))?;
    let digits: String = marker.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

/// Removes queued pool jobs that the DB gate would never queue today:
/// pools already ingested (timestamp or legacy scheme), and every
/// E6AI pool job regardless. Jobs still needed are kept and noted in
/// the known set so post parses don't queue duplicates alongside them.
/// Running jobs are left alone.
fn migrate_legacy_pool_jobs(site: &Site, jobs: &[shared_types::DbJobsObj]) {
    let mut removed = 0u64;
    let mut kept = 0u64;
    for job in jobs {
        if job.isrunning {
            continue;
        }
        if Site::from_job_site(&job.config.site).to_string() != site.to_string() {
            continue;
        }
        let [shared_types::ScraperParam::Url(url)] = job.config.param.as_slice() else {
            continue;
        };
        let Some(pool_id) = pool_job_pool_id(&url.url) else {
            continue;
        };
        if !pool_fetch_enabled(site) || super::pool_known_ingested(site, pool_id) {
            if client::jobs_remove(job.clone()).unwrap_or(false) {
                removed += 1;
            }
        } else {
            super::note_pool_known(site, pool_id);
            kept += 1;
        }
    }
    if removed > 0 || kept > 0 {
        let _ = client::log_silent(format!(
            "e6 legacy pool job migration {site}: removed {removed} redundant \
             pool jobs, kept {kept} needed pool jobs"
        ));
    }
}

fn queue_missing_pools(site: &Site) -> Result<(), Box<dyn std::error::Error>> {
    let missing = missing_pool_ids(
        &referenced_pool_ids(site),
        &super::db_ingested_pool_ids(site),
    );
    let mut queued = 0u64;
    for pool_id in missing {
        if super::pool_known_ingested(site, pool_id) {
            continue;
        }
        super::note_pool_known(site, pool_id);
        let url = format!(
            "https://{}/pools.json?search[id]={}",
            site.host(),
            pool_id
        );
        client::jobs_add_single(shared_types::PluginJob {
            time: 0,
            reptime: 0,
            priority: shared_types::DEFAULT_PRIORITY - 2,
            site: site.to_string(),
            param: vec![shared_types::ScraperParam::Url(
                shared_types::Url {
                    url,
                    ..Default::default()
                },
            )],
            user_data: Default::default(),
            recreation: None,
        })?;
        queued += 1;
    }
    let _ = client::log_silent(format!(
        "e6 pool timestamp check {site}: queued {queued} pool fetches"
    ));
    Ok(())
}

macro_rules! pool_callback {
    ($name:ident, $impl_fn:ident) => {
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $name(
            req: *const u8,
            req_len: usize,
        ) -> shared_types::CVec<u8> {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let Some(input) = (unsafe {
                    shared_types::plugin_ffi::decode::<CallbackInfoInput>(req, req_len)
                }) else {
                    return empty_result();
                };
                $impl_fn(&input)
            }));
            let value = result.unwrap_or_else(|_| empty_result());
            shared_types::plugin_ffi::encode(&value)
        }
    };
}

pool_callback!(pool_sources, pool_sources_entry);
pool_callback!(pool_list, pool_list_impl);
pool_callback!(pool_page, pool_page_impl);
pool_callback!(file_collections, file_collections_impl);

fn pool_sources_entry(_input: &CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    pool_sources_impl()
}

#[cfg(test)]
#[path = "tests/pools.rs"]
mod tests;
