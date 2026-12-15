//! Bulk importer for Danbooru-style CSV dumps (`posts.csv` + `tags.csv`).
//!
//! Attaches the data from a site's CSV dump to files that were already
//! downloaded: each post is matched to an existing file by its md5 and its
//! tags/metadata are added to that file. Posts whose file was never
//! downloaded do not get metadata attached here — instead a direct CDN file
//! URL is built from the post's md5 + file extension and a download job is
//! spawned for it (`INTSCRAPE_CSV_IMPORT` marker, the CSV metadata riding
//! in `user_data`). When the downloader fetches that file the live plugin
//! re-emits it with the CSV tags attached, so even posts since deleted from
//! the site get their metadata. The importer itself never downloads anything.
//!
//! Controlled from the webui Settings page through per-site settings
//! (plugin name = the site's `Display`, i.e. `E621` / `E6AI` / `Blep` /
//! `FloofGens`):
//!
//! - `PLUGIN_<SITE>_CsvImport_ShouldRun` — set `param` to `True` to run.
//!   On completion it is flipped back to `False` so it does not re-run on
//!   every boot; flip it back to `True` in Settings to run again.
//! - `PLUGIN_<SITE>_CsvImport_PostsPath` — path to `posts.csv`.
//! - `PLUGIN_<SITE>_CsvImport_TagsPath` — optional path to `tags.csv`
//!   (used to categorize tags like the live plugin does). Defaults to a
//!   `tags.csv` next to `posts.csv`; if no tags file is found every tag
//!   lands in `<SITE>_General`.
//!
//! Deleted posts (`is_deleted = t`) are included on purpose: the whole
//! point is to fill in metadata for files that were downloaded before the
//! post was deleted from the site.
//!
//! Runs from `on_start` (both plugin entries declare the Start callback,
//! so this fires twice per process; a run-once guard makes the second
//! invocation a no-op).

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use shared_types::{DbSettingsObj, FileTagAction, PluginTag, RelationContext, Tag, TagOperation};

use super::{NsIdent, Site, nsobjplg};

/// Rows processed per database round trip.
const BATCH_SIZE: usize = 1000;

static STARTED: AtomicBool = AtomicBool::new(false);

/// Entry point called from `on_start`.
pub fn run() {
    // The library exposes one Plugin entry per site (E621 / E6AI / Blep /
    // FloofGens) sharing one `on_start` symbol, so the manager invokes this
    // once per entry.
    if STARTED.swap(true, Ordering::SeqCst) {
        return;
    }
    for site in [
        Site::E6,
        Site::E926,
        Site::E6AI,
        Site::Blep,
        Site::FloofGens,
    ] {
        if let Err(error) = run_site(&site) {
            let _ = client::log_silent(format!("e6 csv import {site}: failed: {error}"));
        }
    }
}

fn setting_param(key: &str) -> Result<Option<String>, Box<dyn Error>> {
    Ok(client::setting_get(key.to_string())?
        .and_then(|setting| setting.param)
        .filter(|param| !param.trim().is_empty()))
}

/// Accepts the usual truthy spellings, so `true` typed in the webui settings
/// editor works just like `True`.
pub(crate) fn setting_enabled(key: &str) -> Result<bool, Box<dyn Error>> {
    Ok(matches!(
        setting_param(key)?.as_deref().map(str::trim),
        Some(value)
            if matches!(value.to_ascii_lowercase().as_str(), "true" | "1" | "yes")
    ))
}

fn run_site(site: &Site) -> Result<(), Box<dyn Error>> {
    let should_run_key = format!("PLUGIN_{site}_CsvImport_ShouldRun");
    if !setting_enabled(&should_run_key)? {
        return Ok(());
    }

    let Some(posts_path) = setting_param(&format!("PLUGIN_{site}_CsvImport_PostsPath"))? else {
        let _ = client::log_silent(format!(
            "e6 csv import {site}: PLUGIN_{site}_CsvImport_ShouldRun is enabled \
             but PLUGIN_{site}_CsvImport_PostsPath is not set; nothing to do."
        ));
        return Ok(());
    };

    let tags_path = setting_param(&format!("PLUGIN_{site}_CsvImport_TagsPath"))?
        .map(PathBuf::from)
        .or_else(|| {
            Path::new(&posts_path)
                .parent()
                .map(|parent| parent.join("tags.csv"))
                .filter(|candidate| candidate.exists())
        });
    let _ = client::log_silent(format!(
        "e6 csv import {site}: starting (posts: {posts_path}, tags: {}).",
        tags_path
            .as_deref()
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_else(|| "<none>".to_string())
    ));

    let (stats, completed) = import_posts(site, Path::new(&posts_path), tags_path.as_deref())?;
    let _ = client::log_silent(format!(
        "e6 csv import {site}: finished (completed: {completed}) — \
         {} rows seen, {} invalid, {} matched to a downloaded file, \
         {} unmatched ({} file-URL download jobs queued for the downloader).",
        stats.rows_seen, stats.invalid, stats.matched, stats.unmatched, stats.jobs_queued,
    ));

    // One-shot: disarm so the next boot does not re-import the whole dump.
    // The user re-arms by setting the ShouldRun setting back to True.
    if completed {
        client::setting_set(DbSettingsObj {
            name: should_run_key,
            description: Some(format!(
                "Should the {site} plugin run its CSV dump import on_start"
            )),
            num: None,
            param: Some("False".into()),
        })?;
    }

    Ok(())
}

#[derive(Default)]
struct ImportStats {
    rows_seen: usize,
    invalid: usize,
    matched: usize,
    unmatched: usize,
    jobs_queued: usize,
}

/// One parsed `posts.csv` row (only the columns the importer uses).
struct PostRow {
    id: u64,
    md5: String,
    file_ext: String,
    rating: String,
    description: String,
    sources: Vec<String>,
    tag_string: String,
    parent_id: Option<u64>,
}

/// Column indices into a `posts.csv` record, resolved from its header row.
struct Columns {
    id: usize,
    md5: usize,
    file_ext: Option<usize>,
    rating: Option<usize>,
    tag_string: Option<usize>,
    source: Option<usize>,
    description: Option<usize>,
    parent_id: Option<usize>,
}

fn column_index(headers: &csv::StringRecord, name: &str) -> Option<usize> {
    headers.iter().position(|header| header.trim() == name)
}

fn field(record: &csv::StringRecord, index: Option<usize>) -> &str {
    index.and_then(|i| record.get(i)).unwrap_or("")
}

fn parse_row(record: &csv::StringRecord, columns: &Columns) -> Option<PostRow> {
    let id = record.get(columns.id)?.trim().parse::<u64>().ok()?;
    let md5 = record.get(columns.md5)?.trim().to_ascii_lowercase();
    if md5.len() != 32 || !md5.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let parent_id = field(record, columns.parent_id).trim().parse::<u64>().ok();
    let sources = field(record, columns.source)
        .split_whitespace()
        .map(str::to_string)
        .collect();

    Some(PostRow {
        id,
        md5,
        file_ext: field(record, columns.file_ext).trim().to_string(),
        rating: field(record, columns.rating).trim().to_string(),
        description: field(record, columns.description).to_string(),
        sources,
        tag_string: field(record, columns.tag_string).to_string(),
        parent_id,
    })
}

/// Maps a Danbooru tag category id to its namespace identity. Unknown
/// categories fall back to General, matching the live plugin's behaviour
/// of only knowing the categories it parses from the API.
///
/// Danbooru categories: 0 General, 1 Artist, 2 Contributor, 3 Copyright,
/// 4 Character, 5 Species, 6 Invalid, 7 Meta, 8 Lore.
///
/// For E6AI and Blep, category 1 (Artist) is mapped to Director instead,
/// since those sites' CSV dumps use category 1 for AI artist tags.
fn category_ident(category: u8, site: &Site) -> NsIdent {
    match (category, site) {
        (1, Site::E6AI) | (1, Site::Blep) => NsIdent::Director,
        _ => match category {
            1 => NsIdent::Artist,
            2 => NsIdent::Contributor,
            3 => NsIdent::Copyright,
            4 => NsIdent::Character,
            5 => NsIdent::Species,
            6 => NsIdent::Invalid,
            7 => NsIdent::Meta,
            8 => NsIdent::Lore,
            _ => NsIdent::General,
        },
    }
}

/// Loads `tags.csv` (`id,name,category,...`) into a tag-name -> category-id
/// map. A missing/unreadable file yields an empty map (every tag is then
/// categorized as General) rather than failing the whole import.
fn load_tag_categories(tags_path: Option<&Path>) -> HashMap<String, u8> {
    let Some(path) = tags_path else {
        return HashMap::new();
    };
    let mut reader = match csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_path(path)
    {
        Ok(reader) => reader,
        Err(error) => {
            let _ = client::log_silent(format!(
                "e6 csv import: could not open tags file {} ({error}); \
                 all tags will use the General namespace.",
                path.display()
            ));
            return HashMap::new();
        }
    };

    let mut categories = HashMap::new();
    for record in reader.records() {
        let Ok(record) = record else { continue };
        let (Some(name), Some(category)) = (record.get(1), record.get(2)) else {
            continue;
        };
        if let Ok(category) = category.trim().parse::<u8>() {
            categories.insert(name.to_string(), category);
        }
    }
    categories
}

/// Builds the file tags for one post, mirroring exactly what the live
/// parser (`parser_call` in lib.rs) attaches to a post's file: the post id,
/// rating, description, sources and categorised tags — all as bare tags in
/// a single Add action.
fn row_tags(row: &PostRow, site: &Site, categories: &HashMap<String, u8>) -> Vec<PluginTag> {
    let mut seen = HashSet::new();
    let mut tags = Vec::new();
    let mut push = |name: String, namespace: NsIdent| {
        let tag = Tag {
            name,
            namespace: nsobjplg(&namespace, site),
        };
        // The same tag can repeat within a row (e.g. a tag that is also a
        // source); the live parser de-duplicates through its HashSet too.
        if seen.insert(tag.clone()) {
            tags.push(PluginTag {
                tag,
                ..Default::default()
            });
        }
    };

    push(row.id.to_string(), NsIdent::PostId);
    if !row.rating.is_empty() {
        push(row.rating.clone(), NsIdent::Rating);
    }
    if !row.description.trim().is_empty() {
        push(row.description.clone(), NsIdent::Description);
    }
    for source in &row.sources {
        push(source.clone(), NsIdent::Sources);
    }
    for raw_tag in row.tag_string.split_whitespace() {
        let namespace = categories
            .get(raw_tag)
            .map(|category| category_ident(*category, site))
            .unwrap_or(NsIdent::General);
        push(raw_tag.to_string(), namespace);
    }

    tags
}

fn import_posts(
    site: &Site,
    posts_path: &Path,
    tags_path: Option<&Path>,
) -> Result<(ImportStats, bool), Box<dyn Error>> {
    let categories = load_tag_categories(tags_path);

    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_path(posts_path)?;
    let headers = reader.headers()?.clone();
    let columns = Columns {
        id: column_index(&headers, "id").ok_or("posts.csv has no `id` column")?,
        md5: column_index(&headers, "md5").ok_or("posts.csv has no `md5` column")?,
        file_ext: column_index(&headers, "file_ext"),
        rating: column_index(&headers, "rating"),
        tag_string: column_index(&headers, "tag_string"),
        source: column_index(&headers, "source"),
        description: column_index(&headers, "description"),
        parent_id: column_index(&headers, "parent_id"),
    };

    let mut stats = ImportStats::default();
    let mut batch: Vec<PostRow> = Vec::with_capacity(BATCH_SIZE);
    let mut completed = true;

    for record in reader.records() {
        let Ok(record) = record else {
            stats.invalid += 1;
            continue;
        };
        stats.rows_seen += 1;
        match parse_row(&record, &columns) {
            Some(row) => batch.push(row),
            None => stats.invalid += 1,
        }

        if batch.len() >= BATCH_SIZE {
            process_batch(site, &batch, &categories, &mut stats)?;
            batch.clear();
            let _ = client::log_silent(format!(
                "e6 csv import {site}: {} rows seen, {} matched, {} unmatched ({} jobs queued).",
                stats.rows_seen, stats.matched, stats.unmatched, stats.jobs_queued,
            ));
            if client::should_exit()? {
                let _ = client::log_silent(format!(
                    "e6 csv import {site}: shutdown requested; stopping early \
                     (ShouldRun stays True so a later boot can finish)."
                ));
                completed = false;
                break;
            }
        }
    }

    if completed && !batch.is_empty() {
        process_batch(site, &batch, &categories, &mut stats)?;
    }

    Ok((stats, completed))
}

/// Parent/children relationships for one post, mirroring the live parser:
/// the `Parent_id` tag pointing at the parent post and the `Children` tag
/// pointing back at this post from the parent's side.
fn parent_tags_for_row(row: &PostRow, site: &Site) -> Vec<PluginTag> {
    let mut tags = Vec::new();
    let Some(parent_id) = row.parent_id else {
        return tags;
    };
    let post_id_tag = Tag {
        name: row.id.to_string(),
        namespace: nsobjplg(&NsIdent::PostId, site),
    };
    tags.push(PluginTag {
        tag: Tag {
            name: parent_id.to_string(),
            namespace: nsobjplg(&NsIdent::Parent, site),
        },
        relates_to: Some(RelationContext {
            tag: post_id_tag.clone(),
            ..Default::default()
        }),
        ..Default::default()
    });
    tags.push(PluginTag {
        tag: Tag {
            name: row.id.to_string(),
            namespace: nsobjplg(&NsIdent::Children, site),
        },
        relates_to: Some(RelationContext {
            tag: Tag {
                name: parent_id.to_string(),
                namespace: nsobjplg(&NsIdent::PostId, site),
            },
            ..Default::default()
        }),
        ..Default::default()
    });
    tags
}

fn process_batch(
    site: &Site,
    batch: &[PostRow],
    categories: &HashMap<String, u8>,
    stats: &mut ImportStats,
) -> Result<(), Box<dyn Error>> {
    // Bulk-resolve every post's md5 to an already-downloaded file: first via
    // the MD5 identifying hash, then (for libraries whose files store the
    // md5 as their primary hash instead) via the primary hash itself.
    let keys: Vec<(String, String)> = batch
        .iter()
        .map(|row| ("MD5".to_string(), row.md5.clone()))
        .collect();
    let mut found = client::hashes_files_get_bulk(keys)?;
    let md5s: Vec<String> = batch.iter().map(|row| row.md5.clone()).collect();
    for (hash, file) in client::files_get_by_hash(md5s)? {
        found.entry(("MD5".to_string(), hash)).or_insert(file);
    }

    let mut tags_by_file: HashMap<u64, Vec<FileTagAction>> = HashMap::new();
    let mut parent_tags: Vec<PluginTag> = Vec::new();
    // Posts whose file is not downloaded yet: queued as direct file-URL
    // download jobs carrying their CSV metadata (see below).
    let mut unmatched_rows: Vec<&PostRow> = Vec::new();

    for row in batch {
        let Some(file) = found.get(&("MD5".to_string(), row.md5.clone())) else {
            // Not downloaded yet: queue a direct file-URL download job so the
            // downloader can fetch it (even if the post was since deleted).
            stats.unmatched += 1;
            unmatched_rows.push(row);
            continue;
        };
        let Some(file_id) = file.id else {
            stats.unmatched += 1;
            unmatched_rows.push(row);
            continue;
        };
        stats.matched += 1;

        let tags = row_tags(row, site, categories);
        if !tags.is_empty() {
            tags_by_file
                .entry(file_id)
                .or_default()
                .push(FileTagAction {
                    operation: TagOperation::Add,
                    tags,
                });
        }

        // Parent/children relationships, stored exactly like the live parser.
        parent_tags.extend(parent_tags_for_row(row, site));
    }

    // Queue a download job per post without a downloaded file. The job's
    // param is the direct CDN file URL (built from the post's md5 + file
    // extension, the same fallback the live parser uses), and the CSV
    // metadata (file tags + parent/children relationships) rides in the job's
    // `user_data` under the `INTSCRAPE_CSV_IMPORT` marker. When the file is
    // fetched the live plugin re-emits it with that metadata attached, so the
    // importer never has to download anything itself. Posts with no usable
    // file extension cannot be addressed by URL and are skipped.
    for row in unmatched_rows {
        if row.file_ext.is_empty() {
            continue;
        }
        let Some(url) = site.file_url(&row.md5, &row.file_ext) else {
            continue;
        };

        let mut tags = row_tags(row, site, categories);
        tags.extend(parent_tags_for_row(row, site));

        let job = shared_types::PluginJob {
            time: 0,
            reptime: 0,
            priority: shared_types::DEFAULT_PRIORITY - 2,
            site: site.to_string(),
            param: vec![shared_types::ScraperParam::Url(shared_types::Url {
                url,
                ..Default::default()
            })],
            user_data: shared_types::helpers::csv_import_user_data(&row.md5, &tags),
            recreation: None,
        };
        client::jobs_add_single(job)?;
        stats.jobs_queued += 1;
    }

    if !tags_by_file.is_empty() {
        client::put_tags_to_files(tags_by_file)?;
    }
    if !parent_tags.is_empty() {
        client::tag_actions_add(vec![FileTagAction {
            operation: TagOperation::Add,
            tags: parent_tags,
        }])?;
    }

    Ok(())
}

#[cfg(test)]
#[path = "tests/csv_import.rs"]
mod tests;
