//! Bulk importer for the Furbooru PostgreSQL custom-format dump
//! (`pg_dump -Fc`, PostgreSQL 18).
//!
//! Attaches dump metadata to files that were already downloaded: each image is
//! matched to an existing file by its SHA-512 and its tags/metadata are added
//! to that file. Images whose file was never downloaded do not get metadata
//! attached here — instead an image search job is spawned (the live plugin's
//! `~id:{id}+status:any`, ten ids per job, `recursion=false`) so the normal
//! scrape pipeline downloads the file and the live plugin attaches its
//! metadata. The importer itself never downloads anything.
//!
//! The dump is read with `pgdumpx`, which understands the custom format
//! (v1.14–1.16) and streams COPY rows without loading the whole table. Three
//! tables are used:
//!
//! - `tags` — `id, name, category` (category is a Philomena string).
//! - `image_taggings` — `image_id, tag_id` (the per-image tag set).
//! - `images` — `id, image_sha512_hash, description`.
//!
//! Controlled from the webui Settings page through settings (plugin name =
//! `Furbooru`):
//!
//! - `PLUGIN_Furbooru_DumpImport_ShouldRun` — set `param` to `True` to run.
//!   Flipped back to `False` on completion so it does not re-run every boot.
//! - `PLUGIN_Furbooru_DumpImport_DumpPath` — path to the `.pgdump` file.
//!
//! Runs from `on_start`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error;
use std::fs::File;
use std::io::BufReader;
use std::sync::atomic::{AtomicBool, Ordering};

use pgdumpx::{Archive, FieldRef, TableRowReader};
use shared_types::{
    DbSettingsObj, FileTagAction, PluginJob, PluginTag, ScraperParam, Tag, TagOperation,
};

use super::{category_ident, nsobjplg, NsIdent, Site};

/// Rows processed per database round trip.
const BATCH_SIZE: usize = 1000;

/// Images per spawned search job, matching the live parser's chunking.
const JOB_ID_CHUNK: usize = 10;

static STARTED: AtomicBool = AtomicBool::new(false);

/// Entry point called from `on_start`.
pub fn run() {
    if STARTED.swap(true, Ordering::SeqCst) {
        return;
    }
    if let Err(error) = run_site(&Site::Furbooru) {
        let _ = client::log_silent(format!("furbooru dump import: failed: {error}"));
    }
}

fn setting_param(key: &str) -> Result<Option<String>, Box<dyn Error>> {
    Ok(client::setting_get(key.to_string())?
        .and_then(|setting| setting.param)
        .filter(|param| !param.trim().is_empty()))
}

fn setting_enabled(key: &str) -> Result<bool, Box<dyn Error>> {
    Ok(matches!(
        setting_param(key)?.as_deref().map(str::trim),
        Some(value) if matches!(value.to_ascii_lowercase().as_str(), "true" | "1" | "yes")
    ))
}

fn run_site(site: &Site) -> Result<(), Box<dyn Error>> {
    let should_run_key = "PLUGIN_Furbooru_DumpImport_ShouldRun";
    if !setting_enabled(should_run_key)? {
        return Ok(());
    }

    let Some(dump_path) = setting_param("PLUGIN_Furbooru_DumpImport_DumpPath")? else {
        let _ = client::log_silent(format!(
            "furbooru dump import: {should_run_key} is enabled but \
             PLUGIN_Furbooru_DumpImport_DumpPath is not set; nothing to do."
        ));
        return Ok(());
    };

    let _ = client::log_silent(format!(
        "furbooru dump import: starting (dump: {dump_path})."
    ));

    let (stats, completed) = import_dump(site, &dump_path)?;
    let _ = client::log_silent(format!(
        "furbooru dump import: finished (completed: {completed}) — \
         {} rows seen, {} invalid, {} matched to a downloaded file, \
         {} unmatched ({} search jobs queued for the downloader).",
        stats.rows_seen, stats.invalid, stats.matched, stats.unmatched, stats.jobs_queued,
    ));

    // One-shot: disarm so the next boot does not re-import the whole dump.
    if completed {
        client::setting_set(DbSettingsObj {
            name: should_run_key.to_string(),
            description: Some(
                "Should the Furbooru plugin run its pg_dump import on_start".into(),
            ),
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

/// One column value pulled from a COPY row by name.
fn field<'a>(row: &'a pgdumpx::Row<'_>, index: Option<usize>) -> Option<&'a [u8]> {
    let idx = index?;
    match row.fields().nth(idx) {
        Some(FieldRef::Bytes(bytes)) => Some(bytes),
        _ => None,
    }
}

fn field_str(row: &pgdumpx::Row<'_>, index: Option<usize>) -> Option<String> {
    field(row, index).map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

/// Resolves column name -> index for a reader.
fn columns(reader: &TableRowReader<'_, BufReader<File>>) -> HashMap<String, usize> {
    let mut map = HashMap::new();
    if let Ok(cols) = reader.columns() {
        for (i, col) in cols.iter().enumerate() {
            if let Ok(name) = col.name_str() {
                map.insert(name.to_string(), i);
            }
        }
    }
    map
}

/// A tag definition from the `tags` table.
struct TagDef {
    name: String,
    category: String,
}

fn import_dump(
    site: &Site,
    dump_path: &str,
) -> Result<(ImportStats, bool), Box<dyn Error>> {
    let file = File::open(dump_path)?;
    let mut archive = Archive::open(BufReader::new(file))?;

    // 1. tags: id -> (name, category). Streamed once into a map.
    let mut tag_defs: HashMap<u64, TagDef> = HashMap::new();
    {
        let reader = archive.table_rows(b"public", b"tags")?;
        let cols = columns(&reader);
        let id_i = cols.get("id").copied();
        let name_i = cols.get("name").copied();
        let cat_i = cols.get("category").copied();
        let mut reader = reader;
        while let Some(row) = reader.next_row()? {
            let Some(id) = field_str(&row, id_i).and_then(|s| s.parse::<u64>().ok()) else {
                continue;
            };
            let name = field_str(&row, name_i).unwrap_or_default();
            let category = field_str(&row, cat_i).unwrap_or_default();
            tag_defs.insert(id, TagDef { name, category });
        }
    }
    let _ = client::log_silent(format!(
        "furbooru dump import: loaded {} tag definitions.",
        tag_defs.len()
    ));

    // 2. image_taggings: image_id -> Vec<tag_id>. Streamed once into a map.
    let mut taggings: HashMap<u64, Vec<u64>> = HashMap::new();
    {
        let reader = archive.table_rows(b"public", b"image_taggings")?;
        let cols = columns(&reader);
        let img_i = cols.get("image_id").copied();
        let tag_i = cols.get("tag_id").copied();
        let mut reader = reader;
        while let Some(row) = reader.next_row()? {
            let (Some(img), Some(tag)) = (
                field_str(&row, img_i).and_then(|s| s.parse::<u64>().ok()),
                field_str(&row, tag_i).and_then(|s| s.parse::<u64>().ok()),
            ) else {
                continue;
            };
            taggings.entry(img).or_default().push(tag);
        }
    }
    let _ = client::log_silent(format!(
        "furbooru dump import: loaded taggings for {} images.",
        taggings.len()
    ));

    // 3. images: stream, match by sha512, attach or queue.
    let mut stats = ImportStats::default();
    let mut batch: Vec<(u64, String, Option<String>, Option<String>)> =
        Vec::with_capacity(BATCH_SIZE);
    let mut completed = true;

    let reader = archive.table_rows(b"public", b"images")?;
    let cols = columns(&reader);
    let id_i = cols.get("id").copied();
    let hash_i = cols
        .get("image_sha512_hash")
        .or_else(|| cols.get("image_orig_sha512_hash"))
        .copied();
    let desc_i = cols.get("description").copied();
    let rating_i = cols.get("rating").copied();
    let mut reader = reader;

    while let Some(row) = reader.next_row()? {
        stats.rows_seen += 1;
        let id = field_str(&row, id_i).and_then(|s| s.parse::<u64>().ok());
        let hash = field_str(&row, hash_i)
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| s.len() == 128 && s.chars().all(|c| c.is_ascii_hexdigit()));
        let description = field_str(&row, desc_i);
        let rating = field_str(&row, rating_i);

        match (id, hash) {
            (Some(id), Some(hash)) => batch.push((id, hash, description, rating)),
            _ => stats.invalid += 1,
        }

        if batch.len() >= BATCH_SIZE {
            process_batch(site, &batch, &tag_defs, &taggings, &mut stats)?;
            batch.clear();
            let _ = client::log_silent(format!(
                "furbooru dump import: {} rows seen, {} matched, {} unmatched ({} jobs queued).",
                stats.rows_seen, stats.matched, stats.unmatched, stats.jobs_queued,
            ));
            if client::should_exit()? {
                let _ = client::log_silent(
                    "furbooru dump import: shutdown requested; stopping early \
                     (ShouldRun stays True so a later boot can finish)."
                        .to_string(),
                );
                completed = false;
                break;
            }
        }
    }

    if completed && !batch.is_empty() {
        process_batch(site, &batch, &tag_defs, &taggings, &mut stats)?;
    }

    Ok((stats, completed))
}

fn process_batch(
    site: &Site,
    batch: &[(u64, String, Option<String>, Option<String>)],
    tag_defs: &HashMap<u64, TagDef>,
    taggings: &HashMap<u64, Vec<u64>>,
    stats: &mut ImportStats,
) -> Result<(), Box<dyn Error>> {
    // Resolve every image's sha512 to an already-downloaded file.
    let keys: Vec<(String, String)> = batch
        .iter()
        .map(|(_, hash, _, _)| ("SHA512".to_string(), hash.clone()))
        .collect();
    let mut found = client::hashes_files_get_bulk(keys)?;
    let hashes: Vec<String> = batch.iter().map(|(_, h, _, _)| h.clone()).collect();
    for (hash, file) in client::files_get_by_hash(hashes)? {
        found.entry(("SHA512".to_string(), hash)).or_insert(file);
    }

    let mut tags_by_file: HashMap<u64, Vec<FileTagAction>> = HashMap::new();
    let mut unmatched_ids: Vec<u64> = Vec::new();

    for (id, hash, description, rating) in batch {
        let Some(file) = found.get(&("SHA512".to_string(), hash.clone())) else {
            stats.unmatched += 1;
            unmatched_ids.push(*id);
            continue;
        };
        let Some(file_id) = file.id else {
            stats.unmatched += 1;
            continue;
        };
        stats.matched += 1;

        let tags = row_tags(
            *id,
            description.as_deref(),
            rating.as_deref(),
            taggings.get(id),
            tag_defs,
            site,
        );
        if !tags.is_empty() {
            tags_by_file.entry(file_id).or_default().push(FileTagAction {
                operation: TagOperation::Add,
                tags,
            });
        }
    }

    // Queue searches for images without a downloaded file, mirroring the live
    // parser's job format exactly.
    for chunk in unmatched_ids.chunks(JOB_ID_CHUNK) {
        let mut params: Vec<ScraperParam> = chunk
            .iter()
            .map(|id| ScraperParam::Normal(format!("~id:{id}")))
            .collect();
        params.push(ScraperParam::Normal("+status:any".into()));

        let mut user_data: BTreeMap<String, String> = BTreeMap::new();
        user_data.insert("recursion".to_string(), "false".to_string());

        let job = PluginJob {
            time: 0,
            reptime: 0,
            priority: shared_types::DEFAULT_PRIORITY - 2,
            site: site.to_string(),
            param: vec![ScraperParam::Url(shared_types::Url {
                url: build_search_url(&params, site),
                ..Default::default()
            })],
            user_data,
            recreation: None,
        };
        client::jobs_add_single(job)?;
        stats.jobs_queued += 1;
    }

    if !tags_by_file.is_empty() {
        client::put_tags_to_files(tags_by_file)?;
    }

    Ok(())
}

/// Builds the file tags for one image, mirroring the live parser plus the
/// dump's categorised tags.
fn row_tags(
    id: u64,
    description: Option<&str>,
    rating: Option<&str>,
    tag_ids: Option<&Vec<u64>>,
    tag_defs: &HashMap<u64, TagDef>,
    site: &Site,
) -> Vec<PluginTag> {
    let mut seen = HashSet::new();
    let mut tags = Vec::new();
    let mut push = |name: String, namespace: NsIdent| {
        let tag = Tag {
            name,
            namespace: nsobjplg(&namespace, site),
        };
        if seen.insert(tag.clone()) {
            tags.push(PluginTag {
                tag,
                ..Default::default()
            });
        }
    };

    push(id.to_string(), NsIdent::PostId);
    if let Some(desc) = description
        && !desc.trim().is_empty()
    {
        push(desc.to_string(), NsIdent::Description);
    }
    if let Some(rating) = rating
        && !rating.trim().is_empty()
    {
        push(rating.to_string(), NsIdent::Rating);
    }

    if let Some(ids) = tag_ids {
        for tag_id in ids {
            if let Some(def) = tag_defs.get(tag_id) {
                let namespace = category_ident(&def.category);
                let name = if matches!(namespace, NsIdent::General) {
                    def.name.clone()
                } else if let Some((_, rest)) = def.name.split_once(':')
                    && !rest.is_empty()
                {
                    rest.to_string()
                } else {
                    def.name.clone()
                };
                push(name, namespace);
            }
        }
    }

    tags
}

/// Builds a `search/images` URL from job params (no page -> first page).
fn build_search_url(params: &[ScraperParam], site: &Site) -> String {
    let query: Vec<&str> = params
        .iter()
        .filter_map(|p| {
            if let ScraperParam::Normal(tag) = p {
                Some(tag.as_str())
            } else {
                None
            }
        })
        .collect();
    format!(
        "https://{}/api/v1/json/search/images?q={}",
        site.host(),
        query.join("+")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn category_mapping() {
        assert!(matches!(category_ident("artist"), NsIdent::Artist));
        assert!(matches!(category_ident("origin"), NsIdent::Artist));
        assert!(matches!(category_ident("oc"), NsIdent::Oc));
        assert!(matches!(category_ident("body-type"), NsIdent::BodyType));
        assert!(matches!(category_ident("spoiler"), NsIdent::Spoiler));
        assert!(matches!(
            category_ident("content-official"),
            NsIdent::ContentOfficial
        ));
        assert!(matches!(category_ident("species"), NsIdent::Species));
        assert!(matches!(category_ident("general"), NsIdent::General));
        assert!(matches!(category_ident(""), NsIdent::General));
        assert!(matches!(category_ident("nonsense"), NsIdent::General));
    }

    #[test]
    fn row_tags_strips_namespace_prefix() {
        let site = Site::Furbooru;
        let mut tag_defs = HashMap::new();
        tag_defs.insert(
            1,
            TagDef {
                name: "artist:tukeso1".into(),
                category: "origin".into(),
            },
        );
        tag_defs.insert(
            2,
            TagDef {
                name: "oc:shandi".into(),
                category: "oc".into(),
            },
        );
        tag_defs.insert(
            3,
            TagDef {
                name: "1:1".into(),
                category: String::new(),
            },
        );
        let out = row_tags(100, Some("hello"), Some("safe"), Some(&vec![1, 2, 3]), &tag_defs, &site);
        assert!(out.iter().any(|t| t.tag.name == "tukeso1"
            && t.tag.namespace.name == "Furbooru_Artist"));
        assert!(out.iter().any(|t| t.tag.name == "shandi"
            && t.tag.namespace.name == "Furbooru_Oc"));
        assert!(out.iter().any(|t| t.tag.name == "1:1"
            && t.tag.namespace.name == "Furbooru_General"));
        assert!(out.iter().any(|t| t.tag.name == "safe"
            && t.tag.namespace.name == "Furbooru_Rating"));
    }

    #[test]
    fn build_search_url_shape() {
        let site = Site::Furbooru;
        let params = vec![
            ScraperParam::Normal("~id:1".into()),
            ScraperParam::Normal("+status:any".into()),
        ];
        assert_eq!(
            build_search_url(&params, &site),
            "https://furbooru.org/api/v1/json/search/images?q=~id:1++status:any"
        );
    }
}