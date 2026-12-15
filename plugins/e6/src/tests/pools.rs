//! Tests for the `pools` module.
//!
//! Extracted from `pools.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `pools` module itself.

use super::*;

fn tag(name: &str) -> Tag {
    Tag {
        name: name.to_string(),
        namespace: shared_types::GenericNamespaceObj::new("E621_Pool_Timestamp", ""),
    }
}

#[test]
fn latest_version_wins_per_pool() {
    let tags: HashMap<u64, Tag> = [
        (1, tag("10_100")),
        (2, tag("10_200")),
        (3, tag("10_150")),
        (4, tag("7_50")),
        (5, tag("garbage")),
        (6, tag("9_notanumber")),
    ]
    .into_iter()
    .collect();
    let versions = latest_versions(&tags);
    assert_eq!(versions.len(), 2);
    // Newest updated first.
    assert_eq!(versions[0].pool_id, "10");
    assert_eq!(versions[0].updated_ts, 200);
    assert_eq!(versions[0].timestamp_tag_id, 2);
    assert_eq!(versions[1].pool_id, "7");
}

#[test]
fn options_parse() {
    let options = parse_options("order=reverse;duplicates=all");
    assert!(options.reverse);
    assert!(options.all_files);
    let options = parse_options("order=pool");
    assert!(!options.reverse);
    assert!(!options.all_files);
    let options = parse_options("");
    assert!(!options.reverse && !options.all_files);
}

#[test]
fn labels_stay_on_one_line() {
    assert_eq!(sanitize("a\tb\nc"), "a b c");
}

#[test]
fn source_roundtrip() {
    for site in all_sites() {
        let roundtripped = site_for_source(source_id(&site)).unwrap();
        assert_eq!(roundtripped.to_string(), site.to_string());
    }
    assert!(site_for_source("nope").is_none());
}

#[test]
fn missing_pools_are_referenced_minus_ingested() {
    let referenced: HashSet<String> =
        HashSet::from(["42".to_string(), "7".to_string(), "9".to_string(), "junk".to_string()]);
    let ingested: HashSet<String> = HashSet::from(["42".to_string()]);
    assert_eq!(missing_pool_ids(&referenced, &ingested), vec![7, 9]);
    assert!(missing_pool_ids(&referenced, &referenced).is_empty());
}

#[test]
fn e6ai_pools_are_never_fetched() {
    assert!(!pool_fetch_enabled(&Site::E6AI));
    assert!(pool_fetch_enabled(&Site::E6));
    assert!(pool_fetch_enabled(&Site::Blep));
}

#[test]
fn pool_job_urls_parse_pool_ids() {
    assert_eq!(
        pool_job_pool_id("https://e621.net/pools.json?search[id]=56050"),
        Some(56050)
    );
    assert_eq!(
        pool_job_pool_id("https://e621.net/pools.json?search%5Bid%5D=42&page=2"),
        Some(42)
    );
    assert_eq!(pool_job_pool_id("https://e621.net/posts.json?tags=id:1"), None);
    assert_eq!(pool_job_pool_id("https://e621.net/pools.json"), None);
    assert_eq!(pool_job_pool_id("https://e621.net/pools.json?search[id]="), None);
}

#[test]
fn legacy_versions_only_include_limit_present_uncovered_pools() {
    let tags: HashMap<u64, Tag> = [
        (1, "42"),   // legacy-ingested (present as a limit), uncovered
        (2, "7"),    // referenced only (not present)
        (3, "9"),    // present but already has a timestamp version
        (4, "junk"), // present but not numeric
    ]
    .into_iter()
    .map(|(id, name)| {
        (
            id,
            Tag {
                name: name.to_string(),
                namespace: shared_types::GenericNamespaceObj::new("E621_Pool_Id", ""),
            },
        )
    })
    .collect();
    let present: HashSet<u64> = HashSet::from([1, 3, 4]);
    let existing: HashSet<&str> = HashSet::from(["9"]);
    let legacy = legacy_pool_versions(&tags, &present, &existing);
    assert_eq!(legacy.len(), 1);
    assert_eq!(legacy[0].pool_id, "42");
    assert_eq!(legacy[0].timestamp_tag_id, 1);
    assert_eq!(legacy[0].updated_ts, i64::MIN);
}
