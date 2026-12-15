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
