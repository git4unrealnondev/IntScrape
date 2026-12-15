//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;

fn tag(name: &str) -> Tag {
    Tag {
        name: name.to_owned(),
        ..Default::default()
    }
}

#[test]
fn blacklisted_file_tag_is_denied() {
    let policy = SearchPolicy {
        denied_tags: HashSet::from(["unsafe".to_owned()]),
        ..Default::default()
    };
    let tags = HashSet::from([tag("safe"), tag("unsafe")]);

    assert!(!permitted_tags(&policy, "jpg", &tags));
}

#[test]
fn unrelated_file_tags_are_allowed() {
    let policy = SearchPolicy {
        denied_tags: HashSet::from(["unsafe".to_owned()]),
        ..Default::default()
    };
    let tags = HashSet::from([tag("safe")]);

    assert!(permitted_tags(&policy, "jpg", &tags));
}

#[test]
fn required_tag_must_be_present() {
    let policy = SearchPolicy {
        required_tags: HashSet::from(["safe".to_owned()]),
        ..Default::default()
    };
    assert!(permitted_tags(&policy, "jpg", &HashSet::from([tag("safe")])));
    assert!(!permitted_tags(&policy, "jpg", &HashSet::from([tag("other")])));
}

#[test]
fn extension_allowlist_is_enforced() {
    let policy = SearchPolicy {
        allowed_extensions: Some(HashSet::from(["png".to_owned()])),
        ..Default::default()
    };
    assert!(permitted_tags(&policy, "png", &HashSet::new()));
    assert!(!permitted_tags(&policy, "jpg", &HashSet::new()));
}

#[test]
fn matching_is_case_insensitive() {
    let policy = SearchPolicy {
        denied_tags: HashSet::from(["unsafe".to_owned()]),
        allowed_extensions: Some(HashSet::from(["png".to_owned()])),
        ..Default::default()
    };
    // Uppercase extension and tag name must still match the lowercased policy.
    assert!(!permitted_tags(&policy, "PNG", &HashSet::from([tag("UNSAFE")])));
    assert!(permitted_tags(&policy, "PNG", &HashSet::from([tag("SAFE")])));
}

#[test]
fn permitted_wrapper_matches_permitted_tags() {
    // `permitted` no longer re-checks the DB; it must equal the pure check.
    let policy = SearchPolicy {
        denied_tags: HashSet::from(["unsafe".to_owned()]),
        ..Default::default()
    };
    let tags = HashSet::from([tag("unsafe")]);
    assert_eq!(permitted(&policy, "jpg", &tags), permitted_tags(&policy, "jpg", &tags));
    assert!(!permitted(&policy, "jpg", &tags));
}
