//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;

#[test]
fn file_links_pass() {
    assert_eq!(
        file_like("https://files.example.com/ab12cd34.jpg"),
        Some("https://files.example.com/ab12cd34.jpg".to_string())
    );
    // Scheme-relative + trailing sentence period in comment text.
    assert_eq!(
        file_like("//files.example.com/clip.m4v."),
        Some("https://files.example.com/clip.m4v".to_string())
    );
    // Query strings keep the file shape.
    assert_eq!(
        file_like("https://host.tld/p/file.png?dl=1"),
        Some("https://host.tld/p/file.png?dl=1".to_string())
    );
}

#[test]
fn pages_and_junk_rejected() {
    // No path at all.
    assert_eq!(file_like("https://example.com"), None);
    // Page-shaped path, no extension.
    assert_eq!(file_like("https://e621.net/posts/123456"), None);
    // Extension too long / missing base.
    assert_eq!(file_like("https://x.y/a/b.cdefghijk"), None);
    assert_eq!(file_like("https://x.y/a/.png"), None);
    assert_eq!(file_like("plain text"), None);
}

#[test]
fn html_entities_are_decoded() {
    // A url copied out of markup carries `&amp;`; it must be decoded so the
    // query is not parsed as a param named `amp;st`.
    assert_eq!(
        file_like("https://www.dropbox.com/scl/fi/x/0000-Zooble.png?rlkey=k&amp;st=s&amp;dl=0"),
        Some(
            "https://www.dropbox.com/scl/fi/x/0000-Zooble.png?rlkey=k&st=s&dl=0".to_string()
        )
    );
    assert_eq!(clean_url("  https://h/t.png?x=1&amp;y=2  "), "https://h/t.png?x=1&y=2");
}

#[test]
fn other_plugins_owners_skipped() {
    assert!(owned_by_plugin("https://files.catbox.moe/ci9dyv.mp4"));
    assert!(owned_by_plugin("https://mega.nz/file/AbC#key"));
    assert!(owned_by_plugin("https://bsky.app/profile/x"));
    assert!(!owned_by_plugin("https://files.example.com/a.jpg"));
    assert!(owned_by_plugin("https://www.dropbox.com/scl/fo/x/y.mp4?rlkey=k&dl=1"));
}

#[test]
fn job_carries_source_skip() {
    let job = queued_job("https://host.tld/p/file.png");
    assert_eq!(job.site, SITE);
    assert!(matches!(
        job.param.first(),
        Some(ScraperParam::Url(url)) if url.url == "https://host.tld/p/file.png"
    ));
}
