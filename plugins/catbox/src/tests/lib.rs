//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;

const SAMPLE_ALBUM: &str = r#"
<html><body>
<div class="title">My pics<span>Collection text here</span></div>
<div class="imagelist">
<a href="https://files.catbox.moe/abc123.jpg"><img src="https://files.catbox.moe/abc123.jpg"></a>
<a href="https://files.catbox.moe/def456.mp4">def456.mp4</a>
</div>
</body></html>"#;

#[test]
fn album_regex_shapes() {
    assert!(ALBUM_RE.is_match("https://catbox.moe/c/qzmnbs"));
    assert!(ALBUM_RE.is_match("http://www.catbox.moe/c/qzmnbs"));
    assert_eq!(ALBUM_RE.find("https://files.catbox.moe/ci9dyv.mp4"), None);
    // Run-on junk must match the regex but be rejected by id validation.
    assert!(ALBUM_RE.is_match("https://catbox.moe/c/toolongid"));
    assert_eq!(album_url("https://catbox.moe/c/toolongid"), None);
    assert_eq!(
        album_url("https://catbox.moe/c/qzmnbs").as_deref(),
        Some("https://catbox.moe/c/qzmnbs")
    );
}

#[test]
fn file_regex_shapes() {
    assert!(FILE_RE.is_match("https://files.catbox.moe/ci9dyv.mp4"));
    assert!(FILE_RE.is_match("https://i.catbox.moe/ab12cd.png"));
    assert_eq!(FILE_RE.find("https://catbox.moe/c/qzmnbs"), None);
}

#[test]
fn parses_album_page() {
    let (title, text, files) = parse_album_page(SAMPLE_ALBUM).unwrap();
    assert_eq!(title.as_deref(), Some("My pics"));
    assert_eq!(text.as_deref(), Some("Collection text here"));
    assert_eq!(
        files,
        vec![
            "https://files.catbox.moe/abc123.jpg".to_string(),
            "https://files.catbox.moe/def456.mp4".to_string(),
        ]
    );
}

#[test]
fn schemeless_and_punctuated_hrefs_normalize() {
    let mut seen = HashSet::new();
    let mut urls = Vec::new();
    add_file_link("//files.catbox.moe/xy1234.webm,", &mut seen, &mut urls);
    assert_eq!(
        urls,
        vec!["https://files.catbox.moe/xy1234.webm".to_string()]
    );
}

#[test]
fn junk_page_yields_none() {
    assert!(parse_album_page("<html><body>404 not found</body></html>").is_none());
}
