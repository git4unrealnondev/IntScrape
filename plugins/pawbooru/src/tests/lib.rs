//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;

#[test]
fn test_extract_post_id() {
    assert_eq!(
        extract_post_id("https://pawbooru.org/post/view/30290"),
        Some(30290)
    );
    assert_eq!(
        extract_post_id("https://pawbooru.org/post/view/30290?foo=bar"),
        Some(30290)
    );
    assert_eq!(extract_post_id("/post/view/123"), Some(123));
    assert_eq!(extract_post_id("https://pawbooru.org/post/list"), None);
}

#[test]
fn test_tag_ns() {
    assert!(matches!(Site::tag_ns("artist:"), Some(NsIdent::Artist)));
    assert!(matches!(
        Site::tag_ns("character:"),
        Some(NsIdent::Character)
    ));
    assert!(matches!(Site::tag_ns("species:"), Some(NsIdent::Species)));
    assert!(matches!(Site::tag_ns("general:"), Some(NsIdent::General)));
    assert!(matches!(Site::tag_ns("meta:"), Some(NsIdent::Meta)));
    assert!(matches!(
        Site::tag_ns("copyright:"),
        Some(NsIdent::Copyright)
    ));
    assert!(matches!(Site::tag_ns("rating:"), Some(NsIdent::Rating)));
    assert!(matches!(Site::tag_ns("parent:"), Some(NsIdent::Parent)));
    assert!(matches!(Site::tag_ns("children:"), Some(NsIdent::Children)));
    assert!(matches!(Site::tag_ns("source:"), Some(NsIdent::Source)));
    assert!(Site::tag_ns("unknown:").is_none());
}

#[test]
fn test_build_urls() {
    let site = Site::PawBooru;
    assert_eq!(
        site.build_post_view_url(12345),
        "https://pawbooru.org/post/view/12345"
    );
}

#[test]
fn test_extract_data_attr() {
    let html = "data-tags='foo bar baz' data-rating='s'";
    assert_eq!(
        extract_data_attr(html, "data-tags"),
        Some("foo bar baz".into())
    );
    assert_eq!(extract_data_attr(html, "data-rating"), Some("s".into()));
    assert_eq!(extract_data_attr(html, "data-missing"), None);
}

#[test]
fn test_extract_post_ids_from_list() {
    let html = Html::parse_document(
        r#"<div class="shm-image-list">
            <div data-post-id="111"></div>
            <div data-post-id="222"></div>
        </div>"#,
    );
    let ids = extract_post_ids_from_list(&html);
    assert_eq!(ids, vec!["111", "222"]);
}

#[test]
fn test_extract_md5_from_image_url() {
    let url =
        "https://pawbooru.org/_images/9fb5b840b14e63d5ca530fc7f6d7a1ab/33350%20-%20test.webp";
    assert_eq!(
        extract_md5_from_image_url(url),
        Some("9fb5b840b14e63d5ca530fc7f6d7a1ab".into())
    );

    let url = "http://pawbooru.org/_images/abcdef1234567890abcdef1234567890/file.png";
    assert_eq!(
        extract_md5_from_image_url(url),
        Some("abcdef1234567890abcdef1234567890".into())
    );

    // Invalid: too short
    assert_eq!(
        extract_md5_from_image_url("https://pawbooru.org/_images/abc/file.png"),
        None
    );
    // Invalid: non-hex
    assert_eq!(
        extract_md5_from_image_url(
            "https://pawbooru.org/_images/gggggggggggggggggggggggggggggggg/file.png"
        ),
        None
    );
    // No /_images/
    assert_eq!(
        extract_md5_from_image_url(
            "https://pawbooru.org/image/abcdef1234567890abcdef1234567890/file.png"
        ),
        None
    );
}
