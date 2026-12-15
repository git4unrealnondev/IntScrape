//! Tests for the `namespaces` module.
//!
//! Extracted from `namespaces.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `namespaces` module itself.

use super::*;

#[test]
fn namespace_names_are_unique() {
    let all = [
        Ns::Gif,
        Ns::User,
        Ns::Gallery,
        Ns::GalleryPosition,
        Ns::Description,
        Ns::Tag,
        Ns::Niche,
        Ns::CreatedUtc,
        Ns::Views,
        Ns::Likes,
        Ns::Dislikes,
        Ns::Dimensions,
        Ns::Duration,
        Ns::HasAudio,
        Ns::Sexuality,
        Ns::Format,
        Ns::MediaUrl,
        Ns::EmbedUrl,
    ];
    let mut names: Vec<&str> = all.iter().map(|ns| ns.name()).collect();
    let count = names.len();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), count);
}

#[test]
fn scoped_records_both_parent_and_limit_to() {
    let gif = Ns::Gif.tag("abc");
    let tag = scoped(Ns::Tag, "Anal", gif.clone());

    assert_eq!(tag.tag.namespace.name, "RedgifsTag");
    let relation = tag.relates_to.expect("relation");
    assert_eq!(relation.tag, gif);
    assert_eq!(relation.limit_to, Some(gif));
}

#[test]
fn related_has_no_limit_to() {
    let tag = related(Ns::Gif, "abc", Ns::User.tag("someone"));
    let relation = tag.relates_to.expect("relation");
    assert_eq!(relation.tag.namespace.name, "RedgifsUser");
    assert!(relation.limit_to.is_none());
}
