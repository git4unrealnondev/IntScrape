//! Tests for the `dump_import` module.
//!
//! Extracted from `dump_import.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `dump_import` module itself.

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
