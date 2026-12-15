//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;

#[test]
fn build_url_shape() {
    let site = Site::Furbooru;
    let params = vec![ScraperParam::Normal("safe".into())];
    let url = build_url(&params, Some(2), &site).unwrap();
    assert_eq!(
        url,
        "https://furbooru.org/api/v1/json/search/images?q=safe&page=2"
    );
}

#[test]
fn build_url_with_key() {
    let site = Site::Furbooru;
    let params = vec![
        ScraperParam::Normal("safe".into()),
        ScraperParam::Login(shared_types::LoginType::Api(
            "user".into(),
            Some("secret".into()),
        )),
    ];
    let url = build_url(&params, None, &site).unwrap();
    assert_eq!(
        url,
        "https://furbooru.org/api/v1/json/search/images?q=safe&key=secret"
    );
}

#[test]
fn test_parse_tag_namespace() {
    assert!(matches!(
        parse_tag_namespace("artist:tukeso1"),
        (NsIdent::Artist, ref s) if s == "tukeso1"
    ));
    assert!(matches!(
        parse_tag_namespace("origin:punkpega"),
        (NsIdent::Artist, ref s) if s == "punkpega"
    ));
    assert!(matches!(
        parse_tag_namespace("oc:ozzy"),
        (NsIdent::Oc, ref s) if s == "ozzy"
    ));
    assert!(matches!(
        parse_tag_namespace("species:dragon"),
        (NsIdent::Species, ref s) if s == "dragon"
    ));
    assert!(matches!(
        parse_tag_namespace("spoiler:foobar"),
        (NsIdent::Spoiler, ref s) if s == "foobar"
    ));
    assert!(matches!(
        parse_tag_namespace("body-type:anthro"),
        (NsIdent::BodyType, ref s) if s == "anthro"
    ));
    assert!(matches!(
        parse_tag_namespace("content-official:show"),
        (NsIdent::ContentOfficial, ref s) if s == "show"
    ));
    assert!(matches!(
        parse_tag_namespace("1:1"),
        (NsIdent::General, ref s) if s == "1:1"
    ));
    assert!(matches!(
        parse_tag_namespace("oc only"),
        (NsIdent::General, ref s) if s == "oc only"
    ));
}

#[test]
fn parses_image_search_response() {
    let body = r#"{"images":[{"id":624310,"sha512_hash":"abc123","representations":{"full":"https://cdn.example/full.png"},"source_url":"https://src.example/x","description":"desc","uploader":"bob","rating":"safe","tags":["safe","wolf","anthro","artist:tukeso1","oc:kaya (witchtaunter)","1:1"]}]}"#;
    let data = ScraperDataReturn::default();
    let out = parser_call_impl(body, "https://furbooru.org/api/v1/json/search/images?q=x", &data);
    assert_eq!(out.len(), 1);
    match &out[0] {
        ScraperReturn::Data(obj) => {
            assert_eq!(obj.files.len(), 1);
            let file = obj.files.iter().next().unwrap();
            assert_eq!(file.hash.len(), 1);
            assert!(matches!(file.hash[0], HashesSupported::Sha512(_)));
            let tags = &file.tag_list[0].tags;
            assert!(tags.iter().any(|t| t.tag.name == "tukeso1"
                && t.tag.namespace.name == "Furbooru_Artist"));
            assert!(tags.iter().any(|t| t.tag.name == "kaya (witchtaunter)"
                && t.tag.namespace.name == "Furbooru_Oc"));
            assert!(tags.iter().any(|t| t.tag.name == "1:1"
                && t.tag.namespace.name == "Furbooru_General"));
            assert!(tags.iter().any(|t| t.tag.name == "wolf"
                && t.tag.namespace.name == "Furbooru_General"));
            assert!(tags.iter().any(|t| t.tag.name == "safe"
                && t.tag.namespace.name == "Furbooru_Rating"));
        }
        other => panic!("expected Data, got {other:?}"),
    }
}

#[test]
fn parses_image_search_response_null_rating() {
    let body = r#"{"images":[{"id":624311,"sha512_hash":"def456","representations":{"full":"https://cdn.example/full2.png"},"source_urls":["https://src.example/y"],"uploader_id":42,"rating":null,"tags":["questionable","oc_only","artist:someone"]}]}"#;
    let data = ScraperDataReturn::default();
    let out = parser_call_impl(body, "https://furbooru.org/api/v1/json/search/images?q=y", &data);
    assert_eq!(out.len(), 1);
    match &out[0] {
        ScraperReturn::Data(obj) => {
            let file = obj.files.iter().next().unwrap();
            let tags = &file.tag_list[0].tags;
            assert!(tags.iter().any(|t| t.tag.name == "questionable"
                && t.tag.namespace.name == "Furbooru_Rating"));
            assert!(tags.iter().any(|t| t.tag.name == "someone"
                && t.tag.namespace.name == "Furbooru_Artist"));
            assert!(tags.iter().any(|t| t.tag.name == "oc_only"
                && t.tag.namespace.name == "Furbooru_General"));
            assert!(tags.iter().any(|t| t.tag.name == "https://src.example/y"
                && t.tag.namespace.name == "Furbooru_Sources"));
        }
        other => panic!("expected Data, got {other:?}"),
    }
}
