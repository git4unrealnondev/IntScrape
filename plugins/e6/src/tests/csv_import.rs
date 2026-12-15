//! Tests for the `csv_import` module.
//!
//! Extracted from `csv_import.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `csv_import` module itself.

use super::*;

fn categories() -> HashMap<String, u8> {
    HashMap::from([
        ("dragon".to_string(), 5),     // species
        ("krystal".to_string(), 4),    // character
        ("someartist".to_string(), 1), // artist
    ])
}

fn tag_namespaces(tags: &[PluginTag]) -> Vec<(String, String)> {
    tags.iter()
        .map(|tag| (tag.tag.name.clone(), tag.tag.namespace.name.clone()))
        .collect()
}

#[test]
fn row_tags_mirror_the_live_parser() {
    let row = PostRow {
        id: 42,
        md5: "0554113ffa2043d3477b86a171d9b087".into(),
        file_ext: "png".into(),
        rating: "s".into(),
        description: "A description".into(),
        sources: vec![
            "https://example.com/a".into(),
            "https://example.com/b".into(),
        ],
        tag_string: "dragon krystal someartist anthro dragon".into(),
        parent_id: Some(7),
    };

    let tags = row_tags(&row, &Site::E6AI, &categories());
    let names = tag_namespaces(&tags);

    // Post id, rating, description and sources are bare tags.
    assert!(names.contains(&("42".into(), "E6AI_Id".into())));
    assert!(names.contains(&("s".into(), "E6AI_Rating".into())));
    assert!(names.contains(&("A description".into(), "E6AI_Description".into())));
    assert!(names.contains(&("https://example.com/a".into(), "E6AI_Sources".into())));
    assert!(names.contains(&("https://example.com/b".into(), "E6AI_Sources".into())));
    // Categorised via tags.csv; unknown tags fall back to General.
    assert!(names.contains(&("dragon".into(), "E6AI_Species".into())));
    assert!(names.contains(&("krystal".into(), "E6AI_Character".into())));
    assert!(names.contains(&("someartist".into(), "E6AI_Director".into())));
    assert!(names.contains(&("anthro".into(), "E6AI_General".into())));
    // The repeated "dragon" is de-duplicated (live parser dedupes too).
    assert_eq!(names.iter().filter(|(name, _)| name == "dragon").count(), 1);
}

#[test]
fn parent_tags_mirror_the_live_parser() {
    let row = PostRow {
        id: 42,
        md5: "0".repeat(32),
        file_ext: "png".into(),
        rating: String::new(),
        description: String::new(),
        sources: Vec::new(),
        tag_string: String::new(),
        parent_id: Some(7),
    };
    let tags = parent_tags_for_row(&row, &Site::E6AI);
    assert_eq!(tags.len(), 2);
    // Parent_id(7) relating to this post's id tag.
    assert_eq!(tags[0].tag.name, "7");
    assert_eq!(tags[0].tag.namespace.name, "E6AI_Parent_id");
    let relates = tags[0].relates_to.as_ref().unwrap();
    assert_eq!(relates.tag.name, "42");
    assert_eq!(relates.tag.namespace.name, "E6AI_Id");
    // Children(42) relating to the parent post's id tag.
    assert_eq!(tags[1].tag.name, "42");
    assert_eq!(tags[1].tag.namespace.name, "E6AI_Children");
    let relates = tags[1].relates_to.as_ref().unwrap();
    assert_eq!(relates.tag.name, "7");
    assert_eq!(relates.tag.namespace.name, "E6AI_Id");

    // No parent -> no relationships.
    let orphan = PostRow {
        id: 1,
        md5: "0".repeat(32),
        file_ext: "png".into(),
        rating: String::new(),
        description: String::new(),
        sources: Vec::new(),
        tag_string: String::new(),
        parent_id: None,
    };
    assert!(parent_tags_for_row(&orphan, &Site::E6AI).is_empty());
}

#[test]
fn row_tags_omit_empty_rating_and_description() {
    let row = PostRow {
        id: 1,
        md5: "0".repeat(32),
        file_ext: "png".into(),
        rating: String::new(),
        description: String::new(),
        sources: Vec::new(),
        tag_string: "anthro".into(),
        parent_id: None,
    };

    let names = tag_namespaces(&row_tags(&row, &Site::E6, &HashMap::new()));
    assert_eq!(
        names,
        vec![
            ("1".to_string(), "E621_Id".to_string()),
            ("anthro".to_string(), "E621_General".to_string()),
        ]
    );
}

#[test]
fn category_ident_matches_danbooru_categories() {
    let e6 = &Site::E6;
    assert!(matches!(category_ident(0, e6), NsIdent::General));
    assert!(matches!(category_ident(1, e6), NsIdent::Artist));
    assert!(matches!(category_ident(3, e6), NsIdent::Copyright));
    assert!(matches!(category_ident(4, e6), NsIdent::Character));
    assert!(matches!(category_ident(5, e6), NsIdent::Species));
    assert!(matches!(category_ident(6, e6), NsIdent::Invalid));
    assert!(matches!(category_ident(7, e6), NsIdent::Meta));
    assert!(matches!(category_ident(8, e6), NsIdent::Lore));
    assert!(matches!(category_ident(2, e6), NsIdent::Contributor));
    assert!(matches!(category_ident(99, e6), NsIdent::General));
}

#[test]
fn category_ident_director_for_ai_sites() {
    let e6ai = &Site::E6AI;
    assert!(matches!(category_ident(1, e6ai), NsIdent::Director));
    let blep = &Site::Blep;
    assert!(matches!(category_ident(1, blep), NsIdent::Director));
}

#[test]
fn parse_row_reads_a_posts_csv_record() {
    let headers = csv::StringRecord::from(vec![
        "id",
        "md5",
        "rating",
        "tag_string",
        "source",
        "description",
        "parent_id",
        "file_ext",
    ]);
    let columns = Columns {
        id: column_index(&headers, "id").unwrap(),
        md5: column_index(&headers, "md5").unwrap(),
        file_ext: column_index(&headers, "file_ext"),
        rating: column_index(&headers, "rating"),
        tag_string: column_index(&headers, "tag_string"),
        source: column_index(&headers, "source"),
        description: column_index(&headers, "description"),
        parent_id: column_index(&headers, "parent_id"),
    };
    let record = csv::StringRecord::from(vec![
        "3",
        "0554113FFA2043D3477B86A171D9B087",
        "s",
        "anthro dragon",
        "https://example.com/a\nhttps://example.com/b",
        "",
        "",
        "png",
    ]);

    let row = parse_row(&record, &columns).expect("valid row");
    assert_eq!(row.id, 3);
    // md5s are lowercased so they match the stored FileHashes digests.
    assert_eq!(row.md5, "0554113ffa2043d3477b86a171d9b087");
    assert_eq!(row.file_ext, "png");
    // Newline- and space-separated source lists both split into
    // individual source URLs.
    assert_eq!(row.sources.len(), 2);
    let spaced = csv::StringRecord::from(vec![
        "5",
        "0554113ffa2043d3477b86a171d9b087",
        "s",
        "",
        "https://example.com/a https://example.com/b",
        "",
        "",
        "jpg",
    ]);
    assert_eq!(parse_row(&spaced, &columns).unwrap().sources.len(), 2);
    assert_eq!(row.parent_id, None);

    // A row without a usable md5 is invalid.
    let bad = csv::StringRecord::from(vec!["4", "not-an-md5", "s", "", "", "", "", ""]);
    assert!(parse_row(&bad, &columns).is_none());
}
