//! Tests for the `parse` module.
//!
//! Extracted from `parse.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `parse` module itself.

use super::*;

fn parse(input: &str) -> json::JsonValue {
    json::parse(input).unwrap()
}

const GIF: &str = r#"{
    "id": "ShrillCourageousComet",
    "userName": "someUploader",
    "createDate": 1790831567,
    "views": 4210,
    "likes": 12,
    "gallery": null,
    "tags": ["Anal", "Creampie"],
    "niches": ["solo"],
    "description": "a clip",
    "duration": 14,
    "width": 1080,
    "height": 1920,
    "hasAudio": true,
    "sexuality": "straight",
    "urls": {
        "hd": "https://media.redgifs.com/ShrillCourageousComet.mp4",
        "poster": "https://media.redgifs.com/ShrillCourageousComet-poster.jpg",
        "html": "https://www.redgifs.com/ifr/shrillcourageouscomet"
    }
}"#;

#[test]
fn gif_becomes_a_file_with_identity_and_value_tags() {
    let (file, tags) = gif_into(&parse(GIF), &Options::default()).unwrap();

    assert!(matches!(
        &file.source,
        Some(FileSource::Url(url))
            if url == "https://media.redgifs.com/ShrillCourageousComet.mp4"
    ));

    let namespaces = file.tag_list[0]
        .tags
        .iter()
        .map(|tag| tag.tag.namespace.name.as_str())
        .collect::<Vec<_>>();
    for expected in [
        "RedgifsGif",
        "RedgifsUser",
        "RedgifsTag",
        "RedgifsMediaUrl",
        "RedgifsFormat",
        "RedgifsEmbedUrl",
        "RedgifsDimensions",
        "RedgifsDuration",
        "RedgifsHasAudio",
    ] {
        assert!(namespaces.contains(&expected), "missing {expected}");
    }

    // The uploader relation must exist.
    assert!(tags.iter().any(|tag| {
        tag.tag.namespace.name == "RedgifsGif"
            && tag.relates_to.as_ref().is_some_and(|rel| {
                rel.tag.namespace.name == "RedgifsUser" && rel.tag.name == "someUploader"
            })
    }));
}

#[test]
fn ids_are_lowercased_and_validated() {
    assert_eq!(
        GifId::parse("ShrillCourageousComet").unwrap().as_str(),
        "shrillcourageouscomet"
    );
    assert_eq!(GifId::parse("  Abc-1  ").unwrap().as_str(), "abc-1");
    assert!(GifId::parse("").is_none());
    assert!(GifId::parse("has space").is_none());
    assert!(GifId::parse("sneaky/../etc").is_none());
    assert!(GifId::parse(&"a".repeat(65)).is_none());
}

#[test]
fn gif_without_a_usable_variant_is_skipped() {
    let gif = parse(r#"{"id": "abc", "urls": {}}"#);
    assert!(gif_into(&gif, &Options::default()).is_none());

    // With stills allowed it becomes a poster download.
    let options = Options {
        allow_still: true,
        ..Default::default()
    };
    assert!(gif_into(
        &parse(
            r#"{"id": "abc", "urls": {"poster": "https://media.redgifs.com/abc-poster.jpg"}}"#
        ),
        &options
    )
    .is_some());
}

#[test]
fn gallery_membership_is_recorded_in_both_directions() {
    let gif = parse(&GIF.replace("\"gallery\": null", "\"gallery\": \"1a0f5dccfaf-0257\""));
    let (_, tags) = gif_into(&gif, &Options::default()).unwrap();

    assert!(
        tags.iter().any(|tag| {
            tag.tag.namespace.name == "RedgifsGif"
                && tag
                    .relates_to
                    .as_ref()
                    .is_some_and(|rel| rel.tag.namespace.name == "RedgifsGallery")
        }),
        "gif must relate to its gallery"
    );
    assert!(
        tags.iter().any(|tag| {
            tag.tag.namespace.name == "RedgifsGallery"
                && tag
                    .relates_to
                    .as_ref()
                    .is_some_and(|rel| rel.tag.namespace.name == "RedgifsGif")
        }),
        "gallery must relate back to the gif"
    );
}

#[test]
fn anonymous_uploads_share_one_user_tag() {
    let gif = parse(r#"{"id": "abc", "userName": "", "urls": {"hd": "https://m/a.mp4"}}"#);
    let (_, tags) = gif_into(&gif, &Options::default()).unwrap();
    assert!(tags.iter().any(|tag| {
        tag.tag.namespace.name == "RedgifsGif"
            && tag
                .relates_to
                .as_ref()
                .is_some_and(|rel| rel.tag.name == "unknown")
    }));
}

#[test]
fn gallery_entries_become_followup_jobs_and_dedupe() {
    let gifs = [
        parse(r#"{"id": "a1", "gallery": "gal-1"}"#),
        parse(r#"{"id": "a2", "gallery": "gal-1"}"#),
        parse(r#"{"id": "b1", "gallery": "gal-2"}"#),
        parse(r#"{"id": "c1", "gallery": null}"#),
    ];
    let refs: Vec<&json::JsonValue> = gifs.iter().collect();

    let jobs = gallery_jobs(&refs, &Options::default());
    assert_eq!(jobs.len(), 2, "one job per gallery, not per entry");

    // Every gallery job skips itself when its first member is held.
    for job in &jobs {
        assert_eq!(job.skip_conditions.len(), 1);
    }
}

#[test]
fn gallery_jobs_can_be_forced_to_refresh() {
    let gifs = [parse(r#"{"id": "a1", "gallery": "gal-1"}"#)];
    let refs: Vec<&json::JsonValue> = gifs.iter().collect();
    let options = Options {
        refresh_galleries: true,
        ..Default::default()
    };
    assert!(gallery_jobs(&refs, &options)[0].skip_conditions.is_empty());
}

#[test]
fn gallery_members_carry_their_position() {
    let (file, tags) = gallery_member_into(&parse(GIF), 3, &Options::default()).unwrap();
    assert!(tags.iter().any(|tag| {
        tag.tag.namespace.name == "RedgifsGalleryPosition" && tag.tag.name == "3"
    }));
    assert!(
        file.tag_list[0]
            .tags
            .iter()
            .any(|tag| tag.tag.namespace.name == "RedgifsGalleryPosition")
    );
}

#[test]
fn gallery_member_list_is_bounded() {
    let members = (0..(MAX_GALLERY_MEMBERS + 50))
        .map(|i| parse(&format!(r#"{{"id": "a{i}"}}"#)))
        .collect();
    assert_eq!(bounded_members(members).len(), MAX_GALLERY_MEMBERS);
}

#[test]
fn absurd_dimensions_are_rejected() {
    let gif = parse(&GIF.replace("\"width\": 1080", "\"width\": 999999"));
    let (_, tags) = gif_into(&gif, &Options::default()).unwrap();
    assert!(
        !tags
            .iter()
            .any(|tag| tag.tag.namespace.name == "RedgifsDimensions")
    );
}

#[test]
fn missing_duration_is_recorded_explicitly() {
    let gif = parse(&GIF.replace("\"duration\": 14", "\"duration\": null"));
    let (_, tags) = gif_into(&gif, &Options::default()).unwrap();
    assert!(
        tags.iter().any(|tag| {
            tag.tag.namespace.name == "RedgifsDuration" && tag.tag.name == "None"
        })
    );
}

#[test]
fn long_descriptions_are_truncated() {
    let long = "x".repeat(MAX_TEXT_LEN + 500);
    let gif = parse(&GIF.replace("a clip", &long));
    let (_, tags) = gif_into(&gif, &Options::default()).unwrap();
    let description = tags
        .iter()
        .find(|tag| tag.tag.namespace.name == "RedgifsDescription")
        .expect("description tag");
    assert!(description.tag.name.len() <= MAX_TEXT_LEN + 4);
}

#[test]
fn malformed_gif_objects_are_skipped_not_panicked() {
    for input in ["{}", r#"{"id": ""}"#, r#"{"id": 12}"#, "null", "[]"] {
        let _ = gif_into(&parse(input), &Options::default());
        let _ = gallery_jobs(&[&parse(input)], &Options::default());
    }
}
