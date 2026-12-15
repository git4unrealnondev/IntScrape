//! Tests for the `media` module.
//!
//! Extracted from `media.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `media` module itself.

use super::*;

fn parse(input: &str) -> json::JsonValue {
    json::parse(input).unwrap()
}

#[test]
fn prefers_hd() {
    let urls = parse(
        r#"{"hd": "https://media.redgifs.com/A.mp4",
            "sd": "https://media.redgifs.com/A-mobile.mp4",
            "silent": "https://media.redgifs.com/A-silent.mp4"}"#,
    );
    let variant = select_variant(&urls, false, false, true).unwrap();
    assert_eq!(variant.name, "hd");
    assert_eq!(variant.url, "https://media.redgifs.com/A.mp4");
    assert!(variant.has_audio);
}

#[test]
fn falls_back_when_hd_is_missing() {
    let urls = parse(r#"{"sd": "https://media.redgifs.com/A-mobile.mp4"}"#);
    assert_eq!(
        select_variant(&urls, false, false, true).unwrap().name,
        "sd"
    );
}

#[test]
fn silent_mode_prefers_silent_and_clears_audio() {
    let urls = parse(
        r#"{"hd": "https://media.redgifs.com/A.mp4",
            "silent": "https://media.redgifs.com/A-silent.mp4"}"#,
    );
    let variant = select_variant(&urls, true, false, true).unwrap();
    assert_eq!(variant.name, "silent");
    assert!(!variant.has_audio, "silent is muted by definition");
}

#[test]
fn poster_is_only_used_when_allowed_and_needed() {
    let urls = parse(
        r#"{"poster": "https://media.redgifs.com/A-poster.jpg",
            "thumbnail": "https://media.redgifs.com/A-mobile.jpg"}"#,
    );
    assert!(
        select_variant(&urls, false, false, true).is_none(),
        "with stills disallowed a still-only gif must be skipped, not faked"
    );
    let still = select_variant(&urls, false, true, false).unwrap();
    assert_eq!(still.name, STILL_VARIANT);
    assert!(!still.has_audio);
}

#[test]
fn empty_urls_yield_nothing() {
    assert!(select_variant(&parse("{}"), false, true, true).is_none());
    assert!(select_variant(&parse(r#"{"hd": ""}"#), false, true, true).is_none());
}

#[test]
fn reads_extension_from_the_path() {
    assert_eq!(
        extension_for("https://media.redgifs.com/A.mp4").as_deref(),
        Some("mp4")
    );
    assert_eq!(
        extension_for("https://media.redgifs.com/A-poster.jpg?v=2").as_deref(),
        Some("jpg")
    );
    assert_eq!(
        extension_for("https://media.redgifs.com/A").as_deref(),
        None
    );
    assert_eq!(
        extension_for("https://media.redgifs.com/A.").as_deref(),
        None
    );
    assert_eq!(
        extension_for("https://media.redgifs.com/a.b/c").as_deref(),
        None
    );
}
