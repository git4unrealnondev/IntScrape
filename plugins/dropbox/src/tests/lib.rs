//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;

#[test]
fn classifies_share_shapes() {
    assert_eq!(
        classify("https://www.dropbox.com/scl/fi/abc123/file.jpg?rlkey=x&dl=0"),
        Some(Kind::File)
    );
    assert_eq!(
        classify("https://www.dropbox.com/scl/fo/abc123/sub?rlkey=x&dl=0"),
        Some(Kind::Folder)
    );
    assert_eq!(
        classify("https://dropbox.com/s/abcd1234/pic.png?dl=0"),
        Some(Kind::File)
    );
    assert_eq!(
        classify("https://www.dropbox.com/sh/abcd1234/tok?dl=0"),
        Some(Kind::Folder)
    );
    assert_eq!(classify("https://example.com/scl/fi/x"), None);
    // Per-file links live under /scl/fo/ too but have 3 segments -> File.
    assert_eq!(
        classify("https://www.dropbox.com/scl/fo/gise0ez3ebyk0m9dnle05/ADEhkizD6tbHmLFNcqJNCdw/Marciana%20Ver.2%20EN.mp4?rlkey=e39c9e69cqcl1w9ry06e224zs&dl=1"),
        Some(Kind::File)
    );
    // The bare folder share (2 segments) stays a Folder.
    assert_eq!(
        classify("https://www.dropbox.com/scl/fo/gise0ez3ebyk0m9dnle05/AGtvgsR19NOBcV_tr0nj6C?rlkey=e39c9e69cqcl1w9ry06e224zs&dl=0"),
        Some(Kind::Folder)
    );
}

#[test]
fn normalizes_and_trims() {
    assert_eq!(
        normalize_dropbox_url("look https://www.dropbox.com/scl/fi/abc/f.jpg?rlkey=k&dl=0)."),
        Some("https://www.dropbox.com/scl/fi/abc/f.jpg?rlkey=k&dl=0".to_string())
    );
    assert_eq!(normalize_dropbox_url("no link here"), None);
    assert_eq!(
        normalize_dropbox_url("https://www.dropbox.com/scl/fo/lrce6nory4d08sjvt3fji/AFbi4gn_sCvso_u1Vj1Xrcg?rlkey=7kr4e0lulcgc3shtubvtc3v0m&amp;st=5byulzep&amp;dl=0"),
        Some("https://www.dropbox.com/scl/fo/lrce6nory4d08sjvt3fji/AFbi4gn_sCvso_u1Vj1Xrcg?rlkey=7kr4e0lulcgc3shtubvtc3v0m&st=5byulzep&dl=0".to_string())
    );
    assert_eq!(
        normalize_dropbox_url("https://www.dropbox.com/scl/fo/lrce6nory4d08sjvt3fji/AFbi4gn_sCvso_u1Vj1Xrcg?rlkey=7kr4e0lulcgc3shtubvtc3v0m"),
        Some("https://www.dropbox.com/scl/fo/lrce6nory4d08sjvt3fji/AFbi4gn_sCvso_u1Vj1Xrcg?rlkey=7kr4e0lulcgc3shtubvtc3v0m".to_string())
    );
}

#[test]
fn forces_dl_one() {
    assert_eq!(
        with_dl("https://www.dropbox.com/scl/fo/abc?rlkey=k&dl=0"),
        "https://www.dropbox.com/scl/fo/abc?rlkey=k&dl=1"
    );
    assert_eq!(
        with_dl("https://www.dropbox.com/scl/fi/abc/f.jpg"),
        "https://www.dropbox.com/scl/fi/abc/f.jpg?dl=1"
    );
}

#[test]
fn percent_decodes_names() {
    assert_eq!(
        percent_decode("Asuna%202%20-%20Audio%20Fully%20Redone%20%2B%20CV%20Added.mp4"),
        "Asuna 2 - Audio Fully Redone + CV Added.mp4"
    );
}

#[test]
fn builds_files_with_metadata() {
    let urls = vec![
        "https://www.dropbox.com/scl/fi/abc/pic.jpg?rlkey=k&dl=1".to_string(),
        "https://www.dropbox.com/scl/fi/def/clip.mp4?rlkey=k&dl=1".to_string(),
    ];
    let files = build_folder_files(&urls, "https://www.dropbox.com/scl/fo/x?rlkey=k", "");
    assert_eq!(files.len(), 2);
    let names: HashSet<String> = files
        .iter()
        .map(|f| {
            f.tag_list[0]
                .tags
                .iter()
                .find(|t| t.tag.namespace.name == NS_NAME)
                .map(|t| t.tag.name.clone())
                .unwrap()
        })
        .collect();
    assert!(names.contains("pic.jpg"));
    assert!(names.contains("clip.mp4"));
}

#[test]
#[ignore]
fn live_folder_listing() {
    let url = std::env::var("DROPBOX_TEST_URL").expect("DROPBOX_TEST_URL");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let urls = runtime
        .block_on(browser_folder_urls(&url))
        .expect("folder urls");
    eprintln!("found {} file links", urls.len());
    for u in urls.iter().take(8) {
        eprintln!("  {u}");
    }
    assert!(!urls.is_empty());
}
