//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;

#[test]
fn thumbnail_path_is_hash_partitioned_and_created() {
    let base = tempfile::tempdir().unwrap();
    let dbloc = base.path().to_path_buf();
    let data = b"thumbnail-bytes".to_vec();

    let (folder, hash) = make_thumbnail_path(&dbloc, &data);

    // 32-byte SHA-256 rendered as 64 uppercase hex chars.
    assert_eq!(hash.len(), 64);
    assert!(hash.chars().all(|c| c.is_ascii_hexdigit()));
    // Partitioned as base/xx/yy/zz, and the leaf directory now exists.
    let expected = dbloc.join(&hash[0..2]).join(&hash[2..4]).join(&hash[4..6]);
    assert_eq!(folder, expected);
    assert!(folder.is_dir());
}

#[test]
fn thumbnail_path_is_deterministic_and_content_sensitive() {
    let base = tempfile::tempdir().unwrap();
    let dbloc = base.path().to_path_buf();

    let (folder_a, hash_a) = make_thumbnail_path(&dbloc, &b"same".to_vec());
    let (folder_b, hash_b) = make_thumbnail_path(&dbloc, &b"same".to_vec());
    assert_eq!(hash_a, hash_b);
    assert_eq!(folder_a, folder_b);

    let (_, hash_c) = make_thumbnail_path(&dbloc, &b"different".to_vec());
    assert_ne!(hash_a, hash_c);
}

/// Pre-change path builder: `canonicalize(dbloc)` up to twice plus an
/// `exists(base)` per file. Kept only to time against the new one.
fn legacy_make_thumbnail_path(dbloc: &PathBuf, imgdata: &Vec<u8>) -> (PathBuf, String) {
    use sha2::Digest;
    use sha2::Sha256;
    use std::fs::canonicalize;
    use std::fs::create_dir_all;
    let mut hasher = Sha256::new();
    hasher.update(imgdata);
    let hash = hasher
        .finalize()
        .iter()
        .map(|byte| format!("{:02X}", byte))
        .collect::<String>();
    if canonicalize(dbloc).is_err() {
        create_dir_all(dbloc).unwrap();
    }
    let folderpath = canonicalize(dbloc)
        .unwrap()
        .join(&hash[0..2])
        .join(&hash[2..4])
        .join(&hash[4..6]);
    if let Ok(path) = std::fs::exists(folderpath.clone())
        && path
    {
        return (folderpath, hash);
    }
    if let Err(err) = create_dir_all(folderpath.clone()) {
        panic!("Faled to make path at: {} {}", dbloc.to_string_lossy(), err);
    }
    (folderpath, hash)
}

/// Perf guard (run with `--ignored --nocapture`, release for real numbers):
/// times the old per-file `canonicalize` path builder against the new one.
#[test]
#[ignore]
fn bench_thumbnail_path_scale() {
    use std::time::Instant;
    let n = 2_000usize;

    let base_old = tempfile::tempdir().unwrap();
    let dbloc_old = base_old.path().to_path_buf();
    let t = Instant::now();
    for i in 0..n {
        let data = format!("thumb-{i}").into_bytes();
        let _ = legacy_make_thumbnail_path(&dbloc_old, &data);
    }
    let old_e = t.elapsed();

    let base_new = tempfile::tempdir().unwrap();
    let dbloc_new = base_new.path().to_path_buf();
    let t = Instant::now();
    for i in 0..n {
        let data = format!("thumb-{i}").into_bytes();
        let _ = make_thumbnail_path(&dbloc_new, &data);
    }
    let new_e = t.elapsed();

    println!(
        "make_thumbnail_path x{n}: OLD (canonicalize) {old_e:?} | NEW {new_e:?} | {:.1}×",
        old_e.as_secs_f64() / new_e.as_secs_f64().max(1e-9)
    );
    assert!(new_e.as_secs() < 30, "thumbnail path took too long: {new_e:?}");
}
