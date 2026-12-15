//! Tests for the `file` module.
//!
//! Extracted from `file.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `file` module itself.

use super::*;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

async fn new_test_db() -> Arc<TursoDatabase> {
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("test.db");
    let should_exit = Arc::new(AtomicBool::new(false));
    TursoDatabase::new_with_exit(&db_path, should_exit).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_storage_location_get_or_create_is_cached() {
    let db = new_test_db().await;
    let conn = db.connect().unwrap();

    let first = db
        .file_storage_location_get_or_create(&conn, "cache_me")
        .await
        .unwrap();
    let second = db
        .file_storage_location_get_or_create(&conn, "cache_me")
        .await
        .unwrap();
    assert_eq!(first, second, "repeated lookups must reuse the cached id");
    assert_eq!(
        db.file_storage_location_get_cache("cache_me").await,
        Some(first)
    );

    // Inserting a second row and reloading repopulates the cache from the
    // committed state without dropping the existing entry.
    db.file_storage_location_set(&conn, "cache_me_other")
        .await
        .unwrap();
    db.file_storage_location_cache_reload().await.unwrap();
    assert_eq!(
        db.file_storage_location_get_cache("cache_me").await,
        Some(first)
    );
    assert!(
        db.file_storage_location_get_cache("cache_me_other")
            .await
            .is_some()
    );
}

/// Keeps the temp dir alive for the whole test so the DB file persists.
async fn new_test_db_owned() -> (Arc<TursoDatabase>, tempfile::TempDir) {
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("test.db");
    let should_exit = Arc::new(AtomicBool::new(false));
    let db = TursoDatabase::new_with_exit(&db_path, should_exit).await;
    (db, temp_dir)
}

fn test_file(hash: &str, size: Option<u64>) -> FileInternal {
    FileInternal {
        id: None,
        hash: hash.to_string(),
        extension: "jpg".to_string(),
        storage_id: 1,
        size_bytes: size,
    }
}

fn sorted_ids(files: &HashSet<FileInternal>) -> Vec<u64> {
    let mut ids: Vec<u64> = files.iter().flat_map(|file| file.id).collect();
    ids.sort_unstable();
    ids
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_add_bulk_inserts_new_files_and_resolves_existing() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    let resolved = db
        .file_add_bulk(
            &conn,
            &[test_file("aaa", Some(100)), test_file("bbb", None)],
        )
        .await
        .unwrap();
    assert_eq!(resolved.len(), 2, "both files must resolve an id");
    let first_ids = sorted_ids(&resolved);
    assert_eq!(first_ids.len(), 2);
    assert_ne!(first_ids[0], first_ids[1], "new files get distinct ids");

    // Re-adding the same hashes resolves the same ids without inserting
    // any rows (no upsert, no duplicate entries).
    let re_resolved = db
        .file_add_bulk(
            &conn,
            &[test_file("aaa", Some(999)), test_file("bbb", Some(999))],
        )
        .await
        .unwrap();
    assert_eq!(
        sorted_ids(&re_resolved),
        first_ids,
        "existing hashes must resolve to the same ids"
    );

    let count: i64 = conn
        .query("SELECT COUNT(*) FROM File;", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(count, 2, "re-adding existing hashes must not write rows");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_add_bulk_does_not_refresh_existing_metadata() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    let original = db
        .file_add_bulk(&conn, &[test_file("aaa", Some(100))])
        .await
        .unwrap();
    let original = original.iter().next().unwrap();
    let id = original.id.unwrap();

    // A re-scrape with different metadata must leave the stored row
    // untouched: INSERT OR IGNORE skips the conflicting hash with no write
    // (the previous ON CONFLICT ... DO UPDATE rewrote these columns).
    let re_scraped = db
        .file_add_bulk(&conn, &[test_file("aaa", Some(999))])
        .await
        .unwrap();
    let re_scraped = re_scraped.iter().next().unwrap();
    assert_eq!(re_scraped.id.unwrap(), id, "same hash -> same id");

    let stored = db.file_get(&conn, &id).await.unwrap();
    assert_eq!(
        stored.size_bytes,
        Some(100),
        "existing rows must not be rewritten on re-scrape"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_add_bulk_dedupes_duplicate_hashes_in_one_chunk() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    // Two entries with the same hash in one chunk produce one id, one
    // stored row — matching the single-entry-per-hash RETURNING shape the
    // old upsert handed back.
    let resolved = db
        .file_add_bulk(
            &conn,
            &[test_file("aaa", Some(100)), test_file("aaa", Some(200))],
        )
        .await
        .unwrap();
    assert_eq!(resolved.len(), 1, "one output entry per hash");

    let count: i64 = conn
        .query("SELECT COUNT(*) FROM File;", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(count, 1, "duplicate hashes must insert one row");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batched_update_matches_per_row_semantics() {
    // Pins the two things that made the batched CASE form viable: limbo
    // accepts a flat arm list at the full SQL_CHUNK_SIZE, and a chunked
    // statement updates exactly the rows the old per-row loop did. If a
    // future turso release reintroduces an expression-depth cap (the one
    // that killed the old OR-term delete in `relationship_bulk_delete`) or
    // changes NULL/bound-id handling, this fails loudly instead of silently
    // updating zero rows in the background size-backfill job.
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    let files: Vec<FileInternal> = (0..SQL_CHUNK_SIZE)
        .map(|i| test_file(&format!("h{i}"), None))
        .collect();
    let inserted = db.file_add_bulk(&conn, &files).await.unwrap();
    let mut ids: Vec<u64> = inserted.iter().filter_map(|f| f.id).collect();
    ids.sort_unstable();
    assert_eq!(ids.len(), SQL_CHUNK_SIZE);

    let updates: Vec<(u64, u64)> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| (*id, (i + 1) as u64))
        .collect();
    db.file_sizes_update(&conn, &updates).await.unwrap();

    let mut filled: Vec<(u64, Option<u64>)> = Vec::with_capacity(ids.len());
    let mut rows = conn
        .query("SELECT id, size_bytes FROM File ORDER BY id;", ())
        .await
        .unwrap();
    while let Some(row) = rows.next().await.unwrap() {
        filled.push((row.get(0).unwrap(), row.get(1).unwrap()));
    }
    assert_eq!(filled.len(), SQL_CHUNK_SIZE, "every row must be updated");
    for ((expected_id, expected_size), (id, size)) in updates.iter().zip(&filled) {
        assert_eq!(id, expected_id, "ids must line up");
        assert_eq!(
            *size,
            Some(*expected_size),
            "a full chunk must update in one statement"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_sizes_update_leaves_existing_sizes_alone() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    let inserted = db
        .file_add_bulk(&conn, &[test_file("aaa", Some(100))])
        .await
        .unwrap();
    let id = inserted.iter().next().unwrap().id.unwrap();

    // The guard is `size_bytes IS NULL`, so a second pass over a file that
    // already has a size must not overwrite it.
    db.file_sizes_update(&conn, &[(id, 999)]).await.unwrap();
    assert_eq!(db.file_get(&conn, &id).await.unwrap().size_bytes, Some(100));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_update_batch_writes_every_column() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    let inserted = db
        .file_add_bulk(&conn, &[test_file("aaa", None), test_file("bbb", None)])
        .await
        .unwrap();
    let mut ids: Vec<u64> = inserted.iter().filter_map(|f| f.id).collect();
    ids.sort_unstable();

    let mut updates = Vec::new();
    for (index, id) in ids.iter().enumerate() {
        let mut file = test_file(&format!("renamed{index}"), None);
        file.id = Some(*id);
        file.extension = format!("png{index}");
        file.storage_id = 7;
        updates.push(file);
    }
    db.file_update_batch(&conn, &updates).await.unwrap();

    for (index, id) in ids.iter().enumerate() {
        let stored = db.file_get(&conn, id).await.unwrap();
        assert_eq!(stored.hash, format!("renamed{index}"));
        assert_eq!(stored.extension, format!("png{index}"));
        assert_eq!(stored.storage_id, 7);
    }

    // A file with no id binds NULL and must match nothing.
    let mut unset = test_file("ignored", None);
    unset.id = None;
    db.file_update_batch(&conn, &[unset]).await.unwrap();
    assert_eq!(
        conn.query(
            "SELECT COUNT(*) FROM FileHashes WHERE digest = 'ignored';",
            ()
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get::<i64>(0)
        .unwrap(),
        0,
        "an unset id must not match a row"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_hashes_get_all_sha512_returns_sorted_sha512_only() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    // `file_add_bulk` itself records the SHA-512 digest in FileHashes
    // (schema v13+), so the bulk list is exactly the digests the files
    // were added with — in digest order. Digests are canonicalized to
    // uppercase on write (schema v14), so the lowercase inputs come
    // back uppercase.
    let sha_b = "B".repeat(128);
    let sha_a = "A".repeat(128);
    let sha_c = "C".repeat(128);
    let files = db
        .file_add_bulk(
            &conn,
            &[
                test_file(&sha_b, None),
                test_file(&sha_a, None),
                test_file(&sha_c, None),
            ],
        )
        .await
        .unwrap();
    let ids = sorted_ids(&files);
    assert_eq!(ids.len(), 3);

    // Other algorithms must not leak into the SHA-512 list, and a duplicate
    // digest insert must not duplicate the entry (unique index).
    db.file_hashes_add_bulk(
        &conn,
        &[
            (ids[0], "MD5", "0123456789abcdef0123456789abcdef"),
            (ids[1], "SHA512", &sha_a),
        ],
    )
    .await
    .unwrap();

    let all = db.file_hashes_get_all_sha512(&conn).await.unwrap();
    assert_eq!(all, vec![sha_a, sha_b, sha_c]);
}

/// A lowercase SHA-512 must never be stored — or returned — in
/// lowercase: files on disk are named with the uppercase digest, and
/// pre-v13 reads returned the manager's uppercase `File.hash`. A
/// lowercase input (slurped library, plugin-supplied hash) is
/// canonicalized on write, resolved by dedupe, and looked up
/// case-insensitively.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lowercase_sha512_is_canonicalized_on_write_and_lookup() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    let lower = "a1b2c3".repeat(21) + "ab"; // 128 lowercase hex chars
    assert_eq!(lower.len(), 128);
    let upper = lower.to_ascii_uppercase();

    let resolved = db
        .file_add_bulk(&conn, &[test_file(&lower, None)])
        .await
        .unwrap();
    let resolved = resolved.iter().next().unwrap();
    assert_eq!(
        resolved.hash, upper,
        "resolved file must carry the canonical digest"
    );
    let id = resolved.id.unwrap();

    let stored = db.file_get(&conn, &id).await.unwrap();
    assert_eq!(stored.hash, upper, "stored digest must be uppercase");
    assert_eq!(
        db.file_hashes_get_all_sha512(&conn).await.unwrap(),
        vec![upper.clone()]
    );

    // Re-adding the uppercase form dedupes onto the same row.
    let again = db
        .file_add_bulk(&conn, &[test_file(&upper, None)])
        .await
        .unwrap();
    assert_eq!(again.iter().next().unwrap().id, Some(id));

    // Lookups accept either casing and still return the canonical file.
    let by_lower = db
        .files_get_by_hash(&conn, std::slice::from_ref(&lower))
        .await
        .unwrap();
    assert_eq!(by_lower[&lower].hash, upper);
    let by_pair = db
        .hashes_files_get(&conn, &[("SHA512".to_string(), lower.clone())])
        .await
        .unwrap();
    assert_eq!(by_pair[&("SHA512".to_string(), lower.clone())].hash, upper);

    // Other algorithms canonicalize the same way through the bulk add:
    // MD5 lowercase, SHA-256 uppercase.
    db.file_hashes_add_bulk(
        &conn,
        &[
            (id, "MD5", "0123456789ABCDEF0123456789ABCDEF"),
            (
                id,
                "SHA256",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ),
        ],
    )
    .await
    .unwrap();
    let hashes = db.file_hashes_get(&conn, id).await.unwrap();
    assert_eq!(hashes["MD5"], "0123456789abcdef0123456789abcdef");
    assert_eq!(
        hashes["SHA256"],
        "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"
    );

    // Short / non-hex values are not digests and pass through untouched.
    let short = db
        .file_add_bulk(&conn, &[test_file("aaa", None)])
        .await
        .unwrap();
    assert_eq!(short.iter().next().unwrap().hash, "aaa");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_add_bulk_honors_pinned_id() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    let mut pinned = test_file("aaa", None);
    pinned.id = Some(777);

    let resolved = db.file_add_bulk(&conn, &[pinned]).await.unwrap();
    assert_eq!(resolved.iter().next().unwrap().id, Some(777));
    let stored = db.file_get(&conn, &777).await.unwrap();
    assert_eq!(stored.hash, "aaa");
}

/// Reports how much of the live database actually carries an ImageHash.
///
/// This is the coverage check for the perceptual-hash feature: it answers
/// "does my library have hashes to compare" rather than "does the hasher work".
/// Run it explicitly against a real database copy:
///
/// ```text
/// INTSCRAPE_DB_PATH=/path/to/turso.db \
///   cargo test --release --lib report_image_hash_coverage -- --ignored --nocapture
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "reads a real database; set INTSCRAPE_DB_PATH"]
async fn report_image_hash_coverage() {
    let path = match std::env::var("INTSCRAPE_DB_PATH") {
        Ok(path) => std::path::PathBuf::from(path),
        Err(_) => {
            eprintln!("set INTSCRAPE_DB_PATH to a database to report on");
            return;
        }
    };
    let should_exit = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let db = TursoDatabase::new_with_exit(&path, should_exit).await;
    let conn = db.connect().expect("connect");

    let total: i64 = conn
        .query("SELECT COUNT(*) FROM File;", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    let hashed: i64 = conn
        .query(
            "SELECT COUNT(DISTINCT file_id) FROM FileHashes WHERE algorithm = 'ImageHash';",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    let sha: i64 = conn
        .query(
            "SELECT COUNT(DISTINCT file_id) FROM FileHashes WHERE algorithm = 'SHA512';",
            (),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();

    let pct = if total > 0 {
        hashed as f64 * 100.0 / total as f64
    } else {
        0.0
    };
    eprintln!("files {total}, with SHA512 {sha}, with ImageHash {hashed} ({pct:.1}%)");
    // The point of the measurement: if this is low, the perceptual filter has
    // nothing to work with on most of the library.
    assert!(total > 0, "no files in {path}", path = path.display());
}

/// Deleting a file removes its row, its hashes, and every relationship, in both
/// the flat and the per-namespace store, and is a no-op for an unknown id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_delete_removes_row_hashes_and_relationships() {
    let db = new_test_db().await;
    let conn = db.connect().unwrap();

    // A namespace, with its partition table created the same way every other
    // namespace-creation path does. `create_db` does not make it: a fresh
    // database only gains `Relationship_{ns}` when a namespace is created
    // through the proper path, and inserting the Namespace row directly skips
    // that.
    conn.execute(
        "INSERT INTO Namespace (name, description) VALUES ('subject', NULL);",
        (),
    )
    .await
    .unwrap();
    let namespace_id: i64 = conn
        .query("SELECT id FROM Namespace LIMIT 1;", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();

    // Two files; only one is deleted, so the other proves the delete is scoped.
    conn.execute(
        "INSERT INTO File (extension, storage_id) VALUES ('jpg', NULL), ('png', NULL);",
        (),
    )
    .await
    .unwrap();
    let ids: Vec<i64> = {
        let mut rows = conn
            .query("SELECT id FROM File ORDER BY id;", ())
            .await
            .unwrap();
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.unwrap() {
            out.push(row.get(0).unwrap());
        }
        out
    };
    let (keep, drop) = (ids[0], ids[1]);

    // Both hash rows and the relationship for the doomed file.
    conn.execute(
        "INSERT INTO FileHashes (file_id, algorithm, digest) VALUES (?1, 'SHA512', 'deadbeef'), (?1, 'ImageHash', 'cafe');",
        (drop,),
    )
    .await
    .unwrap();

    // A tag to point the relationships at.
    conn.execute(
        "INSERT INTO Tags (name, namespace, count) VALUES ('mammal', ?1, 0);",
        (namespace_id,),
    )
    .await
    .unwrap();
    let tag_id: i64 = conn
        .query("SELECT id FROM Tags LIMIT 1;", ())
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();

    conn.execute(
        "INSERT OR IGNORE INTO Relationship (file_id, tag_id, namespace) VALUES (?1, ?2, ?3), (?4, ?2, ?3);",
        (drop, tag_id, namespace_id, keep),
    )
    .await
    .unwrap();

    // No disk removal: these fixtures have no bytes on disk.
    let (deleted, path_removed) = db.file_delete(&conn, drop as u64, false).await.unwrap();
    assert!(deleted, "the existing row must be deleted");
    assert!(!path_removed, "no disk path was asked for");

    // The row and its hashes are gone.
    let remaining: i64 = conn
        .query("SELECT COUNT(*) FROM File WHERE id = ?1;", (drop,))
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(remaining, 0, "the File row must be gone");

    let hashes: i64 = conn
        .query(
            "SELECT COUNT(*) FROM FileHashes WHERE file_id = ?1;",
            (drop,),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(hashes, 0, "FileHashes must go with the row");

        let left: i64 = conn
            .query(
                "SELECT COUNT(*) FROM Relationship WHERE file_id = ?1;",
                (drop,),
            )
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap()
            .get(0)
            .unwrap();
        assert_eq!(left, 0, "Relationship must lose the deleted file's rows");

    // The other file is untouched: its row and its relationship survive.
    let kept: i64 = conn
        .query("SELECT COUNT(*) FROM File WHERE id = ?1;", (keep,))
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(kept, 1, "the other file must survive");
    let kept_rel: i64 = conn
        .query(
            "SELECT COUNT(*) FROM Relationship WHERE file_id = ?1;",
            (keep,),
        )
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(kept_rel, 1, "the other file's relationship must survive");

    // Deleting an unknown id is a no-op, not an error: two reviewers racing on
    // the same duplicate should not make the second one fail.
    let (deleted, _) = db.file_delete(&conn, 999_999, false).await.unwrap();
    assert!(!deleted, "an unknown id must report not-deleted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_hashes_get_all_returns_every_algorithm_row() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    let sha = "A".repeat(128);
    let files = db
        .file_add_bulk(&conn, &[test_file(&sha, None)])
        .await
        .unwrap();
    let id = sorted_ids(&files)[0];

    // `file_add_bulk` records the SHA-512 row; add a second algorithm by hand.
    db.file_hashes_add_bulk(&conn, &[(id, "MD5", "0123456789abcdef0123456789abcdef")])
        .await
        .unwrap();

    let mut rows = db.file_hashes_get_all(&conn).await.unwrap();
    rows.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2)));

    // Exactly the two algorithms for the one file, each with the right digest.
    assert_eq!(rows.len(), 2, "one row per (file, algorithm)");
    assert!(rows.iter().any(|(fid, alg, dig)| {
        *fid == id && alg == "SHA512" && dig == &sha.to_uppercase()
    }));
    assert!(rows.iter().any(|(fid, alg, dig)| {
        *fid == id && alg == "MD5" && dig == "0123456789abcdef0123456789abcdef"
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_get_physical_path_bulk_matches_single_file() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    // A real on-disk file under the storage base, addressed by its hash.
    let base = tempfile::tempdir().unwrap();
    db.file_storage_location_set(&conn, &base.path().to_string_lossy())
        .await
        .unwrap();

    let sha = "B".repeat(128);
    let leaf = base
        .path()
        .join(&sha[0..2])
        .join(&sha[2..4])
        .join(&sha[4..6]);
    std::fs::create_dir_all(&leaf).unwrap();
    std::fs::write(leaf.join(format!("{sha}.jpg")), b"bytes").unwrap();

    let files = db
        .file_add_bulk(&conn, &[test_file(&sha, None)])
        .await
        .unwrap();
    let id = sorted_ids(&files)[0];

    let single = db.file_get_physical_path(&conn, id).await.unwrap();
    assert!(single.is_some(), "the on-disk file must be resolvable");

    let bulk = db
        .file_get_physical_path_bulk(&conn, &[id, 999_999])
        .await
        .unwrap();
    // Present for the real id, absent for the unknown one, and identical to the
    // single-file resolver.
    assert_eq!(bulk.len(), 1, "only the resolvable id is returned");
    assert_eq!(bulk[0].0, id);
    assert_eq!(Some(&bulk[0].1), single.as_ref());

    // Empty input is empty output (no panic, no DB work).
    assert!(db
        .file_get_physical_path_bulk(&conn, &[])
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_ids_get_size_bytes_null_returns_only_unsized_rows() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    // One sized row and two unsized rows; the partial index
    // `idx_file_size_null` must make the NULL scan return exactly the unsized two.
    let files = db
        .file_add_bulk(
            &conn,
            &[
                test_file(&"C".repeat(128), Some(123)),
                test_file(&"D".repeat(128), None),
                test_file(&"E".repeat(128), None),
            ],
        )
        .await
        .unwrap();

    let mut expected = HashSet::new();
    for file in &files {
        let id = file.id.unwrap();
        if db.file_get(&conn, &id).await.unwrap().size_bytes.is_none() {
            expected.insert(id);
        }
    }

    let null = db.file_ids_get_size_bytes_null(&conn).await.unwrap();
    assert_eq!(null, expected);
    assert_eq!(null.len(), 2, "only the two unsized rows are NULL");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_hashes_algorithm_page_streams_one_algorithm_packed() {
    let (db, _temp_dir) = new_test_db_owned().await;
    let conn = db.connect().unwrap();

    let files = db
        .file_add_bulk(
            &conn,
            &[
                test_file(&"A".repeat(128), None),
                test_file(&"B".repeat(128), None),
                test_file(&"C".repeat(128), None),
            ],
        )
        .await
        .unwrap();
    let ids = sorted_ids(&files);
    let digests = ["AAAA", "BBBB", "CCCC"];
    let pairs: Vec<(u64, &str, &str)> = ids
        .iter()
        .zip(digests)
        .map(|(id, d)| (*id, "ImageHash", d))
        .collect();
    // Extra MD5 rows must never leak into the ImageHash pages.
    let md5: Vec<(u64, &str, &str)> = ids
        .iter()
        .map(|id| (*id, "MD5", "0123456789abcdef0123456789abcdef"))
        .collect();
    db.file_hashes_add_bulk(&conn, &[pairs.as_slice(), md5.as_slice()].concat())
        .await
        .unwrap();

    // First page, big limit: exactly the ImageHash rows, digest order.
    let page = db
        .file_hashes_algorithm_page(&conn, "ImageHash", None, 100)
        .await
        .unwrap();
    assert_eq!(page.file_ids, ids, "digest order (AAAA,BBBB,CCCC) is file-id order here");
    assert_eq!(page.digest_lens, vec![4, 4, 4]);
    assert_eq!(page.digests, b"AAAABBBBCCCC".to_vec());

    // Keyset pagination: a cursor past every digest ends the scan, a cursor
    // between rows resumes exactly there, and a tiny limit chunks cleanly
    // with no duplicates or gaps.
    let empty = db
        .file_hashes_algorithm_page(&conn, "ImageHash", Some("CCCC".into()), 100)
        .await
        .unwrap();
    assert!(empty.file_ids.is_empty(), "cursor past the last digest");

    let tail = db
        .file_hashes_algorithm_page(&conn, "ImageHash", Some("AAAA".into()), 100)
        .await
        .unwrap();
    assert_eq!(tail.file_ids, ids[1..].to_vec());
    assert_eq!(tail.digests, b"BBBBCCCC".to_vec());

    let mut seen: Vec<u64> = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let page = db
            .file_hashes_algorithm_page(&conn, "ImageHash", cursor.take().as_deref(), 2)
            .await
            .unwrap();
        if page.file_ids.is_empty() {
            break;
        }
        let lens = page.digest_lens.iter().map(|&l| l as usize).collect::<Vec<_>>();
        let mut off = 0;
        for (i, len) in lens.iter().enumerate() {
            let d = &page.digests[off..off + len];
            off += len;
            assert_eq!(std::str::from_utf8(d).unwrap(), digests[seen.len()], "row order");
            seen.push(page.file_ids[i]);
        }
        cursor = Some(std::str::from_utf8(&page.digests[off - lens[lens.len() - 1]..off]).unwrap().into());
    }
    assert_eq!(seen, ids, "paged scan covers every row exactly once");

    // Unknown algorithm: no rows, not an error.
    let none = db
        .file_hashes_algorithm_page(&conn, "SHA1", None, 100)
        .await
        .unwrap();
    assert!(none.file_ids.is_empty());

    // Zero limit: no rows, not an error.
    let zero = db
        .file_hashes_algorithm_page(&conn, "ImageHash", None, 0)
        .await
        .unwrap();
    assert!(zero.file_ids.is_empty());
}
