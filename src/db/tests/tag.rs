//! Tests for the `tag` module.
//!
//! Extracted from `tag.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `tag` module itself.

use super::*;
use crate::db::TursoDatabase;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

async fn new_test_db() -> Arc<TursoDatabase> {
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("test.db");
    let should_exit = Arc::new(AtomicBool::new(false));
    TursoDatabase::new_with_exit(&db_path, should_exit).await
}

/// The batched skip-if resolver must behave exactly like the sequential
/// `tag_get_file_id` + `file_id_get` pair it replaced:
///
///  * a tag with a relationship to an existing file resolves to that file,
///  * a tag that exists but owns no relationship resolves to nothing,
///  * a tag that does not exist at all resolves to nothing,
///  * a tag spread over several files picks the first file by ascending
///    id, the historical `LIMIT 1` choice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn skip_tag_resolution_matches_only_files_that_exist() {
    let db = new_test_db().await;
    let conn = db.connect().unwrap();

    let skipns = GenericNamespaceObj {
        name: "skipns".into(),
        description: None,
    };
    let otherns = GenericNamespaceObj {
        name: "otherns".into(),
        description: None,
    };
    db.namespace_ensure_set(&HashSet::from([skipns.clone(), otherns.clone()]))
        .await
        .unwrap();

    let storage_id = db
        .file_storage_location_get_or_create(&conn, "test_storage")
        .await
        .unwrap();
    let file_objs: Vec<FileInternal> = (0..2)
        .map(|i| FileInternal {
            id: None,
            hash: format!("skiphash{i:05}"),
            extension: "jpg".into(),
            storage_id,
            size_bytes: Some(1),
        })
        .collect();
    let inserted = db.file_add_bulk(&conn, &file_objs).await.unwrap();
    let (first_file, second_file) = {
        let ids: Vec<u64> = inserted.iter().map(|f| f.id.unwrap()).collect();
        (
            *std::cmp::min(&ids[0], &ids[1]),
            *std::cmp::max(&ids[0], &ids[1]),
        )
    };

    // "skipme" exists in skipns and is attached to both files, so its
    // resolution pins the ascending-file-id rule; "lonely" exists in
    // skipns with no relationship; "ghost" lives only in otherns's
    // namespace partition; "otherns_tag" is a real relationship in a
    // different namespace and must resolve through that arm.
    let skipme = Tag {
        name: "skipme".into(),
        namespace: skipns.clone(),
    };
    let lonely = Tag {
        name: "lonely".into(),
        namespace: skipns.clone(),
    };
    let other_tag = Tag {
        name: "otherns_tag".into(),
        namespace: otherns.clone(),
    };
    let tag_ids = db
        .tag_add_bulk(
            &conn,
            &HashSet::from([skipme.clone(), lonely.clone(), other_tag.clone()]),
        )
        .await
        .unwrap();
    let skipme_id = tag_ids.iter().find(|t| t.name == "skipme").unwrap().id as u64;
    let other_id = tag_ids.iter().find(|t| t.name == "otherns_tag").unwrap().id as u64;

    let mut rels: HashSet<(u64, u64)> = HashSet::new();
    rels.insert((first_file, skipme_id));
    rels.insert((second_file, skipme_id));
    rels.insert((first_file, other_id));
    let deltas = db.relationships_bulk_add(&conn, &rels).await.unwrap();
    db.tag_counts_apply(&deltas, &HashMap::new()).await.unwrap();

    let keys = HashSet::from([
        ("skipns".to_string(), "skipme".to_string()),
        ("skipns".to_string(), "lonely".to_string()),
        ("ghost".to_string(), "never_added".to_string()),
        ("otherns".to_string(), "otherns_tag".to_string()),
    ]);
    let resolved = db.tag_skip_files_get(&keys).await;

    assert_eq!(resolved.len(), 2, "only relationship-bearing tags resolve");
    let skipme_file = resolved
        .get(&("skipns".to_string(), "skipme".to_string()))
        .expect("skipme must resolve");
    assert_eq!(
        skipme_file.id,
        Some(first_file),
        "a tag on several files must pick the first by ascending id"
    );
    let other_file = resolved
        .get(&("otherns".to_string(), "otherns_tag".to_string()))
        .expect("otherns_tag must resolve through its own namespace arm");
    assert_eq!(other_file.id, Some(first_file));
    assert!(
        !resolved.contains_key(&("skipns".to_string(), "lonely".to_string())),
        "a tag with no relationship must be absent, not an error or a skip"
    );
}

/// `tag_move_id_to_id` re-homes every relationship from the source tag onto
/// the destination tag, drops the rows that would duplicate an existing
/// destination relationship, repoints parent edges, transfers the moved count
/// onto the destination (zeroing the emptied source), and leaves the emptied
/// source tag in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tag_move_id_to_id_merges_relationships_and_repoints_parents() {
    let db = new_test_db().await;
    let conn = db.connect().unwrap();

    let general = GenericNamespaceObj {
        name: "Site_General".into(),
        description: None,
    };
    let species = GenericNamespaceObj {
        name: "Site_Species".into(),
        description: None,
    };
    db.namespace_ensure_set(&HashSet::from([general.clone(), species.clone()]))
        .await
        .unwrap();

    let storage_id = db
        .file_storage_location_get_or_create(&conn, "test_storage")
        .await
        .unwrap();
    // Four files. The destination (species) tag already covers file 0, so the
    // move must drop that duplicate rather than violate the (tag_id, file_id)
    // primary key.
    let file_objs: Vec<FileInternal> = (0..4)
        .map(|i| FileInternal {
            id: None,
            hash: format!("movehash{i:05}"),
            extension: "jpg".into(),
            storage_id,
            size_bytes: Some(1),
        })
        .collect();
    let inserted = db.file_add_bulk(&conn, &file_objs).await.unwrap();
    let file_ids: Vec<u64> = inserted.iter().map(|f| f.id.unwrap()).collect();

    // "xenomorph" exists in both namespaces; a parent tag exists only in
    // General and points at the General xenomorph.
    let general_tag = Tag {
        name: "xenomorph".into(),
        namespace: general.clone(),
    };
    let species_tag = Tag {
        name: "xenomorph".into(),
        namespace: species.clone(),
    };
    let parent_tag = Tag {
        name: "parent_of_xeno".into(),
        namespace: general.clone(),
    };
    let tag_ids = db
        .tag_add_bulk(
            &conn,
            &HashSet::from([general_tag.clone(), species_tag.clone(), parent_tag.clone()]),
        )
        .await
        .unwrap();
    let general_ns_id = db.namespace_get(&conn, &general.name).await.unwrap().unwrap();
    let species_ns_id = db.namespace_get(&conn, &species.name).await.unwrap().unwrap();
    let general_id = tag_ids.iter().find(|t| t.name == "xenomorph" && t.namespace_id as u64 == general_ns_id).unwrap().id as u64;
    let species_id = tag_ids.iter().find(|t| t.name == "xenomorph" && t.namespace_id as u64 == species_ns_id).unwrap().id as u64;
    let parent_id = tag_ids.iter().find(|t| t.name == "parent_of_xeno").unwrap().id as u64;

    // General xenomorph -> files 0,1,2 ; species xenomorph -> files 0,3.
    let mut rels: HashSet<(u64, u64)> = HashSet::new();
    for &f in &file_ids[0..3] {
        rels.insert((f, general_id));
    }
    rels.insert((file_ids[0], species_id));
    rels.insert((file_ids[3], species_id));
    let deltas = db.relationships_bulk_add(&conn, &rels).await.unwrap();
    db.tag_counts_apply(&deltas, &HashMap::new()).await.unwrap();

    // Parent edge: parent_of_xeno -> general xenomorph.
    db.parents_bulk_add(
        &conn,
        &[shared_types::TagParents {
            tag_id: parent_id,
            relate_tag_id: general_id,
            limit_to: None,
        }],
    )
    .await
    .unwrap();

    let moved = db.tag_move_id_to_id(&conn, general_id, species_id).await.unwrap();
    // Files 1 and 2 move; file 0 is dropped as a duplicate. So 2 rows moved.
    assert_eq!(moved, 2, "only the non-duplicate rows move");

    // Destination now covers all four files; source has none left.
    let species_files = db.first_file_id_for_tag(&conn, species_id).await.unwrap();
    assert!(species_files.is_some());
    let general_files = db.tag_has_files(&conn, general_id).await.unwrap();
    assert!(!general_files, "source tag must be emptied but not deleted");

    // Source tag row still exists (cleanup is a separate pass).
    assert!(
        db.tag_namespace_id(&conn, general_id).await.unwrap().is_some(),
        "emptied source tag must remain until the cleanup pass"
    );

    // Destination count recomputed to 4 (files 0..3).
    let species_count: i64 = {
        let mut rows = conn
            .query("SELECT count FROM Tags WHERE id = ?1;", (species_id as i64,))
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get(0).unwrap()
    };
    assert_eq!(species_count, 4, "destination count reflects the merged posting list");

    // Source count is zeroed (it has no relationships left), not left stale.
    let general_count: i64 = {
        let mut rows = conn
            .query("SELECT count FROM Tags WHERE id = ?1;", (general_id as i64,))
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get(0).unwrap()
    };
    assert_eq!(general_count, 0, "emptied source tag count is zeroed");

    // Parent edge repointed onto the species tag: parent_of_xeno now relates
    // to the species xenomorph (relate_tag_id = species_id).
    let children = db
        .child_relationships_get(&conn, species_id)
        .await
        .unwrap();
    assert!(
        children.iter().any(|p| p.tag_id == parent_id),
        "parent edge must be repointed to the destination tag"
    );
}
