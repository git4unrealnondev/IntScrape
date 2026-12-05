//! Migration tests. These build a v14-shaped database by hand and run the
//! upgrade, because the backfill's pagination is the part that can fail
//! silently: a cursor that does not advance re-reads the first chunk
//! forever, and one that skips rows leaves relationships missing.

use super::*;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use turso::Builder;

async fn temp_db_path(label: &str) -> std::path::PathBuf {
    let dir = tempfile::tempdir().unwrap();
    // Leak the guard: the path has to outlive the call, and the test
    // process cleans /tmp anyway.
    let path = dir.keep();
    path.join(format!("intscrape-mig-{label}-{}.db", std::process::id()))
}

fn remove_db(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    for suffix in ["-log", "-wal", "-shm"] {
        let mut side = path.to_path_buf().into_os_string();
        side.push(suffix);
        let _ = std::fs::remove_file(std::path::PathBuf::from(side));
    }
}

/// A v14 database: namespaces, tags, files, and per-namespace relationship
/// partitions with no flat `Relationship` table.
async fn build_v14(path: &std::path::Path, namespaces: usize, rows_per_ns: u64) {
    remove_db(path);
    let db = Builder::new_local(&path.to_string_lossy())
        .experimental_index_method(true)
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    conn.pragma_update("journal_mode", "'mvcc'").await.unwrap();

    let mut ddl = String::from(
        "CREATE TABLE Namespace (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, description TEXT);
         CREATE TABLE Tags (
             id INTEGER PRIMARY KEY,
             name TEXT NOT NULL,
             namespace INTEGER NOT NULL,
             count INTEGER NOT NULL DEFAULT 0,
             UNIQUE(name, namespace));
         CREATE TABLE File (id INTEGER PRIMARY KEY NOT NULL, extension TEXT,
             storage_id INTEGER, size_bytes INTEGER);
         CREATE TABLE Settings (name TEXT PRIMARY KEY, description TEXT, num INTEGER, param TEXT);
         CREATE TABLE FileStorageLocations (id INTEGER PRIMARY KEY, location TEXT NOT NULL UNIQUE);
         CREATE TABLE FileHashes (file_id INTEGER NOT NULL, algorithm TEXT NOT NULL, digest TEXT NOT NULL,
             PRIMARY KEY (file_id, algorithm));
         CREATE TABLE dead_urls (url TEXT PRIMARY KEY);
         CREATE TABLE Jobs (id INTEGER PRIMARY KEY NOT NULL, time INTEGER NOT NULL,
             reptime INTEGER NOT NULL, priority INTEGER NOT NULL,
             is_running BOOL NOT NULL DEFAULT False, recreation TEXT NOT NULL,
             site TEXT NOT NULL, param TEXT NOT NULL, user_data TEXT NOT NULL);
          CREATE TABLE Parents (
              id INTEGER PRIMARY KEY,
              tag_id INTEGER NOT NULL,
              relate_tag_id INTEGER NOT NULL,
              limit_to INTEGER NOT NULL DEFAULT -1,
              CHECK (tag_id != relate_tag_id));
          CREATE INDEX idx_parents_rel ON Parents (relate_tag_id, tag_id, limit_to);
          CREATE INDEX idx_parents_lim ON Parents (limit_to, tag_id, relate_tag_id);
          CREATE UNIQUE INDEX idx_unique_parents ON Parents (tag_id, relate_tag_id, limit_to);",
    );
    // The partition table name is the *namespace row id*, which is
    // 1-based, not a zero-based loop index.
    for ns in 1..=namespaces {
        ddl.push_str(&format!(
            "CREATE TABLE Relationship_{ns} (
                 file_id INTEGER NOT NULL,
                 tag_id INTEGER NOT NULL,
                 PRIMARY KEY (tag_id, file_id));
             CREATE INDEX idx_Relationship_{ns}_tag_file
                 ON Relationship_{ns} (file_id);"
        ));
    }
    conn.execute_batch(&ddl).await.unwrap();

    for ns in 1..=namespaces {
        conn.execute(
            "INSERT INTO Namespace (id, name) VALUES (?1, ?2);",
            turso::params_from_iter([
                turso::Value::from(ns as i64),
                turso::Value::from(format!("ns{}", ns - 1)),
            ]),
        )
        .await
        .unwrap();
    }
    for ns in 1..=namespaces {
        for row in 0..rows_per_ns {
            // Ids must be unique across the whole fixture: the backfill
            // dedupes on the flat table's (tag_id, file_id) primary key,
            // so reusing an id in two partitions would silently drop rows.
            let tag_id = (ns as i64 - 1) * rows_per_ns as i64 + row as i64 + 1;
            let file_id = (ns as i64 - 1) * rows_per_ns as i64 + row as i64 + 1;
            conn.execute(
                "INSERT OR IGNORE INTO Tags (id, name, namespace) VALUES (?1, ?2, ?3);",
                turso::params_from_iter([
                    turso::Value::from(tag_id),
                    turso::Value::from(format!("tag{tag_id}")),
                    turso::Value::from(ns as i64),
                ]),
            )
            .await
            .unwrap();
            conn.execute(
                &format!(
                    "INSERT OR IGNORE INTO Relationship_{ns} (file_id, tag_id) VALUES (?1, ?2);"
                ),
                turso::params_from_iter([
                    turso::Value::from(file_id),
                    turso::Value::from(tag_id),
                ]),
            )
            .await
            .unwrap();
        }
    }
    // Mark the schema so `check_db` knows it has to run 14 -> 15.
    conn.execute(
        "INSERT INTO Settings (name, description, num, param)
         VALUES ('SYSTEM_VERSION', NULL, 14, NULL);",
        (),
    )
    .await
    .unwrap();
}

/// The 14 -> 15 backfill must copy every row, across a chunk boundary, and
/// stamp each with the namespace its partition belongs to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn migration_14_to_15_backfills_every_partition_row() {
    // Shrink the backfill chunk so the pagination cursor has to advance more
    // than once without inserting a million rows. The production default is
    // ~1m; the env var only affects this process's migration calls.
    // SAFETY: single-threaded test setup; the env var is process-local and
    // only this test reads it (the no-partition test never reaches the loop).
    unsafe { std::env::set_var("INTSCRAPE_BACKFILL_CHUNK_ROWS", "1000") };
    // Deliberately more rows than one chunk so the pagination cursor has to
    // advance more than once.
    let rows_per_ns = 1000u64 * 2 + 7;
    let namespaces = 3;
    let path = temp_db_path("backfill").await;
    build_v14(&path, namespaces, rows_per_ns).await;

    let should_exit = Arc::new(AtomicBool::new(false));
    let db = TursoDatabase::new_with_exit(&path, should_exit).await;
    let conn = db.connect().unwrap();

    // The migration ran during `new_with_exit` (check_db).
    let version: i64 = {
        let mut rows = conn
            .query(
                "SELECT num FROM Settings WHERE name = 'SYSTEM_VERSION';",
                (),
            )
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get(0).unwrap()
    };
    assert_eq!(
        version,
        crate::DB_VERSION as i64,
        "the migration must record the latest version"
    );

    let total: i64 = {
        let mut rows = conn
            .query("SELECT COUNT(*) FROM Relationship;", ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get(0).unwrap()
    };
    assert_eq!(
        total,
        (rows_per_ns * namespaces as u64) as i64,
        "every partition row must be backfilled"
    );

    // The two secondary indexes must exist after the backfill (built in one
    // shot after the copy, not maintained per row during it).
    for idx in ["idx_relationship_file_tag", "idx_relationship_namespace"] {
        let present: i64 = {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM sqlite_master
                     WHERE type = 'index' AND name = ?1;",
                    turso::params_from_iter([turso::Value::from(idx.to_string())]),
                )
                .await
                .unwrap();
            rows.next().await.unwrap().unwrap().get(0).unwrap()
        };
        assert_eq!(present, 1, "migration must create index {idx}");
    }

    // Every row must carry its partition's namespace, which is what keeps
    // the per-namespace recount scoped.
    for ns_id in 1..=namespaces as i64 {
        let scoped: i64 = {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM Relationship WHERE namespace = ?1;",
                    turso::params_from_iter([turso::Value::from(ns_id)]),
                )
                .await
                .unwrap();
            rows.next().await.unwrap().unwrap().get(0).unwrap()
        };
        assert_eq!(
            scoped, rows_per_ns as i64,
            "namespace {ns_id} must backfill {} rows",
            rows_per_ns
        );
    }

    // Re-running must be a no-op, not a duplicate.
    let db2 = TursoDatabase::new_with_exit(&path, Arc::new(AtomicBool::new(false))).await;
    let conn2 = db2.connect().unwrap();
    let total2: i64 = {
        let mut rows = conn2
            .query("SELECT COUNT(*) FROM Relationship;", ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get(0).unwrap()
    };
    assert_eq!(total2, total, "a re-run must not duplicate rows");

    unsafe { std::env::remove_var("INTSCRAPE_BACKFILL_CHUNK_ROWS") };
    remove_db(&path);
}

/// A database that has never had partitions (fresh v15 shape) must not be
/// disturbed by the migration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn migration_14_to_15_is_a_no_op_without_partitions() {
    let path = temp_db_path("nopart").await;
    remove_db(&path);
    let should_exit = Arc::new(AtomicBool::new(false));
    let db = TursoDatabase::new_with_exit(&path, should_exit).await;
    let conn = db.connect().unwrap();
    let total: i64 = {
        let mut rows = conn
            .query("SELECT COUNT(*) FROM Relationship;", ())
            .await
            .unwrap();
        rows.next().await.unwrap().unwrap().get(0).unwrap()
    };
    assert_eq!(total, 0);
    remove_db(&path);
}
