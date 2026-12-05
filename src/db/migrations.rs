use turso::{Connection, Result};

use crate::db::TursoDatabase;

/// Rows per autocommit transaction in the 14->15 relationship backfill.
///
/// Under MVCC every inserted row version (full payload) is held in memory until
/// its transaction commits, so this is the peak-memory knob for the migration:
/// ~1m rows keeps peak RAM in the tens of MB while amortizing commit cost over
/// a large batch. A whole-partition single-statement copy (the previous
/// behaviour) grew memory with the library and OOM-killed the server at ~170 GB.
///
/// `INTSCRAPE_BACKFILL_CHUNK_ROWS` overrides it (tests shrink it to exercise
/// multi-chunk pagination without inserting a million rows).
fn backfill_chunk_rows() -> i64 {
    const DEFAULT: i64 = 1_000_000;
    std::env::var("INTSCRAPE_BACKFILL_CHUNK_ROWS")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT)
}

impl TursoDatabase {
    ///
    /// Updatees the db from version 6 to 7
    ///
    pub(in crate::db) async fn update_db_6_to_7(&self, conn: &Connection) -> Result<()> {
        conn.execute_batch(
            "
ALTER TABLE Parents RENAME TO Parents_old;
DROP INDEX IF EXISTS idx_tags_fts;
DROP INDEX IF EXISTS idx_parents_rel;
DROP INDEX IF EXISTS idx_unique_parents_null_safe;
DROP TABLE IF EXISTS Tags_Popular;
",
        )
        .await?;

        // Create the v1 Parents table with ONLY its rowid PK. The two indexes
        // are built after the copy below (bulk load, then index) — maintaining
        // them per row during the copy was the dominant cost. The PK/rowid and
        // CHECK stay so the copy is validated.
        conn.execute_batch(
            "CREATE TABLE Parents (
                id INTEGER PRIMARY KEY,
                tag_id INTEGER NOT NULL,
                relate_tag_id INTEGER NOT NULL,
                limit_to INTEGER,

                FOREIGN KEY (tag_id) REFERENCES Tags(id) ON DELETE CASCADE ON UPDATE CASCADE,
                FOREIGN KEY (relate_tag_id) REFERENCES Tags(id) ON DELETE CASCADE ON UPDATE CASCADE,
                FOREIGN KEY (limit_to) REFERENCES Tags(id) ON DELETE SET NULL ON UPDATE CASCADE,

                CHECK (tag_id != relate_tag_id)
            );",
        )
        .await?;

        conn.execute_batch(
            "INSERT INTO Parents (tag_id, relate_tag_id, limit_to)
             SELECT tag_id, relate_tag_id, limit_to FROM Parents_old;
             DROP TABLE Parents_old;",
        )
        .await?;

        // Copy done: build the v1 indexes in one shot each.
        conn.execute_batch(
            "CREATE INDEX idx_parents_rel ON Parents (relate_tag_id);
             CREATE UNIQUE INDEX idx_unique_parents_null_safe
                 ON Parents (tag_id, relate_tag_id, IFNULL(limit_to, -1));",
        )
        .await?;

        self.table_create_tags_popular_v1(conn).await?;

        conn.execute_batch(
            "INSERT INTO Tags_Popular (tag_id, name) SELECT id, name FROM Tags WHERE count >= 5;",
        )
        .await?;

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(7),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    /// Updates the db from version 7 to 8.
    ///
    /// A v7 database can be carrying a full-table FTS index on `Tags` (an older
    /// `table_create_tags_popular_v1` created one) next to the `Tags_Popular`
    /// shadow index. Search is served entirely by the shadow, so that index was
    /// pure write tax: turso's FTS index method builds a whole immutable
    /// Tantivy segment per statement flush, which made every tag insert in the
    /// scraper tags phase ~2.6x slower and logged `save metas` from inside
    /// tantivy once per chunk. The shadow rows themselves are untouched, and
    /// the shadow's canonical index is left in place — only the stray
    /// full-table index and the duplicate `idx_tags_popular_fts` name go.
    ///
    /// Rebuilding/re-marking the shadow is deliberately left to the boot-time
    /// `table_ensure_tags_popular`, which is idempotent and also covers
    /// databases that never reached this version. Both are safe in either
    /// order.
    pub(in crate::db) async fn update_db_7_to_8(&self, conn: &Connection) -> Result<()> {
        // `idx_tags_fts` is the canonical name for the *shadow* index, so it
        // must only be dropped when it is actually attached to `Tags`.
        let stray_on_tags: i64 = {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT EXISTS(
                         SELECT 1 FROM sqlite_master
                         WHERE type = 'index'
                           AND LOWER(name) = 'idx_tags_fts'
                           AND LOWER(tbl_name) = 'tags'
                     )",
                )
                .await?;
            stmt.query_row(()).await?.get(0)?
        };
        if stray_on_tags != 0 {
            log::info!(
                "Migration 7->8: dropping stray full-table FTS index idx_tags_fts on Tags \
                 (tag search is served by the Tags_Popular shadow)."
            );
            conn.execute_batch("DROP INDEX IF EXISTS idx_tags_fts;")
                .await?;
        }
        // Legacy duplicate FTS index over the same shadow rows. Two FTS indexes
        // on one small table double every shadow write for no read benefit.
        conn.execute_batch("DROP INDEX IF EXISTS idx_tags_popular_fts;")
            .await?;

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(8),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    /// Updates the db from version 8 to 9.
    /// An v8 database carries `idx_file_hash` and `idx_namespace`, which
    /// duplicate the unique indexes SQLite already builds for the `UNIQUE`
    /// `File.hash` and `Namespace.name` columns. The planner never selects
    /// them — `EXPLAIN QUERY PLAN` resolves both lookups to
    /// `sqlite_autoindex_File_1` / `sqlite_autoindex_Namespace_1` — so they
    /// were pure write tax: every `File` insert and every hash `UPDATE`
    /// maintained a second byte-identical b-tree for no read benefit.
    ///
    /// Set-based and restart-safe (`DROP INDEX IF EXISTS`), and a no-op on a
    /// database already created without them. The indexes are not the only
    /// path to those columns' uniqueness, so dropping them cannot relax the
    /// `UNIQUE` constraints.
    pub(in crate::db) async fn update_db_8_to_9(&self, conn: &Connection) -> Result<()> {
        log::info!(
            "Migration 8->9: dropping idx_file_hash and idx_namespace \
             (both duplicate an index the UNIQUE constraints already create)."
        );
        self.drop_redundant_indexes(conn).await?;

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(9),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    /// Updates the db from version 9 to 10.
    ///
    /// Re-stores `Parents` around what the probes and list reads actually
    /// need. Measured in `db_bench_parents_store` (release, MVCC, fresh db per
    /// variant, 100k edges):
    ///
    /// ```text
    ///                       novel   re-add  fwd   rev    exact
    /// A v9 (expr key + rel)  14.70    3.56  56.4  47.7    44.4
    /// v10 (plain + covering) 13.17    3.33  43.4  43.7    23.1
    /// ```
    ///
    /// - `limit_to` switches from nullable to `NOT NULL DEFAULT -1`. That
    ///   replaces the `IFNULL(limit_to, -1)` *expression* dedupe index with a
    ///   plain composite key, so inserts stop recomputing the expression
    ///   (novel inserts ~10% faster, exact triple probes ~2x faster) and the
    ///   forward list becomes an index-only read. Tag ids are rowids that
    ///   start at 1, so `-1` is an unambiguous "no limit tag".
    /// - `idx_parents_rel` grows to `(relate_tag_id, tag_id, limit_to)` so
    ///   reverse reads (`child_relationships_get`,
    ///   `parent_relate_limit_exists`) stop hopping through the rowid to the
    ///   table b-tree.
    ///
    /// The copy is set-based and deduplicates on the same effective key the
    /// v9 expression index used (`IFNULL(limit_to, -1)`), so a NULL-limit row
    /// from any older generation and the sentinel encoding collapse to one
    /// row. Without-rowid storage was evaluated and is not available: turso
    /// 0.8.2 rejects `CREATE INDEX` on `WITHOUT ROWID` tables, and the reverse
    /// direction needs a secondary index.
    pub(in crate::db) async fn update_db_9_to_10(&self, conn: &Connection) -> Result<()> {
        log::info!(
            "Migration 9->10: rebuilding Parents with the sentinel limit_to and a covering reverse index."
        );
        // `idx_parents_lim` is dropped for the same reason as the others:
        // it follows the renamed table, and `table_create_parents_v2`
        // recreates it under the same name, which would collide
        // ("index already exists") on any database that still carries it.
        // `idx_parents_rel_lim` is in the same boat: v2 recreates it too.
        conn.execute_batch(
            "ALTER TABLE Parents RENAME TO Parents_old;
             DROP INDEX IF EXISTS idx_parents_rel;
             DROP INDEX IF EXISTS idx_parents_rel_lim;
             DROP INDEX IF EXISTS idx_unique_parents_null_safe;
             DROP INDEX IF EXISTS idx_unique_parents;
             DROP INDEX IF EXISTS idx_parents_lim;",
        )
        .await?;

        // Create the v2 Parents table with ONLY its rowid PK. The three indexes
        // are built after the copy below (bulk load, then index).
        conn.execute_batch(
            "CREATE TABLE Parents (
                id INTEGER PRIMARY KEY,
                tag_id INTEGER NOT NULL,
                relate_tag_id INTEGER NOT NULL,
                limit_to INTEGER NOT NULL DEFAULT -1,

                FOREIGN KEY (tag_id) REFERENCES Tags(id) ON DELETE CASCADE ON UPDATE CASCADE,
                FOREIGN KEY (relate_tag_id) REFERENCES Tags(id) ON DELETE CASCADE ON UPDATE CASCADE,

                CHECK (tag_id != relate_tag_id)
            );",
        )
        .await?;

        conn.execute_batch(
            "INSERT INTO Parents (tag_id, relate_tag_id, limit_to)
             SELECT tag_id, relate_tag_id, IFNULL(limit_to, -1)
             FROM Parents_old
             GROUP BY tag_id, relate_tag_id, IFNULL(limit_to, -1);

             DROP TABLE Parents_old;",
        )
        .await?;

        // Copy done: build the v2 indexes in one shot each.
        conn.execute_batch(
            "CREATE INDEX idx_parents_rel ON Parents (relate_tag_id, tag_id, limit_to);
             CREATE INDEX idx_parents_lim ON Parents (limit_to, tag_id, relate_tag_id);
             CREATE UNIQUE INDEX idx_unique_parents ON Parents (tag_id, relate_tag_id, limit_to);",
        )
        .await?;

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(10),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    /// Updates the db from version 10 to 11.
    ///
    /// The `Tags` table had no index on `namespace` — the `UNIQUE(name,
    /// namespace)` index cannot serve a `WHERE namespace = ?` probe because
    /// namespace is its second column. Every namespace-scoped read (thread
    /// listing, board totals, tag-id fetches) full-scanned the table, which
    /// cost 30-90s on production archives with millions of tags. This adds a
    /// plain b-tree on `namespace` so those reads become index lookups.
    pub(in crate::db) async fn update_db_10_to_11(&self, conn: &Connection) -> Result<()> {
        log::info!(
            "Migration 10->11: adding idx_tags_namespace to Tags \
             (namespace lookups previously full-scanned the table)."
        );
        conn.execute_batch("CREATE INDEX IF NOT EXISTS idx_tags_namespace ON Tags (namespace);")
            .await?;

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(11),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    /// Updates the db from version 12 to 13.
    ///
    /// Moves the SHA-512 digest off `File` (where it was stored as the
    /// `hash` column, duplicated in `FileHashes` under `SHA512`) and onto
    /// `FileHashes` alone, keyed by `file_id`:
    ///
    /// 1. Backfill missing `SHA512` rows from `File.hash` (files whose
    ///    digest was already recorded are untouched; `NULL`/empty hashes
    ///    have no digest to backfill and stay hash-less, exactly as before).
    /// 2. Rebuild `File` without the column. `ALTER TABLE ... DROP COLUMN`
    ///    cannot be used here (Turso rejects dropping a `UNIQUE` column),
    ///    and renaming `File` first would repoint `FileHashes`' foreign
    ///    key at the old name, so the new table is created first, filled,
    ///    then the old one dropped and the new one renamed into place —
    ///    `FileHashes`' `REFERENCES File(id)` text resolves to the new
    ///    table throughout (foreign-key enforcement is off in this
    ///    backend, so the brief dangling window is inert).
    /// 3. No explicit indexes existed on the old `File` besides the hash
    ///    unique autoindex (removed with the column, by design), so there
    ///    is nothing to recreate.
    pub(in crate::db) async fn update_db_12_to_13(&self, conn: &Connection) -> Result<()> {
        log::info!(
            "Migration 12->13: moving File.hash into FileHashes (SHA512) and dropping the column."
        );
        // A database created fresh by a v13 binary and then pinned back to
        // v12 for testing already has the new shape: there is no `hash`
        // column to move. Detect that instead of failing on every boot
        // migration step that runs through 12 -> 13.
        let has_hash_column: bool = {
            let mut stmt = conn
                .prepare(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info('File') WHERE name = 'hash');",
                )
                .await?;
            stmt.query_row(()).await?.get::<bool>(0)?
        };
        if has_hash_column {
            // Canonicalize to uppercase first: a pre-existing lowercase
            // `FileHashes` SHA512 row (slurped library, plugin-supplied
            // identifying hash) must not shadow the uppercase `File.hash`
            // that every pre-v13 read returned. `INSERT OR IGNORE` alone
            // kept the old row (the `(file_id, algorithm)` primary key
            // conflicts) and then dropped `File.hash`, so `file_get`
            // started returning the lowercase digest. `UPDATE OR IGNORE`
            // skips only a row whose uppercased digest would collide with
            // a case-variant twin on the unique index — such a twin keeps
            // its existing digest rather than failing the migration.
            // The backfill likewise uppercases, matching the canonical
            // form `file_hashes_add_bulk` now enforces.
            conn.execute_batch(
                "UPDATE OR IGNORE FileHashes SET digest = UPPER(digest)
                 WHERE algorithm = 'SHA512';
                 INSERT OR IGNORE INTO FileHashes (file_id, algorithm, digest)
                 SELECT id, 'SHA512', UPPER(hash) FROM File
                 WHERE hash IS NOT NULL AND hash <> '';",
            )
            .await?;

            conn.execute_batch(
                "CREATE TABLE File_new
                 (id INTEGER PRIMARY KEY NOT NULL,
                  extension TEXT,
                  storage_id INTEGER,
                  size_bytes INTEGER,
                  FOREIGN KEY (storage_id) REFERENCES FileStorageLocations(id)
                      ON DELETE CASCADE ON UPDATE CASCADE);
                 INSERT INTO File_new (id, extension, storage_id, size_bytes)
                     SELECT id, extension, storage_id, size_bytes FROM File;
                 DROP TABLE File;
                 ALTER TABLE File_new RENAME TO File;",
            )
            .await?;
        }

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(13),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    /// Updates the db from version 13 to 14.
    ///
    /// Canonicalizes stored hex digests to the casing the rest of the
    /// codebase already uses: SHA-1/SHA-256/SHA-512 uppercase (files on
    /// disk are named with the uppercase SHA-512), MD5 lowercase.
    /// A v13 binary could store — and, since v13 reads join
    /// `FileHashes`, return — a lowercase SHA-512 digest verbatim from
    /// a slurped library or a plugin-supplied identifying hash.
    /// `UPDATE OR IGNORE` leaves a row whose canonical digest would
    /// collide with a case-variant twin on the
    /// `(algorithm, digest)` unique index untouched instead of failing
    /// the migration; the twins keep their existing digest.
    /// Updates the db from version 14 to 15.
    ///
    /// Adds the flat `Relationship` table and backfills it from every
    /// legacy `Relationship_{ns}` partition.
    ///
    /// The partitions were introduced so the *import* path could filter rows
    /// per namespace without scanning: the slurp's own notes record ~9.5
    /// hours of source reads against a single shared table. They never
    /// helped the read path -- a file's tags can live in any namespace, so
    /// every partition had to be probed anyway, through a `UNION ALL` whose
    /// SQL text grew with the namespace count. Measured against a 32-arm
    /// fixture, the flat table answers the same lookup 22x-236x faster, and
    /// it writes ~17% faster too.
    ///
    /// The legacy partitions are **kept in the schema** for one release, and
    /// backfilled above, so a rollback does not need a restore. The default
    /// write mode is `single`: only the flat table is written, which is the
    /// point of the migration. Flip `relationship_write_mode` to `dual` to
    /// keep the partitions in step (and `relationship_read_mode` to `legacy`
    /// to read them) -- but note that a rollback needs the partitions
    /// refilled first, since rows written under `single` never reached them.
    ///
    /// The backfill is set-based and restartable: one
    /// `INSERT OR IGNORE ... SELECT ... WHERE rowid > ? AND rowid <= ?` per
    /// chunk, with the namespace as a literal per arm. Conflicts on the flat
    /// table's primary key make a re-run a no-op, and each chunk is its own
    /// autocommit transaction, so a restart mid-copy resumes from the last
    /// committed chunk without any Rust-side cursor.
    ///
    /// **Chunking is required, not an optimization.** Under the default MVCC
    /// journal mode every inserted row version (its full payload) is held in
    /// the store's in-memory version maps until its transaction commits;
    /// uncommitted versions are not durable and cannot spill. A single
    /// `INSERT ... SELECT` for a whole partition -- even though the engine
    /// streams the scan/insert server-side -- therefore grows RAM with the
    /// partition size, because all of its rows stay uncommitted until the
    /// statement (and the enclosing upgrade transaction) commits. A production
    /// 14->15 upgrade was observed consuming ~170 GB and OOM-killing the
    /// server. Committing every ~`backfill_chunk_rows()` rows bounds peak memory
    /// to one chunk regardless of library size.
    pub(in crate::db) async fn update_db_14_to_15(&self, conn: &Connection) -> Result<()> {
        log::info!(
            "Migration 14->15: adding the flat Relationship table and backfilling it \
             from the per-namespace partitions."
        );

        // Create the flat table with ONLY its primary key. The two secondary
        // indexes are built after the backfill below: maintaining them on every
        // copied row (random-order inserts into three B-trees) was the dominant
        // cost of this one-time migration. The PK stays so `INSERT OR IGNORE`
        // still dedupes and a restart mid-copy is a no-op.
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS Relationship (
                file_id INTEGER NOT NULL,
                tag_id INTEGER NOT NULL,
                namespace INTEGER NOT NULL,

                PRIMARY KEY (tag_id, file_id)
            );",
        )
        .await?;

        // Every legacy partition, in id order. The namespace id is the suffix
        // of the table name, which is also the namespace the rows belong to:
        // a relationship row is routed to the partition of its *tag's*
        // namespace, and a tag's namespace never changes.
        let mut partitions: Vec<(String, u64)> = Vec::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT name FROM sqlite_master
                     WHERE type = 'table' AND lower(name) LIKE 'relationship\\_%' ESCAPE '\\';",
                )
                .await?;
            let mut rows = stmt.query(()).await?;
            while let Some(row) = rows.next().await? {
                let name: String = row.get(0)?;
                let lowered = name.to_ascii_lowercase();
                let Some(suffix) = lowered.strip_prefix("relationship_") else {
                    continue;
                };
                let Ok(namespace_id) = suffix.parse::<u64>() else {
                    continue;
                };
                partitions.push((name, namespace_id));
            }
        }
        partitions.sort_by_key(|(_, namespace_id)| *namespace_id);

        // The namespace is a literal per arm: the partitions are separate
        // tables, so a single `SELECT` cannot read more than one.
        let chunk_rows = backfill_chunk_rows();
        for (table, namespace_id) in &partitions {
            // Keyset-paginate the partition by rowid, committing each chunk in
            // its own autocommit transaction so MVCC memory is bounded to one
            // chunk (see the doc comment above). `rowid` is the source
            // partition's stable insertion order; keying on it (rather than the
            // `(tag_id, file_id)` primary key) bounds a chunk to exactly
            // `backfill_chunk_rows()` even when a single popular tag spans
            // millions of files, which a tag_id keyset could not.
            //
            // The boundary is `MAX(rowid)` over a streamed `LIMIT` subquery:
            // the engine aggregates without materializing the chunk, so the
            // probe is O(1) memory too. Each `INSERT` then covers
            // `(last_rowid, boundary]`. `INSERT OR IGNORE` keeps a re-run (or a
            // partition whose rows already landed) a no-op on the flat table's
            // `(tag_id, file_id)` primary key.
            let mut last_rowid: i64 = 0;
            let mut copied_total: u64 = 0;
            loop {
                let boundary: Option<i64> = {
                    let mut stmt = conn
                        .prepare(&format!(
                            "SELECT MAX(rowid) FROM (
                                 SELECT rowid FROM {table}
                                 WHERE rowid > ?1 ORDER BY rowid LIMIT {chunk_rows}
                             )"
                        ))
                        .await?;
                    stmt.query_row((last_rowid,)).await?.get::<Option<i64>>(0)?
                };
                // No rows left (MAX over an empty set is NULL), or a
                // non-advancing cursor (defensive; cannot happen with
                // `rowid > last_rowid`).
                let Some(boundary) = boundary else { break };
                if boundary <= last_rowid {
                    break;
                }

                let copied = conn
                    .execute(
                        format!(
                            "INSERT OR IGNORE INTO Relationship (file_id, tag_id, namespace)
                             SELECT file_id, tag_id, {namespace_id} FROM {table}
                             WHERE rowid > ?1 AND rowid <= ?2"
                        ),
                        (last_rowid, boundary),
                    )
                    .await?;
                copied_total += copied as u64;
                last_rowid = boundary;
            }
            log::info!(
                "Migration 14->15: backfilled {copied_total} rows from {table} into Relationship."
            );
        }

        // Backfill done: build the two secondary indexes in one shot each.
        // Bulk-loading into an unindexed table then building the indexes is far
        // cheaper than maintaining them per row during the copy.
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_relationship_file_tag
                ON Relationship (file_id, tag_id);
             CREATE INDEX IF NOT EXISTS idx_relationship_namespace
                ON Relationship (namespace, tag_id, file_id);",
        )
        .await?;

        // The rollout defaults: write only the flat table, read from it. The
        // legacy partitions stay in the schema and are still backfilled above,
        // so a rollback to `dual` + `legacy` has the pre-migration data it
        // needs -- only the rows written after the switch would be missing,
        // which is what the boot warning is about.
        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: super::relationship_store::WRITE_MODE_SETTING.to_string(),
                description: Some(
                    "Which tables a relationship write touches: single, dual or legacy."
                        .to_string(),
                ),
                num: None,
                param: Some("single".to_string()),
            },
        )
        .await?;
        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: super::relationship_store::READ_MODE_SETTING.to_string(),
                description: Some(
                    "Which tables a relationship read uses: flat or legacy.".to_string(),
                ),
                num: None,
                param: Some("flat".to_string()),
            },
        )
        .await?;

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(15),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    /// Updates the db from version 15 to 16.
    ///
    /// Drops the legacy per-namespace `Relationship_{ns}` partitions now that
    /// the flat `Relationship` table (introduced in v15) is the sole store.
    /// The partitions were kept for one release to allow a rollback without a
    /// restore; that window is over, and `single`/`flat` is the only mode the
    /// engine runs in, so the partitions are dead weight -- every write to
    /// them was already skipped and every read already ignored them.
    ///
    /// Set-based and restart-safe: each partition is dropped by name discovered
    /// from `sqlite_master`, so a re-run (or a db with no partitions) is a
    /// no-op. The flat table is left untouched.
    pub(in crate::db) async fn update_db_15_to_16(&self, conn: &Connection) -> Result<()> {
        log::info!(
            "Migration 15->16: dropping the legacy per-namespace Relationship_{{ns}} partitions \
             (the flat Relationship table is the sole store)."
        );

        // Discover every partition by name. The v15 migration used the same
        // `relationship\\_%` LIKE probe, so this catches exactly the tables it
        // left behind.
        let mut partitions: Vec<String> = Vec::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT name FROM sqlite_master
                     WHERE type = 'table' AND lower(name) LIKE 'relationship\\_%' ESCAPE '\\';",
                )
                .await?;
            let mut rows = stmt.query(()).await?;
            while let Some(row) = rows.next().await? {
                let name: String = row.get(0)?;
                // Guard against the flat table itself ever matching the probe.
                if name.eq_ignore_ascii_case("relationship") {
                    continue;
                }
                partitions.push(name);
            }
        }

        for table in &partitions {
            conn.execute(format!("DROP TABLE IF EXISTS {table};"), ())
                .await?;
            log::info!("Migration 15->16: dropped {table}.");
        }

        // The rollout settings are now meaningless (the engine is flat-only);
        // leave them as-is rather than deleting, so a rollback to a v15 binary
        // still finds the keys it reads. A v15 binary never runs against a v16
        // db anyway (the version gate rejects it).

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(16),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    /// Updates the db from version 16 to 17.
    ///
    /// Adds the covering index `idx_fh_file_alg (file_id, algorithm, digest)` on
    /// `FileHashes`. The `File LEFT JOIN FileHashes` read path (file_get_bulk /
    /// file_get_page) otherwise scans every SHA-512 row per outer row; the
    /// covering index lets the join seek on the primary-key columns and read the
    /// digest index-only. Idempotent (`IF NOT EXISTS`), so a re-run is a no-op.
    pub(in crate::db) async fn update_db_16_to_17(&self, conn: &Connection) -> Result<()> {
        log::info!(
            "Migration 16->17: adding covering index idx_fh_file_alg on FileHashes \
             (file_id, algorithm, digest)."
        );
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_fh_file_alg \
             ON FileHashes (file_id, algorithm, digest);",
            (),
        )
        .await?;

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(17),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    /// Updates the db from version 17 to 18.
    ///
    /// Adds the partial index `idx_file_size_null ON File(id) WHERE size_bytes IS
    /// NULL`. The `size_bytes IS NULL` walks (`file_ids_get_size_bytes_null`,
    /// `update_missing_file_sizes`) otherwise full-scan `File`; the partial index
    /// turns them into an index range scan that only covers the not-yet-sized
    /// rows (a small, shrinking subset at scale). Idempotent (`IF NOT EXISTS`).
    pub(in crate::db) async fn update_db_17_to_18(&self, conn: &Connection) -> Result<()> {
        log::info!(
            "Migration 17->18: adding partial index idx_file_size_null on \
             File(id) WHERE size_bytes IS NULL."
        );
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_file_size_null \
             ON File(id) WHERE size_bytes IS NULL;",
            (),
        )
        .await?;

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(18),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    /// Updates the db from version 18 to 19.
    ///
    /// Adds the covering index `idx_parents_rel_lim ON Parents(relate_tag_id,
    /// limit_to)`. `parent_relate_limit_exists` (`WHERE relate_tag_id = ? AND
    /// limit_to = ?`, the per-job `SkipIf::ParentsRelateLimitto` check) had no
    /// 2-column seek: `idx_parents_rel(relate_tag_id, tag_id, limit_to)` leaves
    /// `tag_id` unconstrained between the pinned columns and scans the posting
    /// list. Idempotent (`IF NOT EXISTS`).
    pub(in crate::db) async fn update_db_18_to_19(&self, conn: &Connection) -> Result<()> {
        log::info!(
            "Migration 18->19: adding covering index idx_parents_rel_lim on \
             Parents(relate_tag_id, limit_to)."
        );
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_parents_rel_lim \
             ON Parents(relate_tag_id, limit_to);",
            (),
        )
        .await?;

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(19),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    pub(in crate::db) async fn update_db_13_to_14(&self, conn: &Connection) -> Result<()> {
        log::info!(
            "Migration 13->14: canonicalizing FileHashes digest casing (SHA* uppercase, MD5 lowercase)."
        );
        conn.execute_batch(
            "UPDATE OR IGNORE FileHashes SET digest = UPPER(digest)
             WHERE algorithm IN ('SHA1', 'SHA256', 'SHA512');
             UPDATE OR IGNORE FileHashes SET digest = LOWER(digest)
             WHERE algorithm = 'MD5';",
        )
        .await?;

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(14),
                param: None,
            },
        )
        .await?;

        Ok(())
    }

    /// Updates the db from version 11 to 12.
    ///
    /// The v10 rebuild of `Parents` dropped `idx_parents_lim` when it
    /// recreated the table's index set, leaving every `WHERE limit_to = ?`
    /// read (the chan thread reverse index) with nothing but a full table
    /// scan. This restores the index in the v10 covering style, so the
    /// limited-relationship reads — including the bulk form — are index
    /// seeks that return their rows without touching the table b-tree.
    /// Set-based and restart-safe (`CREATE INDEX IF NOT EXISTS`).
    pub(in crate::db) async fn update_db_11_to_12(&self, conn: &Connection) -> Result<()> {
        log::info!(
            "Migration 11->12: restoring idx_parents_lim on Parents \
             (limit_to reads full-scanned after the v10 rebuild)."
        );
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_parents_lim
                 ON Parents (limit_to, tag_id, relate_tag_id);",
        )
        .await?;

        self.setting_set(
            conn,
            shared_types::DbSettingsObj {
                name: "SYSTEM_VERSION".to_string(),
                description: None,
                num: Some(12),
                param: None,
            },
        )
        .await?;

        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/migrations.rs"]
mod tests;
