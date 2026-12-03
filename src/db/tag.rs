use std::collections::HashMap;
use std::collections::HashSet;

use shared_types::{FileInternal, GenericNamespaceObj, Tag};
use turso::{Connection, Result, Value, params_from_iter};

use crate::db::SQL_CHUNK_SIZE;
use crate::db::TursoDatabase;

#[allow(dead_code)]
impl TursoDatabase {
    /// Gets all `tag_ids` associated with a namespace id.
    pub(in crate::db) async fn tag_id_get_namespace_id(
        &self,
        conn: &Connection,
        namespace_id: u64,
    ) -> Result<HashSet<u64>> {
        let mut out = HashSet::new();
        let mut rows = conn
            .query(
                "SELECT id FROM Tags WHERE namespace = ?1;",
                (namespace_id as i64,),
            )
            .await?;

        while let Some(row) = rows.next().await? {
            out.insert(row.get(0)?);
        }

        Ok(out)
    }

    /// Gets tag ids associated with a namespace id, newest-created first.
    /// `limit` bounds how many ids are returned; `None` (or zero) falls back
    /// to the unlimited read. `id DESC` rides the primary key index, so a
    /// limited read touches only the newest rows instead of scanning the
    /// whole namespace.
    pub(in crate::db) async fn tag_id_get_namespace_id_limited(
        &self,
        conn: &Connection,
        namespace_id: u64,
        limit: Option<u64>,
    ) -> Result<Vec<u64>> {
        let Some(limit) = limit.filter(|&limit| limit > 0) else {
            let unlimited = self.tag_id_get_namespace_id(conn, namespace_id).await?;
            return Ok(unlimited.into_iter().collect());
        };

        let mut out = Vec::new();
        let mut rows = conn
            .query(
                "SELECT id FROM Tags WHERE namespace = ?1 ORDER BY id DESC LIMIT ?2;",
                (namespace_id as i64, limit as i64),
            )
            .await?;

        while let Some(row) = rows.next().await? {
            out.push(row.get(0)?);
        }

        Ok(out)
    }

    /// Gets every tag id in the database.
    pub(in crate::db) async fn tag_id_get_all(
        &self,
        conn: &Connection,
    ) -> Result<HashSet<u64>> {
        let mut out = HashSet::new();
        let mut rows = conn.query("SELECT id FROM Tags", ()).await?;

        while let Some(row) = rows.next().await? {
            out.insert(row.get(0)?);
        }

        Ok(out)
    }

    /// Gets a tag id by name and namespace id.
    pub(in crate::db) async fn tag_get_id(
        &self,
        conn: &Connection,
        name: &str,
        namespace_id: u64,
    ) -> Result<Option<u64>> {
        let mut rows = conn
            .query(
                "SELECT id FROM Tags WHERE name = ?1 AND namespace = ?2;",
                (name, namespace_id as i64),
            )
            .await?;

        if let Some(row) = rows.next().await? {
            Ok(Some(row.get(0)?))
        } else {
            Ok(None)
        }
    }

    /// Gets the namespace id that a tag id belongs to.
    pub(in crate::db) async fn tag_namespace_id(
        &self,
        conn: &Connection,
        tag_id: u64,
    ) -> Result<Option<u64>> {
        let mut rows = conn
            .query(
                "SELECT namespace FROM Tags WHERE id = ?1;",
                (tag_id as i64,),
            )
            .await?;

        if let Some(row) = rows.next().await? {
            Ok(Some(row.get(0)?))
        } else {
            Ok(None)
        }
    }

    /// Gets a single `file_id` from a tag.
    pub(in crate::db) async fn tag_get_file_id_sql(
        &self,
        conn: &Connection,
        tag: &Tag,
    ) -> Result<Option<u64>> {
        let Some(ns_id) = self.namespace_get(conn, &tag.namespace.name).await? else {
            return Ok(None);
        };
        let Some(tag_id) = self.tag_get_id(conn, &tag.name, ns_id).await? else {
            return Ok(None);
        };

        self.first_file_id_for_tag(conn, tag_id).await
    }

    /// Gets a single `FileInternal` from a tag.
    pub(in crate::db) async fn tag_get_file(
        &self,
        conn: &Connection,
        tag: &Tag,
    ) -> Result<Option<FileInternal>> {
        let Some(file_id) = self.tag_get_file_id_sql(conn, tag).await? else {
            return Ok(None);
        };

        self.file_get(conn, &file_id).await.map(Some)
    }

    /// Batched skip-if resolver for a whole scraped page.
    ///
    /// Resolves each `(namespace name, tag name)` pair to the file it currently
    /// belongs to, keyed by the same pair after a successful resolution. This
    /// is what the per-file `skip_if` check used to do sequentially —
    /// `tag_get_file_id` then `file_id_get`, each with its own connection —
    /// one round trip per tag per file on a page; here the entire page's tag
    /// set costs three batched statements.
    ///
    /// A key resolves to an entry only when the tag has a relationship whose
    /// file row still exists. `MIN(file_id)` preserves the historical
    /// "first file by ascending file_id" choice that `LIMIT 1` made, so
    /// downstream behavior is unchanged. Keys that do not resolve (no tag, no
    /// relationship, missing file row) are simply absent: the caller treats
    /// absence as "no skip", which is the same fallback the sequential path
    /// took and is the safe direction — a failed dedup lookup downloads the
    /// file again, a wrong one would drop it.
    pub(in crate::db) async fn tag_skip_files_sql(
        &self,
        conn: &Connection,
        keys: &HashSet<(String, String)>,
    ) -> Result<HashMap<(String, String), FileInternal>> {
        let mut out: HashMap<(String, String), FileInternal> = HashMap::new();
        if keys.is_empty() {
            return Ok(out);
        }

        // Step 1: resolve (namespace, tag) pairs to tag ids. Two bindings per
        // key, OR'd per pair so the Tags/Namespace join still index-probes on
        // both columns.
        let keys_vec: Vec<&(String, String)> = keys.iter().collect();
        let mut tag_ids: HashSet<u64> = HashSet::new();
        // (tag id -> its (namespace, tag) key) for the final assembly.
        let mut key_of_tag: HashMap<u64, (String, String)> = HashMap::new();

        for chunk in keys_vec.chunks(SQL_CHUNK_SIZE / 2) {
            let pairs = chunk
                .iter()
                .map(|_| "(n.name = ? AND t.name = ?)")
                .collect::<Vec<_>>()
                .join(" OR ");
            let sql = format!(
                "SELECT t.id, t.name, n.name
                 FROM Tags t
                 JOIN Namespace n ON t.namespace = n.id
                 WHERE {pairs};"
            );
            // Positional parameter blocks in turso flatten: one Vec of values
            // repeated (namespace, name) per pair.
            let params: Vec<Value> = chunk
                .iter()
                .flat_map(|(ns_name, tag_name)| {
                    [Value::from(ns_name.clone()), Value::from(tag_name.clone())]
                })
                .collect();

            let mut rows = conn.query(&sql, params_from_iter(params)).await?;
            while let Some(row) = rows.next().await? {
                let tag_id: u64 = row.get(0)?;
                let tag_name: String = row.get(1)?;
                let ns_name: String = row.get(2)?;
                tag_ids.insert(tag_id);
                key_of_tag.insert(tag_id, (ns_name, tag_name));
            }
        }

        if tag_ids.is_empty() {
            return Ok(out);
        }

        // Step 2: first file id per tag id from the index-probed union of the
        // namespace-partitioned relationship tables, grouped into one result
        // (LIMIT 1 per tag becomes MIN(file_id) GROUP BY tag_id).
        //
        // The flat table holds every namespace's relationships, so the same
        // answer comes from one grouped seek on its primary key rather than
        // a union over the partitions.
        let mut first_files: HashMap<u64, u64> = HashMap::new();
        let tag_ids_vec: Vec<u64> = tag_ids.iter().copied().collect();
        for chunk in tag_ids_vec.chunks(SQL_CHUNK_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT tag_id, MIN(file_id) FROM Relationship \
                 WHERE tag_id IN ({placeholders}) GROUP BY tag_id;"
            );
            let params: Vec<Value> = chunk.iter().map(|id| Value::from(*id as i64)).collect();
            let mut rows = conn.query(&sql, params_from_iter(params)).await?;
            while let Some(row) = rows.next().await? {
                let tag_id: u64 = row.get(0)?;
                let file_id: u64 = row.get(1)?;
                first_files.insert(tag_id, file_id);
            }
        }

        if first_files.is_empty() {
            return Ok(out);
        }

        // Step 3: bulk-fetch the file rows. A relationship whose file row no
        // longer exists resolves to nothing, matching the old
        // `tag_get_file_id` + `file_id_get` fallback.
        let file_ids: Vec<u64> = first_files.values().copied().collect();
        let files = self.file_get_bulk(conn, &file_ids).await?;

        for (tag_id, file_id) in first_files {
            if let (Some(key), Some(file_internal)) = (key_of_tag.get(&tag_id), files.get(&file_id))
            {
                out.insert(key.clone(), file_internal.clone());
            }
        }

        Ok(out)
    }

    /// Gets the `Tag` objects for a set of tag ids, chunking the lookup.
    pub(in crate::db) async fn tag_id_get_tag(
        &self,
        conn: &Connection,
        tags: &HashSet<u64>,
    ) -> Result<HashMap<u64, Tag>> {
        let mut out = HashMap::new();

        if tags.is_empty() {
            return Ok(out);
        }

        let tag_ids: Vec<u64> = tags.iter().copied().collect();

        for chunk in tag_ids.chunks(SQL_CHUNK_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT t.id, t.name, n.name, n.description
                 FROM Tags t
                 JOIN Namespace n ON t.namespace = n.id
                 WHERE t.id IN ({placeholders})"
            );
            let params: Vec<Value> = chunk.iter().map(|id| Value::from(*id as i64)).collect();

            let mut rows = conn.query(&sql, params_from_iter(params)).await?;
            while let Some(row) = rows.next().await? {
                let tag_id: u64 = row.get(0)?;
                let tag_name: String = row.get(1)?;
                let namespace_name: String = row.get(2)?;
                let namespace_desc: Option<String> = row.get(3)?;

                out.insert(
                    tag_id,
                    Tag {
                        name: tag_name,
                        namespace: GenericNamespaceObj {
                            name: namespace_name,
                            description: namespace_desc,
                        },
                    },
                );
            }
        }

        Ok(out)
    }

    /// Exact-name tag lookup across every namespace.
    ///
    /// Returns `(tag_id, namespace_name, count)` for every tag whose `name`
    /// equals `name` exactly (case-sensitive), ordered by descending count so
    /// the most-used namespace comes first. This is the per-namespace exact
    /// match the webui shows in place of a name-only GLOBAL search.
    pub(in crate::db) async fn tags_by_exact_name(
        &self,
        conn: &Connection,
        name: &str,
    ) -> Result<Vec<(u64, String, u64)>> {
        let mut rows = conn
            .query(
                "SELECT t.id, n.name, t.count
                 FROM Tags t
                 JOIN Namespace n ON t.namespace = n.id
                 WHERE t.name = ?1
                 ORDER BY t.count DESC, n.name ASC;",
                (name,),
            )
            .await?;

        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            out.push((row.get(0)?, row.get(1)?, row.get(2)?));
        }
        Ok(out)
    }

    /// Deletes tags from db where id in list.
    pub(in crate::db) async fn tag_bulk_delete(
        &self,
        conn: &Connection,
        tag_ids: &HashSet<u64>,
    ) -> Result<usize> {
        if tag_ids.is_empty() {
            return Ok(0);
        }

        let ids: Vec<u64> = tag_ids.iter().copied().collect();
        let mut total_deleted: u64 = 0;
        for chunk in ids.chunks(SQL_CHUNK_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let params = chunk
                .iter()
                .map(|id| Value::from(*id as i64))
                .collect::<Vec<Value>>();
            let deleted = conn
                .execute(
                    format!("DELETE FROM Tags WHERE id IN ({placeholders});"),
                    params,
                )
                .await?;
            total_deleted += deleted;
        }

        Ok(total_deleted as usize)
    }

    /// Moves every relationship and parent edge from one tag id to another,
    /// merging the two tags. Used to re-home a tag that was filed under the
    /// wrong namespace (e.g. a `..._General` tag that should be `..._Species`):
    /// the caller resolves the two tag ids and this repoints everything from
    /// the source id onto the destination id.
    ///
    /// Concretely, in one transaction:
    ///
    /// * `Relationship` rows on `from_id` are repointed to `to_id` and the
    ///   destination's namespace with `UPDATE OR IGNORE`, so rows whose file
    ///   already carries `to_id` are skipped (the file would otherwise list the
    ///   tag twice) and then deleted.
    /// * `Parents` edges referencing `from_id` (in either column, and as a
    ///   `limit_to`) are repointed to `to_id`, skipping any that would collide
    ///   with the unique `(tag_id, relate_tag_id, limit_to)` index.
    /// * the destination tag's `count` grows by the number of rows moved and
    ///   the emptied source tag's `count` is set to 0 (both O(1), no recount).
    ///
    /// The emptied source tag is intentionally **not** deleted — reaping empty
    /// tags is a separate database cleanup pass. Returns the number of
    /// `Relationship` rows moved onto the destination.
    pub(in crate::db) async fn tag_move_id_to_id(
        &self,
        conn: &Connection,
        from_id: u64,
        to_id: u64,
    ) -> Result<usize> {
        if from_id == to_id {
            return Ok(0);
        }

        let to_namespace = self
            .tag_namespace_id(conn, to_id)
            .await?
            .ok_or_else(|| turso::Error::Error("destination tag does not exist".to_string()))?;

        // Repoint every source row onto the destination in one pass. `OR IGNORE`
        // skips the rows whose file already carries the destination tag (they
        // would violate the (tag_id, file_id) primary key); those leftovers are
        // deleted next. No subquery, and the affected-row count is exactly the
        // number of rows that actually moved.
        let moved = conn
            .execute(
                "UPDATE OR IGNORE Relationship SET tag_id = ?2, namespace = ?3 WHERE tag_id = ?1;",
                (from_id as i64, to_id as i64, to_namespace as i64),
            )
            .await?;

        // Drop the source rows that collided above (the duplicates).
        conn.execute(
            "DELETE FROM Relationship WHERE tag_id = ?1;",
            (from_id as i64,),
        )
        .await?;

        // Repoint parent edges. `OR IGNORE` drops any edge that would collide
        // with the unique index after the move (e.g. the destination already
        // has the same parent); the leftover source edges, if any, are left for
        // the same cleanup pass that reaps the emptied tag.
        for sql in [
            "UPDATE OR IGNORE Parents SET tag_id = ?2 WHERE tag_id = ?1;",
            "UPDATE OR IGNORE Parents SET relate_tag_id = ?2 WHERE relate_tag_id = ?1;",
            "UPDATE OR IGNORE Parents SET limit_to = ?2 WHERE limit_to = ?1;",
        ] {
            conn.execute(sql, (from_id as i64, to_id as i64)).await?;
        }

        // Transfer the moved count onto the destination and zero the emptied
        // source — both O(1), no full posting-list recount. The source loses
        // every relationship above, so its count is now 0.
        conn.execute(
            "UPDATE Tags SET count = count + ?1 WHERE id = ?2;",
            (moved, to_id as i64),
        )
        .await?;
        conn.execute(
            "UPDATE Tags SET count = 0 WHERE id = ?1;",
            (from_id as i64,),
        )
        .await?;

        Ok(moved as usize)
    }

    /// Checks if a tag has any relationship rows in its namespace partition.
    pub(in crate::db) async fn tag_has_files(
        &self,
        conn: &Connection,
        tag_id: u64,
    ) -> Result<bool> {
        let mut rows = conn
            .query(
                "SELECT 1 FROM Relationship WHERE tag_id = ?1 LIMIT 1;",
                (tag_id as i64,),
            )
            .await?;

        Ok(rows.next().await?.is_some())
    }

    /// Gets the `Tag` objects for a set of file ids, keyed by file id.
    pub(in crate::db) async fn file_ids_get_tags(
        &self,
        conn: &Connection,
        file_ids: &HashSet<u64>,
    ) -> Result<HashMap<u64, HashSet<Tag>>> {
        let out: HashMap<u64, HashSet<Tag>> = HashMap::new();
        if file_ids.is_empty() {
            return Ok(out);
        }

        // A HashSet has no order, so collect once to get a stable, sliceable
        // sequence; the ids themselves are what matters, not their order.
        let file_id_vec: Vec<u64> = file_ids.iter().copied().collect();
        let mut acc: HashMap<u64, HashSet<Tag>> = HashMap::new();
        // The flat table holds every namespace's relationships, so the
        // file's tag set comes from one seek.
        for chunk in file_id_vec.chunks(SQL_CHUNK_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT r.file_id, t.name, n.name, n.description
                 FROM Relationship r
                 JOIN Tags t ON r.tag_id = t.id
                 JOIN Namespace n ON t.namespace = n.id
                 WHERE r.file_id IN ({placeholders})"
            );
            let params: Vec<Value> = chunk.iter().map(|id| Value::from(*id as i64)).collect();

            let mut rows = conn.query(sql, params_from_iter(params)).await?;
            while let Some(row) = rows.next().await? {
                let file_id: u64 = row.get(0)?;
                let tag_name: String = row.get(1)?;
                let namespace_name: String = row.get(2)?;
                let namespace_desc: Option<String> = row.get(3)?;

                acc.entry(file_id).or_default().insert(Tag {
                    name: tag_name,
                    namespace: GenericNamespaceObj {
                        name: namespace_name,
                        description: namespace_desc,
                    },
                });
            }
        }
        Ok(acc)
    }
}

#[cfg(test)]
#[path = "tests/tag.rs"]
mod tests;
