use std::collections::{HashMap, HashSet};

use shared_types::{PluginTag, Tag, TagParents};
use turso::{Connection, Result, Value, params_from_iter};

use crate::db::SQL_CHUNK_SIZE;
use crate::db::TursoDatabase;

/// Cap on the size of a single popularity fold-in statement.
///
/// `tag_counts_apply` feeds a whole chunk's deltas into `Tags.count` and the
/// FTS shadow. Limbo's planner is roughly quadratic in one statement's
/// expression size: a single `UPDATE` carrying a multi-thousand-term
/// `CASE`/`IN` tree costs seconds for 5k deltas and minutes for 50k (a big
/// scrape page), which stalls every job behind `tag_count_lock`. Statements of
/// a few hundred terms stay close to the real per-row cost (b-tree MVCC
/// writes), so the fold-in is split into pieces this size.
pub(in crate::db) const POPULARITY_FOLD_CHUNK: usize = 100;

/// Minimum `Tags.count` for a tag to be mirrored into the `Tags_Popular`
/// search shadow (and therefore be autocomplete-searchable).
///
/// The shadow's whole purpose is to keep the ngram FTS index small, so the bar
/// is a literal `5` baked into the shadow-rebuild SQL in `slurp.rs`,
/// `schema_current.rs` and `migrations.rs` as well. It is named here so the
/// threshold *test* (`tags_needing_shadow_sync`) and the threshold *write*
/// (`sync_tags_popular`) are bound to the same value instead of being two
/// independently-typed `5`s that a future edit could split.
const POPULAR_TAG_THRESHOLD: i64 = 5;

/// Decodes the stored `limit_to` value back into the API's `Option<u64>`.
///
/// The `Parents` schema stores "no limit tag" as the `-1` sentinel (tag ids
/// are rowids and start at 1, so `-1` is unambiguous) rather than SQL `NULL`,
/// which lets the dedupe index be a plain composite key. Every `Parents` read
/// funnels through this one function, so the ABI-facing `Option` never leaks
/// the storage encoding.
fn parents_limit_decode(stored: Option<i64>) -> Option<u64> {
    match stored {
        None | Some(-1) => None,
        Some(id) => Some(id as u64),
    }
}

/// `?1, ?2, ... ?count` — numbered placeholders starting at 1.
///
/// Numbered parameters are what let a predicate be repeated across the arms of
/// a `UNION ALL` while being bound only once (see
/// `relationship_union_source`); a positional list would need the values
/// repeated per arm.
pub(in crate::db) fn numbered_placeholders(count: usize) -> String {
    let mut out = String::with_capacity(count * 3);
    for index in 0..count {
        if index > 0 {
            out.push_str(", ");
        }
        out.push('?');
        out.push_str(&(index + 1).to_string());
    }
    out
}

#[allow(dead_code)]
impl TursoDatabase {
    /// Gets the first `file_id` related to a tag, used by the tag->file lookup.
    pub(in crate::db) async fn first_file_id_for_tag(
        &self,
        conn: &Connection,
        tag_id: u64,
    ) -> Result<Option<u64>> {
        // The flat table carries every namespace's relationships, so this is a
        // seek on the primary key.
        let mut rows = conn
            .query(
                "SELECT file_id FROM Relationship WHERE tag_id = ?1 LIMIT 1;",
                (tag_id as i64,),
            )
            .await?;
        if let Some(row) = rows.next().await? {
            return Ok(Some(row.get(0)?));
        }
        Ok(None)
    }

    /// Gets all `tag_ids` associated with a `file_id`.
    pub(in crate::db) async fn relationship_get_tag_id(
        &self,
        conn: &Connection,
        file_id: u64,
    ) -> Result<HashSet<u64>> {
        // The flat table: one index seek on `idx_relationship_file_tag`,
        // which carries `tag_id` in the index so the read is index-only.
        let mut out = HashSet::new();
        let mut rows = conn
            .query(
                "SELECT tag_id FROM Relationship WHERE file_id = ?1;",
                (file_id as i64,),
            )
            .await?;
        while let Some(row) = rows.next().await? {
            out.insert(row.get(0)?);
        }
        Ok(out)
    }

    /// Gets all `file_ids` associated with a `tag_id`.
    pub(in crate::db) async fn relationship_get_file_id(
        &self,
        conn: &Connection,
        tag_id: u64,
    ) -> Result<HashSet<u64>> {
        // The flat table: a seek on the primary key `(tag_id, file_id)`,
        // which covers the query.
        let mut out = HashSet::new();
        let mut rows = conn
            .query(
                "SELECT file_id FROM Relationship WHERE tag_id = ?1;",
                (tag_id as i64,),
            )
            .await?;
        while let Some(row) = rows.next().await? {
            out.insert(row.get(0)?);
        }
        Ok(out)
    }

    /// Gets the `file_ids` for a batch of `tag_id`s in one chunked read.
    ///
    /// Bulk counterpart of `relationship_get_file_id`: one `IN (...)` statement
    /// per `SQL_CHUNK_SIZE` tags instead of one query per tag. The primary key
    /// `(tag_id, file_id)` covers the read. Ids with no relationships are
    /// simply absent from the result.
    pub(in crate::db) async fn relationship_get_file_id_bulk(
        &self,
        conn: &Connection,
        tag_ids: &[u64],
    ) -> Result<HashMap<u64, HashSet<u64>>> {
        let mut out: HashMap<u64, HashSet<u64>> = HashMap::new();
        if tag_ids.is_empty() {
            return Ok(out);
        }

        for chunk in tag_ids.chunks(SQL_CHUNK_SIZE) {
            let placeholders = numbered_placeholders(chunk.len());
            let sql = format!(
                "SELECT tag_id, file_id FROM Relationship WHERE tag_id IN ({placeholders})"
            );
            let params: Vec<Value> = chunk.iter().map(|id| Value::from(*id as i64)).collect();
            let mut rows = conn.query(&sql, params_from_iter(params)).await?;
            while let Some(row) = rows.next().await? {
                let t_id: u64 = row.get(0)?;
                let f_id: u64 = row.get(1)?;
                out.entry(t_id).or_default().insert(f_id);
            }
        }

        Ok(out)
    }

    /// Gets the `tag_ids` for a file filtered to a single namespace.
    pub(in crate::db) async fn file_id_get_tag_ids_filtered(
        &self,
        conn: &Connection,
        file_id: u64,
        namespace_id: u64,
    ) -> Result<HashSet<u64>> {
        // The flat table carries the namespace on the row, so the filter is a
        // column comparison on the same seek.
        let (sql, params) = (
            "SELECT tag_id FROM Relationship WHERE file_id = ?1 AND namespace = ?2;".to_string(),
            params_from_iter(vec![
                Value::from(file_id as i64),
                Value::from(namespace_id as i64),
            ]),
        );

        let mut out = HashSet::new();
        let mut rows = conn.query(&sql, params).await?;
        while let Some(row) = rows.next().await? {
            out.insert(row.get(0)?);
        }

        Ok(out)
    }

    /// Gets files whose tag is the related parent of the supplied structural tag.
    pub(in crate::db) async fn relationship_get_parent_file_id(
        &self,
        conn: &Connection,
        tag_id: u64,
    ) -> Result<HashSet<u64>> {
        // Two index-driven reads unioned in the `HashSet` (which dedups, so no
        // SQL `DISTINCT` sorter): files carrying the structural tag itself,
        // plus files carrying any tag it declares as a parent. The previous
        // single `tag_id = ? OR tag_id IN (subquery)` made the planner evaluate
        // an `OR` whose right arm is a subquery — on large relationship tables
        // that degrades to a scan; splitting it keeps both arms primary-key
        // seeks and the parent arm chunked (the planner is ~quadratic in
        // `IN`-list size).
        let mut out = HashSet::new();

        let mut rows = conn
            .query(
                "SELECT file_id FROM Relationship WHERE tag_id = ?1;",
                (tag_id as i64,),
            )
            .await?;
        while let Some(row) = rows.next().await? {
            out.insert(row.get(0)?);
        }

        // The parent tag ids this structural tag declares (`idx_unique_parents`
        // covers `tag_id = ?`).
        let parent_ids: Vec<i64> = {
            let mut ids = Vec::new();
            let mut rows = conn
                .query(
                    "SELECT relate_tag_id FROM Parents WHERE tag_id = ?1;",
                    (tag_id as i64,),
                )
                .await?;
            while let Some(row) = rows.next().await? {
                ids.push(row.get(0)?);
            }
            ids
        };

        for chunk in parent_ids.chunks(SQL_CHUNK_SIZE) {
            let placeholders = numbered_placeholders(chunk.len());
            let sql = format!(
                "SELECT file_id FROM Relationship WHERE tag_id IN ({placeholders})"
            );
            let mut rows = conn.query(&sql, params_from_iter(chunk.to_vec())).await?;
            while let Some(row) = rows.next().await? {
                out.insert(row.get(0)?);
            }
        }

        Ok(out)
    }

    /// Gets every parent relation declared by a child tag.
    pub(in crate::db) async fn parent_relationships_get(
        &self,
        conn: &Connection,
        tag_id: u64,
    ) -> Result<Vec<TagParents>> {
        self.parents_by_column(conn, "tag_id", tag_id).await
    }

    /// Gets parent relations for multiple child tags.
    pub(in crate::db) async fn parent_relationships_get_many(
        &self,
        conn: &Connection,
        tag_ids: &HashSet<u64>,
    ) -> Result<HashMap<u64, Vec<TagParents>>> {
        self.parents_by_column_many(conn, "tag_id", tag_ids).await
    }

    /// Gets every child relation that points at a parent tag.
    pub(in crate::db) async fn child_relationships_get(
        &self,
        conn: &Connection,
        relate_tag_id: u64,
    ) -> Result<Vec<TagParents>> {
        self.parents_by_column(conn, "relate_tag_id", relate_tag_id)
            .await
    }

    /// Gets child relations for multiple parent tags.
    pub(in crate::db) async fn child_relationships_get_many(
        &self,
        conn: &Connection,
        tag_ids: &HashSet<u64>,
    ) -> Result<HashMap<u64, Vec<TagParents>>> {
        self.parents_by_column_many(conn, "relate_tag_id", tag_ids)
            .await
    }

    /// Gets every child-parent relation whose `limit_to` qualifier is
    /// `limit_tag_id`.
    ///
    /// This is the reverse index of a qualified relationship: value-style tags
    /// (a post comment relating to its post id) share one edge shape
    /// `(child -> parent, limited to qualifier)`, so querying by the qualifier
    /// groups those values back by their context — every post relationship
    /// that belongs to one 4chan thread, for example.
    pub(in crate::db) async fn limited_child_relationships_get(
        &self,
        conn: &Connection,
        limit_tag_id: u64,
    ) -> Result<Vec<TagParents>> {
        self.parents_by_column(conn, "limit_to", limit_tag_id).await
    }

    /// Gets one exact child-parent relation, including its optional limit tag.
    pub(in crate::db) async fn parent_relationship_get(
        &self,
        conn: &Connection,
        tag_id: u64,
        relate_tag_id: u64,
    ) -> Result<Option<TagParents>> {
        let mut rows = conn
            .query(
                "SELECT tag_id, relate_tag_id, limit_to
                 FROM Parents
                 WHERE tag_id = ?1 AND relate_tag_id = ?2
                 LIMIT 1;",
                (tag_id as i64, relate_tag_id as i64),
            )
            .await?;

        if let Some(row) = rows.next().await? {
            Ok(Some(TagParents {
                tag_id: row.get(0)?,
                relate_tag_id: row.get(1)?,
                limit_to: parents_limit_decode(row.get(2)?),
            }))
        } else {
            Ok(None)
        }
    }

    /// Shared `Parents` query filtered by either the child (`tag_id`) or
    /// parent (`relate_tag_id`) column, decoded from the `-1` sentinel back
    /// into the API's `Option<u64>`.
    async fn parents_by_column(
        &self,
        conn: &Connection,
        column: &str,
        value: u64,
    ) -> Result<Vec<TagParents>> {
        let sql =
            format!("SELECT tag_id, relate_tag_id, limit_to FROM Parents WHERE {column} = ?1;");

        let mut out = Vec::new();
        let mut rows = conn.query(&sql, (value as i64,)).await?;
        while let Some(row) = rows.next().await? {
            out.push(TagParents {
                tag_id: row.get(0)?,
                relate_tag_id: row.get(1)?,
                limit_to: parents_limit_decode(row.get(2)?),
            });
        }

        Ok(out)
    }

    /// Bulk form of `parents_by_column`: one chunked `IN (...)` read per
    /// `SQL_CHUNK_SIZE` tags instead of one query per tag. Rows are grouped by
    /// the requested column (`tag_id` or `relate_tag_id`); every requested id is
    /// present in the result, with an empty `Vec` when it has no relations.
    async fn parents_by_column_many(
        &self,
        conn: &Connection,
        column: &str,
        values: &HashSet<u64>,
    ) -> Result<HashMap<u64, Vec<TagParents>>> {
        let mut out: HashMap<u64, Vec<TagParents>> =
            values.iter().map(|&id| (id, Vec::new())).collect();
        if values.is_empty() {
            return Ok(out);
        }

        // Column index in the `SELECT tag_id, relate_tag_id, limit_to` row.
        let key_col = if column == "tag_id" { 0 } else { 1 };
        let ids: Vec<i64> = values.iter().map(|&id| id as i64).collect();
        for chunk in ids.chunks(SQL_CHUNK_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT tag_id, relate_tag_id, limit_to FROM Parents WHERE {column} IN ({placeholders});"
            );

            let mut rows = conn.query(&sql, params_from_iter(chunk.to_vec())).await?;
            while let Some(row) = rows.next().await? {
                let key: i64 = row.get(key_col)?;
                out.entry(key as u64).or_default().push(TagParents {
                    tag_id: row.get(0)?,
                    relate_tag_id: row.get(1)?,
                    limit_to: parents_limit_decode(row.get(2)?),
                });
            }
        }

        Ok(out)
    }

    /// Gets the child-parent relations whose `limit_to` qualifier is any of
    /// the supplied tags, in one pass over the `idx_parents_lim` index. This
    /// is the bulk form of `limited_child_relationships_get`: a page of 50
    /// threads is one chunked `IN (...)` read instead of one query per
    /// thread. Results are not grouped; callers bucket rows by `limit_to`.
    pub(in crate::db) async fn limited_child_relationships_get_many(
        &self,
        conn: &Connection,
        limit_tag_ids: &HashSet<u64>,
    ) -> Result<HashMap<u64, Vec<TagParents>>> {
        let mut out: HashMap<u64, Vec<TagParents>> = HashMap::new();
        if limit_tag_ids.is_empty() {
            return Ok(out);
        }

        let ids: Vec<i64> = limit_tag_ids.iter().map(|&id| id as i64).collect();
        for chunk in ids.chunks(SQL_CHUNK_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT tag_id, relate_tag_id, limit_to
                 FROM Parents
                 WHERE limit_to IN ({placeholders});"
            );

            let mut rows = conn.query(&sql, params_from_iter(chunk.to_vec())).await?;
            while let Some(row) = rows.next().await? {
                let limit_tag_id: i64 = row.get(2)?;
                out.entry(limit_tag_id as u64)
                    .or_default()
                    .push(TagParents {
                        tag_id: row.get(0)?,
                        relate_tag_id: row.get(1)?,
                        limit_to: parents_limit_decode(Some(limit_tag_id)),
                    });
            }
        }

        Ok(out)
    }

    /// Returns the subset of `piece` whose `Tags_Popular` membership will not
    /// match its `count >= 5` state *after* the pending delta is applied.
    ///
    /// `sync_tags_popular` is unconditionally convergent — it re-asserts the
    /// whole batch — which is the right thing for a repair path but pure
    /// overhead on the scraper hot path: `tag_counts_apply` runs it after every
    /// relationship phase, and in steady state essentially no tag crosses the
    /// threshold, so the DELETE and the INSERT..SELECT both match zero rows
    /// while still costing two statement executions (and, because
    /// `Tags_Popular` is FTS-indexed, a Tantivy segment flush) inside the
    /// globally serialized `tag_count_lock` writer.
    ///
    /// One `LEFT JOIN` pre-read answers "is this tag in the shadow, and what is
    /// its current count", so the caller can skip the sync entirely when the
    /// answer is "already consistent" and pass only the genuinely divergent
    /// ids when it is not. That is an exact filter, not a heuristic: it
    /// compares the *post-update* threshold state against actual shadow
    /// presence, so it preserves the convergent behaviour (including repairing
    /// a shadow that drifted) and only elides work that provably changes zero
    /// rows. `decrement` must match how the delta is about to be applied —
    /// `count + delta` for adds, `MAX(count - delta, 0)` for deletes.
    ///
    /// Must be called *before* the count update, since it derives the new
    /// count from the old one.
    async fn tags_needing_shadow_sync(
        &self,
        conn: &Connection,
        piece: &[(u64, u64)],
        decrement: bool,
    ) -> Result<Vec<u64>> {
        if piece.is_empty() {
            return Ok(Vec::new());
        }
        let values: Vec<Value> = piece
            .iter()
            .map(|(id, _)| Value::from(*id as i64))
            .collect();
        let placeholders = std::iter::repeat_n("?", piece.len())
            .collect::<Vec<_>>()
            .join(",");
        // `tp.tag_id IS NOT NULL` is the shadow-presence flag; both sides are
        // primary-key lookups, so this stays a set of point reads.
        let mut rows = conn
            .query(
                format!(
                    "SELECT t.id, t.count, (tp.tag_id IS NOT NULL)
                     FROM Tags t
                     LEFT JOIN Tags_Popular tp ON tp.tag_id = t.id
                     WHERE t.id IN ({placeholders})"
                ),
                params_from_iter(values),
            )
            .await?;

        let deltas: HashMap<u64, u64> = piece.iter().copied().collect();
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            let tag_id: u64 = row.get(0)?;
            let old_count: i64 = row.get(1)?;
            let in_shadow: i64 = row.get(2)?;
            let delta = deltas.get(&tag_id).copied().unwrap_or(0) as i64;
            // Mirror `tag_count_update_sql` exactly, including the clamp.
            let new_count = if decrement {
                (old_count - delta).max(0)
            } else {
                old_count + delta
            };
            if (new_count >= POPULAR_TAG_THRESHOLD) != (in_shadow != 0) {
                out.push(tag_id);
            }
        }
        Ok(out)
    }

    /// The post-update form of `tags_needing_shadow_sync`: returns the subset
    /// of `tags` whose *current* `Tags.count` disagrees with their
    /// `Tags_Popular` membership.
    ///
    /// The recount path writes absolute counts rather than deltas, so there is
    /// no "old count + delta" to derive the new value from -- by the time this
    /// runs the row already holds its final count, and the question is simply
    /// whether the shadow agrees with it. Same exactness property as the delta
    /// variant: it compares the actual post-update threshold state against
    /// actual shadow presence, so it repairs drift as well as propagating a
    /// genuine crossing, and it never writes a row that is already consistent.
    pub(in crate::db) async fn tags_with_shadow_drift(
        &self,
        conn: &Connection,
        tags: &[(u64, u64)],
    ) -> Result<Vec<u64>> {
        if tags.is_empty() {
            return Ok(Vec::new());
        }
        let values: Vec<Value> = tags.iter().map(|(id, _)| Value::from(*id as i64)).collect();
        let placeholders = std::iter::repeat_n("?", tags.len())
            .collect::<Vec<_>>()
            .join(",");
        // `tp.tag_id IS NOT NULL` is the shadow-presence flag; both sides are
        // primary-key lookups, so this stays a set of point reads.
        let mut rows = conn
            .query(
                format!(
                    "SELECT t.id, (t.count >= ?), (tp.tag_id IS NOT NULL)
                     FROM Tags t
                     LEFT JOIN Tags_Popular tp ON tp.tag_id = t.id
                     WHERE t.id IN ({placeholders})"
                ),
                params_from_iter(
                    std::iter::once(Value::from(POPULAR_TAG_THRESHOLD))
                        .chain(values)
                        .collect::<Vec<Value>>(),
                ),
            )
            .await?;

        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            let tag_id: u64 = row.get(0)?;
            let popular: i64 = row.get(1)?;
            let in_shadow: i64 = row.get(2)?;
            if (popular != 0) != (in_shadow != 0) {
                out.push(tag_id);
            }
        }
        Ok(out)
    }

    /// Mirrors the given tags' current popularity into the search shadow:
    /// `Tags_Popular` keeps exactly the `count >= 5` tags that the FTS index
    /// covers. Must run on the same connection (and, for the batch path, the
    /// same transaction) that applied the `Tags.count` change so counts and
    /// searchability can never diverge. One DELETE for the below-threshold
    /// rows and one INSERT OR IGNORE for the qualifying ones, chunked at
    /// POPULARITY_FOLD_CHUNK so a big recount fold-in never builds one giant
    /// statement (limbo's planner cost is ~quadratic in statement size).
    pub(in crate::db) async fn sync_tags_popular(
        &self,
        conn: &Connection,
        tag_ids: &[u64],
    ) -> Result<()> {
        if tag_ids.is_empty() {
            return Ok(());
        }
        for chunk in tag_ids.chunks(POPULARITY_FOLD_CHUNK) {
            // Owned value buffers only: nothing borrowed may cross the await
            // below, or the future stops proving Send inside the IPC/scraper
            // task chains (rustc reports a higher-ranked `Send` for the
            // whole handler).
            let values: Vec<i64> = chunk.iter().map(|id| *id as i64).collect();
            let mut placeholders = String::with_capacity(chunk.len() * 2);
            for (index, _) in chunk.iter().enumerate() {
                if index > 0 {
                    placeholders.push(',');
                }
                placeholders.push('?');
            }
            // No correlated subquery: limbo cannot parse an outer reference to
            // the DELETEd table (`Parse error: no such table`). The `tag_id IN`
            // guard narrows the scan to this batch; the NOT IN subquery is then
            // scoped to the same batch ids (PK point lookups) so a single
            // relationship add/delete never scans the whole popular set.
            //
            // The threshold is bound rather than inlined so this write and
            // `tags_needing_shadow_sync`'s read can never disagree about which
            // tags belong in the shadow.
            conn.execute(
                format!(
                    "DELETE FROM Tags_Popular
                     WHERE tag_id IN ({placeholders}) AND tag_id NOT IN (
                         SELECT id FROM Tags
                         WHERE id IN ({placeholders}) AND count >= ?
                     )"
                ),
                // Both placeholders lists get the same owned batch values.
                params_from_iter(
                    values
                        .iter()
                        .copied()
                        .map(Value::from)
                        .chain(values.iter().copied().map(Value::from))
                        .chain(std::iter::once(Value::from(POPULAR_TAG_THRESHOLD))),
                ),
            )
            .await?;
            conn.execute(
                format!(
                    "INSERT OR IGNORE INTO Tags_Popular(tag_id, name)
                     SELECT id, name FROM Tags
                     WHERE id IN ({placeholders}) AND count >= ?"
                ),
                params_from_iter(
                    values
                        .into_iter()
                        .map(Value::from)
                        .chain(std::iter::once(Value::from(POPULAR_TAG_THRESHOLD))),
                ),
            )
            .await?;
        }
        Ok(())
    }

    /// Adds a `file_id` -> `tag_id` relationship into its namespace partition.
    pub(in crate::db) async fn relationship_add(
        &self,
        conn: &Connection,
        file_id: u64,
        tag_id: u64,
    ) -> Result<()> {
        let Some(namespace_id) = self.tag_namespace_id(conn, tag_id).await? else {
            return Ok(());
        };

        let inserted = conn
            .execute(
                "INSERT OR IGNORE INTO Relationship (file_id, tag_id, namespace)
                 VALUES (?1, ?2, ?3);",
                (file_id as i64, tag_id as i64, namespace_id as i64),
            )
            .await?;
        if inserted > 0 {
            conn.execute(
                "UPDATE Tags SET count = count + 1 WHERE id = ?1;",
                (tag_id as i64,),
            )
            .await?;
            self.sync_tags_popular(conn, &[tag_id]).await?;
        }
        Ok(())
    }

    /// Bulk adds `(file_id, tag_id)` relationships.
    ///
    /// Returns the per-tag count deltas — only tags whose insert actually
    /// created a row are counted. The `Tags.count` rows are deliberately NOT
    /// updated inside this transaction: bumping a shared popular tag's count
    /// is the hottest write-write conflict in the system, so the deltas are
    /// returned and applied afterwards through `tag_counts_apply`, which
    /// serializes those writes behind a single lock.
    pub(in crate::db) async fn relationships_bulk_add(
        &self,
        conn: &Connection,
        relationships: &HashSet<(u64, u64)>,
    ) -> Result<HashMap<u64, u64>> {
        let mut aggregated_deltas = HashMap::new();
        if relationships.is_empty() {
            return Ok(aggregated_deltas);
        }

        // Resolve every *distinct* tag's namespace with chunked lookups instead
        // of one point query per relationship. The old code collected one id per
        // relationship, so a chunk touching 24k relationships across 200 tags
        // issued six `IN` queries that were almost entirely duplicate ids.
        let mut tag_namespaces = HashMap::new();
        let mut distinct_tag_ids: Vec<u64> =
            relationships.iter().map(|(_, tag_id)| *tag_id).collect();
        distinct_tag_ids.sort_unstable();
        distinct_tag_ids.dedup();
        for chunk in distinct_tag_ids.chunks(SQL_CHUNK_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("SELECT id, namespace FROM Tags WHERE id IN ({placeholders});");
            let params: Vec<Value> = chunk.iter().map(|id| Value::from(*id as i64)).collect();
            let mut rows = conn.query(&sql, params_from_iter(params)).await?;
            while let Some(row) = rows.next().await? {
                tag_namespaces.insert(row.get::<u64>(0)?, row.get::<u64>(1)?);
            }
        }

        // The flat table takes the whole batch in one sorted run, keyed by
        // (tag_id, file_id) -- the primary key's order, so its b-tree is
        // extended at its right edge rather than randomly.
        let mut flat: Vec<(u64, u64, u64)> = relationships
            .iter()
            .filter_map(|&(file_id, tag_id)| {
                tag_namespaces
                    .get(&tag_id)
                    .map(|namespace_id| (file_id, tag_id, *namespace_id))
            })
            .collect();
        flat.sort_unstable_by_key(|(_, tag_id, _)| *tag_id);
        for chunk in flat.chunks(SQL_CHUNK_SIZE) {
            let mut holders = Vec::with_capacity(chunk.len());
            let mut params = Vec::with_capacity(chunk.len() * 3);
            for (file_id, tag_id, namespace_id) in chunk {
                holders.push("(?, ?, ?)");
                params.push(Value::from(*file_id as i64));
                params.push(Value::from(*tag_id as i64));
                params.push(Value::from(*namespace_id as i64));
            }
            let mut inserted_rows = conn
                .query(
                    format!(
                        "INSERT OR IGNORE INTO Relationship (file_id, tag_id, namespace) \
                         VALUES {} RETURNING tag_id",
                        holders.join(", ")
                    ),
                    params_from_iter(params),
                )
                .await?;
            // Only genuinely inserted rows appear in RETURNING; OR IGNORE
            // rows are skips and must not bump the count.
            while let Some(row) = inserted_rows.next().await? {
                let tag_id: u64 = row.get(0)?;
                *aggregated_deltas.entry(tag_id).or_default() += 1;
            }
        }

        Ok(aggregated_deltas)
    }

    /// Deletes `(file_id, tag_id)` relationships.
    ///
    /// Returns the per-tag count deltas to subtract (again: only rows the
    /// DELETE actually removed). Like `relationships_bulk_add`, the
    /// `Tags.count` maintenance is deferred to `tag_counts_apply` so the
    /// shared count row stays out of the concurrent write set.
    pub(in crate::db) async fn relationship_bulk_delete(
        &self,
        conn: &Connection,
        relationships: &HashSet<(u64, u64)>,
    ) -> Result<HashMap<u64, u64>> {
        let mut aggregated_deltas = HashMap::new();
        if relationships.is_empty() {
            return Ok(aggregated_deltas);
        }

        // Resolve each *distinct* tag's namespace once. The old code collected
        // one id per relationship, so a chunk touching 24k relationships over
        // 200 tags issued six `IN` queries full of duplicate ids.
        let mut tag_namespaces = HashMap::new();
        let distinct_tag_ids: Vec<u64> = {
            let mut ids: Vec<u64> = relationships.iter().map(|(_, tag_id)| *tag_id).collect();
            ids.sort_unstable();
            ids.dedup();
            ids
        };
        for chunk in distinct_tag_ids.chunks(SQL_CHUNK_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("SELECT id, namespace FROM Tags WHERE id IN ({placeholders});");
            let params: Vec<Value> = chunk.iter().map(|id| Value::from(*id as i64)).collect();
            let mut rows = conn.query(&sql, params_from_iter(params)).await?;
            while let Some(row) = rows.next().await? {
                tag_namespaces.insert(row.get::<u64>(0)?, row.get::<u64>(1)?);
            }
        }

        // The flat table's primary key is `(tag_id, file_id)` too, so the
        // same "pin the tag, list the files" delete is a covering-index seek
        // there as well.
        let mut by_tag: HashMap<u64, Vec<u64>> = HashMap::new();
        for &(file_id, tag_id) in relationships {
            if !tag_namespaces.contains_key(&tag_id) {
                continue;
            }
            by_tag.entry(tag_id).or_default().push(file_id);
        }
        for (tag_id, mut file_ids) in by_tag {
            file_ids.sort_unstable();
            file_ids.dedup();
            for chunk in file_ids.chunks(SQL_CHUNK_SIZE) {
                let placeholders = std::iter::repeat_n("?", chunk.len())
                    .collect::<Vec<_>>()
                    .join(", ");
                let mut params = Vec::with_capacity(chunk.len() + 1);
                params.push(Value::from(tag_id as i64));
                params.extend(chunk.iter().map(|file_id| Value::from(*file_id as i64)));
                let mut deleted_rows = conn
                    .query(
                        format!(
                            "DELETE FROM Relationship
                             WHERE tag_id = ? AND file_id IN ({placeholders})
                             RETURNING tag_id"
                        ),
                        params_from_iter(params),
                    )
                    .await?;
                while let Some(row) = deleted_rows.next().await? {
                    let returned: u64 = row.get(0)?;
                    *aggregated_deltas.entry(returned).or_default() += 1;
                }
            }
        }

        Ok(aggregated_deltas)
    }

    /// Applies accumulated relationship count deltas to `Tags.count`.
    ///
    /// Relationship rows are written by many concurrent write transactions,
    /// but the shared `Tags.count` row they each need to bump is one hot row:
    /// two chunks touching the same popular tag guarantee a write-write
    /// conflict there. So the deltas returned by
    /// `relationships_bulk_add` / `relationship_bulk_delete` are folded in
    /// here — one short serialized transaction at a time, held behind
    /// `tag_count_lock` — after the relationship inserts have already
    /// committed. The heavy relationship inserts stay out of this writer;
    /// only the tiny count bookkeeping serializes, which is the point: the
    /// count row is never written by two transactions at once anymore.
    ///
    /// Deliberately NOT CONCURRENT (`serialized_tx_behavior`): the mutex
    /// already admits one writer at a time, so CONCURRENT would only add
    /// commit-time conflict retries here without any parallelism to trade
    /// them for. This is also the hottest `Tags.count` write in the system.
    pub(crate) async fn tag_counts_apply(
        &self,
        add_deltas: &HashMap<u64, u64>,
        del_deltas: &HashMap<u64, u64>,
    ) -> Result<()> {
        if add_deltas.is_empty() && del_deltas.is_empty() {
            return Ok(());
        }

        // One mutex guard for the whole fold-in, so no two callers ever
        // update the same count row concurrently.
        let _guard = self.tag_count_lock.lock().await;
        // No defensive copies: `retry_mvcc` takes a plain `FnMut` with no
        // `'static` bound, so the retried closure can borrow the caller's maps.
        // The clones this replaces sat *inside* `tag_count_lock`, so for a large
        // chunk they extended the serialized window that every other job's
        // fold-in queues behind, purely to be copied twice.
        self.retry_mvcc(|| async {
            let mut conn = self.connect()?;
            // `tx` rolls back on drop, so a mid-loop failure below unwinds
            // cleanly and `retry_mvcc` re-runs the whole fold-in.
            let tx = conn
                .transaction_with_behavior(Self::serialized_tx_behavior())
                .await?;
            // Fold the deltas in POPULARITY_FOLD_CHUNK pieces inside this one
            // transaction: one count UPDATE plus its matching shadow sync per
            // piece. The whole apply still commits atomically (a failed piece
            // rolls everything back and `retry_mvcc` re-runs it), and a single
            // commit keeps the FTS writer from producing one tiny segment per
            // piece. Chunking exists because limbo's planner is ~quadratic in
            // one statement's expression size: a single unbounded UPDATE with a
            // multi-thousand-term CASE/IN tree cost seconds for 5k deltas and
            // *minutes* for 50k, holding `tag_count_lock` — and every other
            // job's fold-in — hostage the whole time.
            for (deltas, decrement) in [(&add_deltas, false), (&del_deltas, true)] {
                let entries: Vec<(u64, u64)> = deltas.iter().map(|(&k, &v)| (k, v)).collect();
                for piece in entries.chunks(POPULARITY_FOLD_CHUNK) {
                    // `piece` is already a sorted-by-nothing slice of
                    // (id, delta); building a HashMap per piece just to iterate
                    // it twice cost an allocation and 100 rehashes per piece.
                    let (sql, params) = tag_count_update_sql(piece, decrement);
                    // Work out which of this piece actually needs a shadow
                    // write BEFORE the count moves (the test derives the
                    // post-update threshold from the current count). In steady
                    // state the answer is "none" — a tag only leaves the
                    // popular set when its count crosses 5, which is rare —
                    // and skipping the two shadow statements then removes
                    // ~40% of this writer's work, which matters more than the
                    // raw saving because every other job's fold-in queues
                    // behind `tag_count_lock` here. Measured on 4800 deltas
                    // whose tags were all already popular: 1480 -> 553 us per
                    // tag-sync. The filter is exact, so a genuine crossing (or
                    // a shadow that has drifted) still gets written.
                    let shadow_ids = self.tags_needing_shadow_sync(&tx, piece, decrement).await?;
                    tx.execute(sql, params_from_iter(params)).await?;
                    // Mirrors popularity into the FTS shadow in the same
                    // transaction, so a count that crossed the threshold
                    // becomes (or stops being) searchable atomically with the
                    // count itself. Idempotent, so piece-wise is equivalent
                    // to the old single unioned call.
                    if !shadow_ids.is_empty() {
                        self.sync_tags_popular(&tx, &shadow_ids).await?;
                    }
                }
            }
            tx.commit().await
        })
        .await
    }
    pub(in crate::db) async fn relationship_delete(
        &self,
        conn: &Connection,
        file_id: u64,
        tag_id: u64,
    ) -> Result<()> {
        let Some(namespace_id) = self.tag_namespace_id(conn, tag_id).await? else {
            return Ok(());
        };

        let deleted = conn
            .execute(
                "DELETE FROM Relationship WHERE file_id = ?1 AND tag_id = ?2;",
                (file_id as i64, tag_id as i64),
            )
            .await?;
        let _ = namespace_id;
        if deleted > 0 {
            conn.execute(
                "UPDATE Tags SET count = MAX(count - 1, 0) WHERE id = ?1;",
                (tag_id as i64,),
            )
            .await?;
            self.sync_tags_popular(conn, &[tag_id]).await?;
        }
        Ok(())
    }

    /// Gets `(file_id, tag_id)` pairs for a batch of file ids.
    pub(in crate::db) async fn file_id_get_tag_ids_bulk(
        &self,
        conn: &Connection,
        file_ids: &[u64],
    ) -> Result<HashMap<u64, HashSet<u64>>> {
        let mut out: HashMap<u64, HashSet<u64>> = HashMap::new();
        if file_ids.is_empty() {
            return Ok(out);
        }

        for (sql, params) in self
            .build_file_tag_lookup_statements(conn, file_ids)
            .await?
        {
            let mut rows = conn.query(&sql, params_from_iter(params)).await?;
            while let Some(row) = rows.next().await? {
                let f_id: u64 = row.get(0)?;
                let t_id: u64 = row.get(1)?;
                out.entry(f_id).or_default().insert(t_id);
            }
        }

        Ok(out)
    }

    /// The statements `file_id_get_tag_ids_bulk` runs, as `(sql, params)`.
    ///
    /// Split out so the hot path's SQL is observable: the pushdown lives in the
    /// *shape* of the statement, and a test that rebuilt its own SQL would not
    /// notice the function going back to the scanning form.
    pub(in crate::db) async fn build_file_tag_lookup_statements(
        &self,
        _conn: &Connection,
        file_ids: &[u64],
    ) -> Result<Vec<(String, Vec<Value>)>> {
        let mut out = Vec::new();

        // The flat table: one statement, one index seek per id, and the
        // index carries `tag_id` so the read is index-only.
        for chunk in file_ids.chunks(SQL_CHUNK_SIZE) {
            let placeholders = numbered_placeholders(chunk.len());
            let sql = format!(
                "SELECT file_id, tag_id FROM Relationship WHERE file_id IN ({placeholders})"
            );
            let params: Vec<Value> = chunk.iter().map(|id| Value::from(*id as i64)).collect();
            out.push((sql, params));
        }
        Ok(out)
    }

    /// Checks if the parent structure defined inside a single `PluginTag` exists.
    pub(in crate::db) async fn parent_structure_exists(
        &self,
        conn: &Connection,
        plugin_tag: &PluginTag,
    ) -> Result<bool> {
        let Some(relation_ctx) = &plugin_tag.relates_to else {
            return Ok(false);
        };

        let Some(child_id) = self.tag_id_by_name_ns(conn, &plugin_tag.tag).await? else {
            return Ok(false);
        };
        let Some(parent_id) = self.tag_id_by_name_ns(conn, &relation_ctx.tag).await? else {
            return Ok(false);
        };
        let limit_to_id = match &relation_ctx.limit_to {
            Some(lim_tag) => self.tag_id_by_name_ns(conn, lim_tag).await?,
            None => None,
        };

        let mut rows = conn
            .query(
                "SELECT 1
                 FROM Parents
                 WHERE tag_id = ?1
                   AND relate_tag_id = ?2
                   AND limit_to = IFNULL(?3, -1)
                 LIMIT 1;",
                (
                    child_id as i64,
                    parent_id as i64,
                    limit_to_id.map(|id| id as i64),
                ),
            )
            .await?;

        Ok(rows.next().await?.is_some())
    }

    /// Checks if a `relate_to`/`limit_to` pair is already declared.
    pub(in crate::db) async fn parent_relate_limit_exists(
        &self,
        conn: &Connection,
        relate_to: &Tag,
        limit_to: &Tag,
    ) -> Result<bool> {
        let Some(relate_id) = self.tag_id_by_name_ns(conn, relate_to).await? else {
            return Ok(false);
        };
        let Some(limit_id) = self.tag_id_by_name_ns(conn, limit_to).await? else {
            return Ok(false);
        };

        let mut rows = conn
            .query(
                "SELECT 1
                 FROM Parents
                 WHERE relate_tag_id = ?1 AND limit_to = ?2
                 LIMIT 1;",
                (relate_id as i64, limit_id as i64),
            )
            .await?;

        Ok(rows.next().await?.is_some())
    }

    /// Every parent relation limited to `limit_to_tag_id`, as
    /// `(tag_id, relate_tag_id, limit_to)`. Backed by `idx_parents_lim`, so
    /// this is an index lookup, not a scan. Plugins use it to walk
    /// plugin-defined structures stored as tag relations (e.g. e6 pools:
    /// position tags related to post tags, limited to a pool-version tag).
    pub async fn tag_parents_for_limit(
        &self,
        conn: &Connection,
        limit_to_tag_id: u64,
    ) -> Result<Vec<(u64, u64, Option<u64>)>> {
        let mut rows = conn
            .query(
                "SELECT tag_id, relate_tag_id, limit_to
                 FROM Parents
                 WHERE limit_to = ?1;",
                (limit_to_tag_id as i64,),
            )
            .await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            let tag_id: i64 = row.get(0)?;
            let relate_tag_id: i64 = row.get(1)?;
            let limit_to: Option<i64> = row.get(2)?;
            out.push((
                tag_id as u64,
                relate_tag_id as u64,
                limit_to.map(|value| value as u64),
            ));
        }
        Ok(out)
    }

    /// Every parent relation whose relate side is `relate_tag_id`, as
    /// `(tag_id, relate_tag_id, limit_to)`. Backed by `idx_parents_rel`.
    /// Plugins use it to find what hangs off one of their tags (e6: a
    /// post tag's parent/children/pool-position rows).
    pub async fn tag_parents_for_relate(
        &self,
        conn: &Connection,
        relate_tag_id: u64,
    ) -> Result<Vec<(u64, u64, Option<u64>)>> {
        let mut rows = conn
            .query(
                "SELECT tag_id, relate_tag_id, limit_to
                 FROM Parents
                 WHERE relate_tag_id = ?1;",
                (relate_tag_id as i64,),
            )
            .await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            let tag_id: i64 = row.get(0)?;
            let relate_tag_id: i64 = row.get(1)?;
            let limit_to: Option<i64> = row.get(2)?;
            out.push((
                tag_id as u64,
                relate_tag_id as u64,
                limit_to.map(|value| value as u64),
            ));
        }
        Ok(out)
    }

    /// Subset of `tag_ids` that appear as `limit_to` in Parents.
    /// Backed by `idx_parents_lim`. Plugins use it to tell ingested
    /// structures (whose tags other rows limit to, e.g. legacy e6 pools
    /// limited to their Pool_Id tag) from tags that are merely
    /// referenced.
    pub async fn tag_parent_limit_ids(
        &self,
        conn: &Connection,
        tag_ids: &[u64],
    ) -> Result<HashSet<u64>> {
        let mut out = HashSet::new();
        for chunk in tag_ids.chunks(400) {
            if chunk.is_empty() {
                continue;
            }
            let placeholders: Vec<String> =
                chunk.iter().enumerate().map(|(i, _)| format!("?{}", i + 1)).collect();
            let sql = format!(
                "SELECT DISTINCT limit_to FROM Parents WHERE limit_to IN ({});",
                placeholders.join(",")
            );
            let params: Vec<Value> = chunk.iter().map(|id| Value::from(*id as i64)).collect();
            let mut rows = conn.query(sql.as_str(), params_from_iter(params)).await?;
            while let Some(row) = rows.next().await? {
                let limit_to: i64 = row.get(0)?;
                out.insert(limit_to as u64);
            }
        }
        Ok(out)
    }

    /// Resolves a tag's id by name + namespace name.
    async fn tag_id_by_name_ns(&self, conn: &Connection, tag: &Tag) -> Result<Option<u64>> {
        let mut rows = conn
            .query(
                "SELECT t.id
                 FROM Tags t
                 JOIN Namespace n ON t.namespace = n.id
                 WHERE t.name = ?1 AND n.name = ?2
                 LIMIT 1;",
                (tag.name.as_str(), tag.namespace.name.as_str()),
            )
            .await?;

        if let Some(row) = rows.next().await? {
            Ok(Some(row.get(0)?))
        } else {
            Ok(None)
        }
    }
}

/// Builds a single `UPDATE Tags SET count = ... CASE id WHEN ? THEN ? ... END
/// WHERE id IN (...)`, bumping every tag's count by its aggregated delta in
/// one round trip instead of one UPDATE per tag. `decrement` clamps the count
/// at zero via `MAX(count - delta, 0)`.
/// Test-only: build the `UPDATE Tags SET count = ...` statement for a fixture
/// seed. Exists so the lock bench seeds counts through the same statement shape
/// production uses rather than a hand-written variant.
#[cfg(test)]
pub(in crate::db) fn tag_count_seed_sql_for_bench(ids: &[u64]) -> (String, Vec<Value>) {
    let clauses: Vec<String> = ids.iter().map(|_| "WHEN ? THEN ?".to_string()).collect();
    // Placeholders are numbered across both blocks: the CASE pairs come first,
    // then the IN list, so the numbering has to continue rather than restart.
    let placeholders: Vec<String> = (ids.len() * 2 + 1..=ids.len() * 3)
        .map(|i| format!("?{i}"))
        .collect();
    let mut params: Vec<Value> = Vec::with_capacity(ids.len() * 3);
    for id in ids {
        params.push(Value::from(*id as i64));
        params.push(Value::from(5i64));
    }
    for id in ids {
        params.push(Value::from(*id as i64));
    }
    (
        format!(
            "UPDATE Tags SET count = CASE id {} ELSE 0 END WHERE id IN ({})",
            clauses.join(" "),
            placeholders.join(", ")
        ),
        params,
    )
}

fn tag_count_update_sql(deltas: &[(u64, u64)], decrement: bool) -> (String, Vec<Value>) {
    let mut clauses = Vec::with_capacity(deltas.len());
    let mut params = Vec::with_capacity(deltas.len() * 3);
    for (tag_id, delta) in deltas {
        clauses.push("WHEN ? THEN ?".to_string());
        params.push(Value::from(*tag_id as i64));
        params.push(Value::from(*delta as i64));
    }
    let placeholders = std::iter::repeat_n("?", deltas.len())
        .collect::<Vec<_>>()
        .join(", ");
    for (tag_id, _) in deltas {
        params.push(Value::from(*tag_id as i64));
    }
    let expression = if decrement {
        format!("MAX(count - CASE id {} ELSE 0 END, 0)", clauses.join(" "))
    } else {
        format!("count + CASE id {} ELSE 0 END", clauses.join(" "))
    };
    (
        format!("UPDATE Tags SET count = {expression} WHERE id IN ({placeholders});"),
        params,
    )
}

#[cfg(test)]
#[path = "tests/relationship.rs"]
mod tests;
