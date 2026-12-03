//! Historical rollout setting names.
//!
//! Schema v15 introduced a flat `Relationship` table alongside the legacy
//! per-namespace `Relationship_{ns}` partitions, gated by two settings
//! (`relationship_write_mode` / `relationship_read_mode`) so a rollback could
//! be a setting flip. Schema v16 drops the partitions for good: the flat table
//! is the sole store, the engine is flat-only, and the mode enums and accessors
//! are gone.
//!
//! The two setting *names* are kept only so the one-way 14->15 migration can
//! still write the keys it always has. Nothing reads them any more.

use crate::db::TursoDatabase;

/// Setting that decided which tables a relationship write touched (v15 only).
pub(in crate::db) const WRITE_MODE_SETTING: &str = "relationship_write_mode";

/// Setting that decided which tables a relationship read used (v15 only).
pub(in crate::db) const READ_MODE_SETTING: &str = "relationship_read_mode";

#[allow(dead_code)]
impl TursoDatabase {}

#[cfg(test)]
#[path = "tests/relationship_store.rs"]
mod tests;