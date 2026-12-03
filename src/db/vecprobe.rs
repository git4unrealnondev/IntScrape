//! Probes for turso 0.8.2's vector support, which the ImageHash near-match
//! design depends on.
//!
//! Two questions, in order:
//!
//! 1. `probe_vector_index` -- what is supported at all? Which vector types can
//!    be indexed, which distance functions exist, and does a distance-ordered
//!    query actually get served by an index rather than a scan.
//! 2. `probe_recall` -- given an index that answers, how good is the answer? A
//!    vector index is only useful if it returns the true nearest neighbours
//!    while touching a fraction of the corpus, so this measures recall and
//!    latency against ground truth computed independently in Rust.
//!
//! Both build throwaway databases in /dev/shm and touch no application table.
//!
//! ```text
//! cargo test --release --lib probe_vector_index -- --ignored --nocapture
//! cargo test --release --lib probe_recall -- --ignored --nocapture
//! ```

#[cfg(test)]
#[path = "tests/vecprobe.rs"]
mod tests;
