//! Benchmarks for the database functions that sit on the hot paths.
//!
//! Manual benchmarks, following the convention of the scale benchmarks in
//! `search.rs` and `relationship.rs`: ignored tests that build a realistic
//! fixture, then print per-row latency. Run them with
//!
//! ```text
//! cargo test --lib db::bench -- --ignored --nocapture
//! ```
//!
//! Every knob is an environment variable so a run can be scaled without
//! editing code. Defaults are deliberately small enough to finish in seconds;
//! the interesting numbers come from scaling up:
//!
//! ```text
//! BENCH_FILES=200000 BENCH_TAGS=200000 cargo test --lib \
//!     db::bench -- --ignored --nocapture
//! ```
//!
//! `BENCH_PATH` forces an on-disk location; by default the fixture goes in
//! `/dev/shm` when available so the measurement is of the database and not of
//! the filesystem, and `BENCH_ON_DISK=1` opts out.
//!
//! What these are for: they exist to catch *regressions in shape*, not to
//! produce portable absolute numbers. Turso's timings move with machine, page
//! cache warmth and MVCC journal state, so treat a run as a baseline to diff
//! against, and read the per-row figures against `SQL_CHUNK_SIZE` to see
//! whether a bulk path is actually batching.

#[cfg(test)]
#[path = "tests/bench.rs"]
mod tests;
