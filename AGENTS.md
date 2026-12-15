# AGENTS.md — IntScrape

Daemon that scrapes media into a Turso (SQLite-compatible) DB, deduplicated by
file hash, with a `cdylib` plugin system and a local IPC interface for clients
(the webui / CLI). See `README.md` for layout, env vars, and DB tuning.

## Scale is a first-class requirement

Libraries reach **millions of files**. The DB is usually the bottleneck (see the
tuning table in `README.md`), but plugin and client code must not reintroduce
full-library scans. A loop that is fine on 1k rows and hangs on 5M is a bug.

## Performance rules (apply to every change)

- **No O(N²) (or worse) over the full library** in plugins, DB helpers, or
  callbacks. Use an index / spatial structure and *verify* candidates:
  - Hamming on fixed-width hashes → multi-index / pigeonhole hashing
    (`floor+1` segments, then XOR-verify).
  - Otherwise → BK-tree, LSH, or a real DB index — never a nested `for` over all rows.
- **No per-item decode / parse / allocate in a loop.** Decode hashes to `u64`
  once, reuse across callbacks (a `OnceLock` index is already the pattern).
- **Cache expensive whole-set results**, keyed by every input that affects them
  (thresholds + an invalidation version). Don't rebuild a filtered list per page.
- **Paginate at the source** (offset/limit, clamped) and prefer bulk DB ops over
  per-row queries.
- **State the Big-O** of new library-sized loops in the commit/PR message.

## Canonical example (don't regress this)

`plugins/image-dedup` `dedup_list` was O(N²) with a base64 decode per pair,
rebuilt per page → multi-minute hangs at millions of files. Fixed in
`listed_digests` / `dedup_list_impl` with multi-index hashing + `u64` XOR verify
+ a per-floor cache.

## Plugin tests

Mirror the daemon's `src/db` test layout: no inline `#[cfg(test)] mod tests`
blocks in plugin production files. Each production file's tests live in
`src/tests/<module>.rs` beside it, wired at the bottom of the production
file with:

```rust
#[cfg(test)]
#[path = "tests/<module>.rs"]
mod tests;
```

The extracted file opens with `//! Tests for the `<module>` module.` plus
`use super::*;` (the production module itself). One test file per
production file; sub-crates (`file-thumbnail/thumbnailer`, `meganz/mega`)
follow the same rule inside their own `src/`. Path-relative test fixtures
(`include_bytes!` etc.) resolve from the new location — adjust `../` depth
when moving a test.

## Build / deploy

- `cargo build --release` rebuilds the daemon **and** all plugins into
  `compiled_plugins/`. Debug builds do **not** refresh plugins.
- After editing a plugin, rebuild release and restart the daemon.