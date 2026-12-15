//! image-dedup: near-duplicate image review over the host's perceptual hashes.
//!
//! This plugin does **not** compute hashes and does **not** keep its own
//! database. It reads the `ImageHash` digests the host already stores in its
//! `FileHashes` table (one base64 64-bit perceptual hash per file) through a
//! paged, packed bulk read, and stores reviewer decisions as ordinary host
//! tags. Everything lives in the one host DB.
//!
//! Named callbacks (renamed from the old `clip_search_*` set):
//!   * `dedup_list(offset, limit, min_similarity)` — page of digests that have a
//!     near-duplicate, plus `total`.
//!   * `dedup_rank(digest, limit, min_score)` — neighbours of one digest, best
//!     first, with `digests` / `scores` / `hash_matches`.
//!   * `dedup_compare(digest_a, digest_b)` — pair `score` (6 decimals).
//!   * `dedup_verdict(digest_a, digest_b, verdict)` — persist a decision.
//!   * `dedup_mark(digest, mark)` / `dedup_marks()` — keep/discard marks.
//!
//! # Storage layout
//!
//! The in-memory index is **bytes-first**: every digest is decoded once to its
//! `u64` perceptual hash and stored in one contiguous `Vec<u64>`. Nothing on a
//! hot path (rank, list, incremental add) touches base64 or `String`: matching
//! is a scan over `&[u64]` with `xor` + `count_ones`, and paging re-encodes only
//! the returned page. Per-row storage is 8 B of hash + 4 B of packed file id
//! + 1 bit of padded-spelling flag -- ~12 B/row measured in steady state,
//! instead of the ~300 B/row a `Vec<String>` + `HashMap` layout costs. The
//! hash array is kept sorted (binary-search lookup, no hash table); digests
//! added live sit in a small pending tail behind a flat open-addressing
//! table (parallel key/value arrays, occupancy bitset) until a lazy
//! compaction folds them into the sorted prefix and frees the table.
//!
//! The initial build streams the host's `ImageHash` rows through the paged
//! packed bulk read (`get_file_hashes_algorithm_page`): the algorithm filter
//! runs at the source, rows arrive as parallel arrays (no per-row tuples or
//! `String`s on the wire) in digest order, and the plugin folds them with a
//! single parallel sort of packed `(hash, file_id, flag)` pairs. Sorting *is*
//! the dedup pass, and its output is already the steady-state layout -- no
//! temporary hash table, no compaction merge, no row permutation.
//! Reviewer verdicts live in a sorted packed pair array behind
//! a bitset Bloom prefilter, so the inner candidate loop is a bit test rather
//! than a hash. Per-floor matched sets are bitsets (1 bit/row).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
use base64::Engine;
use rayon::prelude::*;
use shared_types::{
    CallbackCustomDataReturning, CallbackInfoInput, CVec, FileTagAction,
    GenericNamespaceObj, GlobalCallbacks, Plugin, PluginTag, Tag, TagOperation, plugin_ffi,
};

const PLUGIN_NAME: &str = "image-dedup";
const CALLBACK_VERSION: u64 = 1;
const STARTUP_SETTING: &str = "PLUGIN_ImageDedup_ShouldRun";

const HASH_ALGORITHM: &str = "ImageHash";
const MARK_NS: &str = "Dedup-mark";
const DIFF_NS: &str = "Dedup-different";

const DEFAULT_LIST_LIMIT: usize = 256;
const MAX_LIST_LIMIT: usize = 4096;
const DEFAULT_NEIGHBOURS: usize = 16;
const MAX_RANK_LIMIT: usize = 200;
const MIN_SCORE_SCALE: u64 = 1_000_000;
/// A perceptual hash is 64 bits.
const HASH_BITS: u32 = 64;
/// Cap on cached per-digest rank results, so paging through the whole library
/// cannot grow the cache without bound.
const MAX_RANK_CACHE: usize = 512;

// ---------------------------------------------------------------------------
// Compact byte storage
// ---------------------------------------------------------------------------

/// A growable bit vector: packed flags and per-floor "has a neighbour" sets.
#[derive(Clone, Default)]
struct Bitset {
    words: Vec<u64>,
    count: usize,
}

impl Bitset {
    fn new(bits: usize) -> Self {
        Self {
            words: vec![0; bits.div_ceil(64)],
            count: 0,
        }
    }

    fn ensure_bits(&mut self, bits: usize) {
        let words = bits.div_ceil(64);
        if self.words.len() < words {
            self.words.resize(words, 0);
        }
    }

    #[inline]
    fn get(&self, i: usize) -> bool {
        self.words
            .get(i / 64)
            .is_some_and(|w| (w >> (i % 64)) & 1 != 0)
    }

    /// Sets a bit; returns `true` when it was not already set.
    #[inline]
    fn set(&mut self, i: usize) -> bool {
        let word = i / 64;
        if word >= self.words.len() {
            self.words.resize(word + 1, 0);
        }
        let bit = 1u64 << (i % 64);
        if self.words[word] & bit != 0 {
            return false;
        }
        self.words[word] |= bit;
        self.count += 1;
        true
    }

    #[inline]
    fn count(&self) -> usize {
        self.count
    }

    /// Merges another bitset's set bits into this one (`self |= other`) and
    /// recomputes the population count.
    fn or_union(&mut self, other: &Bitset) {
        if other.words.len() > self.words.len() {
            self.words.resize(other.words.len(), 0);
        }
        for (word, &other_word) in self.words.iter_mut().zip(&other.words) {
            *word |= other_word;
        }
        self.count = self.words.iter().map(|w| w.count_ones() as usize).sum();
    }
}

/// Rebuilds a bitset under a row permutation (`new_pos -> old_pos`).
fn permuted_bitset(bits: &Bitset, order: &[u32]) -> Bitset {
    let mut out = Bitset::new(order.len());
    for (new_pos, &old_pos) in order.iter().enumerate() {
        if bits.get(old_pos as usize) {
            out.set(new_pos);
        }
    }
    out
}

/// Flat open-addressing `hash -> row` table: parallel `keys`/`vals` arrays
/// plus an occupancy bitset (12.125 bytes/slot at load <= 0.75, no per-entry
/// allocation, no control bytes, no SipHash). Keys are perceptual hashes
/// (already high-entropy); `mix64` spreads the low bits used for slots.
/// Triangular probing guarantees full coverage for power-of-two sizes.
struct FlatIndex {
    keys: Vec<u64>,
    vals: Vec<u32>,
    occupied: Bitset,
    len: usize,
}

impl FlatIndex {
    fn with_capacity(n: usize) -> Self {
        let need = n.saturating_add(n / 3).saturating_add(16);
        let slots = need.next_power_of_two().max(16);
        Self {
            keys: vec![0; slots],
            vals: vec![0; slots],
            occupied: Bitset::new(slots),
            len: 0,
        }
    }

    fn slots(&self) -> usize {
        self.keys.len()
    }

    #[inline]
    fn get(&self, key: u64) -> Option<u32> {
        if self.len == 0 {
            return None;
        }
        let mask = self.slots() - 1;
        let mut i = mix64(key) as usize & mask;
        let mut step = 1usize;
        loop {
            if !self.occupied.get(i) {
                return None;
            }
            if self.keys[i] == key {
                return Some(self.vals[i]);
            }
            i = (i + step) & mask;
            step += 1;
        }
    }

    fn insert(&mut self, key: u64, value: u32) {
        if (self.len + 1) * 4 > self.slots() * 3 {
            self.grow();
        }
        let mask = self.slots() - 1;
        let mut i = mix64(key) as usize & mask;
        let mut step = 1usize;
        loop {
            if self.occupied.get(i) {
                if self.keys[i] == key {
                    self.vals[i] = value;
                    return;
                }
            } else {
                self.occupied.set(i);
                self.keys[i] = key;
                self.vals[i] = value;
                self.len += 1;
                return;
            }
            i = (i + step) & mask;
            step += 1;
        }
    }

    fn grow(&mut self) {
        let slots = self.slots() * 2;
        let mut next = Self {
            keys: vec![0; slots],
            vals: vec![0; slots],
            occupied: Bitset::new(slots),
            len: 0,
        };
        for i in 0..self.slots() {
            if self.occupied.get(i) {
                next.insert(self.keys[i], self.vals[i]);
            }
        }
        *self = next;
    }

    fn bytes(&self) -> usize {
        self.keys.capacity() * 8 + self.vals.capacity() * 4 + self.occupied.words.capacity() * 8
    }
}

/// Raw-byte arena for digest spellings that are not canonical no-pad base64.
/// Digests are bytes, so no `String`/`Box<str>` is ever stored in the index.
#[derive(Default)]
struct ByteArena {
    bytes: Vec<u8>,
    spans: Vec<(u32, u32)>,
}

impl ByteArena {
    fn push(&mut self, data: &[u8]) -> u32 {
        let start = self.bytes.len() as u32;
        self.bytes.extend_from_slice(data);
        let id = self.spans.len() as u32;
        self.spans.push((start, data.len() as u32));
        id
    }

    fn get(&self, id: u32) -> &[u8] {
        let (start, len) = self.spans[id as usize];
        &self.bytes[start as usize..(start + len) as usize]
    }

    fn bytes(&self) -> usize {
        self.bytes.capacity() + self.spans.capacity() * 8
    }
}

/// FNV-1a fingerprint of a raw digest, used only to shard the rare non-64-bit
/// digest lookups. Collisions are resolved by comparing the arena bytes.
fn digest_fingerprint(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// A digest the plugin cannot use for matching (not a 64-bit base64 hash, e.g.
/// a 128-bit hash or a malformed row). Stored as raw bytes in the arena.
struct OtherDigest {
    digest: u32,
    file_ids: Vec<u64>,
}

/// Byte-oriented index. Parallel contiguous arrays keep the hot read paths
/// sequential: `hashes` is the data compared, `file_ids` is packed metadata.
struct IndexState {
    /// Raw 64-bit perceptual hashes. Rows are distinct (identical digests merge).
    hashes: Vec<u64>,
    /// First file id per row, packed to `u32` (`0` = unknown / overflowed into
    /// the sparse map). Halves this array's footprint versus `u64` ids.
    file_ids: Vec<u32>,
    /// Additional file ids for a digest shared by several files (rare).
    extra_file_ids: HashMap<u32, Vec<u64>>,
    /// Rows `[0, sorted_len)` are sorted ascending by hash (the steady-state
    /// layout: lookup is a binary search, no hash table at all). Rows added
    /// since the last compaction live in the unsorted tail and are indexed by
    /// this small flat table until the next compaction folds them in.
    sorted_len: usize,
    pending: FlatIndex,
    /// Rows whose stored digest is the padded base64 spelling.
    padded: Bitset,
    /// Rows with a decodable but non-canonical spelling (rare): row -> arena id.
    exact: HashMap<u32, u32>,
    /// Raw bytes for non-canonical / un-decodable digests (usually empty).
    arena: ByteArena,
    /// Digests that are not 64-bit hashes; never matched, kept for lookups.
    other: Vec<OtherDigest>,
    /// Fingerprint -> `other` indices; arena bytes break any collision.
    other_by_digest: HashMap<u64, Vec<u32>>,
}

/// Result of [`IndexState::insert`].
enum Inserted {
    Hash { idx: u32, new: bool },
    Other,
}

/// Stores an un-decodable digest (raw bytes, e.g. a 128-bit hash or a
/// malformed row) so `dedup_compare`/marks still resolve it. Never takes part
/// in matching; deduplicates by Fingerprint shard + byte compare.
fn insert_other(state: &mut IndexState, bytes: &[u8], file_id: Option<u64>) {
    if let Some(i) = state.find_other(bytes) {
        let od = &mut state.other[i as usize];
        if let Some(fid) = file_id {
            if fid != 0 && !od.file_ids.contains(&fid) {
                od.file_ids.push(fid);
            }
        }
        return;
    }
    let mut ids = Vec::new();
    if let Some(fid) = file_id {
        if fid != 0 {
            ids.push(fid);
        }
    }
    let id = state.arena.push(bytes);
    let i = state.other.len() as u32;
    state.other.push(OtherDigest {
        digest: id,
        file_ids: ids,
    });
    state
        .other_by_digest
        .entry(digest_fingerprint(bytes))
        .or_default()
        .push(i);
}

impl IndexState {
    fn new() -> Self {
        Self::with_capacity(0)
    }

    fn with_capacity(n: usize) -> Self {
        Self {
            hashes: Vec::with_capacity(n),
            file_ids: Vec::with_capacity(n),
            extra_file_ids: HashMap::new(),
            sorted_len: 0,
            pending: FlatIndex::with_capacity(n),
            padded: Bitset::new(n),
            exact: HashMap::new(),
            arena: ByteArena::default(),
            other: Vec::new(),
            other_by_digest: HashMap::new(),
        }
    }

    fn len(&self) -> usize {
        self.hashes.len() + self.other.len()
    }

    /// Rows that participate in matching (64-bit hashes only).
    fn matching_len(&self) -> usize {
        self.hashes.len()
    }

    /// O(1) insert/update. Returns the row index (for 64-bit hashes).
    fn insert(&mut self, digest: &str, file_id: Option<u64>) -> Inserted {
        if let Some(h) = decode_u64(digest) {
            if let Some(idx) = self.lookup_hash(h) {
                if let Some(fid) = file_id {
                    self.add_file_id(idx, fid);
                }
                return Inserted::Hash { idx, new: false };
            }
            let idx = self.push_hash(h);
            self.note_spelling(idx, digest);
            if let Some(fid) = file_id {
                self.add_file_id(idx, fid);
            }
            return Inserted::Hash { idx, new: true };
        }

        // Not a 64-bit hash: keep the raw bytes so `dedup_compare`/marks still
        // resolve it, but it never takes part in matching.
        insert_other(self, digest.as_bytes(), file_id);
        Inserted::Other
    }

    /// Finds a non-64-bit digest by its raw bytes (fingerprint shard + verify).
    fn find_other(&self, bytes: &[u8]) -> Option<u32> {
        let ids = self.other_by_digest.get(&digest_fingerprint(bytes))?;
        ids.iter()
            .copied()
            .find(|&i| self.arena.get(self.other[i as usize].digest) == bytes)
    }

    fn push_hash(&mut self, h: u64) -> u32 {
        let idx = self.hashes.len() as u32;
        self.hashes.push(h);
        self.file_ids.push(0);
        self.pending.insert(h, idx);
        self.padded.ensure_bits(self.hashes.len());
        idx
    }

    fn add_file_id(&mut self, idx: u32, fid: u64) {
        if fid == 0 {
            return;
        }
        let slot = &mut self.file_ids[idx as usize];
        if *slot == 0 && fid <= u32::MAX as u64 {
            *slot = fid as u32;
            return;
        }
        if *slot as u64 == fid {
            return;
        }
        let extra = self.extra_file_ids.entry(idx).or_default();
        if !extra.contains(&fid) {
            extra.push(fid);
        }
    }

    /// Records whether the stored spelling is canonical, padded, or something
    /// else (the last case keeps the exact string so DB lookups still match).
    fn note_spelling(&mut self, idx: u32, digest: &str) {
        let mut buf = [0u8; 16];
        let h = self.hashes[idx as usize];
        let Ok(n) = STANDARD_NO_PAD.encode_slice(h.to_be_bytes(), &mut buf) else {
            return;
        };
        let s = digest.as_bytes();
        if s == &buf[..n] {
            return;
        }
        if s.len() == n + 1 && s[..n] == buf[..n] && s[n] == b'=' {
            let i = idx as usize;
            self.padded.set(i);
        } else {
            let id = self.arena.push(s);
            self.exact.insert(idx, id);
        }
    }

    fn index_of(&self, digest: &str) -> Option<u32> {
        decode_u64(digest).and_then(|h| self.lookup_hash(h))
    }

    /// Hash -> row: binary search over the sorted prefix, flat table for the
    /// pending tail. O(log N) / O(1).
    #[inline]
    fn lookup_hash(&self, h: u64) -> Option<u32> {
        match self.hashes[..self.sorted_len].binary_search(&h) {
            Ok(i) => Some(i as u32),
            Err(_) => self.pending.get(h),
        }
    }

    fn pending_len(&self) -> usize {
        self.hashes.len() - self.sorted_len
    }

    /// Compaction keeps the pending flat table bounded (it is freed back to a
    /// minimum-size table on every compaction).
    fn needs_compaction(&self) -> bool {
        let pending = self.pending_len();
        pending >= 8192 && pending.saturating_mul(4) >= self.sorted_len.max(1)
    }

    /// Folds the pending tail into the sorted prefix (merge, O(N)), permuting
    /// every row-indexed structure along with the arrays. Returns the
    /// permutation (`new_pos -> old_pos`) so per-floor matched bitsets can be
    /// permuted by the caller; `None` when there was nothing to fold in.
    fn compact_sorted(&mut self) -> Option<Vec<u32>> {
        let n = self.hashes.len();
        if self.pending_len() == 0 {
            return None;
        }
        let mut tail: Vec<u32> = (self.sorted_len as u32..n as u32).collect();
        tail.sort_unstable_by_key(|&i| self.hashes[i as usize]);

        let mut order: Vec<u32> = Vec::with_capacity(n);
        let (mut a, mut b) = (0usize, 0usize);
        while a < self.sorted_len && b < tail.len() {
            let (ai, bi) = (a as u32, tail[b]);
            if self.hashes[ai as usize] < self.hashes[bi as usize] {
                order.push(ai);
                a += 1;
            } else {
                order.push(bi);
                b += 1;
            }
        }
        order.extend((a..self.sorted_len).map(|i| i as u32));
        order.extend(tail[b..].iter().copied());

        // old_pos -> new_pos, for remapping the sparse row-keyed maps.
        let mut pos_of_old = vec![0u32; n];
        for (new_pos, &old_pos) in order.iter().enumerate() {
            pos_of_old[old_pos as usize] = new_pos as u32;
        }

        let old_hashes = std::mem::take(&mut self.hashes);
        let old_file_ids = std::mem::take(&mut self.file_ids);
        self.hashes = order.iter().map(|&i| old_hashes[i as usize]).collect();
        self.file_ids = order.iter().map(|&i| old_file_ids[i as usize]).collect();
        self.padded = permuted_bitset(&self.padded, &order);

        let old_exact = std::mem::take(&mut self.exact);
        self.exact = old_exact
            .into_iter()
            .map(|(old, id)| (pos_of_old[old as usize], id))
            .collect();
        let old_extra = std::mem::take(&mut self.extra_file_ids);
        self.extra_file_ids = old_extra
            .into_iter()
            .map(|(old, ids)| (pos_of_old[old as usize], ids))
            .collect();

        self.sorted_len = n;
        self.pending = FlatIndex::with_capacity(0);
        Some(order)
    }

    /// Every file id recorded for one row (first id + rare extras).
    fn file_ids_of(&self, idx: u32) -> impl Iterator<Item = u64> + '_ {
        let first = self.file_ids[idx as usize] as u64;
        let extra = self
            .extra_file_ids
            .get(&idx)
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        std::iter::once(first)
            .filter(|f| *f != 0)
            .chain(extra.iter().copied())
    }

    fn first_file_id(&self, idx: u32) -> Option<u64> {
        let first = self.file_ids[idx as usize] as u64;
        if first != 0 {
            return Some(first);
        }
        self.extra_file_ids
            .get(&idx)
            .and_then(|v| v.first().copied())
    }

    fn file_ids_for_digest(&self, digest: &str) -> Vec<u64> {
        if let Some(idx) = self.index_of(digest) {
            return self.file_ids_of(idx).collect();
        }
        if let Some(i) = self.find_other(digest.as_bytes()) {
            return self.other[i as usize].file_ids.clone();
        }
        Vec::new()
    }

    /// Re-encodes one row's digest. This is the *only* place a digest string is
    /// materialized on a read path, and only for the requested page.
    fn digest_string(&self, idx: u32) -> String {
        if let Some(&id) = self.exact.get(&idx) {
            return String::from_utf8_lossy(self.arena.get(id)).into_owned();
        }
        let h = self.hashes[idx as usize];
        let mut buf = [0u8; 16];
        let n = STANDARD_NO_PAD
            .encode_slice(h.to_be_bytes(), &mut buf)
            .unwrap_or(0);
        let mut out = String::with_capacity(n + 1);
        // base64 output is ASCII.
        out.push_str(std::str::from_utf8(&buf[..n]).unwrap_or_default());
        if self.padded.get(idx as usize) {
            out.push('=');
        }
        out
    }

    /// Merges one hash row from a freshly built index (used by `dedup_refresh`).
    fn merge_hash_row(&mut self, src: &IndexState, i: u32) {
        let h = src.hashes[i as usize];
        let existing = self.lookup_hash(h);
        let idx = match existing {
            Some(idx) => idx,
            None => self.push_hash(h),
        };
        self.add_file_id(idx, src.file_ids[i as usize] as u64);
        if let Some(extra) = src.extra_file_ids.get(&i) {
            for &f in extra {
                self.add_file_id(idx, f);
            }
        }
        if src.padded.get(i as usize) {
            self.padded.ensure_bits(self.hashes.len());
            self.padded.set(idx as usize);
        }
        if let Some(&id) = src.exact.get(&i) {
            if !self.exact.contains_key(&idx) {
                let id = self.arena.push(src.arena.get(id));
                self.exact.insert(idx, id);
            }
        }
    }

    /// Approximate resident size of the byte index, for the startup log.
    fn approx_bytes(&self) -> usize {
        self.hashes.capacity() * 8
            + self.file_ids.capacity() * 4
            + self.pending.bytes()
            + self.padded.words.capacity() * 8
            + self.extra_file_ids.capacity() * 16
            + self.exact.capacity() * 8
            + self.arena.bytes()
            + self
                .other
                .iter()
                .map(|o| 24 + o.file_ids.capacity() * 8)
                .sum::<usize>()
            + self.other_by_digest.capacity() * 24
    }
}

static INDEX: OnceLock<RwLock<IndexState>> = OnceLock::new();
/// Bumped when the matching index changes (a new hash row). File-id-only
/// updates and non-64-bit rows do not bump it: list/rank results are unchanged.
static INDEX_VERSION: AtomicU64 = AtomicU64::new(0);

/// Serializes incremental ingest so per-floor cache updates apply in version
/// order (otherwise a concurrent add makes the next read rebuild instead).
static INGEST_LOCK: Mutex<()> = Mutex::new(());

static LOGGED: OnceLock<Mutex<HashSet<u64>>> = OnceLock::new();

fn log_once(message: String) {
    let logged = LOGGED.get_or_init(|| Mutex::new(HashSet::new()));
    if logged
        .lock()
        .unwrap()
        .insert(digest_fingerprint(message.as_bytes()))
    {
        let _ = client::log_silent(message);
    }
}

fn index_version() -> u64 {
    INDEX_VERSION.load(Ordering::Relaxed)
}

fn bump_index_version() {
    INDEX_VERSION.fetch_add(1, Ordering::Relaxed);
}

/// Folds the pending tail into the sorted prefix when it outgrows the
/// threshold, permuting cached floor bitsets in place (no list rebuild) and
/// clearing the row-index rank cache. Runs under the index write lock, so no
/// reader can observe row indices mid-permutation; callers that extract row
/// indices must hold a read guard across the extraction+use (list/rank do).
/// Lock order is index -> list/rank caches, matching incremental ingest.
fn maybe_compact() {
    let needs = index().read().unwrap().needs_compaction();
    if !needs {
        return;
    }
    let mut state = index().write().unwrap();
    if !state.needs_compaction() {
        return;
    }
    let Some(order) = state.compact_sorted() else {
        return;
    };
    bump_index_version();
    let iv = index_version();
    {
        let mut guard = list_cache().lock().unwrap();
        for fc in guard.values_mut() {
            fc.bits = permuted_bitset(&fc.bits, &order);
            fc.index_version = iv;
        }
    }
    rank_cache().lock().unwrap().clear();
}

fn ns(name: &str) -> GenericNamespaceObj {
    GenericNamespaceObj {
        name: name.into(),
        description: Some("image-dedup metadata".into()),
    }
}

fn tag(namespace: &str, value: impl Into<String>) -> Tag {
    Tag {
        namespace: ns(namespace),
        name: value.into(),
    }
}

/// Rows per keyset page when streaming the `ImageHash` rows over IPC. Bounds
/// the daemon-side response buffer (a whole multi-million-row library would
/// otherwise be materialized + encoded in one multi-hundred-MB answer) at the
/// cost of a handful of extra round trips: each page is a pure index seek +
/// range scan on `(algorithm, digest)`.
const BULK_PAGE_ROWS: u64 = 1 << 20;

/// Builds the index from the host's `FileHashes` table (the `ImageHash`
/// algorithm rows) via the paged packed bulk read.
///
/// Every row is decoded once to its `u64` hash right at the scan; nothing
/// keeps a `String`. The rows stream in digest order with no per-row
/// allocations, and the fold (see [`build_from_pairs`]) is one parallel sort.
fn build_index() -> IndexState {
    // (hash, file_id << 1 | padded). File ids are rowids, far below 2^63, so
    // the flag never collides with the id. Sorting by the payload also makes
    // the lowest file id the first pair of every equal-hash run, matching the
    // previous "first spelling wins" behavior.
    let mut pairs: Vec<(u64, u64)> = Vec::new();
    // Rare un-decodable digests, kept for lookups only.
    let mut others: Vec<(Vec<u8>, u64)> = Vec::new();

    let mut after: Option<String> = None;
    loop {
        let page = match client::get_file_hashes_algorithm_page(
            HASH_ALGORITHM.to_string(),
            after,
            BULK_PAGE_ROWS,
        ) {
            Ok(page) => page,
            Err(error) => {
                log_once(format!("{PLUGIN_NAME}: cannot read file hashes: {error}"));
                return IndexState::new();
            }
        };
        let rows = page.file_ids.len();
        if rows == 0 {
            break;
        }
        // The daemon is trusted (same build), but a truncated/corrupted page
        // must not panic the index build: lens must tile `digests` exactly.
        let tiled: usize = page.digest_lens.iter().map(|&l| l as usize).sum();
        if tiled != page.digests.len() {
            log_once(format!(
                "{PLUGIN_NAME}: inconsistent hash page ({tiled} digest bytes for {})",
                page.digests.len()
            ));
            break;
        }
        pairs.reserve(rows);
        let digests = page.digests.as_slice();
        let mut offset = 0usize;
        let mut last_len = 0usize;
        for i in 0..rows {
            let len = page.digest_lens[i] as usize;
            let digest = &digests[offset..offset + len];
            offset += len;
            match decode_packed_bytes(digest) {
                Some((h, padded)) => {
                    pairs.push((h, (page.file_ids[i] << 1) | padded as u64));
                }
                None => others.push((digest.to_vec(), page.file_ids[i])),
            }
            last_len = len;
        }

        // The last digest of the page is the next page's cursor. Digest
        // spellings are base64 (ASCII), so they are valid UTF-8; a malformed
        // row means we cannot form a safe cursor, so stop after this page.
        match std::str::from_utf8(&digests[offset - last_len..offset]) {
            Ok(cursor) => after = Some(cursor.to_owned()),
            Err(_) => break,
        }
        if rows < BULK_PAGE_ROWS as usize {
            break;
        }
    }

    build_from_pairs(pairs, others)
}

/// Decodes a packed digest byte slice to `(hash, padded_spelling)` without
/// materializing a `String`. A decodable 8-byte digest is exactly the
/// canonical no-pad spelling (11 bytes) or the standard padded one (12
/// bytes), so the flag is derivable from the length alone.
#[inline]
fn decode_packed_bytes(digest: &[u8]) -> Option<(u64, bool)> {
    let mut buf = [0u8; 8];
    let n = STANDARD_NO_PAD
        .decode_slice(digest, &mut buf)
        .ok()
        .or_else(|| STANDARD.decode_slice(digest, &mut buf).ok())?;
    if n != 8 {
        return None;
    }
    Some((u64::from_be_bytes(buf), digest.len() == 12))
}

/// Folds scanned `(hash, file_id << 1 | padded)` pairs and rare un-decodable
/// digest rows into a finished, fully-sorted [`IndexState`].
///
/// One sort of packed 16-byte pairs replaces both the insert-time hash table
/// and the later compaction merge: sorting *is* the dedup pass (identical
/// hashes become adjacent, spelling variants of the same hash included), and
/// the result is already the steady-state layout -- the whole array sorted,
/// `sorted_len == len`, no pending tail, no FlatIndex, and no permutation of
/// the row-indexed structures.
fn build_from_pairs(mut pairs: Vec<(u64, u64)>, others: Vec<(Vec<u8>, u64)>) -> IndexState {
    pairs.par_sort_unstable();

    // Capacity is the row count (an upper bound): duplicate hashes only
    // occur for spelling variants, which are rare, so the waste is ~zero.
    let mut state = IndexState::with_capacity(pairs.len());
    let mut i = 0usize;
    while i < pairs.len() {
        let h = pairs[i].0;
        let idx = state.hashes.len() as u32;
        state.hashes.push(h);
        state.file_ids.push(0);
        if pairs[i].1 & 1 != 0 {
            state.padded.ensure_bits(state.hashes.len());
            state.padded.set(idx as usize);
        }
        state.add_file_id(idx, pairs[i].1 >> 1);
        i += 1;
        while i < pairs.len() && pairs[i].0 == h {
            state.add_file_id(idx, pairs[i].1 >> 1);
            i += 1;
        }
    }
    state.sorted_len = state.hashes.len();

    // The bulk fold never populates the pending tail; release its capacity
    // (~25 B/row at build size) back to the minimum. Later incremental adds
    // regrow it amortized O(1) through `FlatIndex::insert`.
    state.pending = FlatIndex::with_capacity(0);

    for (bytes, file_id) in others {
        insert_other(&mut state, &bytes, Some(file_id));
    }
    state
}

/// Process-local cache. Built once (lazy) then kept live via `dedup_add` /
/// `dedup_refresh` so IPC callers get lightning-fast access with no DB rescan.
fn index() -> &'static RwLock<IndexState> {
    INDEX.get_or_init(|| RwLock::new(build_index()))
}

fn ensure_built() {
    let _ = index();
}

/// Decodes a base64 digest into exactly `N` bytes without allocating.
fn decode_bytes<const N: usize>(digest: &str) -> Option<[u8; N]> {
    let mut buf = [0u8; N];
    let n = STANDARD_NO_PAD
        .decode_slice(digest.as_bytes(), &mut buf)
        .ok()
        .or_else(|| STANDARD.decode_slice(digest.as_bytes(), &mut buf).ok())?;
    if n != N {
        return None;
    }
    Some(buf)
}

/// Decodes a base64 perceptual hash to its 64-bit value.
///
/// Returns `None` for anything that is not exactly 8 bytes (128-bit hashes,
/// malformed rows); such digests never match, which is correct for this
/// 64-bit-hash plugin.
fn decode_u64(digest: &str) -> Option<u64> {
    decode_bytes::<8>(digest).map(u64::from_be_bytes)
}

/// Decodes a base64 digest of any length (used by the general Hamming path).
fn decode_hash(digest: &str) -> Option<Vec<u8>> {
    STANDARD_NO_PAD
        .decode(digest)
        .ok()
        .or_else(|| STANDARD.decode(digest).ok())
}

/// Hamming distance in bits between two base64 perceptual hashes.
fn hamming(a: &str, b: &str) -> Option<u32> {
    let (a, b) = (decode_hash(a)?, decode_hash(b)?);
    if a.len() != b.len() {
        return None;
    }
    Some(a.iter().zip(b.iter()).map(|(x, y)| (x ^ y).count_ones()).sum())
}

/// Fast path for the pair score: both digests are 64-bit hashes.
fn digest_distance(a: &str, b: &str) -> Option<u32> {
    if let (Some(ha), Some(hb)) = (decode_u64(a), decode_u64(b)) {
        return Some((ha ^ hb).count_ones());
    }
    hamming(a, b)
}

fn score_string(distance: u32) -> String {
    let sim = 1.0 - (distance as f64 / HASH_BITS as f64);
    format!("{:.6}", sim.clamp(0.0, 1.0))
}

/// Fixed-point (0..=1e6) similarity floor -> max hamming distance.
fn distance_floor(min_score: u64) -> u32 {
    if min_score == 0 || min_score >= MIN_SCORE_SCALE {
        return HASH_BITS;
    }
    let sim = min_score as f64 / MIN_SCORE_SCALE as f64;
    ((1.0 - sim) * HASH_BITS as f64).round() as u32
}

fn fixed(min_similarity: u64) -> u32 {
    distance_floor(min_similarity)
}

/// Order-independent numeric key for a pair of hashes (hot-path friendly).
fn pair_key_u64(a: u64, b: u64) -> (u64, u64) {
    if a <= b { (a, b) } else { (b, a) }
}

#[inline]
fn mix64(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    x ^ (x >> 33)
}

/// "Different" verdict pairs: a sorted packed `Vec<(u64, u64)>` (16 bytes per
/// pair, binary search on the rare Bloom-positive) behind a bitset Bloom
/// prefilter. Candidate loops do one bit test -- almost always false -- and
/// only touch the array on a possible hit. Verdicts are rare (reviewer
/// actions), so the sorted insert's memmove is irrelevant.
#[derive(Clone, Default)]
struct DifferentSet {
    pairs: Vec<(u64, u64)>,
    filter: Bitset,
}

impl DifferentSet {
    fn new() -> Self {
        Self::default()
    }

    fn from_sorted(mut pairs: Vec<(u64, u64)>) -> Self {
        pairs.sort_unstable();
        pairs.dedup();
        let mut set = Self {
            pairs,
            filter: Bitset::default(),
        };
        set.rebuild_filter();
        set
    }

    fn len(&self) -> usize {
        self.pairs.len()
    }

    #[inline]
    fn contains(&self, a: u64, b: u64) -> bool {
        if self.pairs.is_empty() {
            return false;
        }
        let key = pair_key_u64(a, b);
        let bits = self.filter.words.len() * 64;
        if bits == 0 {
            return false;
        }
        if !self.filter.get((filter_index(key) as usize) & (bits - 1)) {
            return false;
        }
        self.pairs.binary_search(&key).is_ok()
    }

    fn insert(&mut self, a: u64, b: u64) {
        let key = pair_key_u64(a, b);
        match self.pairs.binary_search(&key) {
            Ok(_) => return,
            Err(pos) => self.pairs.insert(pos, key),
        }
        let want = (self.pairs.len().saturating_mul(16))
            .clamp(1024, 1 << 23)
            .next_power_of_two();
        if self.filter.words.len() * 64 < want {
            self.rebuild_filter();
        } else {
            let bits = self.filter.words.len() * 64;
            self.filter.set((filter_index(key) as usize) & (bits - 1));
        }
    }

    fn rebuild_filter(&mut self) {
        let want = (self.pairs.len().saturating_mul(16))
            .clamp(1024, 1 << 23)
            .next_power_of_two();
        self.filter = Bitset::new(want);
        for &key in &self.pairs {
            self.filter.set((filter_index(key) as usize) & (want - 1));
        }
    }
}

#[inline]
fn filter_index(key: (u64, u64)) -> u64 {
    mix64(key.0) ^ mix64(key.1).rotate_left(31)
}

impl FromIterator<(u64, u64)> for DifferentSet {
    fn from_iter<I: IntoIterator<Item = (u64, u64)>>(iter: I) -> Self {
        Self::from_sorted(iter.into_iter().map(|(a, b)| pair_key_u64(a, b)).collect())
    }
}

/// Order-independent string key for a pair of digests (DB tag format).
fn pair_key(a: &str, b: &str) -> String {
    if a <= b {
        format!("{a}|{b}")
    } else {
        format!("{b}|{a}")
    }
}

/// Decoded "different" pair set, loaded from the DB once and kept live by
/// `dedup_verdict`. Previously this queried three DB endpoints on every
/// `dedup_list`/`dedup_rank` call, which showed up as latency at scale.
static DIFFERENT: OnceLock<RwLock<Option<Arc<DifferentSet>>>> = OnceLock::new();

fn load_different_pairs() -> DifferentSet {
    let Ok(Some(ns_id)) = client::namespace_get(DIFF_NS.into()) else {
        return DifferentSet::new();
    };
    let tag_ids = client::get_tag_ids_namespace_id(ns_id).unwrap_or_default();
    let tags = client::get_tag_id_bulk(tag_ids).unwrap_or_default();
    let mut pairs = Vec::new();
    for (_, tag) in tags {
        if let Some((a, b)) = tag.name.split_once('|') {
            if let (Some(ha), Some(hb)) = (decode_u64(a), decode_u64(b)) {
                pairs.push(pair_key_u64(ha, hb));
            }
        }
    }
    DifferentSet::from_sorted(pairs)
}

/// Every pair the reviewer marked "different", as normalized numeric hash pairs.
fn different_pairs() -> Arc<DifferentSet> {
    let cell = DIFFERENT.get_or_init(|| RwLock::new(None));
    if let Some(set) = cell.read().unwrap().as_ref() {
        return Arc::clone(set);
    }
    let loaded = Arc::new(load_different_pairs());
    *cell.write().unwrap() = Some(Arc::clone(&loaded));
    loaded
}

/// Updates the cached verdict set in place (copy-on-write) after a new verdict.
fn remember_different_pair(a: u64, b: u64) {
    let cell = DIFFERENT.get_or_init(|| RwLock::new(None));
    let mut guard = cell.write().unwrap();
    if let Some(set) = guard.as_ref() {
        let mut next = (**set).clone();
        next.insert(a, b);
        *guard = Some(Arc::new(next));
    }
}

/// Bit mask of `bits` low bits (`bits == 64` -> all ones, avoiding the
/// `1 << 64` overflow).
fn seg_mask(bits: u32) -> u64 {
    if bits >= 64 {
        u64::MAX
    } else {
        (1u64 << bits) - 1
    }
}
// ---------------------------------------------------------------------------
// FFI entry points
// ---------------------------------------------------------------------------

macro_rules! callback {
    ($name:ident, $func:literal, $impl_fn:ident) => {
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $name(req: *const u8, req_len: usize) -> CVec<u8> {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let input: CallbackInfoInput = unsafe {
                    match plugin_ffi::decode(req, req_len) {
                        Some(input) => input,
                        None => return HashMap::new(),
                    }
                };
                $impl_fn(input)
            }));
            match result {
                Ok(value) => plugin_ffi::encode(&value),
                Err(_) => plugin_ffi::encode(&HashMap::<String, CallbackCustomDataReturning>::new()),
            }
        }
    };
}

callback!(dedup_list, "dedup_list", dedup_list_impl);
callback!(dedup_rank, "dedup_rank", dedup_rank_impl);
callback!(dedup_compare, "dedup_compare", dedup_compare_impl);
callback!(dedup_verdict, "dedup_verdict", dedup_verdict_impl);
callback!(dedup_mark, "dedup_mark", dedup_mark_impl);
callback!(dedup_marks, "dedup_marks", dedup_marks_impl);
callback!(dedup_add, "dedup_add", dedup_add_impl);
callback!(dedup_refresh, "dedup_refresh", dedup_refresh_impl);

#[unsafe(no_mangle)]
fn get_plugin_info() -> CVec<u8> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(get_plugin_info_impl));
    match result {
        Ok(value) => plugin_ffi::encode(&value),
        Err(_) => plugin_ffi::encode(&Vec::<Plugin>::new()),
    }
}

fn get_plugin_info_impl() -> Vec<Plugin> {
    vec![Plugin {
        name: PLUGIN_NAME.into(),
        callbacks: vec![
            // First-boot backfill: build the digest index once, then disable
            // itself via the setting (same pattern as the other plugins).
            GlobalCallbacks::Start(shared_types::StartupThreadType::Spawn),
            GlobalCallbacks::Callback(shared_types::CallbackInfo {
                func: "dedup_list".into(),
                vers: CALLBACK_VERSION,
                data_name: vec!["offset".into(), "limit".into(), "min_similarity".into()],
                data: vec![
                    shared_types::CallbackCustomData::U64,
                    shared_types::CallbackCustomData::U64,
                    shared_types::CallbackCustomData::U64,
                ],
            }),
            GlobalCallbacks::Callback(shared_types::CallbackInfo {
                func: "dedup_rank".into(),
                vers: CALLBACK_VERSION,
                data_name: vec!["digest".into(), "limit".into(), "min_score".into()],
                data: vec![
                    shared_types::CallbackCustomData::String,
                    shared_types::CallbackCustomData::U64,
                    shared_types::CallbackCustomData::U64,
                ],
            }),
            GlobalCallbacks::Callback(shared_types::CallbackInfo {
                func: "dedup_compare".into(),
                vers: CALLBACK_VERSION,
                data_name: vec!["digest_a".into(), "digest_b".into()],
                data: vec![
                    shared_types::CallbackCustomData::String,
                    shared_types::CallbackCustomData::String,
                ],
            }),
            GlobalCallbacks::Callback(shared_types::CallbackInfo {
                func: "dedup_verdict".into(),
                vers: CALLBACK_VERSION,
                data_name: vec!["digest_a".into(), "digest_b".into(), "verdict".into()],
                data: vec![
                    shared_types::CallbackCustomData::String,
                    shared_types::CallbackCustomData::String,
                    shared_types::CallbackCustomData::String,
                ],
            }),
            GlobalCallbacks::Callback(shared_types::CallbackInfo {
                func: "dedup_mark".into(),
                vers: CALLBACK_VERSION,
                data_name: vec!["digest".into(), "mark".into()],
                data: vec![
                    shared_types::CallbackCustomData::String,
                    shared_types::CallbackCustomData::String,
                ],
            }),
            GlobalCallbacks::Callback(shared_types::CallbackInfo {
                func: "dedup_marks".into(),
                vers: CALLBACK_VERSION,
                data_name: vec![],
                data: vec![],
            }),
            // Incremental ingest: push a (digest, file_id) into the live cache over IPC.
            // O(1) per call; no DB scan. Safe to call from download/import paths.
            GlobalCallbacks::Callback(shared_types::CallbackInfo {
                func: "dedup_add".into(),
                vers: CALLBACK_VERSION,
                data_name: vec!["digest".into(), "file_id".into()],
                data: vec![
                    shared_types::CallbackCustomData::String,
                    shared_types::CallbackCustomData::U64,
                ],
            }),
            // Force a full rebuild from the host FileHashes table.
            GlobalCallbacks::Callback(shared_types::CallbackInfo {
                func: "dedup_refresh".into(),
                vers: CALLBACK_VERSION,
                data_name: vec![],
                data: vec![],
            }),
        ],
        ..Default::default()
    }]
}

// ---------------------------------------------------------------------------
// Startup backfill
// ---------------------------------------------------------------------------

#[unsafe(no_mangle)]
pub fn on_start() {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(on_start_impl));
}

#[unsafe(no_mangle)]
fn on_start_impl() {
    // Load by default so the in-memory cache is warm for lightning-fast IPC.
    // Set PLUGIN_ImageDedup_ShouldRun to "False" to opt out.
    let should_run = match client::setting_get(STARTUP_SETTING.into()) {
        Ok(None) => true,
        Ok(Some(setting)) => setting.param.map(|param| param != "False").unwrap_or(true),
        Err(_) => true,
    };
    if !should_run {
        return;
    }
    ensure_built();
    {
        let state = index().read().unwrap();
        log_once(format!(
            "{PLUGIN_NAME}: index warmed ({} digests, {} matching, ~{:.1} MB)",
            state.len(),
            state.matching_len(),
            state.approx_bytes() as f64 / (1024.0 * 1024.0),
        ));
    }
}

// ---------------------------------------------------------------------------
// Input helpers
// ---------------------------------------------------------------------------

fn strings<'a>(input: &'a CallbackInfoInput) -> Vec<&'a str> {
    input
        .data
        .iter()
        .filter_map(|d| match d {
            CallbackCustomDataReturning::String(v) => Some(v.as_str()),
            _ => None,
        })
        .collect()
}

fn u64s(input: &CallbackInfoInput) -> Vec<u64> {
    input
        .data
        .iter()
        .filter_map(|d| match d {
            CallbackCustomDataReturning::U64(v) => Some(*v),
            _ => None,
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Byte / bitset matching
// ---------------------------------------------------------------------------

/// Segment plan for the multi-index list scan: `(m, t)`. Every segment has
/// equal width `64 / m` bits, and by pigeonhole any two hashes within `floor`
/// bits must agree within `t` bits on at least one segment because
/// `m * (t + 1) > floor`.
fn segment_plan(floor: u32) -> (usize, u32) {
    match floor {
        0 => (0, 0),
        1 => (2, 0),
        2 | 3 => (4, 0),
        4..=7 => (4, 1),
        8..=15 => (8, 1),
        16..=31 => (8, 3),
        32..=47 => (16, 2),
        _ => (16, 3),
    }
}

#[inline]
fn next_generation(mut generation: u32, seen: &mut [u32]) -> u32 {
    generation = generation.wrapping_add(1);
    if generation == 0 {
        seen.fill(0);
        generation = 1;
    }
    generation
}

/// Bitset of rows that have at least one neighbour within `floor` bits.
///
/// Exact multi-index scan over the contiguous `u64` hash array:
///   * split each hash into `m` segments of `64 / m` bits;
///   * index rows per segment with a counting sort (`u32` CSR layout, no
///     per-row strings and no `(u64, u32)` bucket pairs);
///   * enumerate candidate pairs whose segment values are within Hamming
///     distance `t` (each pair once per segment) and verify with one XOR +
///     `count_ones`, marking both rows.
///
/// Already-matched rows are skipped, so dense duplicate sets converge quickly.
/// Marks both rows when their hashes are within `floor` bits and not a
/// reviewer-"different" pair. Skips the XOR entirely when both rows are
/// already matched.
#[inline]
fn mark_if_close(
    state: &IndexState,
    bits: &mut Bitset,
    matched: &mut usize,
    a: u32,
    b: u32,
    floor: u32,
    different: &DifferentSet,
) {
    if bits.get(a as usize) && bits.get(b as usize) {
        return;
    }
    let ha = state.hashes[a as usize];
    let hb = state.hashes[b as usize];
    if (ha ^ hb).count_ones() <= floor && !different.contains(ha, hb) {
        if bits.set(a as usize) {
            *matched += 1;
        }
        if bits.set(b as usize) {
            *matched += 1;
        }
    }
}

fn compute_matched_bits(
    state: &IndexState,
    floor: u32,
    different: &DifferentSet,
) -> Bitset {
    let n = state.hashes.len();
    let mut bits = Bitset::new(n);
    if n < 2 || floor == 0 {
        return bits;
    }
    if floor >= HASH_BITS {
        for i in 0..n {
            bits.set(i);
        }
        return bits;
    }

    let (m, _) = segment_plan(floor);
    if m == 0 {
        return bits;
    }
    let width = (64 / m) as u32;
    let mask = seg_mask(width);

    // A constant segment has distance 0 for every pair, so it can never help
    // discriminate -- and probing it would put the whole index in one bucket
    // (O(N^2)). Drop such segments and re-derive the per-segment radius from
    // the segments that actually carry information.
    let mut usable: Vec<usize> = Vec::with_capacity(m);
    for seg in 0..m {
        let shift = (seg as u32) * width;
        let first = (state.hashes[0] >> shift) & mask;
        if state
            .hashes
            .iter()
            .any(|&h| ((h >> shift) & mask) != first)
        {
            usable.push(seg);
        }
    }
    let uc = usable.len() as u32;
    if uc == 0 {
        return bits;
    }
    let mut t = floor / uc;
    if uc * (t + 1) <= floor {
        t += 1;
    }

    let mut seen = vec![0u32; n];
    let mut generation = 0u32;
    let mut probes: Vec<u64> = Vec::with_capacity(1 + width as usize * width as usize);

    for &seg in &usable {
        let shift = (seg as u32) * width;

        if m == 2 {
            // 32-bit segments: exact/1-bit-neighbour lookup over sorted keys.
            let mut packed: Vec<u64> = Vec::with_capacity(n);
            for (i, &h) in state.hashes.iter().enumerate() {
                packed.push((((h >> shift) & mask) << 32) | i as u64);
            }
            packed.sort_unstable();
            for i in 0..n {
                if bits.get(i) {
                    continue;
                }
                let h = state.hashes[i];
                let value = (h >> shift) & mask;
                probes.clear();
                probes.push(value);
                if t >= 1 {
                    for b in 0..width {
                        probes.push(value ^ (1u64 << b));
                    }
                }
                generation = next_generation(generation, &mut seen);
                let mut matched = false;
                'probes: for &val in &probes {
                    let start = packed.partition_point(|&x| x < (val << 32));
                    let end = packed.partition_point(|&x| (x >> 32) <= val);
                    for &x in &packed[start..end] {
                        let j = (x & 0xFFFF_FFFF) as usize;
                        if j == i || seen[j] == generation {
                            continue;
                        }
                        seen[j] = generation;
                        let hj = state.hashes[j];
                        if (h ^ hj).count_ones() <= floor
                            && !different.contains(h, hj)
                        {
                            matched = true;
                            break 'probes;
                        }
                    }
                }
                if matched {
                    bits.set(i);
                }
            }
        } else {
            let bc = 1usize << width;
            let mut counts = vec![0u32; bc + 1];
            for &h in &state.hashes {
                counts[(((h >> shift) & mask) as usize) + 1] += 1;
            }
            for b in 0..bc {
                counts[b + 1] += counts[b];
            }
            let mut fill = counts[..bc].to_vec();
            let mut order = vec![0u32; n];
            for (i, &h) in state.hashes.iter().enumerate() {
                let v = ((h >> shift) & mask) as usize;
                order[fill[v] as usize] = i as u32;
                fill[v] += 1;
            }

            // Enumerate candidate pairs once per segment instead of probing
            // from every row (which checks each pair twice, once per
            // direction): within-bucket pairs plus cross-bucket pairs for
            // segment values within Hamming distance `t`, in canonical
            // `w > v` order so each pair is visited exactly once. Generating
            // every mask up to `t` (capped at the segment width) also keeps
            // this exact when dropped constant segments pushed `t` past 3.
            let cap = t.min(width);
            let mut masks: Vec<u64> = Vec::new();
            if cap > 0 {
                for m in 1u64..(1u64 << width) {
                    if m.count_ones() <= cap {
                        masks.push(m);
                    }
                }
            }

            if n >= PARALLEL_LIST_MIN {
                // Parallel sweep: contiguous chunks of buckets, each worker
                // marking a private copy of `bits` (starting from the current
                // state, so rows matched by an earlier segment keep their
                // early-skip). Every candidate pair is owned by its
                // originating bucket `v`, so no pair is processed twice and
                // the union of the worker bitsets equals the sequential
                // result exactly. The `matched == n` early break is
                // inter-segment only here (the per-segment `bits.count()`
                // check below still short-circuits the remaining segments).
                let threads = rayon::current_num_threads().max(1);
                let chunks = (threads * 2).min(bc);
                let per = bc.div_ceil(chunks);
                let base = bits.clone();
                let locals: Vec<Bitset> = (0..chunks)
                    .into_par_iter()
                    .map(|c| {
                        let mut local = base.clone();
                        let mut marked = 0usize;
                        for v in (c * per)..((c + 1) * per).min(bc) {
                            sweep_bucket(
                                state,
                                &counts,
                                &order,
                                &masks,
                                floor,
                                different,
                                &mut local,
                                &mut marked,
                                v,
                            );
                        }
                        local
                    })
                    .collect();
                for local in &locals {
                    bits.or_union(local);
                }
            } else {
                let mut matched = 0usize;
                for v in 0..bc {
                    sweep_bucket(
                        state,
                        &counts,
                        &order,
                        &masks,
                        floor,
                        different,
                        &mut bits,
                        &mut matched,
                        v,
                    );
                    if matched == n {
                        break;
                    }
                }
            }
        }

        if bits.count() == n {
            break;
        }
    }
    bits
}

/// Below this row count, parallelizing the multi-index sweep costs more in
/// scheduling than it saves; the sequential path keeps its early breaks.
const PARALLEL_LIST_MIN: usize = 200_000;

/// One bucket `v` of a segment: within-bucket pairs plus cross-bucket pairs
/// for segment values within Hamming distance `t` (canonical `w > v` order).
/// Marks into `bits`; `matched` accumulates newly marked rows (used by the
/// sequential caller for its early break; ignored by the parallel one).
#[inline]
fn sweep_bucket(
    state: &IndexState,
    counts: &[u32],
    order: &[u32],
    masks: &[u64],
    floor: u32,
    different: &DifferentSet,
    bits: &mut Bitset,
    matched: &mut usize,
    v: usize,
) {
    let (s0, e0) = (counts[v] as usize, counts[v + 1] as usize);
    if s0 == e0 {
        return;
    }
    for x in s0..e0 {
        for y in (x + 1)..e0 {
            mark_if_close(state, bits, matched, order[x], order[y], floor, different);
        }
    }
    for &m in masks {
        let w = (v as u64 ^ m) as usize;
        if w <= v {
            continue;
        }
        let (s1, e1) = (counts[w] as usize, counts[w + 1] as usize);
        if s1 == e1 {
            continue;
        }
        for &a in &order[s0..e0] {
            for &b in &order[s1..e1] {
                mark_if_close(state, bits, matched, a, b, floor, different);
            }
        }
    }
}

/// Collects up to `limit` set-bit indices starting at set-bit position `offset`.
/// O(offset / 64 + limit) over the packed bitset; no sorted string list.
fn page_indices(bits: &Bitset, offset: usize, limit: usize) -> Vec<u32> {
    let mut out = Vec::with_capacity(limit.min(bits.count()));
    if limit == 0 || offset >= bits.count() {
        return out;
    }
    let mut skip = offset;
    for (wi, &word) in bits.words.iter().enumerate() {
        if word == 0 {
            continue;
        }
        let pop = word.count_ones() as usize;
        if skip >= pop {
            skip -= pop;
            continue;
        }
        let mut w = word;
        let base = wi * 64;
        while w != 0 {
            let tz = w.trailing_zeros() as usize;
            if skip > 0 {
                skip -= 1;
            } else {
                out.push((base + tz) as u32);
                if out.len() == limit {
                    return out;
                }
            }
            w &= w - 1;
        }
    }
    out
}

/// Builds `total` / `digests` / `file_ids` for a page of rows. Only the
/// returned page is re-encoded to base64 strings.
fn page_answer(
    state: &IndexState,
    total: usize,
    idxs: &[u32],
) -> HashMap<String, CallbackCustomDataReturning> {
    let mut digests = Vec::with_capacity(idxs.len());
    let mut file_ids = Vec::with_capacity(idxs.len());
    for &i in idxs {
        digests.push(state.digest_string(i));
        file_ids.push(
            state
                .first_file_id(i)
                .map(|id| id.to_string())
                .unwrap_or_default(),
        );
    }
    let mut out = HashMap::new();
    out.insert(
        "total".into(),
        CallbackCustomDataReturning::U64(total as u64),
    );
    out.insert("digests".into(), CallbackCustomDataReturning::VString(digests));
    out.insert(
        "file_ids".into(),
        CallbackCustomDataReturning::VString(file_ids),
    );
    out
}

/// `floor >= HASH_BITS` short-circuit: list the whole index in row order
/// (64-bit rows, then non-64-bit rows) without building a matched set.
fn all_page(
    state: &IndexState,
    offset: usize,
    limit: usize,
) -> HashMap<String, CallbackCustomDataReturning> {
    let n = state.hashes.len();
    let total = n + state.other.len();
    let mut digests = Vec::new();
    let mut file_ids = Vec::new();
    let mut pos = offset;
    while pos < total && digests.len() < limit {
        if pos < n {
            let idx = pos as u32;
            digests.push(state.digest_string(idx));
            file_ids.push(
                state
                    .first_file_id(idx)
                    .map(|id| id.to_string())
                    .unwrap_or_default(),
            );
        } else {
            let o = &state.other[pos - n];
            digests.push(String::from_utf8_lossy(state.arena.get(o.digest)).into_owned());
            file_ids.push(
                o.file_ids
                    .first()
                    .map(|id| id.to_string())
                    .unwrap_or_default(),
            );
        }
        pos += 1;
    }
    let mut out = HashMap::new();
    out.insert(
        "total".into(),
        CallbackCustomDataReturning::U64(total as u64),
    );
    out.insert("digests".into(), CallbackCustomDataReturning::VString(digests));
    out.insert(
        "file_ids".into(),
        CallbackCustomDataReturning::VString(file_ids),
    );
    out
}

/// Per-floor cached "rows with a near-duplicate" bitset. A bitset is 1 bit per
/// row (0.625 MB at 5M files) and O(1) to update on `dedup_add`, versus cloning
/// and sorting a digest-string vector.
struct FloorCache {
    floor: u32,
    index_version: u64,
    different_version: usize,
    bits: Bitset,
}

static LIST_CACHE: OnceLock<Mutex<HashMap<u32, FloorCache>>> = OnceLock::new();

fn list_cache() -> &'static Mutex<HashMap<u32, FloorCache>> {
    LIST_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Fast path: extract a page from a cached bitset if it matches the current
/// index/verdict versions. Releases the cache lock before touching state.
fn cached_page(
    floor: u32,
    iv: u64,
    dv: usize,
    offset: usize,
    limit: usize,
) -> Option<(usize, Vec<u32>)> {
    let guard = list_cache().lock().unwrap();
    let fc = guard.get(&floor)?;
    if fc.index_version != iv || fc.different_version != dv {
        return None;
    }
    Some((fc.bits.count(), page_indices(&fc.bits, offset, limit)))
}

/// Row indices whose hash is within `floor` bits of `target`, excluding
/// `exclude`, gathered in parallel chunks at scale (disjoint index ranges,
/// so callers merge with plain sequential bit sets).
fn close_rows(
    hashes: &[u64],
    target: u64,
    exclude: u32,
    floor: u32,
    different: &DifferentSet,
) -> Vec<u32> {
    let n = hashes.len();
    if n >= PARALLEL_LIST_MIN {
        let threads = rayon::current_num_threads().max(1);
        let chunks = (threads * 2).min(n);
        let per = n.div_ceil(chunks);
        (0..chunks)
            .into_par_iter()
            .flat_map_iter(|c| {
                let lo = c * per;
                let hi = (lo + per).min(n);
                hashes[lo..hi].iter().enumerate().filter_map(move |(k, &hj)| {
                    let j = lo + k;
                    if j as u32 == exclude {
                        return None;
                    }
                    ((target ^ hj).count_ones() <= floor && !different.contains(target, hj))
                        .then_some(j as u32)
                })
            })
            .collect()
    } else {
        let mut rows = Vec::new();
        for (j, &hj) in hashes.iter().enumerate() {
            if j as u32 == exclude {
                continue;
            }
            if (target ^ hj).count_ones() <= floor && !different.contains(target, hj) {
                rows.push(j as u32);
            }
        }
        rows
    }
}

/// Incrementally updates cached floor bitsets after a single new hash row.
/// One XOR pass over the hash array per cached floor (parallel at scale),
/// never a full multi-index rebuild.
fn incremental_list_update(
    state: &IndexState,
    new_idx: u32,
    new_iv: u64,
    different: &DifferentSet,
) {
    let Some(&h_new) = state.hashes.get(new_idx as usize) else {
        return;
    };
    let mut guard = list_cache().lock().unwrap();
    let n = state.hashes.len();
    for fc in guard.values_mut() {
        if fc.index_version.wrapping_add(1) != new_iv
            || fc.different_version != different.len()
        {
            continue;
        }
        let floor = fc.floor;
        let matched_rows = close_rows(&state.hashes, h_new, new_idx, floor, different);

        fc.bits.ensure_bits(n);
        let matched_any = !matched_rows.is_empty();
        for j in matched_rows {
            fc.bits.set(j as usize);
        }
        if matched_any {
            fc.bits.set(new_idx as usize);
        }
        fc.index_version = new_iv;
    }
}

fn dedup_list_impl(input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    if input.vers != CALLBACK_VERSION {
        return HashMap::new();
    }
    let nums = u64s(&input);
    let offset = nums.first().copied().unwrap_or(0) as usize;
    let limit = nums
        .get(1)
        .copied()
        .unwrap_or(DEFAULT_LIST_LIMIT as u64)
        .min(MAX_LIST_LIMIT as u64) as usize;
    let floor = fixed(nums.get(2).copied().unwrap_or(0));

    maybe_compact();

    let different = different_pairs();
    let dv = different.len();

    // Hold the read guard across cache extraction and page encoding: row
    // indices from a bitset page are only valid under this guard (compaction
    // permutes rows under the write lock).
    let state = index().read().unwrap();
    let iv = index_version();
    if let Some((total, idxs)) = cached_page(floor, iv, dv, offset, limit) {
        return page_answer(&state, total, &idxs);
    }

    if floor >= HASH_BITS {
        return all_page(&state, offset, limit);
    }
    let iv = index_version();
    let bits = compute_matched_bits(&state, floor, &different);
    let total = bits.count();
    let idxs = page_indices(&bits, offset, limit);
    list_cache().lock().unwrap().insert(
        floor,
        FloorCache {
            floor,
            index_version: iv,
            different_version: dv,
            bits,
        },
    );
    page_answer(&state, total, &idxs)
}

/// Neighbours of `hash` within `floor` bits, best (smallest distance) first.
///
/// One scan over the contiguous `u64` array (parallel at scale): XOR +
/// `count_ones`, no per-candidate decode or allocation. Distance ties break
/// by row index.
fn ranked_neighbours(
    state: &IndexState,
    hash: u64,
    self_idx: Option<u32>,
    floor: u32,
    different: &DifferentSet,
) -> Vec<(u32, u32)> {
    let hashes = state.hashes.as_slice();
    let n = hashes.len();
    let mut scored: Vec<(u32, u32)> = if n >= PARALLEL_LIST_MIN {
        let threads = rayon::current_num_threads().max(1);
        let chunks = (threads * 2).min(n);
        let per = n.div_ceil(chunks);
        (0..chunks)
            .into_par_iter()
            .flat_map_iter(|c| {
                let lo = c * per;
                let hi = (lo + per).min(n);
                hashes[lo..hi]
                    .iter()
                    .enumerate()
                    .filter_map(move |(k, &hj)| {
                        let i = lo + k;
                        if Some(i as u32) == self_idx {
                            return None;
                        }
                        let d = (hash ^ hj).count_ones();
                        (d <= floor && !different.contains(hash, hj)).then(|| (d, i as u32))
                    })
            })
            .collect()
    } else {
        let mut scored: Vec<(u32, u32)> = Vec::new();
        for (i, &hj) in hashes.iter().enumerate() {
            if Some(i as u32) == self_idx {
                continue;
            }
            let d = (hash ^ hj).count_ones();
            if d <= floor && !different.contains(hash, hj) {
                scored.push((d, i as u32));
            }
        }
        scored
    };
    scored.sort_unstable_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    scored
}

/// Cached ranked neighbours keyed by `(hash, floor)` and validated against
/// `(index_version, different_pairs_len)`. Stores row indices, not strings.
type RankCache = HashMap<(u64, u32), ((u64, usize), Arc<Vec<(u32, u32)>>)>;

static RANK_CACHE: OnceLock<Mutex<RankCache>> = OnceLock::new();

fn rank_cache() -> &'static Mutex<RankCache> {
    RANK_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn dedup_rank_impl(input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    if input.vers != CALLBACK_VERSION {
        return out;
    }
    let strs = strings(&input);
    let nums = u64s(&input);
    let Some(digest_a) = strs.first().copied() else {
        return out;
    };
    let Some(h) = decode_u64(digest_a) else {
        return out;
    };
    let limit = nums
        .first()
        .copied()
        .unwrap_or(DEFAULT_NEIGHBOURS as u64)
        .min(MAX_RANK_LIMIT as u64) as usize;
    let floor = fixed(nums.get(1).copied().unwrap_or(0));

    maybe_compact();

    let different = different_pairs();
    let different_len = different.len();
    let key = (h, floor);

    // A compaction racing this call bumps the index version and permutes row
    // indices; if the version moved between scoring and encoding, retry with
    // fresh indices instead of encoding stale ones.
    let (digests, scores, hash_matches, file_ids): (
        Vec<String>,
        Vec<String>,
        Vec<String>,
        Vec<String>,
    ) = loop {
        let version = (index_version(), different_len);
        let cached = rank_cache()
            .lock()
            .unwrap()
            .get(&key)
            .filter(|(v, _)| *v == version)
            .map(|(_, arc)| Arc::clone(arc));
        let scored = match cached {
            Some(arc) => arc,
            None => {
                let state = index().read().unwrap();
                let self_idx = state.index_of(digest_a);
                let arc = Arc::new(ranked_neighbours(&state, h, self_idx, floor, &different));
                drop(state);
                let mut guard = rank_cache().lock().unwrap();
                if guard.len() >= MAX_RANK_CACHE {
                    guard.clear();
                }
                guard.insert(key, (version, Arc::clone(&arc)));
                arc
            }
        };

        let state = index().read().unwrap();
        if index_version() != version.0 {
            continue;
        }
        let page: Vec<&(u32, u32)> = scored.iter().take(limit).collect();
        let digests: Vec<String> = page.iter().map(|(_, i)| state.digest_string(*i)).collect();
        let scores: Vec<String> = page.iter().map(|(d, _)| score_string(*d)).collect();
        let hash_matches: Vec<String> = page
            .iter()
            .map(|(d, _)| (if *d == 0 { "yes" } else { "no" }).to_string())
            .collect();
        let file_ids: Vec<String> = page
            .iter()
            .map(|(_, i)| {
                state
                    .first_file_id(*i)
                    .map(|id| id.to_string())
                    .unwrap_or_default()
            })
            .collect();
        break (digests, scores, hash_matches, file_ids);
    };

    out.insert("digests".into(), CallbackCustomDataReturning::VString(digests));
    out.insert("scores".into(), CallbackCustomDataReturning::VString(scores));
    out.insert(
        "hash_matches".into(),
        CallbackCustomDataReturning::VString(hash_matches),
    );
    out.insert(
        "file_ids".into(),
        CallbackCustomDataReturning::VString(file_ids),
    );
    out
}

fn dedup_compare_impl(input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    if input.vers != CALLBACK_VERSION {
        return out;
    }
    let strs = strings(&input);
    if strs.len() < 2 {
        return out;
    }
    let (file_a, file_b) = {
        let state = index().read().unwrap();
        let first = |d: &str| -> String {
            state
                .file_ids_for_digest(d)
                .first()
                .copied()
                .map(|id| id.to_string())
                .unwrap_or_default()
        };
        (first(&strs[0]), first(&strs[1]))
    };
    out.insert("file_a".into(), CallbackCustomDataReturning::String(file_a));
    out.insert("file_b".into(), CallbackCustomDataReturning::String(file_b));
    if let Some(distance) = digest_distance(&strs[0], &strs[1]) {
        out.insert(
            "score".into(),
            CallbackCustomDataReturning::String(score_string(distance)),
        );
    }
    out
}

fn dedup_verdict_impl(input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    if input.vers != CALLBACK_VERSION {
        return out;
    }
    let strs = strings(&input);
    if strs.len() < 3 {
        return out;
    }
    let (a, b, verdict) = (strs[0], strs[1], strs[2]);
    let file_ids: Vec<u64> = {
        let state = index().read().unwrap();
        let mut ids = state.file_ids_for_digest(a);
        ids.extend(state.file_ids_for_digest(b));
        ids
    };

    // "different" pairs are remembered so ranking drops them next time: tag both
    // sides with a shared marker related to each other.
    if verdict == "different" {
        let key = pair_key(a, b);
        for file_id in file_ids {
            let _ = client::put_tags_to_file(
                file_id,
                vec![FileTagAction {
                    operation: TagOperation::Add,
                    tags: vec![PluginTag {
                        tag: tag(DIFF_NS, key.clone()),
                        ..Default::default()
                    }],
                }],
            );
        }
        if let (Some(ha), Some(hb)) = (decode_u64(a), decode_u64(b)) {
            remember_different_pair(ha, hb);
        }
    }
    out.insert("recorded".into(), CallbackCustomDataReturning::U64(1));
    out
}

fn dedup_mark_impl(input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    if input.vers != CALLBACK_VERSION {
        return out;
    }
    let strs = strings(&input);
    if strs.len() < 2 {
        return out;
    }
    let (digest, mark) = (strs[0], strs[1]);
    let file_ids: Vec<u64> = {
        let state = index().read().unwrap();
        state.file_ids_for_digest(digest)
    };
    if !file_ids.is_empty() {
        for file_id in file_ids {
            let _ = client::put_tags_to_file(
                file_id,
                vec![FileTagAction {
                    operation: TagOperation::Set,
                    tags: vec![PluginTag {
                        tag: tag(MARK_NS, mark),
                        ..Default::default()
                    }],
                }],
            );
        }
        out.insert("marked".into(), CallbackCustomDataReturning::U64(1));
    }
    out
}

fn dedup_marks_impl(input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    if input.vers != CALLBACK_VERSION {
        return out;
    }
    // Read every mark tag, map file -> marks, then one row pass to emit
    // digest/mark pairs (no full file -> digest string map to clone).
    let Some(ns_id) = client::namespace_get(MARK_NS.into()).ok().flatten() else {
        out.insert("digests".into(), CallbackCustomDataReturning::VString(vec![]));
        out.insert("marks".into(), CallbackCustomDataReturning::VString(vec![]));
        return out;
    };
    let tag_ids = client::get_tag_ids_namespace_id(ns_id).unwrap_or_default();
    let tags = client::get_tag_id_bulk(tag_ids.clone()).unwrap_or_default();
    let rels = client::relationship_get_fileid_many(tag_ids).unwrap_or_default();

    let mut file_marks: HashMap<u64, Vec<String>> = HashMap::new();
    for (tag_id, tag) in &tags {
        if let Some(files) = rels.get(tag_id) {
            for &f in files {
                file_marks.entry(f).or_default().push(tag.name.clone());
            }
        }
    }

    let mut digests = Vec::new();
    let mut marks = Vec::new();
    {
        let state = index().read().unwrap();
        if !file_marks.is_empty() {
            let n = state.hashes.len() as u32;
            for i in 0..n {
                let first = state.file_ids[i as usize] as u64;
                let extra = state.extra_file_ids.get(&i);
                let has_mark = file_marks.contains_key(&first)
                    || extra.is_some_and(|xs| xs.iter().any(|f| file_marks.contains_key(f)));
                if !has_mark {
                    continue;
                }
                let d = state.digest_string(i);
                if let Some(ms) = file_marks.get(&first) {
                    for m in ms {
                        digests.push(d.clone());
                        marks.push(m.clone());
                    }
                }
                if let Some(xs) = extra {
                    for &f in xs {
                        if let Some(ms) = file_marks.get(&f) {
                            for m in ms {
                                digests.push(d.clone());
                                marks.push(m.clone());
                            }
                        }
                    }
                }
            }
            for o in &state.other {
                for &f in &o.file_ids {
                    if let Some(ms) = file_marks.get(&f) {
                        let d = String::from_utf8_lossy(state.arena.get(o.digest)).into_owned();
                        for m in ms {
                            digests.push(d.clone());
                            marks.push(m.clone());
                        }
                    }
                }
            }
        }
    }
    out.insert("digests".into(), CallbackCustomDataReturning::VString(digests));
    out.insert("marks".into(), CallbackCustomDataReturning::VString(marks));
    out
}

/// Incremental cache ingest (IPC). O(1) index insert; for a brand-new 64-bit
/// hash it also updates cached floor bitsets with one O(N) sequential XOR pass.
/// File-id-only updates (duplicate digests) do not bump the index version, so
/// they invalidate nothing.
fn dedup_add_impl(input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    if input.vers != CALLBACK_VERSION {
        return out;
    }
    let strs = strings(&input);
    let nums = u64s(&input);
    let Some(digest) = strs.first().copied() else {
        return out;
    };
    let file_id = nums.first().copied().filter(|id| *id != 0);

    let _serial = INGEST_LOCK.lock().unwrap();
    let inserted = {
        let mut state = index().write().unwrap();
        state.insert(digest, file_id)
    };
    if let Inserted::Hash { idx, new: true } = inserted {
        bump_index_version();
        let new_iv = index_version();
        let different = different_pairs();
        let state = index().read().unwrap();
        incremental_list_update(&state, idx, new_iv, &different);
    }
    maybe_compact();

    out.insert("added".into(), CallbackCustomDataReturning::U64(1));
    out
}

/// Rebuild the in-memory index from the host FileHashes table. Useful for a
/// long-running daemon when bulk changes happened outside incremental ingest.
fn dedup_refresh_impl(input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    if input.vers != CALLBACK_VERSION {
        return out;
    }
    let built = build_index();
    let count = built.len() as u64;
    let mut state = index().write().unwrap();
    // Merge rather than replace so concurrent/just-received dedup_add entries
    // are not lost.
    for i in 0..built.hashes.len() as u32 {
        state.merge_hash_row(&built, i);
    }
    for o in &built.other {
        let bytes = built.arena.get(o.digest);
        if let Some(oi) = state.find_other(bytes) {
            let od = &mut state.other[oi as usize];
            for &f in &o.file_ids {
                if !od.file_ids.contains(&f) {
                    od.file_ids.push(f);
                }
            }
        } else {
            let id = state.arena.push(bytes);
            let oi = state.other.len() as u32;
            state.other.push(OtherDigest {
                digest: id,
                file_ids: o.file_ids.clone(),
            });
            state.other_by_digest
                .entry(digest_fingerprint(bytes))
                .or_default()
                .push(oi);
        }
    }
    drop(state);
    bump_index_version();
    maybe_compact();
    out.insert("digests".into(), CallbackCustomDataReturning::U64(count));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc_no_pad(v: u64) -> String {
        STANDARD_NO_PAD.encode(v.to_be_bytes())
    }

    fn enc_padded(v: u64) -> String {
        STANDARD.encode(v.to_be_bytes())
    }

    fn matched_digests(
        state: &IndexState,
        floor: u32,
        different: &DifferentSet,
    ) -> HashSet<String> {
        let bits = compute_matched_bits(state, floor, different);
        page_indices(&bits, 0, usize::MAX)
            .into_iter()
            .map(|i| state.digest_string(i))
            .collect()
    }

    #[test]
    fn hamming_distance() {
        let z = enc_padded(0);
        assert_eq!(hamming(&z, &z), Some(0));
        let o = enc_padded(1);
        assert_eq!(hamming(&z, &o), Some(1));
    }

    #[test]
    fn score_and_floor() {
        assert_eq!(score_string(0), "1.000000");
        assert_eq!(score_string(64), "0.000000");
        assert_eq!(distance_floor(0), HASH_BITS);
        assert_eq!(distance_floor(MIN_SCORE_SCALE), HASH_BITS);
        assert_eq!(distance_floor(900_000), 6);
    }

    #[test]
    fn digest_spelling_roundtrip() {
        let canonical = enc_no_pad(42);
        let padded = enc_padded(42);
        assert_eq!(padded, format!("{canonical}="));
        let mut state = IndexState::new();
        state.insert(&canonical, Some(1));
        assert_eq!(state.digest_string(0), canonical);
        // Same hash spelled padded: merges the file id, keeps the first spelling.
        match state.insert(&padded, Some(2)) {
            Inserted::Hash { idx, new } => {
                assert_eq!(idx, 0);
                assert!(!new);
            }
            _ => panic!("expected hash insert"),
        }
        assert_eq!(state.matching_len(), 1);
        assert_eq!(state.digest_string(0), canonical);
        let mut ids: Vec<u64> = state.file_ids_of(0).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2]);

        // Padded-first keeps the padded spelling.
        let mut state = IndexState::new();
        state.insert(&padded, Some(3));
        assert_eq!(state.digest_string(0), padded);
    }

    #[test]
    fn undecodable_digests_are_kept_out_of_matching() {
        let mut state = IndexState::new();
        state.insert("not-a-hash", Some(7));
        assert_eq!(state.matching_len(), 0);
        assert_eq!(state.len(), 1);
        assert_eq!(state.file_ids_for_digest("not-a-hash"), vec![7]);
        assert!(matched_digests(&state, 6, &DifferentSet::new()).is_empty());
    }

    #[test]
    fn listed_matches_naive() {
        let mut state = IndexState::new();
        let vals = [
            0u64,
            1,
            3,
            0b1111,
            1 << 40,
            (1 << 40) | 1,
            12345,
            999_999,
            42,
            42 ^ 0b101,
            u64::MAX,
            u64::MAX ^ 1,
        ];
        for (i, v) in vals.iter().enumerate() {
            state.insert(&enc_padded(*v), Some(i as u64 + 1));
        }
        let keys: Vec<String> = (0..state.matching_len() as u32)
            .map(|i| state.digest_string(i))
            .collect();
        for floor in [1u32, 2, 6, 10, 20] {
            let fast = matched_digests(&state, floor, &DifferentSet::new());
            let mut naive = HashSet::new();
            for a in &keys {
                if keys
                    .iter()
                    .any(|b| a != b && hamming(a, b).is_some_and(|d| d <= floor))
                {
                    naive.insert(a.clone());
                }
            }
            assert_eq!(fast, naive, "floor {floor}");
        }
    }

    #[test]
    fn listed_respects_different() {
        let mut state = IndexState::new();
        let a = enc_padded(0u64);
        let b = enc_padded(1u64); // hamming 1 from a
        state.insert(&a, Some(1));
        state.insert(&b, Some(2));

        let both = matched_digests(&state, 6, &DifferentSet::new());
        assert!(both.contains(&a) && both.contains(&b));

        let different =
            DifferentSet::from_iter([(decode_u64(&a).unwrap(), decode_u64(&b).unwrap())]);
        assert!(matched_digests(&state, 6, &different).is_empty());
    }

    #[test]
    fn ranked_matches_naive() {
        let vals = [
            0u64,
            1,
            3,
            0b1111,
            1 << 40,
            (1 << 40) | 1,
            12345,
            999_999,
            42,
            42 ^ 0b101,
            u64::MAX,
            u64::MAX ^ 1,
        ];
        let mut state = IndexState::new();
        for (i, v) in vals.iter().enumerate() {
            state.insert(&enc_padded(*v), Some(i as u64 + 1));
        }
        let a = vals[0];
        let a_digest = enc_padded(a);
        for floor in [1u32, 2, 6, 10, 20, 64] {
            let fast = ranked_neighbours(
                &state,
                a,
                state.index_of(&a_digest),
                floor,
                &DifferentSet::new(),
            );
            let mut naive: Vec<(u32, u32)> = vals
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != 0)
                .map(|(i, v)| ((a ^ v).count_ones(), i as u32))
                .filter(|(d, _)| *d <= floor)
                .collect();
            naive.sort_unstable_by(|x, y| x.0.cmp(&y.0).then(x.1.cmp(&y.1)));
            assert_eq!(fast, naive, "floor {floor}");
        }
    }

    #[test]
    fn ranked_respects_different() {
        let mut state = IndexState::new();
        state.insert(&enc_padded(0u64), Some(1));
        state.insert(&enc_padded(1u64), Some(2));
        let id_a = enc_padded(0u64);
        let both = ranked_neighbours(&state, 0, state.index_of(&id_a), 6, &DifferentSet::new());
        assert_eq!(both, vec![(1u32, 1u32)]);

        let different = DifferentSet::from_iter([(0u64, 1u64)]);
        let none = ranked_neighbours(&state, 0, state.index_of(&id_a), 6, &different);
        assert!(none.is_empty());
    }

    #[test]
    fn ranked_orders_by_distance() {
        let mut state = IndexState::new();
        for (i, v) in [0u64, 0b1111, 1, 0b11].iter().enumerate() {
            state.insert(&enc_no_pad(*v), Some(i as u64 + 1));
        }
        let ranked = ranked_neighbours(&state, 0, Some(0), 10, &DifferentSet::new());
        let dists: Vec<u32> = ranked.iter().map(|(d, _)| *d).collect();
        assert_eq!(dists, vec![1, 2, 4]);
    }

    #[test]
    fn non_canonical_digests_live_in_the_byte_arena() {
        let big = STANDARD_NO_PAD.encode([9u8; 16]);
        let mut state = IndexState::new();
        state.insert(&big, Some(11));
        assert_eq!(state.matching_len(), 0);
        assert_eq!(state.len(), 1);
        assert_eq!(state.file_ids_for_digest(&big), vec![11]);
        let page = all_page(&state, 0, 10);
        match page.get("digests") {
            Some(CallbackCustomDataReturning::VString(v)) => assert_eq!(v, &vec![big.clone()]),
            _ => panic!("missing digests"),
        }
    }

    #[test]
    fn different_set_filter_is_exact() {
        let mut set = DifferentSet::new();
        for i in 0..1000u64 {
            set.insert(i, i + 1_000_000);
        }
        for i in 0..1000u64 {
            assert!(set.contains(i, i + 1_000_000));
            assert!(set.contains(i + 1_000_000, i));
        }
        assert!(!set.contains(123, 456));
        assert_eq!(set.len(), 1000);
    }

    #[test]
    fn flat_index_grows_and_finds_every_key() {
        let mut idx = FlatIndex::with_capacity(16);
        for i in 0..5000u64 {
            idx.insert(i.wrapping_mul(0x9E37_79B9_7F4A_7C15), i as u32);
        }
        idx.insert(u64::MAX, 42);
        for i in 0..5000u64 {
            assert_eq!(idx.get(i.wrapping_mul(0x9E37_79B9_7F4A_7C15)), Some(i as u32));
        }
        assert_eq!(idx.get(u64::MAX), Some(42));
        assert_eq!(idx.get(0), Some(0));
        assert_eq!(idx.get(123_456_789), None);
        // Overwrite keeps a single entry.
        idx.insert(0, 9);
        assert_eq!(idx.len, 5001);
        assert_eq!(idx.get(0), Some(9));
    }

    #[test]
    fn compaction_sorts_and_preserves_metadata() {
        let mut state = IndexState::new();
        // Shuffled inserts, one padded spelling, one duplicate digest.
        state.insert(&enc_no_pad(50), Some(5));
        state.insert(&enc_padded(10), Some(1));
        state.insert(&enc_no_pad(30), Some(3));
        state.insert(&enc_no_pad(10), Some(2)); // dup of padded row
        state.insert(&enc_no_pad(40), Some(u32::MAX as u64 + 9));
        assert_eq!(state.pending_len(), 4);
        assert_eq!(state.sorted_len, 0);

        let order = state.compact_sorted().expect("pending tail folds in");
        assert_eq!(order.len(), 4);
        assert_eq!(state.pending_len(), 0);
        assert_eq!(state.sorted_len, 4);
        assert!(state.hashes.windows(2).all(|w| w[0] < w[1]));

        // Lookups, spellings, and file ids survive the permutation.
        for &v in &[10u64, 30, 40, 50] {
            let idx = state.index_of(&enc_no_pad(v)).expect("present");
            assert_eq!(state.hashes[idx as usize], v);
        }
        let padded_idx = state.index_of(&enc_padded(10)).unwrap();
        assert_eq!(state.digest_string(padded_idx), enc_padded(10));
        let mut ids: Vec<u64> = state.file_ids_of(padded_idx).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2]);
        let big_idx = state.index_of(&enc_no_pad(40)).unwrap();
        assert_eq!(state.first_file_id(big_idx), Some(u32::MAX as u64 + 9));
        assert!(state.compact_sorted().is_none());
    }

    #[test]
    fn permuted_bitset_follows_row_permutation() {
        let mut bits = Bitset::new(6);
        bits.set(1);
        bits.set(4);
        let order = [3u32, 0, 5, 1, 2, 4];
        let out = permuted_bitset(&bits, &order);
        assert_eq!(out.count(), 2);
        assert!(out.get(3) && out.get(5));
    }

    #[test]
    fn file_id_above_u32_max_overflows_to_sparse_map() {
        let mut state = IndexState::new();
        let big = u32::MAX as u64 + 5;
        state.insert(&enc_no_pad(7), Some(big));
        state.insert(&enc_no_pad(7), Some(3));
        assert_eq!(state.first_file_id(0), Some(3));
        let mut ids: Vec<u64> = state.file_ids_of(0).collect();
        ids.sort_unstable();
        assert_eq!(ids, vec![3, big]);
        assert_eq!(state.file_ids_for_digest(&enc_no_pad(7)), vec![3, big]);
    }

    #[test]
    fn listed_exact_when_only_one_segment_varies() {
        // Only the low 16 bits vary (top segments constant), forcing the
        // per-segment radius past 3 at floor 6 -- the case the old probe
        // generation (<= 3 flips) silently missed.
        let mut state = IndexState::new();
        let mut vals: Vec<u64> = Vec::new();
        for i in 0..300u64 {
            let v = (i.wrapping_mul(0x9E37_79B9_7F4A_7C15) & 0xFFFF) | (0xABCD_0000_0000_0000);
            vals.push(v);
            state.insert(&enc_no_pad(v), Some(i + 1));
        }
        for floor in [2u32, 6, 12] {
            let fast = matched_digests(&state, floor, &DifferentSet::new());
            let mut naive = HashSet::new();
            for (i, &a) in vals.iter().enumerate() {
                if vals
                    .iter()
                    .enumerate()
                    .any(|(j, &b)| i != j && (a ^ b).count_ones() <= floor)
                {
                    naive.insert(enc_no_pad(a));
                }
            }
            assert_eq!(fast, naive, "floor {floor}");
        }
    }

    /// Pre-change rank: decodes each digest per pair and clones strings.
    fn legacy_ranked_neighbours(
        state: &IndexState,
        digest_a: &str,
        floor: u32,
        different: &DifferentSet,
    ) -> Vec<(u32, String)> {
        let digests: Vec<String> = (0..state.matching_len() as u32)
            .map(|i| state.digest_string(i))
            .collect();
        let mut scored: Vec<(u32, String)> = digests
            .iter()
            .filter_map(|b| {
                if b == digest_a {
                    return None;
                }
                hamming(digest_a, b).map(|d| (d, b.clone()))
            })
            .filter(|(d, b)| {
                *d <= floor
                    && !different.contains(
                        decode_u64(digest_a).unwrap(),
                        decode_u64(b).unwrap(),
                    )
            })
            .collect();
        scored.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        scored
    }

    /// Perf guard (run with `--ignored --nocapture`, release for real numbers):
    /// times the old per-pair-decode rank against the byte-index rank over
    /// 200k digests and asserts they return the same neighbour set.
    #[test]
    #[ignore]
    fn bench_rank_scale() {
        use std::time::Instant;
        let n = 200_000usize;
        let mut state = IndexState::with_capacity(n);
        for i in 0..n as u64 {
            let v = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) & 0x0000_FFFF_FFFF_FFFF;
            state.insert(&enc_junk(v), Some(1));
        }
        let target = enc_junk(0);
        let target_hash = decode_u64(&target).unwrap();
        let different = DifferentSet::new();

        let t = Instant::now();
        let old = legacy_ranked_neighbours(&state, &target, 6, &different);
        let old_e = t.elapsed();

        let t = Instant::now();
        let new = ranked_neighbours(
            &state,
            target_hash,
            state.index_of(&target),
            6,
            &different,
        );
        let new_e = t.elapsed();

        let old_set: HashSet<(u32, String)> = old.into_iter().collect();
        let new_set: HashSet<(u32, String)> = new
            .into_iter()
            .map(|(d, i)| (d, state.digest_string(i)))
            .collect();
        assert_eq!(old_set, new_set, "old and new rank must agree");

        println!(
            "rank over {n} digests: OLD (per-pair decode) {old_e:?} | NEW (bytes) {new_e:?} | {:.1}×",
            old_e.as_secs_f64() / new_e.as_secs_f64().max(1e-9)
        );
    }

    #[test]
    fn bulk_build_sorts_dedups_and_keeps_spelling() {
        // Hashes deliberately out of numeric order; `a` appears twice (two
        // files), `b` appears with a padded spelling from its lower file id
        // and a canonical one from a higher one, `c` also carries a file id
        // above the u32 packing limit.
        let a = 0x0000_0000_0000_00ffu64;
        let b = 0x0000_0000_0000_0ff0u64;
        let c = 0x0000_0000_0000_ff00u64;
        let big = 0x1_0000_0001u64; // > u32::MAX
        let pair = |h: u64, fid: u64, padded: bool| (h, (fid << 1) | padded as u64);
        let pairs = vec![
            pair(c, 3, false),
            pair(b, 7, false),
            pair(a, 2, false),
            pair(a, 1, false),
            pair(a, 0, false), // unknown file id: ignored
            pair(b, 5, true),
            pair(c, big, false),
        ];
        let state = build_from_pairs(pairs, Vec::new());

        // Steady-state layout straight out of the fold: fully sorted, no
        // pending tail, no hash table.
        assert_eq!(state.sorted_len, state.hashes.len());
        assert!(state.hashes.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(state.hashes, vec![a, b, c]);
        assert_eq!(state.pending_len(), 0);

        let mut ids_a: Vec<u64> = state.file_ids_of(0).collect();
        ids_a.sort_unstable();
        assert_eq!(ids_a, vec![1, 2]);
        // First (lowest-file-id) pair owns the spelling.
        assert_eq!(state.digest_string(0), enc_no_pad(a));
        assert_eq!(state.digest_string(1), enc_padded(b));
        assert!(state.padded.get(1));
        assert!(!state.padded.get(0));
        let mut ids_b: Vec<u64> = state.file_ids_of(1).collect();
        ids_b.sort_unstable();
        assert_eq!(ids_b, vec![5, 7]);
        let mut ids_c: Vec<u64> = state.file_ids_of(2).collect();
        ids_c.sort_unstable();
        assert_eq!(ids_c, vec![3, big]);

        // Lookups work through the normal paths.
        assert_eq!(state.index_of(&enc_no_pad(b)), Some(1));
        assert_eq!(state.index_of(&enc_padded(b)), Some(1));
    }

    #[test]
    fn bulk_build_keeps_undecodable_digests() {
        let others = vec![
            (b"not-a-hash".to_vec(), 9),
            (b"not-a-hash".to_vec(), 10),
            (b"other junk".to_vec(), 11),
        ];
        let state = build_from_pairs(Vec::new(), others);
        assert_eq!(state.matching_len(), 0);
        assert_eq!(state.len(), 2);
        assert_eq!(state.file_ids_for_digest("not-a-hash"), vec![9, 10]);
        assert_eq!(state.file_ids_for_digest("other junk"), vec![11]);
    }

    #[test]
    fn decode_packed_bytes_spelling_flag() {
        let v = 0x0102_0304_0506_0708u64;
        let (h, padded) = decode_packed_bytes(STANDARD_NO_PAD.encode(v.to_be_bytes()).as_bytes())
            .expect("canonical spelling must decode");
        assert_eq!(h, v);
        assert!(!padded);
        let (h, padded) = decode_packed_bytes(STANDARD.encode(v.to_be_bytes()).as_bytes())
            .expect("padded spelling must decode");
        assert_eq!(h, v);
        assert!(padded);
        // 128-bit digest: decodes to 16 bytes, not 8 -> never matches.
        assert!(decode_packed_bytes(&[b'A'; 22]).is_none());
        // Not base64 at all.
        assert!(decode_packed_bytes(b"not a hash!").is_none());
    }

    fn enc_junk(v: u64) -> String {
        STANDARD_NO_PAD.encode(v.to_be_bytes())
    }

    /// Build-path report: legacy insert+compaction vs the bulk sort fold
    /// (`--ignored --nocapture`).
    #[test]
    #[ignore]
    fn bench_bulk_build_scale() {
        use std::time::Instant;
        for n in [300_000usize, 2_000_000] {
            let mix = |i: u64| i.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            // Legacy path: per-row string insert into the pending hash table,
            // then the compaction merge.
            let t = Instant::now();
            let mut legacy = IndexState::with_capacity(n);
            for i in 0..n as u64 {
                legacy.insert(&enc_junk(mix(i)), Some(i + 1));
            }
            legacy.compact_sorted();
            let legacy_build = t.elapsed();

            // Bulk path: packed pairs, one parallel sort, adjacent dedup.
            let t = Instant::now();
            let pairs: Vec<(u64, u64)> = (0..n as u64)
                .map(|i| (mix(i), ((i + 1) << 1)))
                .collect();
            let bulk = build_from_pairs(pairs, Vec::new());
            let bulk_build = t.elapsed();

            assert_eq!(legacy.hashes.len(), bulk.hashes.len());
            assert_eq!(legacy.hashes, bulk.hashes, "same rows, same order");
            println!(
                "build N={n}: LEGACY insert+compact {legacy_build:?} | BULK sort-fold {bulk_build:?} | {:.1}×",
                legacy_build.as_secs_f64() / bulk_build.as_secs_f64().max(1e-9)
            );
        }
    }

    /// Scale/perf guard for the multi-index list build.
    #[test]
    #[ignore]
    fn bench_listed_scale() {
        use std::time::Instant;
        let n = 10_000usize;
        let mut state = IndexState::with_capacity(n);
        for i in 0..n as u64 {
            let v = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) & 0x0000_FFFF_FFFF_FFFF;
            state.insert(&enc_junk(v), Some(i + 1));
        }
        let start = Instant::now();
        let bits = compute_matched_bits(&state, 6, &DifferentSet::new());
        let elapsed = start.elapsed();
        println!(
            "compute_matched_bits over {n} digests: {elapsed:?} ({} listed)",
            bits.count()
        );
        assert!(elapsed.as_secs() < 60, "listed took too long: {elapsed:?}");
    }

    /// Storage + speed report at realistic scale (`--ignored --nocapture`).
    #[test]
    #[ignore]
    fn bench_storage_scale() {
        use std::time::Instant;
        let n = 300_000usize;
        let t = Instant::now();
        let mut state = IndexState::with_capacity(n);
        for i in 0..n as u64 {
            let v = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) & 0x0000_FFFF_FFFF_FFFF;
            state.insert(&enc_junk(v), Some(i + 1));
        }
        state.compact_sorted();
        let build = t.elapsed();

        let t = Instant::now();
        let bits = compute_matched_bits(&state, 6, &DifferentSet::new());
        let list = t.elapsed();

        let t = Instant::now();
        let ranked = ranked_neighbours(&state, 0, state.index_of(&enc_junk(0)), 6, &DifferentSet::new());
        let rank = t.elapsed();

        let bytes = state.approx_bytes();
        println!(
            "N={n} (48-bit spread): build={build:?}  list(floor=6)={list:?} ({} matched)  rank={rank:?} ({} neighbours)",
            bits.count(),
            ranked.len()
        );
        println!(
            "  index ~{:.1} MB total, {:.1} bytes/row (old Vec<String>+HashSet layout ~300+ bytes/row)",
            bytes as f64 / (1024.0 * 1024.0),
            bytes as f64 / n as f64
        );

        // Full 64-bit, uniformly spread hashes: the common case (few matches).
        let t = Instant::now();
        let mut wide = IndexState::with_capacity(n);
        for i in 0..n as u64 {
            wide.insert(&enc_junk(i.wrapping_mul(0x9E37_79B9_7F4A_7C15)), Some(i + 1));
        }
        wide.compact_sorted();
        let wide_build = t.elapsed();
        let t = Instant::now();
        let wide_bits = compute_matched_bits(&wide, 6, &DifferentSet::new());
        let wide_list = t.elapsed();
        let t = Instant::now();
        let wide_rank =
            ranked_neighbours(&wide, 0, wide.index_of(&enc_junk(0)), 6, &DifferentSet::new());
        let wide_rank_e = t.elapsed();
        println!(
            "N={n} (full 64-bit): build={wide_build:?}  list(floor=6)={wide_list:?} ({} matched)  rank={wide_rank_e:?} ({} neighbours)",
            wide_bits.count(),
            wide_rank.len()
        );
    }

    // -----------------------------------------------------------------------
    // Million-file scale report: legacy (committed) vs current, end to end.
    // -----------------------------------------------------------------------

    /// Counts live allocated bytes so the report shows true memory (incl.
    /// the old layouts), not estimates.
    mod mem_tracking {
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::sync::atomic::{AtomicUsize, Ordering};

        pub static LIVE: AtomicUsize = AtomicUsize::new(0);
        pub static PEAK: AtomicUsize = AtomicUsize::new(0);

        fn account(size: usize) {
            let now = LIVE.fetch_add(size, Ordering::Relaxed).wrapping_add(size);
            PEAK.fetch_max(now, Ordering::Relaxed);
        }

        struct Tracking;

        unsafe impl GlobalAlloc for Tracking {
            unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
                let ptr = unsafe { System.alloc(layout) };
                if !ptr.is_null() {
                    account(layout.size());
                }
                ptr
            }

            unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
                let ptr = unsafe { System.alloc_zeroed(layout) };
                if !ptr.is_null() {
                    account(layout.size());
                }
                ptr
            }

            unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
                unsafe { System.dealloc(ptr, layout) };
                LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
            }

            unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
                let out = unsafe { System.realloc(ptr, layout, new_size) };
                if !out.is_null() {
                    let delta = (new_size as isize - layout.size() as isize) as usize;
                    let now = LIVE
                        .fetch_add(delta, Ordering::Relaxed)
                        .wrapping_add(delta as usize);
                    PEAK.fetch_max(now, Ordering::Relaxed);
                }
                out
            }
        }

        #[global_allocator]
        static GLOBAL: Tracking = Tracking;
    }

    use mem_tracking::{LIVE, PEAK};

    fn mem_now() -> usize {
        LIVE.load(Ordering::Relaxed)
    }
    fn mem_peak_reset() {
        PEAK.store(mem_now(), Ordering::Relaxed);
    }
    fn mem_peak() -> usize {
        PEAK.load(Ordering::Relaxed)
    }
    fn mb(bytes: usize) -> String {
        format!("{:.1} MB", bytes as f64 / (1024.0 * 1024.0))
    }

    /// Faithful port of the committed (legacy) implementation, verbatim from
    /// HEAD: `HashMap<String, HashSet<u64>>` index, `floor+1`-segment
    /// multi-index with sorted `(key, row)` entries, per-pair-decode rank,
    /// string `pair_key` "different" lookups.
    mod legacy {
        use super::*;

        pub type DigestMap = HashMap<String, HashSet<u64>>;

        pub fn build(rows: impl Iterator<Item = (u64, String)>) -> DigestMap {
            let mut map = DigestMap::new();
            for (file_id, digest) in rows {
                map.entry(digest).or_default().insert(file_id);
            }
            map
        }

        fn seg_range(seg: usize, k: usize) -> (u32, u32) {
            let lo = (seg * 64 / k) as u32;
            let hi = ((seg + 1) * 64 / k) as u32;
            (lo, hi)
        }

        fn seg_key(seg: usize, val: u64) -> u64 {
            ((seg as u64) << 56) | val
        }

        pub fn listed_digests(
            map: &DigestMap,
            floor: u32,
            different: &HashSet<String>,
        ) -> Vec<String> {
            let keys: Vec<&String> = map.keys().collect();
            let n = keys.len();
            if n < 2 {
                return Vec::new();
            }
            let decoded: Vec<Option<u64>> = keys.iter().map(|k| decode_u64(k)).collect();
            let k = floor as usize + 1;

            let mut entries: Vec<(u64, u32)> = Vec::with_capacity(n * k);
            for (i, h) in decoded.iter().enumerate() {
                let Some(h) = *h else { continue };
                for seg in 0..k {
                    let (lo, hi) = seg_range(seg, k);
                    let val = (h >> lo) & seg_mask(hi - lo);
                    entries.push((seg_key(seg, val), i as u32));
                }
            }
            entries.sort_unstable();

            let mut seen = vec![0u32; n];
            let mut generation = 0u32;
            let mut listed = Vec::new();

            for i in 0..n {
                let Some(hi) = decoded[i] else { continue };
                generation = generation.wrapping_add(1);
                let mut found = false;
                'segs: for seg in 0..k {
                    let (lo, hi_) = seg_range(seg, k);
                    let val = (hi >> lo) & seg_mask(hi_ - lo);
                    let key = seg_key(seg, val);
                    let start = entries.partition_point(|&(kk, _)| kk < key);
                    let end = entries.partition_point(|&(kk, _)| kk <= key);
                    for &(_, j) in &entries[start..end] {
                        let j = j as usize;
                        if j == i || seen[j] == generation {
                            continue;
                        }
                        seen[j] = generation;
                        let Some(hj) = decoded[j] else { continue };
                        if (hi ^ hj).count_ones() <= floor
                            && !different.contains(&pair_key(&keys[i], &keys[j]))
                        {
                            found = true;
                            break 'segs;
                        }
                    }
                }
                if found {
                    listed.push(keys[i].clone());
                }
            }
            listed
        }

        pub fn decoded_index(map: &DigestMap) -> Vec<(String, u64)> {
            map.keys()
                .filter_map(|d| decode_u64(d).map(|h| (d.clone(), h)))
                .collect()
        }

        pub fn ranked_neighbours(
            decoded: &[(String, u64)],
            digest_a: &str,
            floor: u32,
            different: &HashSet<String>,
        ) -> Vec<(u32, String)> {
            let Some(h) = decode_u64(digest_a) else {
                return Vec::new();
            };
            let mut scored: Vec<(u32, String)> = decoded
                .iter()
                .filter_map(|(b, hj)| {
                    if b == digest_a {
                        return None;
                    }
                    let d = (h ^ hj).count_ones();
                    (d <= floor && !different.contains(&pair_key(digest_a, b)))
                        .then(|| (d, b.clone()))
                })
                .collect();
            scored.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            scored
        }

        pub fn page_answer(
            map: &DigestMap,
            listed: &[String],
            offset: usize,
            limit: usize,
        ) -> (usize, Vec<String>, Vec<String>) {
            let page: Vec<String> = listed.iter().skip(offset).take(limit).cloned().collect();
            let file_ids: Vec<String> = page
                .iter()
                .map(|d| {
                    map.get(d)
                        .and_then(|files| files.iter().next())
                        .map(|id| id.to_string())
                        .unwrap_or_default()
                })
                .collect();
            (listed.len(), page, file_ids)
        }

        /// Legacy pair compare: full generic decode to `Vec<u8>` per side.
        pub fn hamming(a: &str, b: &str) -> Option<u32> {
            let (a, b) = (decode_hash(a)?, decode_hash(b)?);
            if a.len() != b.len() {
                return None;
            }
            Some(a.iter().zip(b.iter()).map(|(x, y)| (x ^ y).count_ones()).sum())
        }
    }

    /// Full end-to-end scale report at N = 1,000,000 files
    /// (`--ignored --nocapture`).
    #[test]
    #[ignore]
    fn bench_million_scale() {
        use std::time::Instant;

        const N: usize = 1_000_000;
        const FLOOR: u32 = 6;
        const PAGES: usize = 20;
        const PAGE: usize = 256;
        const ADDS: usize = 1_000;
        const QUERIES: usize = 20;
        const PAIRS: usize = 1_000;

        let different_old: HashSet<String> = HashSet::new();
        let different_new = DifferentSet::new();

        // ---- dataset (untimed): ~1% exact dups, ~2% near-dups (<=2 bits) ----
        let mut hashes: Vec<u64> = Vec::with_capacity(N);
        for i in 0..N {
            let i = i as u64;
            let h = if i > 0 && i % 97 == 0 {
                hashes[(i / 2) as usize]
            } else if i > 0 && i % 47 == 0 {
                hashes[(i - 1) as usize] ^ (1 << (i % 13)) ^ (1 << (i % 7))
            } else {
                // mix64 is a bijection, so distinct i give distinct hashes.
                mix64(i + 1)
            };
            hashes.push(h);
        }
        let dup_count = (1..N).filter(|i| i % 97 == 0 || i % 47 == 0).count();
        let digests: Vec<String> = hashes.iter().map(|&h| enc_no_pad(h)).collect();
        let file_ids: Vec<u64> = (1..=N as u64).collect();

        // NEW wire (untimed): the packed page arrays `get_file_hashes_algorithm_page` yields.
        let mut packed_digests: Vec<u8> = Vec::with_capacity(N * 11);
        let packed_lens: Vec<u32> = vec![11; N];
        for d in &digests {
            packed_digests.extend_from_slice(d.as_bytes());
        }

        // OLD wire (untimed source): every file also carries a 128-char SHA512.
        let shas: Vec<String> = (0..N)
            .map(|i| format!("{:0128x}", mix64(i as u64 + 7)))
            .collect();

        println!("=== image-dedup scale report: legacy vs current, N={N} files ===");
        println!(
            "dataset: {} exact dups + {} near-dups, {} unique; floor={FLOOR}",
            (1..N).filter(|i| i % 97 == 0).count(),
            (1..N).filter(|i| i % 47 == 0).count(),
            N - dup_count
        );

        // ---- BUILD: old ----
        let before = mem_now();
        mem_peak_reset();
        let t = Instant::now();
        // Old wire: every (file_id, algorithm, digest) row arrives as owned
        // strings, for ALL algorithms (SHA512 + ImageHash here).
        let mut old_rows: Vec<(u64, String, String)> = Vec::with_capacity(N * 2);
        for i in 0..N {
            old_rows.push((file_ids[i], "SHA512".to_string(), shas[i].clone()));
            old_rows.push((file_ids[i], "ImageHash".to_string(), digests[i].clone()));
        }
        let old_map = legacy::build(
            old_rows
                .into_iter()
                .filter(|(_, alg, _)| alg == "ImageHash")
                .map(|(fid, _, d)| (fid, d)),
        );
        let old_build = t.elapsed();
        println!(
            "build  OLD  strings+HashMap:  {:>10?}  peak {}  index {}  ({} unique digests)",
            old_build,
            mb(mem_peak() - before),
            mb(mem_now() - before),
            old_map.len()
        );

        // ---- BUILD: new ----
        let before = mem_now();
        mem_peak_reset();
        let t = Instant::now();
        let mut pairs: Vec<(u64, u64)> = Vec::with_capacity(N);
        let mut offset = 0usize;
        for i in 0..N {
            let len = packed_lens[i] as usize;
            let digest = &packed_digests[offset..offset + len];
            offset += len;
            match decode_packed_bytes(digest) {
                Some((h, padded)) => {
                    pairs.push((h, (file_ids[i] << 1) | padded as u64));
                }
                None => {}
            }
        }
        let new_decode = t.elapsed();
        let decode_peak = mem_peak() - before;
        let t = Instant::now();
        let mut new_state = build_from_pairs(pairs, Vec::new());
        let new_fold = t.elapsed();
        println!(
            "build  NEW  decode pass:      {:>10?}  peak {}",
            new_decode,
            mb(decode_peak)
        );
        println!(
            "build  NEW  sort fold:        {:>10?}  peak {}  index {}  ({} unique digests, index structures {})",
            new_fold,
            mb(mem_peak() - before),
            mb(mem_now() - before),
            new_state.matching_len(),
            mb(new_state.approx_bytes())
        );
        assert_eq!(old_map.len(), new_state.matching_len(), "same unique rows");

        // ---- LIST (search): cold ----
        let t = Instant::now();
        let listed = legacy::listed_digests(&old_map, FLOOR, &different_old);
        let old_list_cold = t.elapsed();
        let t = Instant::now();
        let bits = compute_matched_bits(&new_state, FLOOR, &different_new);
        let new_list_cold = t.elapsed();
        assert_eq!(
            listed.len(),
            bits.count(),
            "legacy and current must list the same digests"
        );
        println!(
            "list   cold floor={FLOOR} ({} listed):  OLD {:>10?}   NEW {:>10?}  ({:.1}x)",
            listed.len(),
            old_list_cold,
            new_list_cold,
            old_list_cold.as_secs_f64() / new_list_cold.as_secs_f64().max(1e-9)
        );

        // ---- LIST (search): paged after cache ----
        let t = Instant::now();
        for p in 0..PAGES {
            let _ = legacy::page_answer(&old_map, &listed, p * PAGE, PAGE);
        }
        let old_pages = t.elapsed();
        let total = bits.count();
        let t = Instant::now();
        for p in 0..PAGES {
            let idxs = page_indices(&bits, p * PAGE, PAGE);
            let _ = page_answer(&new_state, total, &idxs);
        }
        let new_pages = t.elapsed();
        println!(
            "list   {PAGES} pages x {PAGE}:          OLD {:>10?}   NEW {:>10?}  ({:.1}x)",
            old_pages,
            new_pages,
            old_pages.as_secs_f64() / new_pages.as_secs_f64().max(1e-9)
        );

        // ---- RANK (search) ----
        let before = mem_now();
        mem_peak_reset();
        let t = Instant::now();
        let decoded = legacy::decoded_index(&old_map);
        let old_decode = t.elapsed();
        let t = Instant::now();
        let mut old_rank0 = Vec::new();
        for q in 0..QUERIES {
            let digest = &digests[(q * N / QUERIES).max(1)];
            let r = legacy::ranked_neighbours(&decoded, digest, FLOOR, &different_old);
            if q == 0 {
                old_rank0 = r;
            }
        }
        let old_rank = t.elapsed();
        println!(
            "rank   {QUERIES} queries:            OLD {:>10?} (decode index {:?}, +{} live)   ",
            old_rank, old_decode, mb(mem_now() - before)
        );

        let before = mem_now();
        let t = Instant::now();
        let mut new_rank0 = Vec::new();
        for q in 0..QUERIES {
            let digest = digests[(q * N / QUERIES).max(1)].as_str();
            let self_idx = new_state.index_of(digest);
            let h = decode_u64(digest).unwrap();
            let r = ranked_neighbours(&new_state, h, self_idx, FLOOR, &different_new);
            if q == 0 {
                new_rank0 = r;
            }
        }
        let new_rank = t.elapsed();
        let old_set: HashSet<(u32, String)> = old_rank0.into_iter().collect();
        let new_set: HashSet<(u32, String)> = new_rank0
            .into_iter()
            .map(|(d, i)| (d, new_state.digest_string(i)))
            .collect();
        assert_eq!(old_set, new_set, "legacy and current must rank identically");
        println!(
            "rank   (cont.)               NEW {:>10?}   ({:.1}x, +{} live, results verified equal)",
            new_rank,
            old_rank.as_secs_f64() / new_rank.as_secs_f64().max(1e-9),
            mb(mem_now() - before)
        );

        // ---- ADD 1000 files ----
        let added: Vec<(String, u64)> = (0..ADDS)
            .map(|k| (enc_no_pad(mix64(2_000_000 + k as u64)), N as u64 + k as u64))
            .collect();

        // OLD: no incremental add existed; new files became visible only
        // after a full rebuild (or never, until process restart).
        let t = Instant::now();
        let mut rebuild_rows: Vec<(u64, String)> = Vec::with_capacity(N + ADDS);
        for i in 0..N {
            rebuild_rows.push((file_ids[i], digests[i].clone()));
        }
        for (d, fid) in &added {
            rebuild_rows.push((*fid, d.clone()));
        }
        let rebuilt = legacy::build(rebuild_rows.into_iter());
        let old_add = t.elapsed();
        drop(rebuilt);
        println!(
            "add    {ADDS} files:              OLD {:>10?}  (one full rebuild; index stale between rebuilds)",
            old_add
        );

        // NEW, warm floor cache: insert + O(N) incremental XOR pass per add
        // (exactly what dedup_add does with a live list cache).
        let mut warm_bits = Bitset::new(new_state.hashes.len());
        for i in 0..new_state.hashes.len() {
            if bits.get(i) {
                warm_bits.set(i);
            }
        }
        let t = Instant::now();
        let mut live_len = new_state.matching_len();
        for (digest, fid) in &added {
            match new_state.insert(digest, Some(*fid)) {
                Inserted::Hash { idx, new: true } => {
                    // Exactly what dedup_add does with a live list cache:
                    // patch the cached floor bitset for the new row.
                    warm_bits.ensure_bits(new_state.hashes.len());
                    let h = new_state.hashes[idx as usize];
                    let matched = close_rows(&new_state.hashes, h, idx, FLOOR, &different_new);
                    let matched_any = !matched.is_empty();
                    for j in matched {
                        warm_bits.set(j as usize);
                    }
                    if matched_any {
                        warm_bits.set(idx as usize);
                    }
                }
                Inserted::Hash { new: false, .. } => {}
                Inserted::Other => {}
            }
            let _ = &mut live_len;
        }
        let new_add_warm = t.elapsed();
        assert_eq!(new_state.matching_len(), live_len + ADDS);
        println!(
            "add    (cont.)              NEW {:>10?}  ({:.3} ms/add with warm list cache, results stay live)",
            new_add_warm,
            new_add_warm.as_secs_f64() * 1000.0 / ADDS as f64
        );

        // NEW, cold caches: pure insert (binary search), no floor cache to patch.
        let t = Instant::now();
        for (k, (_, fid)) in added.iter().enumerate() {
            let digest = enc_no_pad(mix64(3_000_000 + k as u64));
            let _ = new_state.insert(&digest, Some(*fid));
        }
        let new_add_cold = t.elapsed();
        println!(
            "add    (cont.)              NEW {:>10?}  ({:.4} ms/add without a warm list cache)",
            new_add_cold,
            new_add_cold.as_secs_f64() * 1000.0 / ADDS as f64
        );

        // ---- COMPARE 1000 pairs ----
        let t = Instant::now();
        for p in 0..PAIRS {
            let a = &digests[p];
            let b = &digests[(p * 37 + 1) % N];
            let _ = legacy::hamming(a, b);
        }
        let old_cmp = t.elapsed();
        let t = Instant::now();
        for p in 0..PAIRS {
            let a = digests[p].as_str();
            let b = digests[(p * 37 + 1) % N].as_str();
            let _ = digest_distance(a, b);
        }
        let new_cmp = t.elapsed();
        println!(
            "cmp    {PAIRS} pairs:             OLD {:>10?}   NEW {:>10?}",
            old_cmp, new_cmp
        );

        println!("=== done ===");
    }
}
