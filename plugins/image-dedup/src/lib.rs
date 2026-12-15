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
//!     Both `different` ("not similar") and `related` exclude the pair from
//!     matching/listings; a related pair stays browsable via `dedup_related`.
//!     `related` toggles. The two verdicts are exclusive per pair.
//!   * `dedup_related()` — every related pair, resolved with both file ids.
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
const RELATED_NS: &str = "Dedup-related";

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

    /// Clears a bit; returns `true` when it was set before.
    #[inline]
    fn clear(&mut self, i: usize) -> bool {
        let word = i / 64;
        if word >= self.words.len() {
            return false;
        }
        let bit = 1u64 << (i % 64);
        if self.words[word] & bit == 0 {
            return false;
        }
        self.words[word] &= !bit;
        self.count -= 1;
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
///
/// Pages are **pipelined**: one persistent worker thread fetches the next
/// page over a second, least-loaded channel while the current page is being
/// decoded, so the daemon never sits idle waiting for the plugin and vice
/// versa. Pages are consumed strictly in digest order. The worker exits when
/// this function's channel ends drop (also on the early-error paths), so
/// repeated builds (`dedup_refresh`) leave nothing behind.
fn build_index() -> IndexState {
    // (hash, file_id << 1 | padded). File ids are rowids, far below 2^63, so
    // the flag never collides with the id. Sorting by the payload also makes
    // the lowest file id the first pair of every equal-hash run, matching the
    // previous "first spelling wins" behavior.
    let mut pairs: Vec<(u64, u64)> = Vec::new();
    // Rare un-decodable digests, kept for lookups only.
    let mut others: Vec<(Vec<u8>, u64)> = Vec::new();

    let (page_req_tx, page_req_rx) = std::sync::mpsc::channel::<Option<String>>();
    let (page_res_tx, page_res_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        // Errors are flattened to `String` so they can cross the thread.
        while let Ok(after) = page_req_rx.recv() {
            let page = client::get_file_hashes_algorithm_page(
                HASH_ALGORITHM.to_string(),
                after,
                BULK_PAGE_ROWS,
            )
            .map_err(|error| error.to_string());
            if page_res_tx.send(page).is_err() {
                break;
            }
        }
    });
    // Fire the first page's request; every later request is fired right
    // before the current page is decoded, so the daemon scans while the
    // plugin folds.
    let _ = page_req_tx.send(None);

    loop {
        let page = match page_res_rx.recv() {
            Ok(Ok(page)) => page,
            Ok(Err(error)) => {
                log_once(format!("{PLUGIN_NAME}: cannot read file hashes: {error}"));
                return IndexState::new();
            }
            Err(_) => {
                log_once(format!("{PLUGIN_NAME}: prefetch worker lost"));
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

        // Ask for the next page before decoding this one (the overlap).
        let more = rows == BULK_PAGE_ROWS as usize;
        if more {
            // The last digest of the page is the next page's cursor. Digest
            // spellings are base64 (ASCII), so they are valid UTF-8; a
            // malformed row means we cannot form a safe cursor, so stop
            // after this page.
            let end: usize = page.digest_lens.iter().map(|&l| l as usize).sum();
            let last_len = page.digest_lens[rows - 1] as usize;
            match std::str::from_utf8(&page.digests[end - last_len..end]) {
                Ok(cursor) => {
                    let _ = page_req_tx.send(Some(cursor.to_owned()));
                }
                Err(_) => break,
            }
        }

        pairs.reserve(rows);
        let digests = page.digests.as_slice();
        let mut offset = 0usize;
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
        }

        if !more {
            break;
        }
    }

    drop(page_req_tx);
    let _ = worker.join();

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
/// actions), so the sorted insert's memmove is irrelevant. Also reused for
/// "related" verdict pairs. Also reused for the excluded union.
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

    /// Removes a pair. The Bloom filter is left untouched: it stays a
    /// superset of the remaining pairs, and membership is always verified by
    /// the binary search anyway.
    fn remove(&mut self, a: u64, b: u64) {
        let key = pair_key_u64(a, b);
        if let Ok(pos) = self.pairs.binary_search(&key) {
            self.pairs.remove(pos);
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

/// Decoded "related" verdict pairs, same shape. The set answers "is this pair
/// already marked related" for the toggle; for matching, related pairs are
/// merged into the excluded union below, so a dealt-with pair stops being
/// offered in list/rank (it stays browsable via `dedup_related`).
static RELATED: OnceLock<RwLock<Option<Arc<DifferentSet>>>> = OnceLock::new();

/// Union of the "different" and "related" sets: every pair excluded from
/// matching. List/rank/incremental updates all consult this one set, and the
/// floor caches key their validity on its length (`different_version`).
static EXCLUDED: OnceLock<RwLock<Option<Arc<DifferentSet>>>> = OnceLock::new();

/// Serializes verdict application so concurrent clicks chain excluded-set
/// versions strictly and each cache patch sees all verdicts so far.
static VERDICT_LOCK: Mutex<()> = Mutex::new(());

/// Every pair the reviewer tagged in one verdict namespace, as normalized
/// numeric hash pairs.
fn load_pair_set(ns: &str) -> DifferentSet {
    let Ok(Some(ns_id)) = client::namespace_get(ns.to_string()) else {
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

fn load_different_pairs() -> DifferentSet {
    load_pair_set(DIFF_NS)
}

fn load_related_pairs() -> DifferentSet {
    load_pair_set(RELATED_NS)
}

/// Union of two pair sets (sorted, deduped).
fn union_sets(a: &DifferentSet, b: &DifferentSet) -> DifferentSet {
    let mut pairs = a.pairs.clone();
    pairs.extend(b.pairs.iter().copied());
    DifferentSet::from_sorted(pairs)
}

fn load_excluded_pairs() -> DifferentSet {
    union_sets(&different_pairs(), &related_pairs())
}

/// Every pair the reviewer marked "different", as normalized numeric hash pairs.
fn different_pairs() -> Arc<DifferentSet> {
    cached_pair_set(&DIFFERENT, load_different_pairs)
}

/// Every pair the reviewer marked "related".
fn related_pairs() -> Arc<DifferentSet> {
    cached_pair_set(&RELATED, load_related_pairs)
}

/// Every pair excluded from matching: "different" union "related". This is
/// the set list/rank consult, so both verdicts remove a pair from the
/// candidate pool (related pairs remain browsable via `dedup_related`).
fn excluded_pairs() -> Arc<DifferentSet> {
    cached_pair_set(&EXCLUDED, load_excluded_pairs)
}

/// Lazily loads a pair set once, then serves the cached Arc.
fn cached_pair_set(
    cell: &'static OnceLock<RwLock<Option<Arc<DifferentSet>>>>,
    load: fn() -> DifferentSet,
) -> Arc<DifferentSet> {
    let cell = cell.get_or_init(|| RwLock::new(None));
    if let Some(set) = cell.read().unwrap().as_ref() {
        return Arc::clone(set);
    }
    let loaded = Arc::new(load());
    *cell.write().unwrap() = Some(Arc::clone(&loaded));
    loaded
}

/// Re-checks `rows` in a cached floor bitset against a verdict set that just
/// changed: a row with no remaining neighbour outside the set loses its bit,
/// and a row that gained one back (a pair was un-marked) gets it again.
fn recheck_verdict_rows(
    state: &IndexState,
    bits: &mut Bitset,
    floor: u32,
    rows: &[u32],
    set: &DifferentSet,
) {
    bits.ensure_bits(state.hashes.len());
    for &row in rows {
        let h = state.hashes[row as usize];
        let matched = !close_rows(&state.hashes, h, row, floor, set).is_empty();
        if matched {
            bits.set(row as usize);
        } else {
            bits.clear(row as usize);
        }
    }
}

/// Adds/removes one pair in a base verdict set (copy-on-write). Returns
/// whether the set actually changed; a no-op is detected before cloning.
fn set_pair_membership(
    cell: &'static OnceLock<RwLock<Option<Arc<DifferentSet>>>>,
    a: u64,
    b: u64,
    add: bool,
) -> bool {
    let cell = cell.get_or_init(|| RwLock::new(None));
    let mut guard = cell.write().unwrap();
    let Some(set) = guard.as_ref() else {
        return false;
    };
    if add == set.contains(a, b) {
        return false;
    }
    let mut next = (**set).clone();
    if add {
        next.insert(a, b);
    } else {
        next.remove(a, b);
    }
    *guard = Some(Arc::new(next));
    true
}

/// Applies a verdict to both base sets and the excluded union, then patches
/// the floor list caches incrementally. `add_different`/`add_related` are
/// `Some(true)`/`Some(false)` to mark/un-mark that verdict, `None` to leave
/// it alone. The two verdicts are exclusive, so callers pass one true and
/// the other false (or both false to clear the pair entirely).
///
/// The floor caches are **patched instead of invalidated**: a verdict pair
/// only constrains the distance between its two hashes, so only those two
/// rows can change match status. Re-checking two rows is one parallel O(N)
/// neighbour scan (sub-millisecond at millions of rows). The whole sequence
/// runs under `VERDICT_LOCK`, so concurrent verdicts chain
/// `different_version` (now the excluded-union length) strictly. When the
/// union itself is unchanged (the exclusive swap different<->related), no
/// patch is needed: the pair stays excluded either way.
fn apply_verdict(
    a: u64,
    b: u64,
    add_different: Option<bool>,
    add_related: Option<bool>,
) {
    let _serial = VERDICT_LOCK.lock().unwrap();
    // Loading the union also loads both base sets, so the membership updates
    // below always find them populated.
    let old_excluded = excluded_pairs();
    let old_len = old_excluded.len();

    let mut changed = false;
    if let Some(add) = add_different {
        changed |= set_pair_membership(&DIFFERENT, a, b, add);
    }
    if let Some(add) = add_related {
        changed |= set_pair_membership(&RELATED, a, b, add);
    }
    if !changed {
        return;
    }

    let next = union_sets(&different_pairs(), &related_pairs());
    if next.pairs == old_excluded.pairs {
        // Exclusive swap: the pair left one base set and joined the other,
        // so the excluded union (and every cache keyed on it) is unchanged.
        *EXCLUDED
            .get_or_init(|| RwLock::new(None))
            .write()
            .unwrap() = Some(Arc::new(next));
        return;
    }
    let new_len = next.len();

    let state = index().read().unwrap();
    let affected: Vec<u32> = [a, b]
        .iter()
        .filter_map(|&h| state.lookup_hash(h))
        .collect();
    if !affected.is_empty() {
        let mut caches = list_cache().lock().unwrap();
        for fc in caches.values_mut() {
            // Only bitsets built against the pre-change union need the
            // patch; anything else is newer and chains from the next verdict.
            if fc.different_version != old_len {
                continue;
            }
            recheck_verdict_rows(&state, &mut fc.bits, fc.floor, &affected, &next);
            fc.different_version = new_len;
        }
    }
    *EXCLUDED
        .get_or_init(|| RwLock::new(None))
        .write()
        .unwrap() = Some(Arc::new(next));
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
callback!(dedup_related, "dedup_related", dedup_related_impl);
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
                func: "dedup_related".into(),
                vers: CALLBACK_VERSION,
                data_name: vec![],
                data: vec![],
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

    let different = excluded_pairs();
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

    let different = excluded_pairs();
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
    // Both-ways guarantee: tag every file carrying either hash, whichever
    // side the reviewer clicked from. The pair key is canonical (sorted), so
    // reversing the click produces the identical tag — one DB tag per pair,
    // linked from both files, never duplicates. If the in-memory index
    // misses a side (digest not ingested yet), resolve that side from the DB
    // so neither file is left untagged.
    let mut file_ids: Vec<u64> = Vec::new();
    {
        let state = index().read().unwrap();
        let ids_a = state.file_ids_for_digest(a);
        let ids_b = state.file_ids_for_digest(b);
        file_ids.extend(ids_a.iter().copied());
        file_ids.extend(ids_b.iter().copied());
        drop(state);
        for (digest, indexed) in [(a, &ids_a), (b, &ids_b)] {
            if indexed.is_empty() {
                let key = (HASH_ALGORITHM.to_string(), digest.to_string());
                if let Ok(map) = client::hashes_files_get_bulk(vec![key.clone()]) {
                    if let Some(id) = map.get(&key).and_then(|file| file.id) {
                        file_ids.push(id);
                    }
                }
            }
        }
    }
    file_ids.sort_unstable();
    file_ids.dedup();

    // Verdicts are persisted as pair tags so they survive restarts, and kept
    // in the in-memory sets so ranking/listing react immediately. The two
    // verdicts are exclusive: recording one removes the other for the same
    // pair, and "related" toggles (a second click on an already-related pair
    // un-marks it).
    match verdict {
        "different" => {
            let key = pair_key(a, b);
            for file_id in file_ids {
                let _ = client::put_tags_to_file(
                    file_id,
                    vec![
                        FileTagAction {
                            operation: TagOperation::Add,
                            tags: vec![PluginTag {
                                tag: tag(DIFF_NS, key.clone()),
                                ..Default::default()
                            }],
                        },
                        // Exclusive verdicts: drop any related mark for this pair.
                        FileTagAction {
                            operation: TagOperation::Del,
                            tags: vec![PluginTag {
                                tag: tag(RELATED_NS, key.clone()),
                                ..Default::default()
                            }],
                        },
                    ],
                );
            }
            if let (Some(ha), Some(hb)) = (decode_u64(a), decode_u64(b)) {
                apply_verdict(ha, hb, Some(true), Some(false));
            }
            out.insert("marked".into(), CallbackCustomDataReturning::U64(1));
        }
        "related" => {
            let (ha, hb) = match (decode_u64(a), decode_u64(b)) {
                (Some(ha), Some(hb)) => (ha, hb),
                _ => return out,
            };
            // Toggle: marking an already-related pair un-marks it.
            let now_related = !related_pairs().contains(ha, hb);
            let related_key = pair_key(a, b);
            for file_id in file_ids {
                let mut actions = vec![FileTagAction {
                    operation: if now_related {
                        TagOperation::Add
                    } else {
                        TagOperation::Del
                    },
                    tags: vec![PluginTag {
                        tag: tag(RELATED_NS, related_key.clone()),
                        ..Default::default()
                    }],
                }];
                if now_related {
                    // Exclusive verdicts: drop any "not similar" mark.
                    actions.push(FileTagAction {
                        operation: TagOperation::Del,
                        tags: vec![PluginTag {
                            tag: tag(DIFF_NS, related_key.clone()),
                            ..Default::default()
                        }],
                    });
                }
                let _ = client::put_tags_to_file(file_id, actions);
            }
            // Exclusive verdicts (and, when un-marking, the pair returns to
            // the candidate pool by clearing both verdicts).
            if now_related {
                apply_verdict(ha, hb, Some(false), Some(true));
            } else {
                apply_verdict(ha, hb, Some(false), Some(false));
            }
            out.insert(
                "marked".into(),
                CallbackCustomDataReturning::U64(now_related as u64),
            );
        }
        _ => {}
    }
    if !out.contains_key("marked") {
        out.insert("recorded".into(), CallbackCustomDataReturning::U64(1));
    }
    out
}

/// Every pair the reviewer marked "related", resolved to both digests and one
/// file id per side so the caller can render thumbnails without a second
/// lookup.
///
/// Served from the in-memory pair set — the same storage path as "different"
/// pairs (loaded once from the DB tags by `load_pair_set`, kept live by
/// `apply_verdict`) — rather than re-querying the tag tables on every call.
fn dedup_related_impl(_input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    let related = related_pairs();
    let state = index().read().unwrap();
    let (digests_a, digests_b, file_ids_a, file_ids_b) = related_rows(&state, &related);

    out.insert(
        "digests_a".into(),
        CallbackCustomDataReturning::VString(digests_a),
    );
    out.insert(
        "digests_b".into(),
        CallbackCustomDataReturning::VString(digests_b),
    );
    out.insert(
        "file_ids_a".into(),
        CallbackCustomDataReturning::VString(file_ids_a),
    );
    out.insert(
        "file_ids_b".into(),
        CallbackCustomDataReturning::VString(file_ids_b),
    );
    out
}

/// Resolves related pairs against the index: `(digests_a, digests_b,
/// file_ids_a, file_ids_b)`, positionally paired. Indexed digests keep their
/// stored spelling; unindexed ones (file deleted) fall back to the canonical
/// encoding of the hash and an empty file id.
fn related_rows(
    state: &IndexState,
    related: &DifferentSet,
) -> (Vec<String>, Vec<String>, Vec<String>, Vec<String>) {
    fn digest_for_hash(state: &IndexState, h: u64) -> String {
        match state.lookup_hash(h) {
            Some(idx) => state.digest_string(idx),
            None => {
                let mut buf = [0u8; 16];
                let n = STANDARD_NO_PAD
                    .encode_slice(h.to_be_bytes(), &mut buf)
                    .unwrap_or(0);
                String::from_utf8_lossy(&buf[..n]).into_owned()
            }
        }
    }
    fn file_for_hash(state: &IndexState, h: u64) -> String {
        state
            .lookup_hash(h)
            .and_then(|idx| state.first_file_id(idx))
            .map(|id| id.to_string())
            .unwrap_or_default()
    }

    let mut digests_a = Vec::with_capacity(related.len());
    let mut digests_b = Vec::with_capacity(related.len());
    let mut file_ids_a = Vec::with_capacity(related.len());
    let mut file_ids_b = Vec::with_capacity(related.len());
    for &(ha, hb) in &related.pairs {
        digests_a.push(digest_for_hash(state, ha));
        digests_b.push(digest_for_hash(state, hb));
        file_ids_a.push(file_for_hash(state, ha));
        file_ids_b.push(file_for_hash(state, hb));
    }
    (digests_a, digests_b, file_ids_a, file_ids_b)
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
        let different = excluded_pairs();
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
#[path = "tests/lib.rs"]
mod tests;
