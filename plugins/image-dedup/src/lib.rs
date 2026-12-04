//! image-dedup: near-duplicate image review over the host's perceptual hashes.
//!
//! This plugin does **not** compute hashes and does **not** keep its own
//! database. It reads the `ImageHash` digests the host already stores in its
//! `FileHashes` table (one base64 64-bit perceptual hash per file) and stores
//! reviewer decisions as ordinary host tags. Everything lives in the one host
//! DB.
//!
//! Named callbacks (renamed from the old `clip_search_*` set):
//!   * `dedup_list(offset, limit, min_similarity)` — page of digests that have a
//!     near-duplicate, plus `total`.
//!   * `dedup_rank(digest, limit, min_score)` — neighbours of one digest, best
//!     first, with `digests` / `scores` / `hash_matches`.
//!   * `dedup_compare(digest_a, digest_b)` — pair `score` (6 decimals).
//!   * `dedup_verdict(digest_a, digest_b, verdict)` — persist a decision.
//!   * `dedup_mark(digest, mark)` / `dedup_marks()` — keep/discard marks.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use shared_types::{
    CallbackCustomDataReturning, CallbackInfoInput, CVec, DbSettingsObj, FileTagAction,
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
const MAX_RANK_LIMIT: usize = 200;
const MIN_SCORE_SCALE: u64 = 1_000_000;
/// A perceptual hash is 64 bits.
const HASH_BITS: u32 = 64;

/// digest (base64 phash) -> file ids that carry it.
type DigestMap = HashMap<String, HashSet<u64>>;

static INDEX: OnceLock<DigestMap> = OnceLock::new();

static LOGGED: OnceLock<std::sync::Mutex<HashSet<String>>> = OnceLock::new();

fn log_once(message: String) {
    let logged = LOGGED.get_or_init(|| std::sync::Mutex::new(HashSet::new()));
    if logged.lock().unwrap().insert(message.clone()) {
        let _ = client::log_silent(message);
    }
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

/// Builds (once per process) the digest -> file-ids map from the host's
/// `FileHashes` table (the `ImageHash` algorithm row), which the host already
/// populates — no separate hashing plugin needed.
fn index() -> &'static DigestMap {
    INDEX.get_or_init(build_index)
}

fn build_index() -> DigestMap {
    let mut map = DigestMap::new();
    // One bulk request for the whole `FileHashes` table instead of one
    // `get_file_hashes` round trip per file (which was O(files) IPC calls +
    // queries at startup). The plugin only cares about the `ImageHash` rows.
    let all = match client::get_file_hashes_all() {
        Ok(rows) => rows,
        Err(error) => {
            log_once(format!("{PLUGIN_NAME}: cannot read file hashes: {error}"));
            return map;
        }
    };
    for (file_id, algorithm, digest) in all {
        if algorithm == HASH_ALGORITHM {
            map.entry(digest).or_default().insert(file_id);
        }
    }
    map
}

fn decode_hash(digest: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    let no_pad = base64::engine::general_purpose::STANDARD_NO_PAD;
    let padded = base64::engine::general_purpose::STANDARD;
    no_pad
        .decode(digest)
        .ok()
        .or_else(|| padded.decode(digest).ok())
}

/// Hamming distance in bits between two base64 perceptual hashes.
fn hamming(a: &str, b: &str) -> Option<u32> {
    let (a, b) = (decode_hash(a)?, decode_hash(b)?);
    if a.len() != b.len() {
        return None;
    }
    Some(
        a.iter()
            .zip(b.iter())
            .map(|(x, y)| (x ^ y).count_ones())
            .sum(),
    )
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

/// Order-independent key for a pair of digests, matching how `dedup_verdict`
/// stores "different" decisions.
fn pair_key(a: &str, b: &str) -> String {
    if a <= b {
        format!("{a}|{b}")
    } else {
        format!("{b}|{a}")
    }
}

/// Every pair the reviewer marked "different", as normalized pair keys.
fn different_pairs() -> HashSet<String> {
    let mut set = HashSet::new();
    let Ok(Some(ns_id)) = client::namespace_get(DIFF_NS.into()) else {
        return set;
    };
    let tag_ids = client::get_tag_ids_namespace_id(ns_id).unwrap_or_default();
    let tags = client::get_tag_id_bulk(tag_ids).unwrap_or_default();
    for (_, tag) in tags {
        set.insert(tag.name);
    }
    set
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
    // Run unless the setting is explicitly "False"; then mark it done so we
    // don't rescan the whole library on every boot.
    let should_run = match client::setting_get(STARTUP_SETTING.into()) {
        Ok(None) => true,
        Ok(Some(setting)) => setting.param.map(|param| param != "False").unwrap_or(true),
        Err(_) => true,
    };
    if !should_run {
        return;
    }
    let _ = index();
    let _ = client::setting_set(DbSettingsObj {
        name: STARTUP_SETTING.into(),
        description: Some("Whether image-dedup should rebuild its digest index on startup".into()),
        num: None,
        param: Some("False".into()),
    });
}

// ---------------------------------------------------------------------------
// Input helpers
// ---------------------------------------------------------------------------

fn strings(input: &CallbackInfoInput) -> Vec<String> {
    input
        .data
        .iter()
        .filter_map(|d| match d {
            CallbackCustomDataReturning::String(v) => Some(v.clone()),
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
// Callback bodies
// ---------------------------------------------------------------------------

/// Decodes a base64 perceptual hash to its 64-bit value.
///
/// Returns `None` for anything that is not exactly 8 bytes (128-bit hashes,
/// malformed rows); such digests simply never match, which is correct for this
/// 64-bit-hash plugin.
fn decode_u64(digest: &str) -> Option<u64> {
    let bytes = decode_hash(digest)?;
    if bytes.len() != 8 {
        return None;
    }
    let mut arr = [0u8; 8];
    arr.copy_from_slice(&bytes);
    Some(u64::from_be_bytes(arr))
}

/// Bit range `[lo, hi)` of segment `seg` when the 64-bit hash is split into `k`
/// segments. Boundaries use integer division, so the segments always cover
/// `[0, 64)` exactly.
fn seg_range(seg: usize, k: usize) -> (u32, u32) {
    let lo = (seg * 64 / k) as u32;
    let hi = ((seg + 1) * 64 / k) as u32;
    (lo, hi)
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

/// Bucket key for a segment value. Segment id lives in the high bits; for `k >=
/// 2` a segment is at most 32 bits wide, so the two never overlap (a collision
/// would only add a candidate that the hamming check later rejects).
fn seg_key(seg: usize, val: u64) -> u64 {
    ((seg as u64) << 56) | val
}

/// Digests that have at least one near-duplicate within `floor` bits.
///
/// Uses multi-index (pigeonhole) hashing instead of an all-pairs scan: split
/// each 64-bit hash into `floor + 1` segments. Two hashes at hamming distance
/// `<= floor` differ in at most `floor` segments, so at least one segment is
/// identical — candidates are drawn from the matching segment buckets and then
/// verified with a cheap `u64` XOR. This turns the old O(N^2) (with a base64
/// decode per pair) into roughly O(N * segments) and, with early exit on the
/// first match, is fast even over millions of digests.
///
/// The result keeps `map.keys()` order so paging stays stable between requests.
fn listed_digests(map: &DigestMap, floor: u32, different: &HashSet<String>) -> Vec<String> {
    let keys: Vec<&String> = map.keys().collect();
    let n = keys.len();
    if n < 2 {
        return Vec::new();
    }
    let decoded: Vec<Option<u64>> = keys.iter().map(|k| decode_u64(k)).collect();

    // floor < HASH_BITS here (the all-bits case is handled by the caller).
    let k = floor as usize + 1;

    // (bucket key, digest index) for every (digest, segment), sorted by key so a
    // query can binary-search its bucket range.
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

    // Generation-stamped dedup so a digest reached from several segments is only
    // verified once per query.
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

/// Builds the `total` / `digests` / `file_ids` answer for a page of `listed`.
fn page_answer(
    map: &DigestMap,
    listed: &[String],
    offset: usize,
    limit: usize,
) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    out.insert(
        "total".into(),
        CallbackCustomDataReturning::U64(listed.len() as u64),
    );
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
    out.insert("digests".into(), CallbackCustomDataReturning::VString(page));
    out.insert(
        "file_ids".into(),
        CallbackCustomDataReturning::VString(file_ids),
    );
    out
}

/// The computed "has a near-duplicate" list, cached per floor. The cache is
/// keyed by floor and validated against the number of "different" verdicts
/// (which only grows), so paging through the list is instant and a new verdict
/// correctly invalidates it.
static LIST_CACHE: OnceLock<Mutex<HashMap<u32, (usize, Arc<Vec<String>>)>>> = OnceLock::new();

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

    let map = index();

    // A floor that covers every bit lists the whole index (the old
    // `floor == HASH_BITS` short-circuit: nothing can be far enough apart).
    if floor >= HASH_BITS {
        let all: Vec<String> = map.keys().cloned().collect();
        return page_answer(map, &all, offset, limit);
    }

    let different = different_pairs();
    let version = different.len();

    let cache = LIST_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let cached = cache
        .lock()
        .unwrap()
        .get(&floor)
        .filter(|(v, _)| *v == version)
        .map(|(_, arc)| arc.clone());
    if let Some(arc) = cached {
        return page_answer(map, &arc, offset, limit);
    }

    let listed = Arc::new(listed_digests(map, floor, &different));
    cache.lock().unwrap().insert(floor, (version, listed.clone()));
    page_answer(map, &listed, offset, limit)
}

/// Decoded `(digest, u64)` for every digest in the index, built once per
/// process. Rank calls then do a cheap `u64` XOR per candidate instead of a
/// fresh base64 decode (two allocations) per pair.
fn decoded_index() -> &'static Vec<(String, u64)> {
    static DECODED: OnceLock<Vec<(String, u64)>> = OnceLock::new();
    DECODED.get_or_init(|| {
        index()
            .keys()
            .filter_map(|d| decode_u64(d).map(|h| (d.clone(), h)))
            .collect()
    })
}

/// Neighbours of `digest_a` within `floor` bits, best (smallest distance) first.
///
/// Every digest is decoded once (see `decoded_index`); the distance is a cheap
/// `u64` XOR + `count_ones`, so a rank is O(N) in the number of digests with no
/// per-candidate allocation. Ties break by digest so the order is deterministic
/// (the old stable sort over `HashMap` iteration order was not).
fn ranked_neighbours(
    digest_a: &str,
    floor: u32,
    different: &HashSet<String>,
) -> Vec<(u32, String)> {
    ranked_neighbours_from(decoded_index(), digest_a, floor, different)
}

/// Core of `ranked_neighbours` over a caller-supplied decoded index, so it can
/// be tested without touching the process-wide `INDEX` (which needs the host).
fn ranked_neighbours_from(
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
            (d <= floor && !different.contains(&pair_key(digest_a, b))).then(|| (d, b.clone()))
        })
        .collect();
    scored.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    scored
}

/// Cached ranked neighbours, keyed by `(digest, floor)` and validated against
/// the number of "different" verdicts (which only grows), so paging/repeated
/// ranks are instant and a new verdict invalidates the entry.
static RANK_CACHE: OnceLock<Mutex<HashMap<(String, u32), (usize, Arc<Vec<(u32, String)>>)>>> =
    OnceLock::new();

fn dedup_rank_impl(input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    if input.vers != CALLBACK_VERSION {
        return out;
    }
    let strs = strings(&input);
    let nums = u64s(&input);
    let Some(digest_a) = strs.first() else {
        return out;
    };
    let limit = nums
        .first()
        .copied()
        .unwrap_or(DEFAULT_NEIGHBOURS as u64)
        .min(MAX_RANK_LIMIT as u64) as usize;
    let floor = fixed(nums.get(1).copied().unwrap_or(0));

    let map = index();
    let different = different_pairs();
    let version = different.len();

    let cache = RANK_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (digest_a.clone(), floor);
    let cached = cache
        .lock()
        .unwrap()
        .get(&key)
        .filter(|(v, _)| *v == version)
        .map(|(_, arc)| arc.clone());
    let scored: Arc<Vec<(u32, String)>> = match cached {
        Some(arc) => arc,
        None => {
            let arc = Arc::new(ranked_neighbours(digest_a, floor, &different));
            cache.lock().unwrap().insert(key, (version, arc.clone()));
            arc
        }
    };

    let digests: Vec<String> = scored.iter().take(limit).map(|(_, b)| b.clone()).collect();
    let scores: Vec<String> = scored
        .iter()
        .take(limit)
        .map(|(d, _)| score_string(*d))
        .collect();
    let hash_matches: Vec<String> = scored
        .iter()
        .take(limit)
        .map(|(d, _)| (if *d == 0 { "yes" } else { "no" }).to_string())
        .collect();

    out.insert("digests".into(), CallbackCustomDataReturning::VString(digests));
    out.insert("scores".into(), CallbackCustomDataReturning::VString(scores));
    out.insert(
        "hash_matches".into(),
        CallbackCustomDataReturning::VString(hash_matches),
    );
    // The file id each neighbour digest maps to, so the caller never has to
    // re-resolve the digest (which is a separate, error-prone lookup).
    let file_ids: Vec<String> = scored
        .iter()
        .take(limit)
        .map(|(_, b)| {
            map.get(b)
                .and_then(|files| files.iter().next())
                .map(|id| id.to_string())
                .unwrap_or_default()
        })
        .collect();
    out.insert("file_ids".into(), CallbackCustomDataReturning::VString(file_ids));
    out
}

const DEFAULT_NEIGHBOURS: usize = 16;

fn dedup_compare_impl(input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    if input.vers != CALLBACK_VERSION {
        return out;
    }
    let strs = strings(&input);
    if strs.len() < 2 {
        return out;
    }
    let map = index();
    let first_file = |d: &str| -> String {
        map.get(d)
            .and_then(|files| files.iter().next())
            .map(|id| id.to_string())
            .unwrap_or_default()
    };
    out.insert("file_a".into(), CallbackCustomDataReturning::String(first_file(&strs[0])));
    out.insert("file_b".into(), CallbackCustomDataReturning::String(first_file(&strs[1])));
    if let Some(distance) = hamming(&strs[0], &strs[1]) {
        out.insert("score".into(), CallbackCustomDataReturning::String(score_string(distance)));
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
    let (a, b, verdict) = (&strs[0], &strs[1], &strs[2]);
    let map = index();
    let (Some(files_a), Some(files_b)) = (map.get(a), map.get(b)) else {
        return out;
    };

    // "different" pairs are remembered so ranking drops them next time: tag both
    // sides with a shared marker related to each other.
    if verdict == "different" {
        let key = pair_key(a, b);
        for file_id in files_a.iter().chain(files_b.iter()) {
            let _ = client::put_tags_to_file(
                *file_id,
                vec![FileTagAction {
                    operation: TagOperation::Add,
                    tags: vec![PluginTag {
                        tag: tag(DIFF_NS, key.clone()),
                        ..Default::default()
                    }],
                }],
            );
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
    let (digest, mark) = (&strs[0], &strs[1]);
    if let Some(file_ids) = index().get(digest) {
        for file_id in file_ids {
            let _ = client::put_tags_to_file(
                *file_id,
                vec![FileTagAction {
                    operation: TagOperation::Set,
                    tags: vec![PluginTag {
                        tag: tag(MARK_NS, mark.clone()),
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
    // Read every mark tag, map file -> digest, emit digest -> mark.
    let Some(ns_id) = client::namespace_get(MARK_NS.into()).ok().flatten() else {
        out.insert("digests".into(), CallbackCustomDataReturning::VString(vec![]));
        out.insert("marks".into(), CallbackCustomDataReturning::VString(vec![]));
        return out;
    };
    let tag_ids = client::get_tag_ids_namespace_id(ns_id).unwrap_or_default();
    let tags = client::get_tag_id_bulk(tag_ids.clone()).unwrap_or_default();
    let rels = client::relationship_get_fileid_many(tag_ids).unwrap_or_default();

    let map = index();
    let file_to_digest: HashMap<u64, String> = map
        .iter()
        .flat_map(|(digest, files)| files.iter().map(move |f| (*f, digest.clone())))
        .collect();

    let mut digests = Vec::new();
    let mut marks = Vec::new();
    for (tag_id, tag) in tags {
        if let Some(files) = rels.get(&tag_id) {
            for file_id in files {
                if let Some(digest) = file_to_digest.get(file_id) {
                    digests.push(digest.clone());
                    marks.push(tag.name.clone());
                }
            }
        }
    }
    out.insert("digests".into(), CallbackCustomDataReturning::VString(digests));
    out.insert("marks".into(), CallbackCustomDataReturning::VString(marks));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;

    #[test]
    fn hamming_distance() {
        // base64 of [0u8;8] and [0u8;8] -> 0
        let z = base64::engine::general_purpose::STANDARD.encode([0u8; 8]);
        assert_eq!(hamming(&z, &z), Some(0));
        // one bit set -> distance 1
        let mut one = [0u8; 8];
        one[0] = 1;
        let o = base64::engine::general_purpose::STANDARD.encode(one);
        assert_eq!(hamming(&z, &o), Some(1));
    }

    #[test]
    fn score_and_floor() {
        assert_eq!(score_string(0), "1.000000");
        assert_eq!(score_string(64), "0.000000");
        assert_eq!(distance_floor(0), HASH_BITS);
        assert_eq!(distance_floor(MIN_SCORE_SCALE), HASH_BITS);
        // 0.9 similarity -> ~6 bits
        assert_eq!(distance_floor(900_000), 6);
    }

    #[test]
    fn listed_matches_naive() {
        let enc = |v: u64| base64::engine::general_purpose::STANDARD.encode(v.to_be_bytes());
        let mut map = DigestMap::new();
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
            map.insert(enc(*v), HashSet::from([i as u64 + 1]));
        }
        for floor in [1u32, 2, 6, 10, 20] {
            let different = HashSet::new();
            let fast: HashSet<String> = listed_digests(&map, floor, &different).into_iter().collect();

            let keys: Vec<&String> = map.keys().collect();
            let mut naive = HashSet::new();
            for a in &keys {
                if keys
                    .iter()
                    .any(|b| a != b && hamming(a, b).is_some_and(|d| d <= floor))
                {
                    naive.insert((*a).clone());
                }
            }
            assert_eq!(fast, naive, "floor {floor}");
        }
    }

    #[test]
    fn listed_respects_different() {
        let enc = |v: u64| base64::engine::general_purpose::STANDARD.encode(v.to_be_bytes());
        let mut map = DigestMap::new();
        let a = enc(0u64);
        let b = enc(1u64); // hamming 1 from a
        map.insert(a.clone(), HashSet::from([1]));
        map.insert(b.clone(), HashSet::from([2]));

        // Without a verdict both are listed (floor 6).
        let both: HashSet<String> = listed_digests(&map, 6, &HashSet::new()).into_iter().collect();
        assert!(both.contains(&a) && both.contains(&b));

        // Marking the pair "different" drops both.
        let different = HashSet::from([pair_key(&a, &b)]);
        let none: Vec<String> = listed_digests(&map, 6, &different);
        assert!(none.is_empty());
    }

    #[test]
    fn ranked_matches_naive() {
        let enc = |v: u64| base64::engine::general_purpose::STANDARD.encode(v.to_be_bytes());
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
        let decoded: Vec<(String, u64)> = vals.iter().map(|v| (enc(*v), *v)).collect();
        let a = vals[0];
        for floor in [1u32, 2, 6, 10, 20, 64] {
            let different = HashSet::new();
            let fast = ranked_neighbours_from(&decoded, &enc(a), floor, &different);

            let mut naive: Vec<(u32, String)> = vals
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != 0)
                .map(|(_, v)| ((a ^ v).count_ones(), enc(*v)))
                .filter(|(d, _)| *d <= floor)
                .collect();
            naive.sort_by(|x, y| x.0.cmp(&y.0).then_with(|| x.1.cmp(&y.1)));
            assert_eq!(fast, naive, "floor {floor}");
        }
    }

    #[test]
    fn ranked_respects_different() {
        let enc = |v: u64| base64::engine::general_purpose::STANDARD.encode(v.to_be_bytes());
        let a = enc(0u64);
        let b = enc(1u64); // hamming 1 from a
        let decoded = vec![(a.clone(), 0u64), (b.clone(), 1u64)];

        let both = ranked_neighbours_from(&decoded, &a, 6, &HashSet::new());
        assert_eq!(both, vec![(1u32, b.clone())]);

        let different = HashSet::from([pair_key(&a, &b)]);
        let none = ranked_neighbours_from(&decoded, &a, 6, &different);
        assert!(none.is_empty());
    }

    #[test]
    fn ranked_orders_by_distance() {
        let enc = |v: u64| base64::engine::general_purpose::STANDARD.encode(v.to_be_bytes());
        let a = 0u64;
        let decoded = vec![
            (enc(a), a),
            (enc(0b1111), 0b1111), // distance 4
            (enc(1), 1),           // distance 1
            (enc(0b11), 0b11),     // distance 2
        ];
        let ranked = ranked_neighbours_from(&decoded, &enc(a), 10, &HashSet::new());
        let dists: Vec<u32> = ranked.iter().map(|(d, _)| *d).collect();
        assert_eq!(dists, vec![1, 2, 4]);
    }

    /// Pre-change rank: decode `digest_a` and every candidate with a fresh
    /// base64 decode per pair (two allocations each), no cache. Kept only so
    /// the bench can time the old shape against the new one.
    fn legacy_ranked_neighbours(
        map: &DigestMap,
        digest_a: &str,
        floor: u32,
        different: &HashSet<String>,
    ) -> Vec<(u32, String)> {
        let mut scored: Vec<(u32, String)> = map
            .keys()
            .filter_map(|b| {
                if b == digest_a {
                    return None;
                }
                hamming(digest_a, b).map(|d| (d, b.clone()))
            })
            .filter(|(d, b)| *d <= floor && !different.contains(&pair_key(digest_a, b)))
            .collect();
        scored.sort_by_key(|(d, _)| *d);
        scored
    }

    /// Perf guard (run with `--ignored --nocapture`, release for real numbers):
    /// times the old per-pair-decode rank against the new decode-once rank over
    /// 200k digests and asserts they return the same neighbour set.
    #[test]
    #[ignore]
    fn bench_rank_scale() {
        use std::time::Instant;
        let n = 200_000usize;
        let decoded: Vec<(String, u64)> = (0..n as u64)
            .map(|i| {
                let v = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) & 0x0000_FFFF_FFFF_FFFF;
                (
                    base64::engine::general_purpose::STANDARD.encode(v.to_be_bytes()),
                    v,
                )
            })
            .collect();
        let map: DigestMap = decoded
            .iter()
            .map(|(d, _)| (d.clone(), HashSet::from([1u64])))
            .collect();
        let target = decoded[0].0.clone();
        let different = HashSet::new();

        let t = Instant::now();
        let old = legacy_ranked_neighbours(&map, &target, 6, &different);
        let old_e = t.elapsed();

        let t = Instant::now();
        let new = ranked_neighbours_from(&decoded, &target, 6, &different);
        let new_e = t.elapsed();

        // Same neighbour set (order may differ on distance ties).
        let old_set: HashSet<(u32, String)> = old.iter().cloned().collect();
        let new_set: HashSet<(u32, String)> = new.iter().cloned().collect();
        assert_eq!(old_set, new_set, "old and new rank must agree");

        println!(
            "rank over {n} digests: OLD (per-pair decode) {old_e:?} | NEW (decode-once) {new_e:?} | {:.1}×",
            old_e.as_secs_f64() / new_e.as_secs_f64().max(1e-9)
        );
    }

    /// Scale/perf guard for the multi-index list build. Debug builds are far
    /// slower than release, so this uses a modest N and a loose bound; the
    /// printed throughput is the real signal.
    #[test]
    #[ignore]
    fn bench_listed_scale() {
        use std::time::Instant;
        let n = 10_000usize;
        let mut map = DigestMap::new();
        for i in 0..n as u64 {
            let v = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) & 0x0000_FFFF_FFFF_FFFF;
            let d = base64::engine::general_purpose::STANDARD.encode(v.to_be_bytes());
            map.insert(d, HashSet::from([i + 1]));
        }
        let start = Instant::now();
        let listed = listed_digests(&map, 6, &HashSet::new());
        let elapsed = start.elapsed();
        println!("listed_digests over {n} digests: {elapsed:?} ({} listed)", listed.len());
        assert!(elapsed.as_secs() < 60, "listed took too long: {elapsed:?}");
    }
}