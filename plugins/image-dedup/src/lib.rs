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
use std::sync::OnceLock;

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
    let file_ids = match client::get_file_ids_all() {
        Ok(ids) => ids,
        Err(error) => {
            log_once(format!("{PLUGIN_NAME}: cannot read file ids: {error}"));
            return map;
        }
    };
    for file_id in file_ids {
        if let Ok(hashes) = client::get_file_hashes(file_id)
            && let Some(digest) = hashes.get(HASH_ALGORITHM)
        {
            map.entry(digest.clone()).or_default().insert(file_id);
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

fn dedup_list_impl(input: CallbackInfoInput) -> HashMap<String, CallbackCustomDataReturning> {
    let mut out = HashMap::new();
    if input.vers != CALLBACK_VERSION {
        return out;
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
    let different = different_pairs();
    // A digest is listed when it has at least one other digest within the floor
    // that the reviewer has not already marked "different".
    let digests: Vec<String> = map
        .keys()
        .filter(|a| {
            let a = a.as_str();
            floor == HASH_BITS
                || map.keys().any(|b| {
                    a != b.as_str()
                        && hamming(a, b).is_some_and(|d| d <= floor)
                        && !different.contains(&pair_key(a, b))
                })
        })
        .cloned()
        .collect();

    out.insert("total".into(), CallbackCustomDataReturning::U64(digests.len() as u64));
    let page: Vec<String> = digests.into_iter().skip(offset).take(limit).collect();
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
    out.insert("file_ids".into(), CallbackCustomDataReturning::VString(file_ids));
    out
}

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
}