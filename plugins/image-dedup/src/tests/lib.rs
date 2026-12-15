//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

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

#[test]
fn union_sets_merges_and_dedupes() {
    let mut a = DifferentSet::new();
    a.insert(1, 2);
    a.insert(3, 4);
    let mut b = DifferentSet::new();
    b.insert(4, 3); // same pair, reversed
    b.insert(5, 6);
    let u = union_sets(&a, &b);
    assert_eq!(u.len(), 3);
    assert!(u.contains(1, 2) && u.contains(3, 4) && u.contains(5, 6));
}

#[test]
fn related_pair_excluded_from_matched_bits() {
    // a and b are within floor; marking the pair related puts it in the
    // excluded union, so matching must report neither row.
    let a = 0u64;
    let b = 1u64;
    let mut state = IndexState::new();
    for (h, fid) in [(a, 1u64), (b, 2)] {
        let _ = state.insert(&enc_no_pad(h), Some(fid));
    }
    state.compact_sorted();
    let mut related = DifferentSet::new();
    related.insert(a, b);
    let excluded = union_sets(&DifferentSet::new(), &related);
    let bits = compute_matched_bits(&state, 6, &excluded);
    assert_eq!(bits.count(), 0);
}

#[test]
fn related_rows_resolves_indexed_and_unindexed_hashes() {
    let a = 0x0102_0304_0506_0708u64;
    let b = 0x1112_1314_1516_1718u64;
    let missing = 0xdead_beef_cafe_f00du64;
    let mut state = IndexState::new();
    for (h, fid) in [(a, 11u64), (b, 22)] {
        let _ = state.insert(&enc_no_pad(h), Some(fid));
    }
    state.compact_sorted();

    let mut related = DifferentSet::new();
    related.insert(a, b);
    related.insert(a, missing);
    let (digests_a, digests_b, file_ids_a, file_ids_b) = related_rows(&state, &related);

    assert_eq!(digests_a.len(), 2);
    // Indexed side: stored spelling + file id.
    let pos = digests_a.iter().position(|d| d == &enc_no_pad(a)).unwrap();
    assert_eq!(file_ids_a[pos], "11");
    // The other side of that pair is B with its file id.
    if digests_b[pos] == enc_no_pad(b) {
        assert_eq!(file_ids_b[pos], "22");
    } else {
        assert_eq!(digests_b[pos], enc_no_pad(missing));
        assert_eq!(file_ids_b[pos], "");
    }
    // Unindexed hash still encodes canonically, with no file id.
    let pos_missing = digests_b
        .iter()
        .position(|d| d == &enc_no_pad(missing))
        .or_else(|| digests_a.iter().position(|d| d == &enc_no_pad(missing)))
        .expect("missing hash must encode");
    let missing_files = if digests_b[pos_missing] == enc_no_pad(missing) {
        &file_ids_b[pos_missing]
    } else {
        &file_ids_a[pos_missing]
    };
    assert_eq!(missing_files, "");
}

#[test]
fn verdict_pairs_are_bidirectional_and_deduped() {
    // The DB tag key is canonical: clicking from either side produces
    // the identical tag (one DB result per pair, never duplicates).
    assert_eq!(pair_key("bb", "aa"), pair_key("aa", "bb"));
    assert_eq!(pair_key("aa", "bb"), "aa|bb");
    // The in-memory set answers membership in both directions, and
    // inserting the reversed pair does not duplicate it.
    let mut set = DifferentSet::new();
    set.insert(9, 5);
    assert!(set.contains(5, 9));
    assert!(set.contains(9, 5));
    set.insert(5, 9);
    assert_eq!(set.len(), 1);
}

#[test]
fn different_set_remove_restores_membership() {
    let mut set = DifferentSet::new();
    set.insert(5, 9);
    assert!(set.contains(9, 5));
    assert_eq!(set.len(), 1);
    set.remove(9, 5);
    assert!(!set.contains(5, 9));
    assert_eq!(set.len(), 0);
    // Removing an absent pair is a no-op.
    set.remove(5, 9);
    assert_eq!(set.len(), 0);
}

#[test]
fn different_verdict_recheck_only_drops_rows_without_other_neighbours() {
    let a = 0u64;
    let b = 1u64; // dist 1 from a
    let c = u64::MAX; // far from both
    let mut set = DifferentSet::new();
    set.insert(a, b);
    let floor = 6;

    // No other neighbours: both verdict rows drop out of the bitset.
    let mut state = IndexState::new();
    for (h, fid) in [(a, 1u64), (b, 2), (c, 3)] {
        let _ = state.insert(&enc_no_pad(h), Some(fid));
    }
    state.compact_sorted();
    let mut bits = Bitset::new(3);
    for i in 0..3 {
        bits.set(i);
    }
    recheck_verdict_rows(&state, &mut bits, floor, &[0, 1], &set);
    assert_eq!(bits.count(), 1);
    assert!(!bits.get(0) && !bits.get(1) && bits.get(2));

    // A third hash within floor of both verdict rows: both rows stay
    // matched through it, so the bitset keeps them.
    let d = 3u64; // dist 2 from a, dist 2 from b
    let mut state2 = IndexState::new();
    for (h, fid) in [(a, 1u64), (b, 2), (d, 4), (c, 3)] {
        let _ = state2.insert(&enc_no_pad(h), Some(fid));
    }
    state2.compact_sorted();
    // Sorted by hash: a=0 -> row 0, b=1 -> row 1, d=3 -> row 2, c -> row 3.
    let mut bits2 = Bitset::new(4);
    for i in 0..4 {
        bits2.set(i);
    }
    recheck_verdict_rows(&state2, &mut bits2, floor, &[0, 1], &set);
    assert_eq!(bits2.count(), 4);
    assert!(bits2.get(0) && bits2.get(1) && bits2.get(2) && bits2.get(3));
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
