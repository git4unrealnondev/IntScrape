//! Tests for the `mod` module.
//!
//! Extracted from `mod.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `mod` module itself.

use super::*;

fn test_buffer(size: usize, start: usize, step: usize) -> Vec<u8> {
    (0..size)
        .map(|i| u8::try_from((start + i * step) % 255).unwrap())
        .collect()
}

#[test]
fn prepare_key_v1_8_bytes_test() {
    let buffer = test_buffer(8, 0, 1);
    let result = prepare_key_v1(buffer.as_slice());
    let result = hex::encode(result);

    assert_eq!(result.as_str(), "c4589a459956887caf0b408635c3c03b");
}

#[test]
fn prepare_key_v1_10_bytes_test() {
    let buffer = test_buffer(10, 0, 1);
    let result = prepare_key_v1(buffer.as_slice());
    let result = hex::encode(result);

    assert_eq!(result.as_str(), "59930b1c55d783ac77df4c4ff261b0f1");
}

#[test]
fn prepare_key_v1_64_bytes_test() {
    let buffer = test_buffer(64, 0, 1);
    let result = prepare_key_v1(buffer.as_slice());
    let result = hex::encode(result);

    assert_eq!(result.as_str(), "83bd84689f057f9ed9834b3ecb81d80e");
}
