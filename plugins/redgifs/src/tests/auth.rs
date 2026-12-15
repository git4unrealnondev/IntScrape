//! Tests for the `auth` module.
//!
//! Extracted from `auth.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `auth` module itself.

use super::*;

/// Live check against the real endpoint. Skipped automatically when the
/// network is unavailable so the suite still runs offline.
#[test]
fn temporary_token_endpoint_returns_a_usable_bearer_token() {
    let Ok(token) = fetch_token() else {
        eprintln!("skipping: redgifs auth endpoint unreachable");
        return;
    };

    assert!(
        token.len() > 32,
        "a jwt should be far longer than 32 chars, got {}",
        token.len()
    );
    // A jwt is three base64url segments separated by dots.
    assert_eq!(token.matches('.').count(), 2, "token is not a jwt: {token}");
    assert!(
        !token.contains(char::is_whitespace),
        "token must not contain whitespace"
    );
}

#[test]
fn cached_token_is_reused_within_the_ttl() {
    invalidate();
    let first = bearer_token(false);
    let Ok(first) = first else {
        eprintln!("skipping: redgifs auth endpoint unreachable");
        return;
    };

    // The second call must come from the cache, not the network. Asserted
    // by checking that the cached entry's timestamp did not move.
    let before = cache()
        .lock()
        .map(|guard| guard.as_ref().map(|cached| cached.fetched))
        .unwrap_or(None);

    let second = bearer_token(false).expect("cached token");
    assert_eq!(first, second);

    let after = cache()
        .lock()
        .map(|guard| guard.as_ref().map(|cached| cached.fetched))
        .unwrap_or(None);
    assert_eq!(before, after, "cache entry must not be rewritten");
}
