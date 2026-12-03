//! The relationship store is flat-only as of schema v16: the legacy
//! per-namespace partitions and their rollout settings are gone. There is no
//! mode to configure, so there is nothing to assert here beyond the module
//! still compiling. (The historical rollout-knob tests were removed with the
//! knobs themselves.)

use super::*;

#[test]
fn setting_names_are_stable() {
    // The 14->15 migration still writes these keys; keep them pinned.
    assert_eq!(WRITE_MODE_SETTING, "relationship_write_mode");
    assert_eq!(READ_MODE_SETTING, "relationship_read_mode");
}