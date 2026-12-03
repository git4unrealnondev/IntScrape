//! Re-homes tags that were filed under the wrong namespace.
//!
//! e621 and, for a period, FloofGens answered `posts.json` with a flat `tags`
//! array (no category) whenever `mode=extended` was off, so every tag landed
//! in `<Site>_General`. Once the API is queried correctly the same tag also
//! arrives under its real namespace (`<Site>_Species`, `<Site>_Artist`, ...).
//! This pass finds those duplicates and moves the file relationships from the
//! `General` tag id onto the specific tag id, leaving the emptied `General`
//! tag for the database's own empty-tag cleanup.
//!
//! All site knowledge lives here in the plugin; the database only exposes the
//! generic `tag_move_id_to_id` primitive and a site-agnostic
//! `SYSTEM_NAMESPACE_FIX` job that calls this callback. Nothing in the main
//! `SYSTEM_*` base is site-specific.
//!
//! Triggered dynamically (not on `on_start`) by adding a system job:
//!
//! ```text
//! job add SYSTEM_NAMESPACE_FIX FloofGens   # one site
//! job add SYSTEM_NAMESPACE_FIX             # every site
//! ```

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};

use shared_types::{CallbackCustomDataReturning, CallbackInfoInput};

use super::Site;

/// The specific namespaces a `General` tag may have been mis-filed into.
/// Each is the suffix half of a `<Site>_<Suffix>` namespace name (see
/// `nsobjplg` in lib.rs). `General` itself is excluded — it is the source.
const SPECIFIC_SUFFIXES: &[&str] = &[
    "Species",
    "Artist",
    "Character",
    "Copyright",
    "Meta",
    "Lore",
    "Contributor",
    "Director",
    "Franchise",
    "Invalid",
];

/// Guards against overlapping sweeps if the job is somehow queued twice.
static RUNNING: AtomicBool = AtomicBool::new(false);

/// FFI entry point registered as the `namespace_fix` callback. The host calls
/// this from the `SYSTEM_NAMESPACE_FIX` job with `data_name: ["site"]` and a
/// `String` value (empty = every site). Returns `{ "moved": <u64> }`.
///
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer that
/// outlives the call (see `shared_types::plugin_ffi::decode`); `req..req +
/// req_len` must be valid for the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn namespace_fix(req: *const u8, req_len: usize) -> shared_types::CVec<u8> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(callback) = (unsafe {
            shared_types::plugin_ffi::decode::<CallbackInfoInput>(req, req_len)
        }) else {
            return empty_result();
        };
        namespace_fix_impl(&callback)
    }));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&empty_result()),
    }
}

fn empty_result() -> HashMap<String, CallbackCustomDataReturning> {
    let mut map = HashMap::new();
    map.insert(
        "moved".to_string(),
        CallbackCustomDataReturning::U64(0),
    );
    map
}

fn namespace_fix_impl(
    callback: &CallbackInfoInput,
) -> HashMap<String, CallbackCustomDataReturning> {
    let site = input_string(callback, "site");

    // Serialize overlapping sweeps: the move touches shared tag rows, so two
    // at once would only contend.
    if RUNNING.swap(true, Ordering::SeqCst) {
        return empty_result();
    }
    let moved = run(&site);
    RUNNING.store(false, Ordering::SeqCst);

    let mut map = HashMap::new();
    map.insert(
        "moved".to_string(),
        CallbackCustomDataReturning::U64(moved as u64),
    );
    map
}

/// Runs the sweep for one site (empty = every site). Returns the number of
/// relationships re-homed.
fn run(site: &str) -> usize {
    let sites: Vec<Site> = if site.is_empty() {
        vec![
            Site::E6,
            Site::E926,
            Site::E6AI,
            Site::Blep,
            Site::FloofGens,
        ]
    } else {
        match Site::from_job_site(site) {
            Site::E6 => vec![Site::E6],
            Site::E926 => vec![Site::E926],
            Site::E6AI => vec![Site::E6AI],
            Site::Blep => vec![Site::Blep],
            Site::FloofGens => vec![Site::FloofGens],
        }
    };

    let mut total = 0;
    for site in sites {
        match run_site(&site) {
            Ok(moved) => total += moved,
            Err(error) => {
                let _ = client::log_silent(format!("e6 namespace fix {site}: failed: {error}"));
            }
        }
    }
    total
}

fn run_site(site: &Site) -> Result<usize, Box<dyn std::error::Error>> {
    let general_name = format!("{site}_General");
    let Some(general_id) = client::namespace_get(general_name.clone())? else {
        return Ok(0);
    };

    // Names currently in General, keyed by name -> tag id. A specific-namespace
    // tag whose name is here is the mis-filed duplicate to move.
    let general_ids = client::get_tag_ids_namespace_id(general_id)?;
    if general_ids.is_empty() {
        return Ok(0);
    }
    let general_by_name: HashMap<String, u64> = client::get_tag_id_bulk(general_ids)?
        .into_iter()
        .map(|(id, tag)| (tag.name, id))
        .collect();

    let mut moved_total: usize = 0;
    for suffix in SPECIFIC_SUFFIXES {
        let specific_name = format!("{site}_{suffix}");
        let Some(specific_id) = client::namespace_get(specific_name.clone())? else {
            continue;
        };
        let specific_ids = client::get_tag_ids_namespace_id(specific_id)?;
        if specific_ids.is_empty() {
            continue;
        }

        let mut moved_here: usize = 0;
        for (specific_tag_id, tag) in client::get_tag_id_bulk(specific_ids)? {
            // The General tag with the same name is the source of the move.
            let Some(&general_tag_id) = general_by_name.get(&tag.name) else {
                continue;
            };
            let moved = client::tag_move_id_to_id(general_tag_id, specific_tag_id).unwrap_or(0);
            if moved > 0 {
                moved_here += moved;
                let _ = client::log_silent(format!(
                    "e6 namespace fix {site}: moved {moved} file(s) of {:?} \
                     from {general_name} to {specific_name}",
                    tag.name
                ));
            }
        }
        moved_total += moved_here;
    }

    if moved_total > 0 {
        let _ = client::log_silent(format!(
            "e6 namespace fix {site}: done, {moved_total} relationship(s) re-homed out of {general_name}."
        ));
    }
    Ok(moved_total)
}

fn input_string(callback: &CallbackInfoInput, name: &str) -> String {
    callback
        .data_name
        .iter()
        .position(|key| key == name)
        .and_then(|index| callback.data.get(index))
        .and_then(|value| match value {
            CallbackCustomDataReturning::String(text) => Some(text.clone()),
            _ => None,
        })
        .unwrap_or_default()
}