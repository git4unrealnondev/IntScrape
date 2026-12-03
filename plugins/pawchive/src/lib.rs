use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::Duration,
};

use chrono::{DateTime, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};
use shared_types::{
    DEFAULT_PRIORITY, DownloadModifiers, FileObject, FileSource, FileTagAction,
    GenericNamespaceObj, HashesSupported, ModifierTarget, PluginJob, PluginProperties, PluginTag,
    RelationContext, ScraperDataReturn, ScraperParam, ScraperReturn, Tag, TargetModifier,
};

// root of site incase it changes
const SITE_ROOT: &str = "pawchive.pw";

// Total services suppored by site. Used by url parser
const SERVICES: [&str; 2] = ["patreon", "pivix"];

// How many max posts we can get from a creator currently 65500
const URL_GEN_MAX: u8 = u8::MAX;

#[unsafe(no_mangle)]
fn get_plugin_info() -> shared_types::CVec<u8> {
    // The host consumes this via `plugin_ffi::take` (see `src/plugins.rs`):
    // a bitcode encoding of `Vec<Plugin>` in an owned byte buffer.
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(get_plugin_info_impl));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&Vec::<shared_types::Plugin>::new()),
    }
}

fn get_plugin_info_impl() -> Vec<shared_types::Plugin> {
    vec![shared_types::Plugin {
        name: "Pawchive".into(),
        properties: vec![
            PluginProperties::ThreadNum(1),
            PluginProperties::JobNum(1),
            PluginProperties::Ratelimit(1, std::time::Duration::from_secs(2)),
            PluginProperties::Sites(vec!["pawchive".into(), "pawchive.pw".into()]),
            PluginProperties::Modifier(TargetModifier {
                target: ModifierTarget::Text,
                modifier: DownloadModifiers::Header(("Accept".into(), "application/json".into())),
            }),
            PluginProperties::Modifier(TargetModifier {
                target: ModifierTarget::Media,
                modifier: DownloadModifiers::Header((
                    "Referer".into(),
                    format!("https://{SITE_ROOT}/"),
                )),
            }),
            PluginProperties::Modifier(TargetModifier {
                target: ModifierTarget::Media,
                modifier: DownloadModifiers::Timeout(Some(Duration::from_mins(60))),
            }), /* PluginProperties::Modifier(TargetModifier {
                target: ModifierTarget::Media,
                modifier: DownloadModifiers::Header((
                    "Accept".into(),
                    "image/avif,image/webp,image/png,image/svg+xml,image/*;q=0.8,*/*;q=0.5".into(),
                )),
            }),*/
        ],
        ..Default::default()
    }]
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer
/// that outlives the call (see `shared_types::plugin_ffi::decode`);
/// `req..req + req_len` must be valid for the call. The wrapper
/// null-checks, decodes inside `catch_unwind`, and returns an empty
/// result on failure instead of panicking.
pub unsafe extern "C" fn url_dump(req: *const u8, req_len: usize) -> shared_types::CVec<u8> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(data) = (unsafe {
            shared_types::plugin_ffi::decode::<shared_types::ScraperDataReturn>(req, req_len)
        }) else {
            return Vec::new();
        };
        url_dump_impl(&data)
    }));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&Vec::<shared_types::ScraperDataReturn>::new()),
    }
}

#[unsafe(no_mangle)]
pub fn url_dump_impl(
    scraperdata: &shared_types::ScraperDataReturn,
) -> Vec<shared_types::ScraperDataReturn> {
    let mut out = Vec::new();

    let urls: Vec<String> = scraperdata
        .job
        .param
        .iter()
        .filter_map(|f| {
            if let ScraperParam::Url(url) = f {
                Some(url.url.clone())
            } else {
                None
            }
        })
        .collect();

    if urls.is_empty() {
        let normal_queries: Vec<String> = scraperdata
            .job
            .param
            .iter()
            .filter_map(|p| match p {
                ScraperParam::Normal(q) if !q.trim().is_empty() => Some(q.trim().to_string()),
                _ => None,
            })
            .collect();
    for q in normal_queries {
            if let Ok(uid) = q.parse::<u64>() {
                let mut ud = scraperdata.job.user_data.clone();
                ud.insert("pawchive_profile_user_id".into(), uid.to_string());
                ud.insert("pawchive_profile_service".into(), "patreon".into());
                out.push(ScraperDataReturn {
                    job: PluginJob {
                        site: scraperdata.job.site.clone(),
                        priority: scraperdata.job.priority,
                        param: vec![ScraperParam::Url(shared_types::Url {
                            url: format!("https://{SITE_ROOT}/patreon/user/{uid}"),
                            ..Default::default()
                        })],
                        user_data: ud,
                        ..Default::default()
                    },
                    ..Default::default()
                });
            }
            let encoded_q: String = url::form_urlencoded::byte_serialize(q.as_bytes()).collect();
            for o in (0..URL_GEN_MAX).step_by(50) {
                let search_url = format!("https://{SITE_ROOT}/api/v1/posts?query={encoded_q}&o={o}");
                let mut ud = scraperdata.job.user_data.clone();
                ud.insert("pawchive_search_query".into(), q.clone());
                out.push(ScraperDataReturn {
                    job: PluginJob {
                        site: scraperdata.job.site.clone(),
                        priority: scraperdata.job.priority,
                        param: vec![ScraperParam::Url(shared_types::Url {
                            url: search_url,
                            ..Default::default()
                        })],
                        user_data: ud,
                        ..Default::default()
                    },
                    ..Default::default()
                });
            }
        }
    }

    for url in urls.iter() {
        let properties = filter_url(url);
        let mut base_user_data = scraperdata.job.user_data.clone();
        let profile_user = scraperdata
            .job
            .user_data
            .get("pawchive_profile_user_id")
            .cloned()
            .or_else(|| {
                properties.iter().find_map(|p| {
                    if let UrlProperties::UserId(u) = p {
                        Some(u.clone())
                    } else {
                        None
                    }
                })
            })
            .or_else(|| {
                url.split("/user/")
                    .nth(1)
                    .and_then(|rest| rest.split(['/', '?']).next())
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string())
            });
        let profile_svc = scraperdata
            .job
            .user_data
            .get("pawchive_profile_service")
            .cloned()
            .or_else(|| {
                properties.iter().find_map(|p| {
                    if let UrlProperties::Service(s) = p {
                        Some(s.clone())
                    } else {
                        None
                    }
                })
            })
            .or_else(|| {
                url.split('/')
                    .find(|seg| {
                        !seg.is_empty()
                            && *seg != "api"
                            && *seg != "v1"
                            && *seg != "posts"
                            && *seg != "post"
                            && *seg != "user"
                            && !seg.contains('?')
                    })
                    .map(|s| s.to_string())
            });
        if let (Some(p_uid), Some(p_svc)) = (profile_user.clone(), profile_svc.clone()) {
            base_user_data
                .entry("pawchive_profile_user_id".into())
                .or_insert_with(|| p_uid.clone());
            base_user_data
                .entry("pawchive_profile_service".into())
                .or_insert_with(|| p_svc.clone());
            // A profile counts as already fetched once its deterministic
            // avatar-URL tag exists: the profile parser creates
            // `Pawchive_User_Avatar_Url` = https://<root>/icons/<svc>/<uid>
            // unconditionally. The previous check looked for a
            // `Pawchive_User_Name` tag *named* p_uid, but that tag is named the
            // user's display name, not the id, so it never matched and the
            // `/profile` job was re-enqueued for every post of the same artist.
            let avatar_url = format!("https://{SITE_ROOT}/icons/{p_svc}/{p_uid}");
            let has_name_in_db = client::tags_by_exact_name(avatar_url)
                .ok()
                .is_some_and(|tags| {
                    tags.iter()
                        .any(|(_, ns, _)| ns == "Pawchive_User_Avatar_Url")
                });
            // Already fetched on a previous pass (the profile job sets this flag), or a
            // profile job for this artist is still queued: don't enqueue another one.
            let already_fetched = scraperdata
                .job
                .user_data
                .get("pawchive_profile_fetched")
                .is_some_and(|v| v == "1");
            if !has_name_in_db && !already_fetched {
                base_user_data.remove("pawchive_profile_fetched");
                let mut p_data = base_user_data.clone();
                p_data.insert("pawchive_profile_fetched".into(), "1".into());
                out.push(ScraperDataReturn {
                    job: PluginJob {
                        priority: shared_types::DEFAULT_PRIORITY + 1,
                        site: scraperdata.job.site.clone(),
                        param: vec![ScraperParam::Url(shared_types::Url {
                            url: format!(
                                "https://{SITE_ROOT}/api/v1/{p_svc}/user/{p_uid}/profile"
                            ),
                            ..Default::default()
                        })],
                        user_data: p_data,
                        ..Default::default()
                    },
                    ..Default::default()
                });
            }
        }
        if !url.contains("/api/v1/")
            && let Some(profile_user) = scraperdata.job.user_data.get("pawchive_profile_user_id")
            && let Some(profile_svc) = scraperdata.job.user_data.get("pawchive_profile_service")
        {
            if !base_user_data.contains_key("pawchive_profile_user_id") {
                base_user_data.insert("pawchive_profile_user_id".into(), profile_user.clone());
            }
            if !base_user_data.contains_key("pawchive_profile_service") {
                base_user_data.insert("pawchive_profile_service".into(), profile_svc.clone());
            }
            // Only the first page is enqueued here; `parser_call` chains the
            // next page (o += 50) only when this page actually had posts, so a
            // small creator costs 1 request instead of 6. Skip entirely if the
            // user's profile is already in the DB (avatar tag) -- otherwise a
            // single artist with many posts re-fetches the listing per post.
            let avatar_url = format!("https://{SITE_ROOT}/icons/{profile_svc}/{profile_user}");
            let listing_done = client::tags_by_exact_name(avatar_url)
                .ok()
                .is_some_and(|tags| {
                    tags.iter()
                        .any(|(_, ns, _)| ns == "Pawchive_User_Avatar_Url")
                });
            if !listing_done {
                let user_api_url = format!(
                    "https://{SITE_ROOT}/api/v1/{}/user/{}?o=0",
                    profile_svc, profile_user
                );
                out.push(ScraperDataReturn {
                    job: PluginJob {
                        site: scraperdata.job.site.clone(),
                        priority: scraperdata.job.priority,
                        param: vec![ScraperParam::Url(shared_types::Url {
                            url: user_api_url,
                            ..Default::default()
                        })],
                        user_data: base_user_data.clone(),
                        ..Default::default()
                    },
                    ..Default::default()
                });
            }
        } else if !url.contains("/api/v1/")
            && shared_types::helpers::is_recursion(&scraperdata.job.user_data)
            && let Some(UrlProperties::Service(service)) =
                properties.iter().find(|p| matches!(p, UrlProperties::Service(_)))
            && let Some(UrlProperties::UserId(user_id)) =
                properties.iter().find(|p| matches!(p, UrlProperties::UserId(_)))
        {
            if !base_user_data.contains_key("pawchive_profile_user_id") {
                base_user_data.insert("pawchive_profile_user_id".into(), user_id.clone());
            }
            if !base_user_data.contains_key("pawchive_profile_service") {
                base_user_data.insert("pawchive_profile_service".into(), service.clone());
            }
            let profile_url = format!("https://{SITE_ROOT}/{service}/user/{user_id}");
            out.push(ScraperDataReturn {
                job: PluginJob {
                    site: scraperdata.job.site.clone(),
                    priority: shared_types::DEFAULT_PRIORITY - 4,
                    param: vec![shared_types::ScraperParam::Url(shared_types::Url {
                        url: profile_url,
                        ..Default::default()
                    })],
                    user_data: BTreeMap::from([
                        ("pawchive_profile_user_id".into(), user_id.to_string()),
                        ("pawchive_profile_service".into(), service.to_string()),
                    ]),
                    ..Default::default()
                },
                ..Default::default()
            });
            for o in (0..URL_GEN_MAX).step_by(50) {
                let user_api_url =
                    format!("https://{SITE_ROOT}/api/v1/{}/user/{}?o={}", service, user_id, o);
                out.push(ScraperDataReturn {
                    job: PluginJob {
                        site: scraperdata.job.site.clone(),
                        priority: scraperdata.job.priority,
                        param: vec![ScraperParam::Url(shared_types::Url {
                            url: user_api_url,
                            ..Default::default()
                        })],
                        user_data: base_user_data.clone(),
                        ..Default::default()
                    },
                    ..Default::default()
                });
            }
        }
        let requests = if url.contains("/api/v1/") {
            vec![url.clone()]
        } else {
            generate_api_request(&properties)
        };
        for url in requests {
            let existing_limit_to = scraperdata
                .job
                .user_data
                .get("comments_limit_to")
                .cloned();
            let existing_comments_count = scraperdata
                .job
                .user_data
                .get("comments_count")
                .cloned();
            if let Some(post_id) = comments_post_id(&properties).or_else(|| {
                url.strip_suffix("/comments")
                    .and_then(|base| base.rsplit("/post/").next())
                    .map(str::to_owned)
            }) {
                let limit_to = existing_limit_to
                    .clone()
                    .unwrap_or_else(|| format!("{post_id}_comments"));
                let post_edited_tag = Tag {
                    name: limit_to.clone(),
                    namespace: pawchive_namespace(
                        "Pawchive_Post_Edited",
                        "When a post was edited in Pawchive",
                    ),
                };
                let post_exists = client::get_tag_file(post_edited_tag)
                    .ok()
                    .flatten()
                    .is_some();
                let comment_scope_prefix = format!("{limit_to}_");
                let has_existing_comment_scopes = client::namespace_get(
                    "Pawchive_Post_Comment_Scope".into(),
                )
                .ok()
                .flatten()
                .and_then(|ns_id| {
                    client::get_tag_ids_namespace_id_limited(ns_id, Some(2000))
                        .ok()
                        .map(|ids| ids.into_iter().collect::<std::collections::HashSet<u64>>())
                })
                .is_some_and(|tag_ids| {
                    client::get_tag_id_bulk(tag_ids).ok().is_some_and(|tags| {
                        tags.values()
                            .any(|t| t.name.starts_with(&comment_scope_prefix))
                    })
                });
                let count_matches = if post_exists && existing_comments_count.is_some() {
                    client::tags_by_exact_name(limit_to.clone())
                        .ok()
                        .is_some_and(|tags| {
                            tags.iter().any(|(_, ns, _)| {
                                ns == "Pawchive_Post_Comment_Count"
                            })
                        })
                } else {
                    false
                };
                if post_exists
                    && has_existing_comment_scopes
                    && existing_comments_count.is_some()
                    && count_matches
                {
                    continue;
                }
                let mut user_data = BTreeMap::new();
                user_data.insert("comments_post_id".into(), post_id.clone());
                user_data.insert("comments_limit_to".into(), limit_to);
                if let Some(count) = existing_comments_count {
                    user_data.insert("comments_count".into(), count);
                }
                let comments_page_url = {
                    let svc = properties
                        .iter()
                        .find_map(|p| {
                            if let UrlProperties::Service(s) = p {
                                Some(s.clone())
                            } else {
                                None
                            }
                        })
                        .or_else(|| base_user_data.get("pawchive_profile_service").cloned())
                        .unwrap_or_else(|| {
                            url.split('/')
                                .find(|seg| !seg.is_empty() && *seg != "api" && *seg != "v1" && *seg != "post")
                                .unwrap_or("patreon")
                                .to_string()
                        });
                    let uid = properties
                        .iter()
                        .find_map(|p| {
                            if let UrlProperties::UserId(u) = p {
                                Some(u.clone())
                            } else {
                                None
                            }
                        })
                        .or_else(|| base_user_data.get("pawchive_profile_user_id").cloned())
                        .unwrap_or_default();
                    if !uid.is_empty() {
                        format!("https://{SITE_ROOT}/{svc}/user/{uid}/post/{post_id}")
                    } else {
                        url.strip_suffix("/comments")
                            .map(|s| s.to_string())
                            .unwrap_or_else(|| url.clone())
                    }
                };
                out.push(ScraperDataReturn {
                    job: shared_types::PluginJob {
                        site: scraperdata.job.site.clone(),
                        priority: shared_types::DEFAULT_PRIORITY - 2,
                        param: vec![shared_types::ScraperParam::Url(shared_types::Url {
                            url: comments_page_url,
                            ..Default::default()
                        })],
                        user_data,
                        ..Default::default()
                    },
                    ..Default::default()
                });
            } else {
                out.push(ScraperDataReturn {
                    job: shared_types::PluginJob {
                        site: scraperdata.job.site.clone(),
                        priority: scraperdata.job.priority,
                        param: vec![shared_types::ScraperParam::Url(shared_types::Url {
                            url: url.clone(),
                            ..Default::default()
                        })],
                        user_data: base_user_data.clone(),
                        ..Default::default()
                    },
                    ..Default::default()
                });
            }
        }
    }

    out
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer
/// that outlives the call (see `shared_types::plugin_ffi::decode`);
/// `req..req + req_len` must be valid for the call. The wrapper
/// null-checks, decodes inside `catch_unwind`, and returns an empty
/// result on failure instead of panicking.
pub unsafe extern "C" fn parser_call(req: *const u8, req_len: usize) -> shared_types::CVec<u8> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let Some(input) = (unsafe {
            shared_types::plugin_ffi::decode::<shared_types::ParserCallInput>(req, req_len)
        }) else {
            return vec![shared_types::ScraperReturn::Stop(
                "undecodable parser_call request".to_string(),
            )];
        };
        parser_call_impl(&input.text, &input.source_url, &input.data)
    }));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&vec![shared_types::ScraperReturn::Stop(
            "plugin panicked".to_string(),
        )]),
    }
}

#[unsafe(no_mangle)]
pub fn parser_call_impl(
    text_input: &str,
    _source_url: &str,
    scraperdata: &shared_types::ScraperDataReturn,
) -> Vec<shared_types::ScraperReturn> {
    let mut files = HashSet::new();
    let mut tags = HashSet::new();
    let mut jobs = HashSet::new();

    let recursion = shared_types::helpers::is_recursion(&scraperdata.job.user_data);

    let html_lower = text_input.to_ascii_lowercase();
    let meta_content = |name: &str| -> Option<String> {
        let needle = format!("<meta name=\"{}\" content=\"", name);
        html_lower.find(&needle).and_then(|pos| {
            let start = pos + needle.len();
            text_input[start..]
                .find('"')
                .map(|end| text_input[start..start + end].to_string())
        })
    };
    let profile_user = scraperdata
        .job
        .user_data
        .get("pawchive_profile_user_id")
        .cloned()
        .or_else(|| meta_content("id"));
    let profile_service = scraperdata
        .job
        .user_data
        .get("pawchive_profile_service")
        .cloned()
        .or_else(|| meta_content("service"))
        .unwrap_or_else(|| "patreon".to_string());

    if let Some(profile_user) = profile_user {
        let service = profile_service;
        let user_tag = Tag {
            name: profile_user.clone(),
            namespace: pawchive_namespace("Pawchive_User_Id", "The Id of a user from pawchive"),
        };
        let has_name_in_db = client::tags_by_exact_name(profile_user.clone())
            .ok()
            .is_some_and(|tags| tags.iter().any(|(_, ns, _)| ns == "Pawchive_User_Name"));
        let is_post_list_json = text_input.trim_start().starts_with('[');
        let parsed_profile_json = serde_json::from_str::<ProfileItem>(text_input).ok();
        let is_profile_json =
            parsed_profile_json.is_some() || text_input.contains("\"public_id\"");
        if is_profile_json || !is_post_list_json {
            if !is_profile_json && has_name_in_db {
                return vec![ScraperReturn::Nothing];
            }
            let mut profile_tags = vec![
                PluginTag {
                    tag: Tag {
                        name: format!("https://{SITE_ROOT}/{}/user/{}", service, profile_user),
                        namespace: pawchive_namespace(
                            "Pawchive_User_Profile_Url",
                            "Pawchive profile URL for the artist",
                        ),
                    },
                    relates_to: Some(RelationContext {
                        tag: user_tag.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                PluginTag {
                    tag: Tag {
                        name: format!("https://{SITE_ROOT}/icons/{}/{}", service, profile_user),
                        namespace: pawchive_namespace(
                            "Pawchive_User_Avatar_Url",
                            "Pawchive avatar image URL for the artist",
                        ),
                    },
                    relates_to: Some(RelationContext {
                        tag: user_tag.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ];
            if let Some(profile_json) = parsed_profile_json {
                let display_name = if !profile_json.name.trim().is_empty() {
                    profile_json.name.clone()
                } else {
                    profile_json.public_id.clone()
                };
                if !display_name.is_empty() {
                    profile_tags.push(PluginTag {
                        tag: Tag {
                            name: display_name,
                            namespace: pawchive_namespace(
                                "Pawchive_User_Name",
                                "The display name of the Pawchive artist",
                            ),
                        },
                        relates_to: Some(RelationContext {
                            tag: user_tag.clone(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    });
                }
            }
            if let Some(pos) = html_lower.find("<meta name=\"artist_name\" content=\"") {
                let start = pos + "<meta name=\"artist_name\" content=\"".len();
                if let Some(end) = text_input[start..].find('"') {
                    let name = &text_input[start..start + end];
                    if !name.is_empty() {
                        profile_tags.push(PluginTag {
                            tag: Tag {
                                name: name.to_string(),
                                namespace: pawchive_namespace(
                                    "Pawchive_User_Name",
                                    "The display name of the Pawchive artist",
                                ),
                            },
                            relates_to: Some(RelationContext {
                                tag: user_tag.clone(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        });
                    }
                }
            }
            let avatar_url = format!("https://{SITE_ROOT}/icons/{}/{}", service, profile_user);
            let mut files = HashSet::new();
            files.insert(FileObject {
                source: Some(FileSource::Url(avatar_url.clone())),
                hash: vec![],
                tag_list: vec![FileTagAction {
                    operation: shared_types::TagOperation::Add,
                    tags: vec![PluginTag {
                        tag: user_tag.clone(),
                        ..Default::default()
                    }],
                }],
                skip_if: vec![],
            });
            return vec![ScraperReturn::Data(shared_types::ScraperObject {
                files,
                tags: profile_tags.into_iter().collect(),
                ..Default::default()
            })];
        }
    }

    if let Some(post_id) = scraperdata.job.user_data.get("comments_post_id") {
        let Some(limit_to) = scraperdata.job.user_data.get("comments_limit_to") else {
            return vec![ScraperReturn::Nothing];
        };

        let post_id_tag = Tag {
            name: post_id.clone(),
            namespace: pawchive_namespace("Pawchive_Post_Id", "A posts unique ID"),
        };
        let post_edited_tag = Tag {
            name: limit_to.clone(),
            namespace: pawchive_namespace(
                "Pawchive_Post_Edited",
                "When a post was edited in Pawchive",
            ),
        };

        let comments: Vec<CommentItem> = if let Ok(comments) =
            serde_json::from_str::<Vec<CommentItem>>(text_input)
        {
            comments
        } else if let Ok(comment) = serde_json::from_str::<CommentItem>(text_input) {
            vec![comment]
        } else {
            return vec![ScraperReturn::Nothing];
        };

        // Check if any comment is new or has changed (edited timestamp/content)
        let mut has_changes = false;
        for comment in &comments {
            let comment_ts = comment
                .edited
                .or(comment.published)
                .or(comment.added)
                .map(|f| f.to_string())
                .unwrap_or_else(|| "NO_TS".to_string());
            let scope_name = format!("{}_{}_{}", limit_to, comment.id, comment_ts);
            let scope_tag = Tag {
                name: scope_name,
                namespace: pawchive_namespace(
                    "Pawchive_Post_Comment_Scope",
                    "Unique comment revision scope",
                ),
            };
            match client::get_tag_file(scope_tag) {
                Ok(Some(_)) => {}
                _ => {
                    has_changes = true;
                    break;
                }
            }
        }

        if !has_changes {
            return vec![ScraperReturn::Nothing];
        }

        let tags: Vec<PluginTag> = comments
            .into_iter()
            .flat_map(|comment| {
                let comment_ts = comment
                    .edited
                    .or(comment.published)
                    .or(comment.added)
                    .map(|f| f.to_string())
                    .unwrap_or_else(|| "NO_TS".to_string());
                let comment_scope = Tag {
                    name: format!("{}_{}_{}", limit_to, comment.id, comment_ts),
                    namespace: pawchive_namespace(
                        "Pawchive_Post_Comment_Scope",
                        "Unique comment revision scope",
                    ),
                };
                let scope_relation = RelationContext {
                    tag: post_id_tag.clone(),
                    limit_to: Some(post_edited_tag.clone()),
                    ..Default::default()
                };
                let comment_relation = RelationContext {
                    tag: comment_scope.clone(),
                    limit_to: Some(post_edited_tag.clone()),
                    ..Default::default()
                };

                let mut comment_tags = vec![PluginTag {
                    tag: comment_scope.clone(),
                    relates_to: Some(scope_relation),
                    ..Default::default()
                }];

                // 1. Raw comment body
                if !comment.content.is_empty() {
                    comment_tags.push(PluginTag {
                        tag: Tag {
                            name: comment.content.clone(),
                            namespace: pawchive_namespace(
                                "Pawchive_Post_Comment",
                                "A comment on a Pawchive post",
                            ),
                        },
                        relates_to: Some(comment_relation.clone()),
                        ..Default::default()
                    });

                    // 2. Normalized comment body (plain text for URL extraction)
                    if let Ok(normalized_content) =
                        html2text::from_read(std::io::Cursor::new(&comment.content), 80)
                        && !normalized_content.trim().is_empty()
                    {
                        comment_tags.push(PluginTag {
                            tag: Tag {
                                name: normalized_content,
                                namespace: pawchive_namespace(
                                    "Pawchive_Post_Comment_Normalized",
                                    "Plain-text normalized comment body",
                                ),
                            },
                            relates_to: Some(comment_relation.clone()),
                            ..Default::default()
                        });
                    }
                }

                // 3. Comment ID
                if !comment.id.is_empty() {
                    comment_tags.push(PluginTag {
                        tag: Tag {
                            name: comment.id.clone(),
                            namespace: pawchive_namespace(
                                "Pawchive_Post_Comment_Id",
                                "A comment's unique ID",
                            ),
                        },
                        relates_to: Some(comment_relation.clone()),
                        ..Default::default()
                    });
                }

                // 4. Commenter user ID
                if !comment.commenter.is_empty() {
                    comment_tags.push(PluginTag {
                        tag: Tag {
                            name: comment.commenter.clone(),
                            namespace: pawchive_namespace(
                                "Pawchive_Post_Comment_User",
                                "The user ID who made a comment",
                            ),
                        },
                        relates_to: Some(comment_relation.clone()),
                        ..Default::default()
                    });
                }

                // 5. Commenter display name
                if !comment.commenter_name.is_empty() {
                    comment_tags.push(PluginTag {
                        tag: Tag {
                            name: comment.commenter_name.clone(),
                            namespace: pawchive_namespace(
                                "Pawchive_Post_Comment_User_Name",
                                "The display name of a comment author",
                            ),
                        },
                        relates_to: Some(comment_relation.clone()),
                        ..Default::default()
                    });
                }

                // 6. Comment timestamps (published, added, edited)
                for (ts_val, ns_name, ns_desc) in [
                    (
                        comment.published,
                        "Pawchive_Post_Comment_Published",
                        "When the comment was published",
                    ),
                    (
                        comment.added,
                        "Pawchive_Post_Comment_Added",
                        "When the comment was added",
                    ),
                    (
                        comment.edited,
                        "Pawchive_Post_Comment_Edited",
                        "When the comment was last edited",
                    ),
                ] {
                    if let Some(ts) = ts_val {
                        comment_tags.push(PluginTag {
                            tag: Tag {
                                name: ts.to_string(),
                                namespace: pawchive_namespace(ns_name, ns_desc),
                            },
                            relates_to: Some(comment_relation.clone()),
                            ..Default::default()
                        });
                    }
                }

                // 7. Parent comment ID if present
                if let Some(parent_id) = comment.parent_id.as_ref().filter(|s| !s.is_empty()) {
                    comment_tags.push(PluginTag {
                        tag: Tag {
                            name: parent_id.clone(),
                            namespace: pawchive_namespace(
                                "Pawchive_Post_Comment_Parent_Id",
                                "Parent comment ID if this is a reply",
                            ),
                        },
                        relates_to: Some(comment_relation.clone()),
                        ..Default::default()
                    });
                }

                // 8. Attachments on the comment
                for attachment in comment.attachments.iter().flatten() {
                    if let Some(ref attachment_path) = attachment.path {
                        let file_url =
                            format!("https://file.{SITE_ROOT}/data{}", attachment_path);
                        comment_tags.push(PluginTag {
                            tag: Tag {
                                name: file_url,
                                namespace: pawchive_namespace(
                                    "source_url",
                                    "A source URL attached to the comment",
                                ),
                            },
                            relates_to: Some(comment_relation.clone()),
                            ..Default::default()
                        });
                    }
                }

                comment_tags
            })
            .collect();
        return vec![ScraperReturn::Data(shared_types::ScraperObject {
            tags: tags.into_iter().collect(),
            ..Default::default()
        })];
    }

    // Handles individual and groups of posts the same
    let mut posts = Vec::new();
    if let Ok(post_list) = serde_json::from_str::<Vec<PostItem>>(text_input) {
        posts.extend(post_list);
    }
    if let Ok(post) = serde_json::from_str::<PostItem>(text_input) {
        posts.push(post);
    }

    let had_posts = !posts.is_empty();
    for post in posts {
        if let Some(search_q) = scraperdata.job.user_data.get("pawchive_search_query")
            && !search_q.is_empty()
        {
            let user_tag = Tag {
                name: post.user.clone(),
                namespace: pawchive_namespace("Pawchive_User_Id", "The Id of a user from pawchive"),
            };
            tags.insert(PluginTag {
                tag: Tag {
                    name: search_q.clone(),
                    namespace: pawchive_namespace(
                        "Pawchive_Search_Query",
                        "Search query that matched this artist",
                    ),
                },
                relates_to: Some(RelationContext {
                    tag: user_tag.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            });
            let profile_url = format!("https://{SITE_ROOT}/{}/user/{}", post.service, post.user);
            let avatar_url = format!("https://{SITE_ROOT}/icons/{}/{}", post.service, post.user);
            for (ns_name, ns_desc, val) in [
                (
                    "Pawchive_User_Profile_Url",
                    "Pawchive profile URL for the artist",
                    profile_url.clone(),
                ),
                (
                    "Pawchive_User_Avatar_Url",
                    "Pawchive avatar image URL for the artist",
                    avatar_url,
                ),
            ] {
                tags.insert(PluginTag {
                    tag: Tag {
                        name: val,
                        namespace: pawchive_namespace(ns_name, ns_desc),
                    },
                    relates_to: Some(RelationContext {
                        tag: user_tag.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                });
            }
            let mut profile_data = BTreeMap::new();
            profile_data.insert("pawchive_profile_user_id".into(), post.user.clone());
            profile_data.insert("pawchive_profile_service".into(), post.service.clone());
            jobs.insert(ScraperDataReturn {
                job: PluginJob {
                    priority: DEFAULT_PRIORITY - 3,
                    site: scraperdata.job.site.clone(),
                    param: vec![ScraperParam::Url(shared_types::Url {
                        url: profile_url,
                        ..Default::default()
                    })],
                    user_data: profile_data,
                    ..Default::default()
                },
                ..Default::default()
            });
            continue;
        }

        let correct_timestamp = if let Some(edited_timestamp) = post.edited {
            edited_timestamp
        } else {
            if let Some(published_timestamp) = post.published {
                published_timestamp
            } else {
                if let Some(added_timestamp) = post.added {
                    added_timestamp
                } else {
                    continue;
                }
            }
        };
        let post_edited = Tag {
            name: format!("{}_{}", post.id, correct_timestamp),
            namespace: GenericNamespaceObj {
                name: "Pawchive_Post_Edited".into(),
                description: Some("When a post was editied in Pawchive".into()),
            },
        };
        let post_relate = RelationContext {
            limit_to: Some(post_edited.clone()),
            tag: Tag {
                name: post.id.to_string(),
                namespace: GenericNamespaceObj {
                    name: "Pawchive_Post_Id".into(),
                    description: Some("A posts unique ID".into()),
                },
            },
            ..Default::default()
        };

        // Adds profile photo & profile URL tags for the artist
        let profile_url = format!("https://{SITE_ROOT}/{}/user/{}", post.service, post.user);
        let avatar_url = format!("https://{SITE_ROOT}/icons/{}/{}", post.service, post.user);
        for (ns_name, ns_desc, val) in [
            (
                "Pawchive_User_Profile_Url",
                "Pawchive profile URL for the artist",
                profile_url,
            ),
            (
                "Pawchive_User_Avatar_Url",
                "Pawchive avatar image URL for the artist",
                avatar_url,
            ),
        ] {
            tags.insert(PluginTag {
                tag: Tag {
                    name: val,
                    namespace: pawchive_namespace(ns_name, ns_desc),
                },
                relates_to: Some(RelationContext {
                    tag: Tag {
                        name: post.user.clone(),
                        namespace: pawchive_namespace("Pawchive_User_Id", "The Id of a user from pawchive"),
                    },
                    ..Default::default()
                }),
                ..Default::default()
            });
        }

        // Only queue profile fetch if the artist_name does not exist in the db yet
        let has_artist_name = client::tags_by_exact_name(post.user.clone())
            .ok()
            .is_some_and(|tags| tags.iter().any(|(_, ns, _)| ns == "Pawchive_User_Name"));
        if !has_artist_name {
            let mut profile_data = BTreeMap::new();
            profile_data.insert("pawchive_profile_user_id".into(), post.user.clone());
            profile_data.insert("pawchive_profile_service".into(), post.service.clone());
            jobs.insert(ScraperDataReturn {
                job: PluginJob {
                    priority: DEFAULT_PRIORITY - 3,
                    site: scraperdata.job.site.clone(),
                    param: vec![ScraperParam::Url(shared_types::Url {
                        url: format!("https://{SITE_ROOT}/{}/user/{}", post.service, post.user),
                        ..Default::default()
                    })],
                    user_data: profile_data,
                    ..Default::default()
                },
                ..Default::default()
            });
        }



        if recursion && post.comment_count != Some(0) {
            let mut user_data = BTreeMap::new();
            user_data.insert("comments_post_id".into(), post.id.clone());
            user_data.insert(
                "comments_limit_to".into(),
                format!("{}_{}", post.id, correct_timestamp),
            );
            if let Some(count) = post.comment_count {
                user_data.insert("comments_count".into(), count.to_string());
            }
            jobs.insert(ScraperDataReturn {
                job: PluginJob {
                    priority: DEFAULT_PRIORITY - 2,
                    site: scraperdata.job.site.clone(),
                    param: vec![ScraperParam::Url(shared_types::Url {
                        url: format!(
                            "https://{SITE_ROOT}/api/v1/{}/user/{}/post/{}/comments",
                            post.service, post.user, post.id
                        ),
                        ..Default::default()
                    })],
                    user_data,
                    ..Default::default()
                },
                ..Default::default()
            });
        }

        // Adds title into tags
        tags.insert(PluginTag {
            tag: Tag {
                name: post.title.to_string(),
                namespace: GenericNamespaceObj {
                    name: "Pawchive_Post_Title".into(),
                    description: Some("A post's title".into()),
                },
            },
            relates_to: Some(post_relate.clone()),
            ..Default::default()
        });

        // Adds content into tags
        if !post.content.is_empty() {
            tags.insert(PluginTag {
                tag: Tag {
                    name: post.content.to_string(),
                    namespace: GenericNamespaceObj {
                        name: "Pawchive_Post_Content".into(),
                        description: Some("A post's content".into()),
                    },
                },
                relates_to: Some(post_relate.clone()),
                ..Default::default()
            });

            if let Ok(normalized_content) =
                html2text::from_read(std::io::Cursor::new(&post.content), 80)
            {
                tags.insert(PluginTag {
                    tag: Tag {
                        name: normalized_content,
                        namespace: GenericNamespaceObj {
                            name: "Pawchive_Post_Content_Normalized".into(),
                            description: Some("HTML text normalized for URL extraction".into()),
                        },
                    },
                    relates_to: Some(post_relate.clone()),
                    ..Default::default()
                });
            }
        }

        // Relates the post id to the service & user_id
        tags.insert(PluginTag {
            tag: Tag {
                name: post.id.to_string(),
                namespace: GenericNamespaceObj {
                    name: "Pawchive_Post_Id".into(),
                    description: Some("A posts unique ID".into()),
                },
            },
            relates_to: Some(RelationContext {
                tag: Tag {
                    name: post.service,
                    namespace: GenericNamespaceObj {
                        name: "Pawchive_Post_Service".into(),
                        description: Some("The service where a post is from".into()),
                    },
                },
                limit_to: Some(Tag {
                    name: post.user.clone(),
                    namespace: GenericNamespaceObj {
                        name: "Pawchive_User_Id".into(),
                        description: Some("The Id of a user from pawchive".into()),
                    },
                }),
                ..Default::default()
            }),
            ..Default::default()
        });

        // Also directly relate Pawchive_Post_Id -> Pawchive_User_Id (limited to post_edited)
        tags.insert(PluginTag {
            tag: Tag {
                name: post.id.to_string(),
                namespace: pawchive_namespace("Pawchive_Post_Id", "A posts unique ID"),
            },
            relates_to: Some(RelationContext {
                tag: Tag {
                    name: post.user.clone(),
                    namespace: pawchive_namespace("Pawchive_User_Id", "The Id of a user from pawchive"),
                },
                limit_to: Some(post_edited.clone()),
                ..Default::default()
            }),
            ..Default::default()
        });

        // Gets post tags
        if let Some(ref post_tags) = post.tags
            && let Ok(post_tags) = parse_custom_format(post_tags)
        {
            for tag in post_tags {
                tags.insert(PluginTag {
                    tag: Tag {
                        name: tag.to_string(),
                        namespace: GenericNamespaceObj {
                            name: "Pawchive_Post_Tag".into(),
                            description: Some("Tags associated with a post".into()),
                        },
                    },
                    relates_to: Some(post_relate.clone()),
                    ..Default::default()
                });
            }
        }

        // Relates the post id to the comment count if provided by the API
        if let Some(comment_count) = post.comment_count {
            tags.insert(PluginTag {
                tag: Tag {
                    name: comment_count.to_string(),
                    namespace: pawchive_namespace(
                        "Pawchive_Post_Comment_Count",
                        "Number of comments on a Pawchive post",
                    ),
                },
                relates_to: Some(post_relate.clone()),
                ..Default::default()
            });
        }

        /*  // Keep comments scoped to this post revision. A comment tag without
        // the post revision limit would relate identically named comments
        // across different posts or edits.
        if let Some(comments) = post.comments.as_ref().and_then(comment_items) {
            for comment in comments {
                let Some(content) = json_string(comment, &["content", "body", "text"]) else {
                    continue;
                };
                let comment_relate = RelationContext {
                    tag: Tag {
                        name: post.id.to_string(),
                        namespace: GenericNamespaceObj {
                            name: "Pawchive_Post_Id".into(),
                            description: Some("A posts unique ID".into()),
                        },
                    },
                    limit_to: Some(post_edited.clone()),
                    ..Default::default()
                };

                tags.insert(PluginTag {
                    tag: Tag {
                        name: content,
                        namespace: GenericNamespaceObj {
                            name: "Pawchive_Post_Comment".into(),
                            description: Some("A comment on a Pawchive post".into()),
                        },
                    },
                    relates_to: Some(comment_relate.clone()),
                    ..Default::default()
                });

                for (namespace, keys, description) in [
                    (
                        "Pawchive_Post_Comment_Id",
                        &["id", "comment_id"][..],
                        "A comment's unique ID",
                    ),
                    (
                        "Pawchive_Post_Comment_User",
                        &["user", "username", "author"][..],
                        "The user who made a comment",
                    ),
                ] {
                    if let Some(value) = json_string(comment, keys) {
                        tags.insert(PluginTag {
                            tag: Tag {
                                name: value,
                                namespace: GenericNamespaceObj {
                                    name: namespace.into(),
                                    description: Some(description.into()),
                                },
                            },
                            relates_to: Some(comment_relate.clone()),
                            ..Default::default()
                        });
                    }
                }
            }
        }*/

        let all_post_files: Vec<&FileInfo> = std::iter::once(&post.file)
            .filter(|f| f.path.is_some())
            .chain(post.attachments.iter().filter(|a| a.path.is_some()))
            .collect();

        for (idx, attachment) in all_post_files.into_iter().enumerate() {
            if let Some(ref attachment_path) = attachment.path {
                let file_url = build_pawchive_file_url(
                    attachment.server.as_deref(),
                    attachment_path,
                );
                let mut tags = vec![
                    PluginTag {
                        tag: Tag {
                            name: file_url.clone(),
                            namespace: GenericNamespaceObj {
                                name: "source_url".into(),
                                description: Some("A source for a file".into()),
                            },
                        },
                        relates_to: Some(RelationContext {
                            tag: Tag {
                                name: idx.to_string(),
                                namespace: GenericNamespaceObj {
                                    name: "Pawchive_Attachment_Position".into(),
                                    description: Some("Where in the post was the file at".into()),
                                },
                            },
                            limit_to: Some(post_edited.clone()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    PluginTag {
                        tag: Tag {
                            name: file_url.clone(),
                            namespace: GenericNamespaceObj {
                                name: "source_url".into(),
                                description: Some("A source for a file".into()),
                            },
                        },
                        relates_to: Some(post_relate.clone()),
                        ..Default::default()
                    },
                ];
                if let Some(attachment_name) = attachment.name.clone() {
                    tags.push(PluginTag {
                        tag: Tag {
                            name: attachment_name,
                            namespace: GenericNamespaceObj {
                                name: "source_url".into(),
                                description: Some("A source for a file".into()),
                            },
                        },
                        relates_to: Some(RelationContext {
                            tag: Tag {
                                name: idx.to_string(),
                                namespace: GenericNamespaceObj {
                                    name: "Pawchive_Attachment_Position".into(),
                                    description: Some("Where in the post was the file at".into()),
                                },
                            },
                            limit_to: Some(post_edited.clone()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    });
                }

                // Attaches a sha256 hash to the file
                if let Some(raw_file_name_with_ext) = attachment_path.rsplit('/').next()
                    && let Some(raw_file_name) = raw_file_name_with_ext.rsplit('.').next_back()
                {
                    files.insert(FileObject {
                        source: Some(FileSource::Url(file_url.clone())),
                        hash: vec![HashesSupported::Sha256(raw_file_name.to_uppercase())],
                        tag_list: vec![FileTagAction {
                            operation: shared_types::TagOperation::Add,
                            tags,
                        }],
                        skip_if: vec![],
                    });
                }
            }
        }
    }

    // #2: chain the next listing page only when this page had posts, so an
    // empty page stops the paging (small creators cost 1 request, not 6).
    if had_posts
        && let Some(ScraperParam::Url(u)) =
            scraperdata.job.param.iter().find(|p| matches!(p, ScraperParam::Url(_)))
        && let Some(off) = u
            .url
            .split("o=")
            .nth(1)
            .and_then(|s| s.split('&').next())
            .and_then(|s| s.parse::<u64>().ok())
    {
        let next = off + 50;
        if next < URL_GEN_MAX as u64 {
            let mut ud = scraperdata.job.user_data.clone();
            ud.insert("pawchive_profile_fetched".into(), "1".into());
            let svc = ud
                .get("pawchive_profile_service")
                .cloned()
                .unwrap_or_default();
            let uid = ud
                .get("pawchive_profile_user_id")
                .cloned()
                .unwrap_or_default();
            jobs.insert(ScraperDataReturn {
                job: PluginJob {
                    site: scraperdata.job.site.clone(),
                    priority: scraperdata.job.priority,
                    param: vec![ScraperParam::Url(shared_types::Url {
                        url: format!(
                            "https://{SITE_ROOT}/api/v1/{svc}/user/{uid}?o={next}"
                        ),
                        ..Default::default()
                    })],
                    user_data: ud,
                    ..Default::default()
                },
                ..Default::default()
            });
        }
    }

    shared_types::helpers::finalize(files, tags, jobs)
}

/// Generates a set of urls based on url_properties
fn generate_api_request(url_properties: &[UrlProperties]) -> Vec<String> {
    let mut service = None;
    let mut user_id = None;
    let mut post_id = None;
    let mut comments = false;

    // Extract what we need from the properties list
    for prop in url_properties {
        match prop {
            UrlProperties::Service(s) => service = Some(s),
            UrlProperties::UserId(id) => user_id = Some(id),
            UrlProperties::PostId(id) => post_id = Some(id),
            UrlProperties::Comments => comments = true,
        }
    }

    if comments {
        return match (service, user_id, post_id) {
            (Some(s), Some(u), Some(p)) => vec![format!(
                "https://{SITE_ROOT}/api/v1/{s}/user/{u}/post/{p}/comments"
            )],
            _ => vec![],
        };
    }

    match (service, user_id, post_id) {
        // Gets all posts by user
        (Some(s), Some(u), None) => (0..URL_GEN_MAX)
            .step_by(50)
            .map(|o| format!("https://{SITE_ROOT}/api/v1/{s}/user/{u}?o={o}"))
            .collect(),
        (Some(s), Some(u), Some(p)) => {
            vec![format!("https://{SITE_ROOT}/api/v1/{s}/user/{u}/post/{p}")]
        }

        _ => vec![],
    }
}

fn comments_post_id(url_properties: &[UrlProperties]) -> Option<String> {
    if !url_properties
        .iter()
        .any(|property| matches!(property, UrlProperties::Comments))
    {
        return None;
    }

    url_properties.iter().find_map(|property| {
        if let UrlProperties::PostId(post_id) = property {
            Some(post_id.clone())
        } else {
            None
        }
    })
}

fn filter_url(url: &str) -> Vec<UrlProperties> {
    if !url.contains(SITE_ROOT) {
        return Vec::new();
    }

    let Ok(url_parsed) = url::Url::parse(url) else {
        return Vec::new();
    };

    let segments: Vec<&str> = match url_parsed.path_segments() {
        Some(s) => s.collect(),
        None => return Vec::new(),
    };

    let Some(user_idx) = segments.iter().position(|&s| s == "user") else {
        return Vec::new();
    };

    // Build the properties cleanly using vector collection or pushing conditionally
    let mut out = Vec::new();

    // 1. Service (right before "user")
    if user_idx > 0 {
        let service = segments[user_idx - 1];
        if SERVICES.contains(&service) {
            out.push(UrlProperties::Service(service.to_string()));
        }
    }

    // 2. User ID (right after "user")
    if let Some(&user_id) = segments.get(user_idx + 1) {
        out.push(UrlProperties::UserId(user_id.to_string()));
    }

    // 3. Post ID (optional, after "post")
    if let Some(post_idx) = segments[user_idx + 1..].iter().position(|&s| s == "post") {
        let absolute_post_idx = user_idx + 1 + post_idx;
        if let Some(&post_id) = segments.get(absolute_post_idx + 1) {
            out.push(UrlProperties::PostId(post_id.to_string()));
        }
    }

    if segments.last() == Some(&"comments") {
        out.push(UrlProperties::Comments);
    }

    out
}

fn parse_custom_format(input: &str) -> Result<Vec<String>, String> {
    // Strip outer quotes if they exist, e.g., "{...}" -> {...}
    let trimmed = input.trim();
    let inner = if trimmed.starts_with('"') && trimmed.ends_with('"') {
        &trimmed[1..trimmed.len() - 1]
    } else {
        trimmed
    };

    // Strip outer curly braces if they exist: "{A,B}" -> A,B
    let inner = inner.trim();
    let content = if inner.starts_with('{') && inner.ends_with('}') {
        &inner[1..inner.len() - 1]
    } else {
        inner
    };

    let mut fields = Vec::new();
    let mut current_field = String::new();
    let mut in_quotes = false;
    let mut chars = content.chars().peekable();

    while let Some(c) = chars.next() {
        match c {
            '"' => {
                // Handle escaped quotes ("") or toggle quote state
                if in_quotes && chars.peek() == Some(&'"') {
                    chars.next(); // consume second quote
                    current_field.push('"');
                } else {
                    in_quotes = !in_quotes;
                }
            }
            ',' if !in_quotes => {
                // Comma splits fields only if we aren't inside quotes
                fields.push(current_field.trim().to_string());
                current_field.clear();
            }
            _ => {
                current_field.push(c);
            }
        }
    }

    // Push the final field
    fields.push(current_field.trim().to_string());

    Ok(fields)
}

#[derive(Debug)]
enum UrlProperties {
    UserId(String),
    PostId(String),
    Service(String),
    Comments,
}

fn pawchive_namespace(name: &str, description: &str) -> GenericNamespaceObj {
    GenericNamespaceObj {
        name: name.into(),
        description: Some(description.into()),
    }
}

fn build_pawchive_file_url(server: Option<&str>, attachment_path: &str) -> String {
    if attachment_path.starts_with("http") {
        return attachment_path.to_string();
    }
    let raw_server = server.unwrap_or("file.pawchive.pw");
    let clean_server = raw_server
        .strip_prefix("https://")
        .or_else(|| raw_server.strip_prefix("http://"))
        .unwrap_or(raw_server)
        .trim_end_matches('/');
    format!("https://{}/data{}", clean_server, attachment_path)
}



#[derive(Debug, Default, Serialize, Deserialize)]
pub struct ProfileItem {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub service: String,
    #[serde(default)]
    pub public_id: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct PostItem {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub service: String,
    #[serde(default)]
    pub title: String,
    #[serde(default, alias = "substring", alias = "content")]
    pub content: String,
    #[serde(default)]
    pub embed: HashMap<String, serde_json::Value>, // Handles empty object {}
    #[serde(default)]
    pub shared_file: bool,

    #[serde(default, deserialize_with = "deserialize_datetime_to_timestamp")]
    pub added: Option<i64>,

    #[serde(default, deserialize_with = "deserialize_datetime_to_timestamp")]
    pub published: Option<i64>,

    #[serde(default, deserialize_with = "deserialize_datetime_to_timestamp")]
    pub edited: Option<i64>,

    #[serde(default)]
    pub attachments: Vec<FileInfo>,
    #[serde(default)]
    pub file: FileInfo,
    #[serde(default)]
    pub poll: Option<serde_json::Value>,
    #[serde(default)]
    pub captions: Option<serde_json::Value>,
    #[serde(default)]
    pub tags: Option<String>,
    #[serde(default)]
    pub comment_count: Option<u64>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct FileInfo {
    pub name: Option<String>,
    pub path: Option<String>,
    pub server: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct CommentItem {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub commenter: String,
    #[serde(default)]
    pub commenter_name: String,
    #[serde(default)]
    pub content: String,
    #[serde(default, deserialize_with = "deserialize_datetime_to_timestamp")]
    pub added: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_datetime_to_timestamp")]
    pub published: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_datetime_to_timestamp")]
    pub edited: Option<i64>,
    #[serde(default)]
    pub parent_id: Option<String>,
    #[serde(default)]
    pub attachments: Option<Vec<FileInfo>>,
}

/// Helper function to parse ISO 8601 strings into Unix timestamps (i64)
fn deserialize_datetime_to_timestamp<'de, D>(
    deserializer: D,
) -> Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s = match Option::<String>::deserialize(deserializer)? {
        Some(s) if !s.trim().is_empty() => s,
        _ => return Ok(None),
    };

    if let Ok(naive_dt) = NaiveDateTime::parse_from_str(&s, "%Y-%m-%dT%H:%M:%S%.f") {
        return Ok(Some(naive_dt.and_utc().timestamp()));
    }
    if let Ok(naive_dt) = NaiveDateTime::parse_from_str(&s, "%Y-%m-%dT%H:%M:%S") {
        return Ok(Some(naive_dt.and_utc().timestamp()));
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(&s) {
        return Ok(Some(dt.with_timezone(&Utc).timestamp()));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_pawchive_file_url() {
        assert_eq!(
            build_pawchive_file_url(Some("https://n2.pawchive.pw"), "/2be/37/abc.jpg"),
            "https://n2.pawchive.pw/data/2be/37/abc.jpg"
        );
        assert_eq!(
            build_pawchive_file_url(Some("n1.pawchive.pw/"), "/1ed/f9/def.gif"),
            "https://n1.pawchive.pw/data/1ed/f9/def.gif"
        );
        assert_eq!(
            build_pawchive_file_url(None, "https://file.pawchive.pw/data/a/b.jpg"),
            "https://file.pawchive.pw/data/a/b.jpg"
        );
    }

    #[test]
    fn test_versioned_comments_parsing() {
        let json = r#"[{"id":"c101","commenter":"u999","commenter_name":"Alice","content":"<p>Hello <b>world</b></p>","published":"2026-06-10T20:53:57.257638","edited":"2026-06-11T10:00:00","parent_id":"c100","attachments":[{"name":"pic.png","path":"/a/b/c.png"}]}]"#;
        let mut user_data = BTreeMap::new();
        user_data.insert("comments_post_id".into(), "p55".into());
        user_data.insert("comments_limit_to".into(), "p55_1781124000".into());
        let data = ScraperDataReturn {
            job: PluginJob {
                site: "pawchive".into(),
                param: vec![],
                user_data,
                ..Default::default()
            },
            ..Default::default()
        };
        let out = parser_call_impl(json, "https://pawchive.pw/api/v1/patreon/user/u1/post/p55/comments", &data);
        assert_eq!(out.len(), 1);
        match &out[0] {
            ScraperReturn::Data(obj) => {
                assert!(obj.tags.iter().any(|t| t.tag.name == "p55_1781124000_c101_1781172000"
                    && t.tag.namespace.name == "Pawchive_Post_Comment_Scope"));
                assert!(obj.tags.iter().any(|t| t.tag.name == "c101"
                    && t.tag.namespace.name == "Pawchive_Post_Comment_Id"));
                assert!(obj.tags.iter().any(|t| t.tag.name == "Alice"
                    && t.tag.namespace.name == "Pawchive_Post_Comment_User_Name"));
                assert!(obj.tags.iter().any(|t| t.tag.name == "c100"
                    && t.tag.namespace.name == "Pawchive_Post_Comment_Parent_Id"));
                assert!(obj.tags.iter().any(|t| t.tag.name == "https://file.pawchive.pw/data/a/b/c.png"
                    && t.tag.namespace.name == "source_url"));
            }
            other => panic!("expected Data, got {other:?}"),
        }
    }

    #[test]
    fn test_post_list_parsing_and_user_relations() {
        let json = r#"[{"id":"173999717","user":"35150295","service":"patreon","title":"Happy Halloween from Mina","content":"<p>Hello everybody!</p>","embed":{},"shared_file":false,"added":"2026-11-01T11:00:00","published":"2026-10-31T22:13:14","edited":"2026-10-31T22:13:14","file":{"name":"still.jpg","path":"/2be/37/be375f6e69c06c71.jpg"},"attachments":[{"name":"still.jpg","path":"/2be/37/be375f6e69c06c71.jpg"}],"poll":null,"captions":null,"tags":null}]"#;
        let data = ScraperDataReturn {
            job: PluginJob {
                site: "pawchive".into(),
                param: vec![ScraperParam::Url(shared_types::Url {
                    url: "https://pawchive.pw/api/v1/patreon/user/35150295?o=0".into(),
                    ..Default::default()
                })],
                ..Default::default()
            },
            ..Default::default()
        };
        let out = parser_call_impl(json, "https://pawchive.pw/api/v1/patreon/user/35150295?o=0", &data);
        assert_eq!(out.len(), 1);
        match &out[0] {
            ScraperReturn::Data(obj) => {
                assert!(obj.tags.iter().any(|t| {
                    t.tag.name == "173999717"
                        && t.tag.namespace.name == "Pawchive_Post_Id"
                        && t.relates_to.as_ref().is_some_and(|r| {
                            r.limit_to.as_ref().is_some_and(|l| {
                                l.name == "35150295" && l.namespace.name == "Pawchive_User_Id"
                            })
                        })
                }));
                assert!(obj.tags.iter().any(|t| {
                    t.tag.name == "173999717"
                        && t.tag.namespace.name == "Pawchive_Post_Id"
                        && t.relates_to.as_ref().is_some_and(|r| {
                            r.tag.name == "35150295" && r.tag.namespace.name == "Pawchive_User_Id"
                        })
                }));
                assert!(obj.tags.iter().any(|t| {
                    t.tag.name == "https://pawchive.pw/icons/patreon/35150295"
                        && t.tag.namespace.name == "Pawchive_User_Avatar_Url"
                        && t.relates_to.as_ref().is_some_and(|r| {
                            r.tag.name == "35150295" && r.tag.namespace.name == "Pawchive_User_Id"
                        })
                }));
                assert!(!obj.files.is_empty());
            }
            other => panic!("expected Data, got {other:?}"),
        }
    }

    #[test]
    fn test_profile_page_parsing() {
        let html = r#"<html><head><meta name="id" content="35150295"><meta name="service" content="patreon"><meta name="artist_name" content="Nagoonimation"></head></html>"#;
        let mut user_data = BTreeMap::new();
        user_data.insert("pawchive_profile_user_id".into(), "35150295".into());
        user_data.insert("pawchive_profile_service".into(), "patreon".into());
        let data = ScraperDataReturn {
            job: PluginJob {
                site: "pawchive".into(),
                param: vec![],
                user_data,
                ..Default::default()
            },
            ..Default::default()
        };
        let out = parser_call_impl(html, "https://pawchive.pw/patreon/user/35150295", &data);
        assert_eq!(out.len(), 1);
        match &out[0] {
            ScraperReturn::Data(obj) => {
                assert!(obj.tags.iter().any(|t| {
                    t.tag.name == "Nagoonimation"
                        && t.tag.namespace.name == "Pawchive_User_Name"
                }));
                assert!(obj.tags.iter().any(|t| {
                    t.tag.name == "https://pawchive.pw/patreon/user/35150295"
                        && t.tag.namespace.name == "Pawchive_User_Profile_Url"
                }));
                assert!(obj.tags.iter().any(|t| {
                    t.tag.name == "https://pawchive.pw/icons/patreon/35150295"
                        && t.tag.namespace.name == "Pawchive_User_Avatar_Url"
                }));
            }
            other => panic!("expected Data, got {other:?}"),
        }
    }
}
