//! Booru scraper plugin (`compiled_plugins/librule34.so`).
//!
//! Registers four independent plugins so each site family maintains its own
//! rate limiter (`1 req/s`) and job queue without blocking the others, and
//! **none of them require an API key** for public posts:
//!
//! | Plugin Name | Site Aliases | Default Endpoint | Notes |
//! |---|---|---|---|
//! | `Rule34` | `r34`, `rule34`, `rule34.xxx` | `https://api.rule34.xxx` | Optional API key (`user_id` + `api_key`) only needed for private/gold posts. |
//! | `BooruOrg` | `booru.org`, `tbib`, `tbib.org` | `https://tbib.org` | No API key required. Supports switching `*.booru.org` subdomains. |
//! | `Yande` | `yande`, `yande.re` | `https://yande.re` | No API key required. |
//! | `Konachan` | `konachan`, `konachan.com`, `konachan.net` | `https://konachan.com` / `.net` | No API key required. |
//!
//! ### Switching Between Boorus on `booru.org`
//!
//! When adding a job for `booru.org` (`Site::BooruOrg`), switch which
//! `<subdomain>.booru.org` imageboard is scraped in three ways:
//!
//! 1. **Default (`tbib.org` / Furry.booru):**
//!    `intscrape job add booru.org "anthro" now`
//! 2. **Prefix (`board:<subdomain>`, `booru:<subdomain>`, or `subdomain:<subdomain>`):**
//!    `intscrape job add booru.org "board:garycbooru anthro" now`
//!    Targets `https://garycbooru.booru.org/index.php?page=dapi&s=post&q=index&json=1&limit=100&tags=anthro&pid=0`.
//! 3. **URL Passthrough (`https://<subdomain>.booru.org/...`):**
//!    `intscrape job add booru.org "https://rule34.booru.org/index.php?page=dapi&s=post&q=index&json=1&limit=100&tags=solo solo" now`
//!    Extracts the host (`rule34.booru.org`) and query tags automatically.

use std::{collections::HashSet, fmt};

use shared_types::{
    DEFAULT_PRIORITY, FileObject, FileSource, FileTagAction, GenericNamespaceObj, HashesSupported,
    LoginNeed, LoginType, PluginJob, PluginProperties, PluginTag, RelationContext,
    ScraperDataReturn, ScraperParam, ScraperReturn, SkipIf, Tag,
};

pub enum Site {
    R34,
    BooruOrg(String),
    Yande,
    Konachan,
    KonachanNet,
}

pub enum NsIdent {
    PostId,
    Parent,
    Rating,
    General,
    Artist,
    Character,
    Copyright,
    Species,
    Oc,
    Metadata,
    Invalid,
    Timestamp,
    Sources,
}

impl Site {
    pub(crate) fn from_job_site(job_site: &str) -> Site {
        let lower = job_site.to_ascii_lowercase();
        match lower.as_str() {
            "r34" | "rule34" | "rule34.xxx" => Site::R34,
            "booru" | "booru.org" | "tbib" | "tbib.org" | "furry" | "furry.booru"
            | "furry.booru.org" => Site::BooruOrg("TBIB".into()),
            "yande" | "yande.re" => Site::Yande,
            "konachan" | "konachan.com" => Site::Konachan,
            "konachan.net" => Site::KonachanNet,
            _ if lower.ends_with(".booru.org") => {
                let sub = lower.strip_suffix(".booru.org").unwrap_or(&lower);
                Site::BooruOrg(to_pascal_case(sub))
            }
            _ => Site::BooruOrg("TBIB".into()),
        }
    }

    pub(crate) fn api_host(&self) -> &'static str {
        match self {
            Site::R34 => "api.rule34.xxx",
            Site::BooruOrg(_) => "tbib.org",
            Site::Yande => "yande.re",
            Site::Konachan => "konachan.com",
            Site::KonachanNet => "konachan.net",
        }
    }
}

fn to_pascal_case(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut upper = true;
    for c in s.chars() {
        if c.is_ascii_alphanumeric() {
            if upper {
                out.extend(c.to_uppercase());
                upper = false;
            } else {
                out.push(c);
            }
        } else {
            upper = true;
        }
    }
    if out.is_empty() { "TBIB".to_string() } else { out }
}

impl fmt::Display for Site {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Site::R34 => "Rule34",
            Site::BooruOrg(label) => label.as_str(),
            Site::Yande => "Yande",
            Site::Konachan => "Konachan",
            Site::KonachanNet => "KonachanNet",
        };
        write!(f, "{s}")
    }
}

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
    vec![
        shared_types::Plugin {
            name: "Rule34".into(),
            properties: vec![
                PluginProperties::JobNum(10),
                // This is needed because rule34 compresses their videos and does not return the actual
                // files
                PluginProperties::HashDownloadRetry(1),
                PluginProperties::Ratelimit(1, std::time::Duration::from_secs(1)),
                PluginProperties::Sites(vec![
                    "r34".into(),
                    "rule34".into(),
                    "rule34.xxx".into(),
                ]),
                PluginProperties::Login((
                    LoginNeed::Optional,
                    LoginType::Api(
                        "Optional API key (API key as username, user_id as password). Only needed for Rule34 private/gold posts; not required for booru.org (tbib), yande.re, or konachan."
                            .into(),
                        Some("".into()),
                    ),
                )),
            ],
            ..Default::default()
        },
        shared_types::Plugin {
            name: "BooruOrg".into(),
            properties: vec![
                PluginProperties::JobNum(5),
                PluginProperties::Ratelimit(1, std::time::Duration::from_secs(1)),
                PluginProperties::Sites(vec![
                    "booru.org".into(),
                    "tbib".into(),
                    "tbib.org".into(),
                ]),
                PluginProperties::Login((
                    LoginNeed::Optional,
                    LoginType::Api(
                        "Optional API key (API key as username, user_id as password). Not required for public posts on booru.org (tbib.org)."
                            .into(),
                        Some("".into()),
                    ),
                )),
            ],
            ..Default::default()
        },
        shared_types::Plugin {
            name: "Yande".into(),
            properties: vec![
                PluginProperties::JobNum(5),
                PluginProperties::Ratelimit(1, std::time::Duration::from_secs(1)),
                PluginProperties::Sites(vec!["yande".into(), "yande.re".into()]),
                PluginProperties::Login((
                    LoginNeed::Optional,
                    LoginType::Api(
                        "Optional API key (API key as username, user_id as password). Not required for public posts on yande.re."
                            .into(),
                        Some("".into()),
                    ),
                )),
            ],
            ..Default::default()
        },
        shared_types::Plugin {
            name: "Konachan".into(),
            properties: vec![
                PluginProperties::JobNum(5),
                PluginProperties::Ratelimit(1, std::time::Duration::from_secs(1)),
                PluginProperties::Sites(vec![
                    "konachan".into(),
                    "konachan.com".into(),
                    "konachan.net".into(),
                ]),
                PluginProperties::Login((
                    LoginNeed::Optional,
                    LoginType::Api(
                        "Optional API key (API key as username, user_id as password). Not required for public posts on konachan."
                            .into(),
                        Some("".into()),
                    ),
                )),
            ],
            ..Default::default()
        },
    ]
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

    let mut site = Site::from_job_site(&scraperdata.job.site);

    // Rule34 documentation mentions pid is the page number.
    // We stick to a standard hardlimit for safety.
    let hardlimit = 2000;

    let job_site_lower = scraperdata.job.site.to_ascii_lowercase();
    let mut params = scraperdata.job.param.clone();
    if matches!(site, Site::BooruOrg(_))
        && job_site_lower.ends_with(".booru.org")
        && !params.iter().any(|p| match p {
            ScraperParam::Normal(t) => {
                t.starts_with("board:")
                    || t.starts_with("booru:")
                    || t.starts_with("subdomain:")
            }
            ScraperParam::Url(u) => is_booru_org_url(&u.url),
            _ => false,
        })
    {
        params.push(ScraperParam::Normal(format!(
            "board:{}",
            job_site_lower.strip_suffix(".booru.org").unwrap_or(&job_site_lower)
        )));
    }

    let login_params: Vec<_> = params
        .iter()
        .filter(|f| matches!(f, ScraperParam::Login(_)))
        .cloned()
        .collect();

    for i in 0..hardlimit {
        let url = build_url(&params, i, false, &mut site);

        if let Some(url) = url {
            let mut param = login_params.clone();
            param.push(ScraperParam::Url(shared_types::Url {
                url,
                ..Default::default()
            }));
            out.push(ScraperDataReturn {
                job: shared_types::PluginJob {
                    site: scraperdata.job.site.clone(),
                    priority: shared_types::DEFAULT_PRIORITY - 2,
                    param,
                    ..Default::default()
                },
                ..Default::default()
            });
        }
    }

    // Handles URL passthrough
    for param in scraperdata.job.param.clone() {
        if let ScraperParam::Url(url) = param {
            let mut param = params.clone();
            param.push(ScraperParam::Url(url));
            out.push(ScraperDataReturn {
                job: shared_types::PluginJob {
                    site: scraperdata.job.site.clone(),
                    priority: shared_types::DEFAULT_PRIORITY - 2,
                    param,
                    ..Default::default()
                },
                ..Default::default()
            });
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
    source_url: &str,
    scraperdata: &shared_types::ScraperDataReturn,
) -> Vec<shared_types::ScraperReturn> {
    if scraperdata
        .job
        .user_data
        .contains_key("INTSCRAPE_REDOWNLOAD")
    {
        return shared_types::helpers::redownload_return(source_url, &scraperdata.job.user_data)
            .unwrap_or_else(|| vec![ScraperReturn::Nothing]);
    }

    let recursion = shared_types::helpers::is_recursion(&scraperdata.job.user_data);

    let mut site = Site::from_job_site(&scraperdata.job.site);
    if let Site::BooruOrg(ref mut label) = site
        && let Some(sub) = extract_booru_org_sub_from_url(source_url)
    {
        *label = to_pascal_case(&sub);
    }

    let req_host = source_url
        .split("://")
        .nth(1)
        .and_then(|s| s.split('/').next())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| site.api_host());
    let mut files = HashSet::new();
    let mut jobs = HashSet::new();
    let mut tags = HashSet::new();

    let looks_like_booru_html = text_input.trim_start().starts_with('<')
        || text_input.contains("<html")
        || text_input.contains("posts[");

    if !looks_like_booru_html
        && let Ok(payload) = json::parse(text_input)
    {
        // Handle direct array returns or nested objects gracefully
        let posts_array = if payload.is_array() {
            &payload
        } else if payload["posts"].is_array() {
            &payload["posts"]
        } else {
            &payload
        };

        if !posts_array.is_empty() {
            for post in posts_array.members() {
                let mut tag_vec = Vec::new();

                if let Some(id_val) = post["id"].as_u64() {
                    let file_tag = Tag {
                        name: id_val.to_string(),
                        namespace: nsobjplg(&NsIdent::PostId, &site),
                    };

                    tag_vec.push(PluginTag {
                        tag: file_tag.clone(),
                        ..Default::default()
                    });

                    let parent_id_opt = post["parent_id"]
                        .as_u64()
                        .filter(|&id| id != 0)
                        .map(|id| id.to_string())
                        .or_else(|| post["parent_id"].as_str().map(|s| s.to_string()))
                        .or_else(|| {
                            post["relationships"]["parent_id"]
                                .as_u64()
                                .filter(|&id| id != 0)
                                .map(|id| id.to_string())
                        })
                        // Filter out empty strings, explicit zeroes, or null-like strings universally
                        .filter(|s| !s.is_empty() && s != "0");

                    if let Some(parent) = parent_id_opt {
                        tags.insert(PluginTag {
                            tag: Tag {
                                name: parent.clone(),
                                namespace: nsobjplg(&NsIdent::Parent, &site),
                            },
                            relates_to: Some(RelationContext {
                                tag: file_tag.clone(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        });

                        if recursion {
                            let mut params = scraperdata.job.param.clone();
                            params.retain(|f| matches!(f, ScraperParam::Login(_)));

                            params.push(ScraperParam::Normal(format!("&id={}", parent)));

                            let parse_url = build_url(&params, 1, true, &mut site);

                            if let Some(url) = parse_url {
                                jobs.insert(ScraperDataReturn {
                                    job: PluginJob {
                                        site: scraperdata.job.site.clone(),
                                        param: vec![ScraperParam::Url(shared_types::Url {
                                            url,
                                            ..Default::default()
                                        })],
                                        priority: DEFAULT_PRIORITY - 2,
                                        ..Default::default()
                                    },
                                    skip_conditions: vec![SkipIf::FileTagRelationship(Tag {
                                        name: parent,
                                        namespace: nsobjplg(&NsIdent::PostId, &site),
                                    })],
                                });
                            }
                        }
                    }
                }

                // Gets ratings
                let mut has_rating = false;
                if let Some(rating_str) = post["rating"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                {
                    has_rating = true;
                    tag_vec.push(PluginTag {
                        tag: Tag {
                            name: rating_str.to_string(),
                            namespace: nsobjplg(&NsIdent::Rating, &site),
                        },
                        ..Default::default()
                    });
                }

                // Gets last change timestamp
                if let Some(timestamp) = post["change"]
                    .as_u64()
                    .or_else(|| post["updated_at"].as_u64())
                {
                    tag_vec.push(PluginTag {
                        tag: Tag {
                            name: timestamp.to_string(),
                            namespace: nsobjplg(&NsIdent::Timestamp, &site),
                        },
                        ..Default::default()
                    });
                }

                // Gets sources of a file split by spaces
                if let Some(sources) = post["source"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                {
                    for source in sources.split_whitespace() {
                        tag_vec.push(PluginTag {
                            tag: Tag {
                                name: source.to_string(),
                                namespace: nsobjplg(&NsIdent::Sources, &site),
                            },
                            ..Default::default()
                        });
                    }
                }

                if post["tag_info"].is_array() {
                    // Leverages the exact payload names from fields=tag_info
                    for tag_obj in post["tag_info"].members() {
                        if let Some(tag_name) = tag_obj["tag"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                        {
                            let ns_type = category_from_type(tag_obj["type"].as_str());
                            tag_vec.push(PluginTag {
                                tag: Tag {
                                    name: tag_name.to_string(),
                                    namespace: nsobjplg(&ns_type, &site),
                                },
                                ..Default::default()
                            });
                        }
                    }
                } else if let Some(tags_str) = post["tags"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                {
                    for raw_tag in tags_str.split_whitespace() {
                        let (ns_type, name) = parse_tag_namespace(raw_tag);
                        if !has_rating
                            && matches!(ns_type, NsIdent::General)
                            && matches!(
                                name.as_str(),
                                "s" | "safe" | "q" | "questionable" | "sensitive" | "e"
                                    | "explicit"
                            )
                        {
                            has_rating = true;
                            tag_vec.push(PluginTag {
                                tag: Tag {
                                    name,
                                    namespace: nsobjplg(&NsIdent::Rating, &site),
                                },
                                ..Default::default()
                            });
                        } else {
                            tag_vec.push(PluginTag {
                                tag: Tag {
                                    name,
                                    namespace: nsobjplg(&ns_type, &site),
                                },
                                ..Default::default()
                            });
                        }
                    }
                }

                // Extract Media Sources
                let source = if let Some(file_url) = post["file_url"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                {
                    Some(FileSource::Url(file_url.to_string()))
                } else {
                    let dir = post["directory"]
                        .as_str()
                        .map(|s| s.to_string())
                        .or_else(|| post["directory"].as_u64().map(|n| n.to_string()));
                    let img = post["image"]
                        .as_str()
                        .map(|s| s.to_string())
                        .or_else(|| post["hash"].as_str().map(|s| s.to_string()));
                    match (dir, img) {
                        (Some(dir), Some(img)) => Some(FileSource::Url(format!(
                            "https://{}/images/{}/{}",
                            req_host, dir, img
                        ))),
                        _ => None,
                    }
                };

                // Rule34 hash object mappings are stored lowercase
                let mut hash = Vec::new();

                if let Some(md5_hash) = post["hash"]
                    .as_str()
                    .or_else(|| post["md5"].as_str())
                    .filter(|s| !s.is_empty())
                    .map(|h| HashesSupported::Md5(h.to_string()))
                {
                    hash.push(md5_hash);
                }

                files.insert(FileObject {
                    source,
                    hash,
                    tag_list: vec![FileTagAction {
                        tags: tag_vec,
                        ..Default::default()
                    }],
                    skip_if: Vec::new(),
                });
            }
        }
    } else if let Some(sub) = extract_booru_org_sub_from_url(source_url) {
        files.extend(parse_booru_org_html(text_input, &sub, &site));
    }

    shared_types::helpers::finalize(files, tags, jobs)
}

fn extract_booru_org_sub_from_url(url_str: &str) -> Option<String> {
    let lower = url_str.to_ascii_lowercase();
    if lower.starts_with("https://booru.org/") || lower.starts_with("http://booru.org/") {
        let rest = url_str.split("://").nth(1)?.split('/').nth(1)?;
        if !rest.is_empty() && rest != "index.php" {
            return Some(rest.to_string());
        }
    }
    None
}

fn parse_booru_org_html(html: &str, sub: &str, site: &Site) -> Vec<FileObject> {
    let mut files = Vec::new();
    let bytes = html.as_bytes();
    let mut pos = 0;
    while pos < bytes.len() {
        let Some(rel) = html[pos..].find(r#"id="p"#) else {
            break;
        };
        let id_start = pos + rel + 5;
        let Some(id_end_rel) = html[id_start..].find('"') else {
            break;
        };
        let id_end = id_start + id_end_rel;
        let post_id = &html[id_start..id_end];
        if post_id.is_empty() || !post_id.bytes().all(|b| b.is_ascii_digit()) {
            pos = id_end;
            continue;
        }

        let Some(thumb_rel) = html[id_end..].find("thumbnails//") else {
            pos = id_end;
            continue;
        };
        let after_thumbs = id_end + thumb_rel + "thumbnails//".len();
        let Some(dir_end_rel) = html[after_thumbs..].find('/') else {
            pos = after_thumbs;
            continue;
        };
        let dir = &html[after_thumbs..after_thumbs + dir_end_rel];
        let rem = &html[after_thumbs + dir_end_rel..];
        let after_dir = if rem.starts_with("/thumbnail_") {
            after_thumbs + dir_end_rel + "/thumbnail_".len()
        } else if rem.starts_with("thumbnail_") {
            after_thumbs + dir_end_rel + "thumbnail_".len()
        } else {
            after_thumbs + dir_end_rel + 1
        };
        let Some(ext_end_rel) = html[after_dir..].find('"') else {
            pos = after_dir;
            continue;
        };
        let file_part = &html[after_dir..after_dir + ext_end_rel];
        pos = after_dir + ext_end_rel;

        let mut tag_vec = Vec::new();
        tag_vec.push(PluginTag {
            tag: Tag {
                name: post_id.to_string(),
                namespace: nsobjplg(&NsIdent::PostId, site),
            },
            ..Default::default()
        });

        // Find the script block following this post for tags and rating
        let search_end = (pos + 2000).min(html.len());
        let segment = &html[pos..search_end];
        let mut has_rating = false;
        if let Some(t_start) = segment.find("'tags':'")
            && let Some(t_end) = segment[t_start + 8..].find('\'')
        {
            let tags_str = &segment[t_start + 8..t_start + 8 + t_end];
            for raw_tag in tags_str.split_whitespace() {
                let (ns_type, name) = parse_tag_namespace(raw_tag);
                if !has_rating
                    && matches!(ns_type, NsIdent::General)
                    && matches!(
                        name.as_str(),
                        "s" | "safe" | "q" | "questionable" | "sensitive" | "e" | "explicit"
                    )
                {
                    has_rating = true;
                    tag_vec.push(PluginTag {
                        tag: Tag {
                            name,
                            namespace: nsobjplg(&NsIdent::Rating, site),
                        },
                        ..Default::default()
                    });
                } else {
                    tag_vec.push(PluginTag {
                        tag: Tag {
                            name,
                            namespace: nsobjplg(&ns_type, site),
                        },
                        ..Default::default()
                    });
                }
            }
        }
        if !has_rating && let Some(r_start) = segment.find("'rating':'") {
            let r_val_start = r_start + 10;
            if let Some(r_end) = segment[r_val_start..].find('\'') {
                let rating = &segment[r_val_start..r_val_start + r_end];
                if !rating.is_empty() {
                    tag_vec.push(PluginTag {
                        tag: Tag {
                            name: rating.to_string(),
                            namespace: nsobjplg(&NsIdent::Rating, site),
                        },
                        ..Default::default()
                    });
                }
            }
        }

        let img_url = format!("https://img.booru.org/{sub}//images/{dir}/{file_part}");
        files.push(FileObject {
            source: Some(FileSource::Url(img_url)),
            hash: Vec::new(),
            tag_list: vec![FileTagAction {
                tags: tag_vec,
                ..Default::default()
            }],
            skip_if: Vec::new(),
        });
    }
    files
}

fn category_from_type(type_str: Option<&str>) -> NsIdent {
    match type_str {
        Some("artist") => NsIdent::Artist,
        Some("character") => NsIdent::Character,
        Some("copyright") => NsIdent::Copyright,
        Some("metadata") | Some("meta") => NsIdent::Metadata,
        Some("tag") | Some("general") => NsIdent::General,
        Some("species") => NsIdent::Species,
        Some("oc") => NsIdent::Oc,
        Some("invalid") => NsIdent::Invalid,
        Some("rating") => NsIdent::Rating,
        _ => NsIdent::General,
    }
}

fn parse_tag_namespace(raw_tag: &str) -> (NsIdent, String) {
    if let Some((prefix, rest)) = raw_tag.split_once(':')
        && !prefix.is_empty()
        && !rest.is_empty()
    {
        let ns = category_from_type(Some(&prefix.to_ascii_lowercase()));
        if !matches!(ns, NsIdent::General) {
            return (ns, rest.to_string());
        }
    }
    (NsIdent::General, raw_tag.to_string())
}

fn nsobjplg(name: &NsIdent, site: &Site) -> GenericNamespaceObj {
    let site_str = site.to_string();

    enum Desc {
        Static(&'static str),
        Dynamic(String),
    }

    let (suffix, desc_type) = match name {
        NsIdent::General => (
            "General",
            Desc::Dynamic(format!("General descriptive tags for {}.", site_str)),
        ),
        NsIdent::Artist => ("Artist", Desc::Static("Creators or artistic sources.")),
        NsIdent::Character => ("Character", Desc::Static("Depicted personalities.")),
        NsIdent::Copyright => (
            "Copyright",
            Desc::Static("Origin franchises or intellectual property properties."),
        ),
        NsIdent::Species => ("Species", Desc::Static("The species depicted.")),
        NsIdent::Oc => ("Oc", Desc::Static("An original character depicted.")),
        NsIdent::Metadata => (
            "Metadata",
            Desc::Static("Meta details regarding production aspects."),
        ),
        NsIdent::Parent => (
            "Parent_id",
            Desc::Static("Upstream item mapping indicators."),
        ),
        NsIdent::Invalid => ("Invalid", Desc::Static("Invalid configuration elements.")),
        NsIdent::Timestamp => ("Timestamp", Desc::Static("Last time a post was updated.")),
        NsIdent::Sources => (
            "Sources",
            Desc::Static("Alternative sources for a file. Can also be general links."),
        ),
        NsIdent::Rating => ("Rating", Desc::Static("Content classification indicators.")),
        NsIdent::PostId => (
            "Id",
            Desc::Dynamic(format!(
                "Unique structure identification indexes assigned by {}.",
                site_str
            )),
        ),
    };

    let description_string = match desc_type {
        Desc::Static(s) => s.to_string(),
        Desc::Dynamic(d) => d,
    };

    GenericNamespaceObj {
        name: format!("{}_{}", site_str, suffix),
        description: Some(description_string),
    }
}

fn build_url(
    params: &[shared_types::ScraperParam],
    pagenum: u64,
    should_skip_tag: bool,
    site: &mut Site,
) -> Option<String> {
    if params.is_empty() {
        return None;
    }

    // Set maximum documented limit of 1000 items per call for structural efficiency
    let limit = 100;

    let mut custom_host: Option<String> = None;
    let mut filtered_params = Vec::with_capacity(params.len());
    for p in params {
        match p {
            shared_types::ScraperParam::Normal(tag)
                if tag.starts_with("board:")
                    || tag.starts_with("booru:")
                    || tag.starts_with("subdomain:") =>
            {
                if let Some((_, sub)) = tag.split_once(':')
                    && !sub.is_empty()
                {
                    let sub_lower = sub.to_ascii_lowercase();
                    if matches!(site, Site::BooruOrg(_))
                        && (sub_lower == "tbib"
                            || sub_lower == "furry"
                            || sub_lower == "tbib.org"
                            || sub_lower == "furry.booru.org")
                    {
                        custom_host = Some("tbib.org".to_string());
                        if let Site::BooruOrg(label) = site {
                            *label = "TBIB".to_string();
                        }
                    } else if sub.contains('.') {
                        custom_host = Some(sub.to_string());
                        if sub_lower.ends_with(".booru.org")
                            && let Site::BooruOrg(label) = site
                        {
                            let s = sub_lower.strip_suffix(".booru.org").unwrap_or(&sub_lower);
                            *label = to_pascal_case(s);
                        }
                    } else {
                        custom_host = Some(format!("{}.booru.org", sub));
                        if let Site::BooruOrg(label) = site {
                            *label = to_pascal_case(&sub_lower);
                        }
                    }
                }
            }
            shared_types::ScraperParam::Url(u)
                if matches!(site, Site::BooruOrg(_)) && is_booru_org_url(&u.url) =>
            {
                if let Some(host) = u
                    .url
                    .split("://")
                    .nth(1)
                    .and_then(|s| s.split('/').next())
                    .filter(|s| !s.is_empty())
                {
                    let host_lower = host.to_ascii_lowercase();
                    if host_lower == "furry.booru.org" {
                        custom_host = Some("tbib.org".to_string());
                        if let Site::BooruOrg(label) = site {
                            *label = "TBIB".to_string();
                        }
                    } else {
                        custom_host = Some(host.to_string());
                        if host_lower.ends_with(".booru.org")
                            && let Site::BooruOrg(label) = site
                        {
                            let s = host_lower.strip_suffix(".booru.org").unwrap_or(&host_lower);
                            *label = to_pascal_case(s);
                        }
                    }
                }
            }
            _ => filtered_params.push(p.clone()),
        }
    }

    let default_booru_host;
    let host = if let Some(h) = custom_host.as_deref() {
        h
    } else if let Site::BooruOrg(label) = site
        && label != "TBIB"
    {
        default_booru_host = format!("{}.booru.org", label.to_lowercase());
        default_booru_host.as_str()
    } else {
        site.api_host()
    };

    let booru_org_sub = if matches!(site, Site::BooruOrg(_))
        && host.ends_with(".booru.org")
        && host != "furry.booru.org"
    {
        host.strip_suffix(".booru.org").map(|s| s.to_string())
    } else {
        None
    };

    let mut url = match site {
        Site::R34 => format!(
            "https://{}/index.php?page=dapi&s=post&q=index&json=1&fields=tag_info&limit={}",
            host, limit
        ),
        Site::BooruOrg(_) => {
            if let Some(sub) = booru_org_sub.as_deref() {
                format!("https://booru.org/{}/index.php?page=post&s=list", sub)
            } else {
                format!(
                    "https://{}/index.php?page=dapi&s=post&q=index&json=1&limit={}",
                    host, limit
                )
            }
        }
        Site::Yande | Site::Konachan | Site::KonachanNet => {
            format!("https://{}/post.json?limit={}", host, limit)
        }
    };

    // Parse login details using your exact LoginType definition
    let login_info = filtered_params.iter().find_map(|p| {
        if let shared_types::ScraperParam::Login(login_type) = p {
            match login_type {
                // If using ApiNamespaced(Namespace, Some(user_id), Some(api_key))
                shared_types::LoginType::ApiNamespaced(_, Some(api_key), Some(user_id)) => {
                    Some((user_id.clone(), api_key.clone()))
                }
                // Fallback variant if your app passes it via a standard Api(user_id, Some(api_key))
                shared_types::LoginType::Api(api_key, Some(user_id)) => {
                    Some((user_id.clone(), api_key.clone()))
                }
                _ => None,
            }
        } else {
            None
        }
    });

    let tags: Vec<&str> = filtered_params
        .iter()
        .filter_map(|p| {
            if let shared_types::ScraperParam::Normal(tag) = p {
                Some(tag.as_str())
            } else {
                None
            }
        })
        .collect();

    if tags.is_empty() {
        return None;
    }

    // Append auth credentials safely if provided and non-empty
    if let Some((user_id, api_key)) = login_info
        && !user_id.is_empty()
        && !api_key.is_empty()
    {
        url += &format!("&user_id={}&api_key={}", user_id, api_key);
    }

    if should_skip_tag {
        url += &tags.join("+").to_string();
    } else {
        url += &format!("&tags={}", tags.join("+"));
    }

    match site {
        Site::Yande | Site::Konachan | Site::KonachanNet => {
            url += &format!("&page={}", pagenum + 1);
        }
        Site::BooruOrg(_) if booru_org_sub.is_some() => {
            // Shimmie2 on booru.org uses `pid` as a post offset (20 posts per page)
            url += &format!("&pid={}", pagenum.saturating_mul(20));
        }
        _ => {
            url += &format!("&pid={}", pagenum);
        }
    }

    Some(url)
}

fn is_booru_org_url(url_str: &str) -> bool {
    let lower = url_str.to_ascii_lowercase();
    lower.contains("booru.org") || lower.contains("tbib.org")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_site_from_job_site() {
        assert!(matches!(
            Site::from_job_site("rule34.xxx"),
            Site::R34
        ));
        assert!(matches!(
            Site::from_job_site("booru.org"),
            Site::BooruOrg(l) if l == "TBIB"
        ));
        assert!(matches!(
            Site::from_job_site("furry.booru.org"),
            Site::BooruOrg(l) if l == "TBIB"
        ));
        assert!(matches!(
            Site::from_job_site("zoo.booru.org"),
            Site::BooruOrg(l) if l == "Zoo"
        ));
        assert!(matches!(Site::from_job_site("tbib"), Site::BooruOrg(_)));
        assert!(matches!(Site::from_job_site("yande.re"), Site::Yande));
        assert!(matches!(
            Site::from_job_site("konachan.com"),
            Site::Konachan
        ));
        assert!(matches!(
            Site::from_job_site("konachan.net"),
            Site::KonachanNet
        ));
    }

    #[test]
    fn test_booru_org_subdomain_switching() {
        let params_default = vec![ScraperParam::Normal("anthro".into())];
        assert_eq!(
            build_url(&params_default, 0, false, &mut Site::BooruOrg("TBIB".into())).as_deref(),
            Some("https://tbib.org/index.php?page=dapi&s=post&q=index&json=1&limit=100&tags=anthro&pid=0")
        );

        let params_board = vec![
            ScraperParam::Normal("board:garycbooru".into()),
            ScraperParam::Normal("anthro".into()),
        ];
        assert_eq!(
            build_url(&params_board, 0, false, &mut Site::BooruOrg("TBIB".into())).as_deref(),
            Some("https://booru.org/garycbooru/index.php?page=post&s=list&tags=anthro&pid=0")
        );

        let params_url = vec![
            ScraperParam::Url(shared_types::Url {
                url: "https://rule34.booru.org/index.php?page=dapi&s=post&q=index&json=1&limit=100&tags=solo".into(),
                ..Default::default()
            }),
            ScraperParam::Normal("solo".into()),
        ];
        assert_eq!(
            build_url(&params_url, 0, false, &mut Site::BooruOrg("TBIB".into())).as_deref(),
            Some("https://booru.org/rule34/index.php?page=post&s=list&tags=solo&pid=0")
        );

        let zoo_data = ScraperDataReturn {
            job: PluginJob {
                site: "zoo.booru.org".into(),
                param: vec![ScraperParam::Normal("antlers".into())],
                ..Default::default()
            },
            ..Default::default()
        };
        let zoo_urls = url_dump_impl(&zoo_data);
        assert!(!zoo_urls.is_empty());
        let first_url = match &zoo_urls[0].job.param[0] {
            ScraperParam::Url(u) => &u.url,
            other => panic!("expected Url, got {other:?}"),
        };
        assert_eq!(
            first_url.as_str(),
            "https://booru.org/zoo/index.php?page=post&s=list&tags=antlers&pid=0"
        );
        assert_eq!(
            build_url(
                &[ScraperParam::Normal("antlers".into())],
                2,
                false,
                &mut Site::BooruOrg("Zoo".into())
            )
            .as_deref(),
            Some("https://booru.org/zoo/index.php?page=post&s=list&tags=antlers&pid=40")
        );

        let zoo_html = r#"<!DOCTYPE html><html><body><div id="post-list"><span class="thumb"><a id="p26408" href="index.php?page=post&s=view&id=26408"><img src="https://thumbs.booru.org/zoo/thumbnails//26/thumbnail_fe75c56cf8b26a1d875f6a9469eebba2b87f4726.png" alt="post" border="0" title=" antlers artist:tangerine rating:Explicit"/></a><script type="text/javascript">posts[26408] = {'tags':'antlers artist:tangerine'.split(/ /g), 'rating':'Explicit', 'score':0, 'user':'tangerine'}</script></span></div></body></html>"#;
        let parsed = parser_call_impl(zoo_html, first_url, &zoo_data);
        assert_eq!(parsed.len(), 1);
        match &parsed[0] {
            ScraperReturn::Data(obj) => {
                assert_eq!(obj.files.len(), 1);
                let f = obj.files.iter().next().unwrap();
                assert!(matches!(
                    &f.source,
                    Some(FileSource::Url(u)) if u == "https://img.booru.org/zoo//images/26/fe75c56cf8b26a1d875f6a9469eebba2b87f4726.png"
                ));
                assert_eq!(f.hash, Vec::new());
                let t = &f.tag_list[0].tags;
                assert!(t.iter().any(|x| x.tag.name == "26408" && x.tag.namespace.name == "Zoo_Id"));
                assert!(t.iter().any(|x| x.tag.name == "Explicit" && x.tag.namespace.name == "Zoo_Rating"));
                assert!(t.iter().any(|x| x.tag.name == "tangerine" && x.tag.namespace.name == "Zoo_Artist"));
            }
            other => panic!("expected Data, got {other:?}"),
        }
    }

    #[test]
    fn test_zoo_antlers_search() {
        let zoo_data = ScraperDataReturn {
            job: PluginJob {
                site: "zoo.booru.org".into(),
                param: vec![ScraperParam::Normal("antlers".into())],
                ..Default::default()
            },
            ..Default::default()
        };
        let urls = url_dump_impl(&zoo_data);
        assert!(!urls.is_empty());
        let first_url = match &urls[0].job.param[0] {
            ScraperParam::Url(u) => u.url.as_str(),
            other => panic!("expected Url, got {other:?}"),
        };
        assert_eq!(
            first_url,
            "https://booru.org/zoo/index.php?page=post&s=list&tags=antlers&pid=0"
        );
    }

    #[test]
    fn test_plugin_info_separate_ratelimits() {
        let plugins = get_plugin_info_impl();
        assert_eq!(plugins.len(), 4);
        let names: Vec<&str> = plugins.iter().map(|p| p.name.as_str()).collect();
        assert_eq!(names, vec!["Rule34", "BooruOrg", "Yande", "Konachan"]);
        for p in &plugins {
            assert!(
                p.properties.iter().any(|prop| matches!(
                    prop,
                    PluginProperties::Ratelimit(1, d) if *d == std::time::Duration::from_secs(1)
                ))
            );
        }
    }

    #[test]
    fn test_build_url_per_site() {
        let params = vec![ScraperParam::Normal("anthro".into())];
        assert_eq!(
            build_url(&params, 0, false, &mut Site::R34).as_deref(),
            Some("https://api.rule34.xxx/index.php?page=dapi&s=post&q=index&json=1&fields=tag_info&limit=100&tags=anthro&pid=0")
        );
        assert_eq!(
            build_url(&params, 0, false, &mut Site::BooruOrg("TBIB".into())).as_deref(),
            Some("https://tbib.org/index.php?page=dapi&s=post&q=index&json=1&limit=100&tags=anthro&pid=0")
        );
        assert_eq!(
            build_url(&params, 0, false, &mut Site::Yande).as_deref(),
            Some("https://yande.re/post.json?limit=100&tags=anthro&page=1")
        );
    }

    #[test]
    fn test_parse_tbib_json_response() {
        let body = r#"[{"directory":1836,"hash":"46c6e67de789689d45e79e4434d07de3","height":4093,"id":29004462,"image":"3d7e6d2ec119d121823990f768b3bf026b0ec34d.jpg","change":1795979471,"owner":"anonymous","parent_id":0,"rating":"explicit","sample":true,"tags":"absurd_res anthro felis artist:someone","width":2894}]"#;
        let data = ScraperDataReturn {
            job: PluginJob {
                site: "booru.org".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        let out = parser_call_impl(
            body,
            "https://tbib.org/index.php?page=dapi&s=post&q=index&json=1&limit=100",
            &data,
        );
        assert_eq!(out.len(), 1);
        match &out[0] {
            ScraperReturn::Data(obj) => {
                assert_eq!(obj.files.len(), 1);
                let file = obj.files.iter().next().unwrap();
                assert_eq!(
                    file.hash,
                    vec![HashesSupported::Md5(
                        "46c6e67de789689d45e79e4434d07de3".into()
                    )]
                );
                assert!(matches!(
                    &file.source,
                    Some(FileSource::Url(u)) if u == "https://tbib.org/images/1836/3d7e6d2ec119d121823990f768b3bf026b0ec34d.jpg"
                ));
                let tags = &file.tag_list[0].tags;
                assert!(tags.iter().any(|t| t.tag.name == "29004462"
                    && t.tag.namespace.name == "TBIB_Id"));
                assert!(tags.iter().any(|t| t.tag.name == "explicit"
                    && t.tag.namespace.name == "TBIB_Rating"));
                assert!(tags.iter().any(|t| t.tag.name == "anthro"
                    && t.tag.namespace.name == "TBIB_General"));
                assert!(tags.iter().any(|t| t.tag.name == "felis"
                    && t.tag.namespace.name == "TBIB_General"));
                assert!(tags.iter().any(|t| t.tag.name == "someone"
                    && t.tag.namespace.name == "TBIB_Artist"));
            }
            other => panic!("expected Data, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_moebooru_json_response() {
        let body = r#"[{"id":1273366,"tags":"cameltoe ryo_(botsugo)","created_at":1795978125,"updated_at":1795978125,"change":6574674,"source":"https://www.pixiv.net/artworks/150506974","md5":"6181f529a8cee739d650adaf6a28721d","file_url":"https://files.yande.re/image/6181f529a8cee739d650adaf6a28721d/test.jpg","rating":"q","parent_id":null}]"#;
        let data = ScraperDataReturn {
            job: PluginJob {
                site: "yande.re".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        let out = parser_call_impl(
            body,
            "https://yande.re/post.json?limit=100&tags=test&page=1",
            &data,
        );
        assert_eq!(out.len(), 1);
        match &out[0] {
            ScraperReturn::Data(obj) => {
                let file = obj.files.iter().next().unwrap();
                assert_eq!(
                    file.hash,
                    vec![HashesSupported::Md5(
                        "6181f529a8cee739d650adaf6a28721d".into()
                    )]
                );
                assert!(matches!(
                    &file.source,
                    Some(FileSource::Url(u)) if u == "https://files.yande.re/image/6181f529a8cee739d650adaf6a28721d/test.jpg"
                ));
                let tags = &file.tag_list[0].tags;
                assert!(tags.iter().any(|t| t.tag.name == "q"
                    && t.tag.namespace.name == "Yande_Rating"));
                assert!(tags.iter().any(|t| t.tag.name == "cameltoe"
                    && t.tag.namespace.name == "Yande_General"));
            }
            other => panic!("expected Data, got {other:?}"),
        }
    }
}
