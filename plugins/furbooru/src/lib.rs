//! Furbooru plugin.
//!
//! Furbooru runs the Philomena engine (the same family as Derpibooru/e621) and
//! exposes a versioned JSON API under `/api/v1/json/...`. Image search is
//! `/api/v1/json/search/images?q=<query>&page=<n>&per_page=50` and answers with
//! `{"images": [image-response, ...]}`; a single image is
//! `/api/v1/json/images/<id>` answered as `{"image": image-response}`.
//!
//! The image-response `tags` field is a flat array of tag strings where
//! namespaced tags are formatted as `<namespace>:<name>` (e.g.
//! `artist:tukeso1`, `oc:ozzy`) and un-namespaced tags are plain strings.
//! Namespaced tags are routed to their corresponding `<Site>_<Namespace>`
//! (such as `<Site>_Artist`, `<Site>_Oc`, etc.) with the `<namespace>:` prefix
//! stripped, while un-namespaced tags land in `<Site>_General`. Files are
//! identified by `sha512_hash` and downloaded from `representations.full`.
//!
//! Triggered by adding a job whose site is `furbooru`:
//!
//! ```text
//! job add furbooru 'some search tags'
//! ```

use std::collections::HashSet;
use std::fmt;

use shared_types::{
    DEFAULT_PRIORITY, FileObject, FileSource, FileTagAction, GenericNamespaceObj, GlobalCallbacks,
    HashesSupported, LoginNeed, LoginType, PluginJob, PluginProperties, PluginTag,
    ScraperDataReturn, ScraperParam, ScraperReturn, StartupThreadType, Tag,
};

mod dump_import;

/// The single site this plugin handles.
pub enum Site {
    Furbooru,
    Derpibooru,
}

/// Tag namespace identifiers used by Furbooru. Namespaced tags from the live
/// API (`<namespace>:<name>`) and categorised tags from the dump populate the
/// specific category namespaces; un-namespaced tags populate `General`.
pub enum NsIdent {
    PostId,
    Rating,
    Sources,
    Description,
    Uploader,
    General,
    Artist,
    Contributor,
    Copyright,
    Character,
    Species,
    Oc,
    BodyType,
    Spoiler,
    ContentOfficial,
    Invalid,
    Meta,
    Lore,
    Director,
    Franchise,
}

impl fmt::Display for Site {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Site::Furbooru => write!(f, "Furbooru"),
            Site::Derpibooru => write!(f, "Derpibooru"),
        }
    }
}

impl Site {
    fn host(&self) -> &'static str {
        match self {
            Site::Furbooru => "furbooru.org",
            Site::Derpibooru => "derpibooru.org",
        }
    }

    pub(crate) fn from_job_site(job_site: &str) -> Site {
        match job_site.to_lowercase().as_str() {
            "derpi" | "derpibooru" | "derpibooru.org" => Site::Derpibooru,
            "furbooru" | "furbooru.org" => Site::Furbooru,
            _ => Site::Furbooru,
        }
    }
}

#[unsafe(no_mangle)]
fn get_plugin_info() -> shared_types::CVec<u8> {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(get_plugin_info_impl));
    match result {
        Ok(value) => shared_types::plugin_ffi::encode(&value),
        Err(_) => shared_types::plugin_ffi::encode(&Vec::<shared_types::Plugin>::new()),
    }
}

fn get_plugin_info_impl() -> Vec<shared_types::Plugin> {
    vec![shared_types::Plugin {
        name: "Furbooru".into(),
        properties: vec![
            PluginProperties::Ratelimit(1, std::time::Duration::from_secs(1)),
            PluginProperties::Sites(vec![
                "furbooru".into(),
                "Furbooru".into(),
                "furbooru.org".into(),
                "derpi".into(),
                "Derpi".into(),
                "derpibooru".into(),
                "Derpibooru".into(),
                "derpibooru.org".into(),
            ]),
            PluginProperties::JobNum(5),
            PluginProperties::Login((
                LoginNeed::Optional,
                LoginType::Api(
                    "Optional API key. Can be found in your account settings.".into(),
                    None,
                ),
            )),
        ],
        callbacks: vec![GlobalCallbacks::Start(StartupThreadType::Spawn)],
    }]
}

/// Runs the (setting-gated) pg_dump import. See dump_import.rs.
#[unsafe(no_mangle)]
pub fn on_start() {
    dump_import::run();
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer that
/// outlives the call (see `shared_types::plugin_ffi::decode`); `req..req +
/// req_len` must be valid for the call.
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

    let site = Site::from_job_site(&scraperdata.job.site);

    // Hard cap on pages walked for a single search (per_page = 50 -> ~37k
    // images). Furbooru asks clients not to scrape the whole site, so this
    // stays well short of the full corpus.
    let hardlimit = 751;

    let normal_params: Vec<_> = scraperdata
        .job
        .param
        .iter()
        .filter(|f| matches!(f, ScraperParam::Normal(_)))
        .cloned()
        .collect();
    let url_params: Vec<_> = scraperdata
        .job
        .param
        .iter()
        .filter(|f| matches!(f, ScraperParam::Url(_)))
        .cloned()
        .collect();
    let login_params: Vec<_> = scraperdata
        .job
        .param
        .iter()
        .filter(|f| matches!(f, ScraperParam::Login(_)))
        .cloned()
        .collect();

    if !normal_params.is_empty() {
        for i in 1..hardlimit {
            let mut temp_params = Vec::new();
            temp_params.extend(normal_params.clone());
            temp_params.extend(login_params.clone());
            let url = build_url(&temp_params, Some(i), &site);
            if let Some(url) = url {
                out.push(ScraperDataReturn {
                    job: PluginJob {
                        site: scraperdata.job.site.clone(),
                        priority: DEFAULT_PRIORITY - 2,
                        param: vec![ScraperParam::Url(shared_types::Url {
                            url,
                            ..Default::default()
                        })],
                        ..Default::default()
                    },
                    ..Default::default()
                });
            }
        }
    }

    // URL passthrough (e.g. a single image or a search URL the user supplied).
    for param in url_params.iter() {
        let mut temp_params = vec![param.clone()];
        temp_params.extend(login_params.clone());
        out.push(ScraperDataReturn {
            job: PluginJob {
                site: scraperdata.job.site.clone(),
                priority: DEFAULT_PRIORITY - 2,
                param: temp_params,
                ..Default::default()
            },
            ..Default::default()
        });
    }

    out
}

/// A decoded image search / image response body.
struct Payload<'a> {
    images: Option<Vec<&'a json::JsonValue>>,
}

/// Classifies a response body. `{"images": [...]}` for a search, `{"image": {
/// ... }}` for a single-image lookup, or a bare array/object.
fn classify_payload(payload: &json::JsonValue) -> Payload<'_> {
    if payload["images"].is_array() {
        return Payload {
            images: Some(payload["images"].members().collect()),
        };
    }
    if payload["image"].is_object() {
        return Payload {
            images: Some(vec![&payload["image"]]),
        };
    }
    if payload.is_object() && payload["id"].is_number() {
        return Payload {
            images: Some(vec![payload]),
        };
    }
    if payload.is_array() {
        return Payload {
            images: Some(payload.members().collect()),
        };
    }
    Payload { images: None }
}

#[unsafe(no_mangle)]
/// # Safety
///
/// Called by the host via `libloading` with a bitcode-encoded buffer that
/// outlives the call (see `shared_types::plugin_ffi::decode`).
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

    let site = Site::from_job_site(&scraperdata.job.site);

    let mut files = HashSet::new();
    let tags = HashSet::new();
    let jobs = HashSet::new();

    if let Ok(payload) = json::parse(text_input) {
        let classified = classify_payload(&payload);
        if let Some(images) = classified.images.filter(|images| !images.is_empty()) {
            for image in images {
                let mut tag_vec = Vec::new();

                // Post id.
                if let Some(id_val) = image["id"].as_u64() {
                    tag_vec.push(PluginTag {
                        tag: Tag {
                            name: id_val.to_string(),
                            namespace: nsobjplg(&NsIdent::PostId, &site),
                        },
                        ..Default::default()
                    });
                }

                // Rating (e.g. "safe", "questionable", "explicit").
                let mut has_rating = false;
                if let Some(rating) = image["rating"].as_str()
                    && !rating.is_empty()
                {
                    has_rating = true;
                    tag_vec.push(PluginTag {
                        tag: Tag {
                            name: rating.to_string(),
                            namespace: nsobjplg(&NsIdent::Rating, &site),
                        },
                        ..Default::default()
                    });
                }

                // Description.
                if let Some(desc) = image["description"].as_str()
                    && !desc.is_empty()
                {
                    tag_vec.push(PluginTag {
                        tag: Tag {
                            name: desc.to_string(),
                            namespace: nsobjplg(&NsIdent::Description, &site),
                        },
                        ..Default::default()
                    });
                }

                // Uploader.
                if let Some(uploader) = image["uploader"].as_str()
                    && !uploader.is_empty()
                {
                    tag_vec.push(PluginTag {
                        tag: Tag {
                            name: uploader.to_string(),
                            namespace: nsobjplg(&NsIdent::Uploader, &site),
                        },
                        ..Default::default()
                    });
                } else if let Some(uploader_id) = image["uploader_id"].as_u64() {
                    tag_vec.push(PluginTag {
                        tag: Tag {
                            name: uploader_id.to_string(),
                            namespace: nsobjplg(&NsIdent::Uploader, &site),
                        },
                        ..Default::default()
                    });
                }

                // Source URL(s).
                if let Some(source) = image["source_url"].as_str()
                    && !source.is_empty()
                {
                    tag_vec.push(PluginTag {
                        tag: Tag {
                            name: source.to_string(),
                            namespace: nsobjplg(&NsIdent::Sources, &site),
                        },
                        ..Default::default()
                    });
                }
                if image["source_urls"].is_array() {
                    for src in image["source_urls"].members() {
                        if let Some(source) = src.as_str()
                            && !source.is_empty()
                        {
                            tag_vec.push(PluginTag {
                                tag: Tag {
                                    name: source.to_string(),
                                    namespace: nsobjplg(&NsIdent::Sources, &site),
                                },
                                ..Default::default()
                            });
                        }
                    }
                }

                // Flat tag list -> parse `<namespace>:<name>` prefixes into their
                // corresponding namespaces, leaving un-namespaced tags in General.
                if image["tags"].is_array() {
                    for raw_tag in image["tags"].members() {
                        if let Some(tag_str) = raw_tag.as_str()
                            && !tag_str.is_empty()
                        {
                            let (ns, name) = parse_tag_namespace(tag_str);
                            if !has_rating
                                && matches!(ns, NsIdent::General)
                                && matches!(
                                    name.as_str(),
                                    "safe" | "suggestive" | "questionable" | "explicit"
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
                                        namespace: nsobjplg(&ns, &site),
                                    },
                                    ..Default::default()
                                });
                            }
                        }
                    }
                }

                // File: identify by sha512, download from representations.full.
                let hash = image["sha512_hash"].as_str();
                let source = image["representations"]["full"]
                    .as_str()
                    .map(|u| FileSource::Url(u.to_string()));

                if let Some(hash) = hash {
                    files.insert(FileObject {
                        source,
                        hash: vec![HashesSupported::Sha512(hash.to_string())],
                        tag_list: vec![FileTagAction {
                            tags: tag_vec,
                            ..Default::default()
                        }],
                        skip_if: vec![],
                    });
                }
            }
        }
    }

    shared_types::helpers::finalize(files, tags, jobs)
}

/// Builds a search URL for the given page.
pub(crate) fn build_url(
    params: &[shared_types::ScraperParam],
    pagenum: Option<u64>,
    site: &Site,
) -> Option<String> {
    if params.is_empty() {
        return None;
    }

    let login_info = params.iter().find_map(|p| {
        if let shared_types::ScraperParam::Login(shared_types::LoginType::Api(_, Some(key))) = p {
            Some(key)
        } else {
            None
        }
    });

    let query: Vec<&str> = params
        .iter()
        .filter_map(|p| {
            if let shared_types::ScraperParam::Normal(tag) = p {
                Some(tag.as_str())
            } else {
                None
            }
        })
        .collect();

    if query.is_empty() {
        return None;
    }

    let mut url = format!(
        "https://{}/api/v1/json/search/images?q={}",
        site.host(),
        query.join("+")
    );
    if let Some(key) = login_info {
        url += &format!("&key={key}");
    }
    if let Some(pagenum) = pagenum {
        url += &format!("&page={pagenum}");
    }

    Some(url)
}

fn nsobjplg(name: &NsIdent, site: &Site) -> GenericNamespaceObj {
    let site_str = site.to_string();

    let (suffix, desc): (&str, String) = match name {
        NsIdent::PostId => (
            "Id",
            format!("Post id used by {site_str} to uniquely identify a post."),
        ),
        NsIdent::Rating => ("Rating", "The rating of the file.".to_string()),
        NsIdent::Sources => ("Sources", "The source URL of the file.".to_string()),
        NsIdent::Description => ("Description", "The description of a file.".to_string()),
        NsIdent::Uploader => ("Uploader", "The user who uploaded the file.".to_string()),
        NsIdent::General => ("General", format!("General namespace for {site_str}.")),
        NsIdent::Artist => ("Artist", "The artist of the work.".to_string()),
        NsIdent::Contributor => ("Contributor", "A contributor to the work.".to_string()),
        NsIdent::Copyright => ("Copyright", "The copyright/franchise of the work.".to_string()),
        NsIdent::Character => ("Character", "A character in the work.".to_string()),
        NsIdent::Species => ("Species", "The species depicted.".to_string()),
        NsIdent::Oc => ("Oc", "An original character depicted.".to_string()),
        NsIdent::BodyType => ("BodyType", "The body type depicted.".to_string()),
        NsIdent::Spoiler => ("Spoiler", "A spoiler tag for the work.".to_string()),
        NsIdent::ContentOfficial => (
            "ContentOfficial",
            "Official content from the franchise.".to_string(),
        ),
        NsIdent::Invalid => ("Invalid", "An invalid tag.".to_string()),
        NsIdent::Meta => ("Meta", "A meta tag.".to_string()),
        NsIdent::Lore => ("Lore", "A lore tag.".to_string()),
        NsIdent::Director => ("Director", "The director of the work.".to_string()),
        NsIdent::Franchise => ("Franchise", "The franchise of the work.".to_string()),
    };

    GenericNamespaceObj {
        name: format!("{site_str}_{suffix}"),
        description: Some(desc),
    }
}

/// Maps a Philomena tag category string to its namespace identity. Unknown or
/// empty categories fall back to General.
pub(crate) fn category_ident(category: &str) -> NsIdent {
    match category.trim().to_ascii_lowercase().as_str() {
        "artist" | "origin" => NsIdent::Artist,
        "contributor" => NsIdent::Contributor,
        "copyright" => NsIdent::Copyright,
        "character" => NsIdent::Character,
        "species" => NsIdent::Species,
        "oc" => NsIdent::Oc,
        "body-type" | "body_type" => NsIdent::BodyType,
        "spoiler" => NsIdent::Spoiler,
        "content-official" | "content_official" => NsIdent::ContentOfficial,
        "invalid" => NsIdent::Invalid,
        "meta" => NsIdent::Meta,
        "lore" => NsIdent::Lore,
        "director" => NsIdent::Director,
        "franchise" => NsIdent::Franchise,
        _ => NsIdent::General,
    }
}

/// Splits a Philomena API tag string (`<namespace>:<name>`) into its namespace
/// and stripped tag name. Un-namespaced tags (including non-category colons
/// like `1:1`) remain in `General` with the full string intact.
pub(crate) fn parse_tag_namespace(raw_tag: &str) -> (NsIdent, String) {
    if let Some((prefix, rest)) = raw_tag.split_once(':')
        && !prefix.is_empty()
        && !rest.is_empty()
    {
        let ns = category_ident(prefix);
        if !matches!(ns, NsIdent::General) {
            return (ns, rest.to_string());
        }
    }
    (NsIdent::General, raw_tag.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_url_shape() {
        let site = Site::Furbooru;
        let params = vec![ScraperParam::Normal("safe".into())];
        let url = build_url(&params, Some(2), &site).unwrap();
        assert_eq!(
            url,
            "https://furbooru.org/api/v1/json/search/images?q=safe&page=2"
        );
    }

    #[test]
    fn build_url_with_key() {
        let site = Site::Furbooru;
        let params = vec![
            ScraperParam::Normal("safe".into()),
            ScraperParam::Login(shared_types::LoginType::Api(
                "user".into(),
                Some("secret".into()),
            )),
        ];
        let url = build_url(&params, None, &site).unwrap();
        assert_eq!(
            url,
            "https://furbooru.org/api/v1/json/search/images?q=safe&key=secret"
        );
    }

    #[test]
    fn test_parse_tag_namespace() {
        assert!(matches!(
            parse_tag_namespace("artist:tukeso1"),
            (NsIdent::Artist, ref s) if s == "tukeso1"
        ));
        assert!(matches!(
            parse_tag_namespace("origin:punkpega"),
            (NsIdent::Artist, ref s) if s == "punkpega"
        ));
        assert!(matches!(
            parse_tag_namespace("oc:ozzy"),
            (NsIdent::Oc, ref s) if s == "ozzy"
        ));
        assert!(matches!(
            parse_tag_namespace("species:dragon"),
            (NsIdent::Species, ref s) if s == "dragon"
        ));
        assert!(matches!(
            parse_tag_namespace("spoiler:foobar"),
            (NsIdent::Spoiler, ref s) if s == "foobar"
        ));
        assert!(matches!(
            parse_tag_namespace("body-type:anthro"),
            (NsIdent::BodyType, ref s) if s == "anthro"
        ));
        assert!(matches!(
            parse_tag_namespace("content-official:show"),
            (NsIdent::ContentOfficial, ref s) if s == "show"
        ));
        assert!(matches!(
            parse_tag_namespace("1:1"),
            (NsIdent::General, ref s) if s == "1:1"
        ));
        assert!(matches!(
            parse_tag_namespace("oc only"),
            (NsIdent::General, ref s) if s == "oc only"
        ));
    }

    #[test]
    fn parses_image_search_response() {
        let body = r#"{"images":[{"id":624310,"sha512_hash":"abc123","representations":{"full":"https://cdn.example/full.png"},"source_url":"https://src.example/x","description":"desc","uploader":"bob","rating":"safe","tags":["safe","wolf","anthro","artist:tukeso1","oc:kaya (witchtaunter)","1:1"]}]}"#;
        let data = ScraperDataReturn::default();
        let out = parser_call_impl(body, "https://furbooru.org/api/v1/json/search/images?q=x", &data);
        assert_eq!(out.len(), 1);
        match &out[0] {
            ScraperReturn::Data(obj) => {
                assert_eq!(obj.files.len(), 1);
                let file = obj.files.iter().next().unwrap();
                assert_eq!(file.hash.len(), 1);
                assert!(matches!(file.hash[0], HashesSupported::Sha512(_)));
                let tags = &file.tag_list[0].tags;
                assert!(tags.iter().any(|t| t.tag.name == "tukeso1"
                    && t.tag.namespace.name == "Furbooru_Artist"));
                assert!(tags.iter().any(|t| t.tag.name == "kaya (witchtaunter)"
                    && t.tag.namespace.name == "Furbooru_Oc"));
                assert!(tags.iter().any(|t| t.tag.name == "1:1"
                    && t.tag.namespace.name == "Furbooru_General"));
                assert!(tags.iter().any(|t| t.tag.name == "wolf"
                    && t.tag.namespace.name == "Furbooru_General"));
                assert!(tags.iter().any(|t| t.tag.name == "safe"
                    && t.tag.namespace.name == "Furbooru_Rating"));
            }
            other => panic!("expected Data, got {other:?}"),
        }
    }

    #[test]
    fn parses_image_search_response_null_rating() {
        let body = r#"{"images":[{"id":624311,"sha512_hash":"def456","representations":{"full":"https://cdn.example/full2.png"},"source_urls":["https://src.example/y"],"uploader_id":42,"rating":null,"tags":["questionable","oc_only","artist:someone"]}]}"#;
        let data = ScraperDataReturn::default();
        let out = parser_call_impl(body, "https://furbooru.org/api/v1/json/search/images?q=y", &data);
        assert_eq!(out.len(), 1);
        match &out[0] {
            ScraperReturn::Data(obj) => {
                let file = obj.files.iter().next().unwrap();
                let tags = &file.tag_list[0].tags;
                assert!(tags.iter().any(|t| t.tag.name == "questionable"
                    && t.tag.namespace.name == "Furbooru_Rating"));
                assert!(tags.iter().any(|t| t.tag.name == "someone"
                    && t.tag.namespace.name == "Furbooru_Artist"));
                assert!(tags.iter().any(|t| t.tag.name == "oc_only"
                    && t.tag.namespace.name == "Furbooru_General"));
                assert!(tags.iter().any(|t| t.tag.name == "https://src.example/y"
                    && t.tag.namespace.name == "Furbooru_Sources"));
            }
            other => panic!("expected Data, got {other:?}"),
        }
    }
}