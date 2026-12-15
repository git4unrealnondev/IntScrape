//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;
use shared_types::ScraperParam;

#[test]
fn site_resolution_and_hosts() {
    for alias in ["e6", "e621", "e621.com", "E621"] {
        assert!(matches!(Site::from_job_site(alias), Site::E6), "{alias}");
    }
    for alias in ["e6ai", "E6AI", "e6ai.com", "unknown"] {
        assert!(matches!(Site::from_job_site(alias), Site::E6AI), "{alias}");
    }
    for alias in ["blep", "Blep", "blep.art", "BLEP.ART"] {
        assert!(matches!(Site::from_job_site(alias), Site::Blep), "{alias}");
    }
    for alias in ["floofgens", "FloofGens", "floofgens.net", "FLOOFGENS.NET"] {
        assert!(
            matches!(Site::from_job_site(alias), Site::FloofGens),
            "{alias}"
        );
    }
    assert_eq!(Site::E6.host(), "e621.net");
    assert_eq!(Site::E6AI.host(), "e6ai.net");
    assert_eq!(Site::Blep.host(), "blep.art");
    assert_eq!(Site::FloofGens.host(), "floofgens.net");
    assert_eq!(Site::E6.cdn_host(), "static1.e621.net");
    assert_eq!(Site::E6AI.cdn_host(), "static1.e6ai.net");
    assert_eq!(Site::Blep.cdn_host(), "cdn.blep.art");
    assert_eq!(Site::FloofGens.cdn_host(), "static1.floofgens.net");
    assert_eq!(Site::Blep.to_string(), "Blep");
    assert_eq!(Site::FloofGens.to_string(), "FloofGens");
}

#[test]
fn blep_build_url_and_namespaces() {
    let params = vec![ScraperParam::Normal("anthro".into())];
    assert_eq!(
        build_url(&params, Some(2), &Site::Blep).as_deref(),
        Some("https://blep.art/posts.json?tags=anthro&page=2")
    );
    assert_eq!(
        build_url(&params, None, &Site::E6).as_deref(),
        Some("https://e621.net/posts.json?tags=anthro&mode=extended")
    );
    assert_eq!(
        build_url(&params, None, &Site::E6AI).as_deref(),
        Some("https://e6ai.net/posts.json?tags=anthro")
    );
    assert_eq!(
        build_url(&params, Some(2), &Site::FloofGens).as_deref(),
        Some("https://floofgens.net/posts.json?tags=anthro&mode=extended&page=2")
    );
    assert_eq!(nsobjplg(&NsIdent::PostId, &Site::Blep).name, "Blep_Id");
    assert_eq!(
        nsobjplg(&NsIdent::General, &Site::Blep).name,
        "Blep_General"
    );
}

#[test]
fn build_url_keeps_login_params() {
    let params = vec![
        ScraperParam::Login(shared_types::LoginType::Api(
            "user".into(),
            Some("key".into()),
        )),
        ScraperParam::Normal("anthro".into()),
    ];

    assert_eq!(
        build_url(&params, None, &Site::E6).as_deref(),
        Some("https://e621.net/posts.json?api_key=user&login=key&tags=anthro&mode=extended")
    );
}

/// Shape of `https://e621.net/posts.json?tags=...&mode=extended` as of the
/// 2026 API change: a bare array, `files` instead of `file`, and a
/// category map under `tags`.
const E6_POST: &str = r#"{
    "id":6243578,
    "rating":"e",
    "description":"Back Alley",
    "sources":["https://www.furaffinity.net/user/rozalid"],
    "pools":[54993],
    "relationships":{"parent_id":null,"children":[]},
    "tags":{"general":["anthro"],"artist":["rozalid"],"species":["naga"]},
    "files":{
        "meta":{"md5":"3b90e3cc3ddbcd681cf41288cf41477d","ext":"png"},
        "original":{"url":"https://static1.e621.net/data/3b/90/3b90e3cc3ddbcd681cf41288cf41477d.png"}
    }
}"#;

fn parse_e6(payload: &str) -> Vec<shared_types::ScraperReturn> {
    let scraperdata = shared_types::ScraperDataReturn {
        drop_on_404: false,
        job: shared_types::PluginJob {
            site: "e621".into(),
            ..Default::default()
        },
        ..Default::default()
    };

    parser_call_impl(payload, "https://e621.net/posts.json", &scraperdata)
}

fn parsed_data(payload: &str) -> shared_types::ScraperObject {
    let out = parse_e6(payload);
    let ScraperReturn::Data(data) = &out[0] else {
        panic!("expected parsed data, got {out:?}");
    };
    data.clone()
}

fn parsed_names(payload: &str) -> Vec<(String, String)> {
    let data = parsed_data(payload);

    data.files
        .iter()
        .flat_map(|file| file.tag_list.iter())
        .flat_map(|action| action.tags.iter())
        .map(|plugin_tag| &plugin_tag.tag)
        .chain(data.tags.iter().map(|plugin_tag| &plugin_tag.tag))
        .map(|tag| (tag.name.clone(), tag.namespace.name.clone()))
        .collect()
}

#[test]
fn parses_a_current_e621_post() {
    let names = parsed_names(&format!("[{E6_POST}]"));

    assert!(names.contains(&("6243578".into(), "E621_Id".into())));
    assert!(names.contains(&("e".into(), "E621_Rating".into())));
    assert!(names.contains(&("anthro".into(), "E621_General".into())));
    assert!(names.contains(&("rozalid".into(), "E621_Artist".into())));
    assert!(names.contains(&("naga".into(), "E621_Species".into())));
    assert!(names.contains(&(
        "https://www.furaffinity.net/user/rozalid".into(),
        "E621_Sources".into()
    )));

    let data = parsed_data(&format!("[{E6_POST}]"));
    assert_eq!(data.files.len(), 1);
    let file = data.files.iter().next().unwrap();
    assert_eq!(
        file.hash,
        vec![HashesSupported::Md5(
            "3b90e3cc3ddbcd681cf41288cf41477d".into()
        )]
    );
    assert!(matches!(
        &file.source,
        Some(FileSource::Url(url)) if url == "https://static1.e621.net/data/3b/90/3b90e3cc3ddbcd681cf41288cf41477d.png"
    ));
}

#[test]
fn parses_a_current_e621_pool_list() {
    // `pools.json` also answers with a bare array now.
    let payload = r#"[{
        "id":54993,
        "name":"Rozalid's AD Chat",
        "description":"Community sketches",
        "created_at":"2026-03-12T07:59:43.507-04:00",
        "updated_at":"2026-11-17T17:35:12.472-05:00",
        "post_ids":[6255088,6243578]
    }]"#;

    let names = parsed_names(payload);

    // `Pool_Id` is attached as a relation context rather than a
    // standalone tag, so only the pool metadata shows up here.
    assert!(names.contains(&("Rozalid's AD Chat".into(), "E621_Pool_Name".into())));
    assert!(names.contains(&("Community sketches".into(), "E621_Pool_Description".into())));
    assert!(names.contains(&("0".into(), "E621_Pool_Position".into())));
    assert!(names.contains(&("1".into(), "E621_Pool_Position".into())));
}

#[test]
fn parses_a_post_without_a_file_url() {
    // Deleted/absent originals still carry the md5 + ext; the parser
    // rebuilds the CDN URL from them.
    let payload = r#"[{
        "id":1,
        "rating":"s",
        "relationships":{"parent_id":null,"children":[]},
        "tags":{"general":["anthro"]},
        "files":{"meta":{"md5":"3b90e3cc3ddbcd681cf41288cf41477d","ext":"png"}}
    }]"#;

    let data = parsed_data(payload);
    let file = data.files.iter().next().unwrap();
    assert!(matches!(
        &file.source,
        Some(FileSource::Url(url)) if url == "https://static1.e621.net/data/3b/90/3b90e3cc3ddbcd681cf41288cf41477d.png"
    ));
}

#[test]
fn falls_back_to_general_tags_without_categories() {
    // Default (non-extended) e621 mode returns a flat tag array.
    let payload = r#"[{
        "id":1,
        "rating":"s",
        "relationships":{"parent_id":null,"children":[]},
        "tags":["anthro","naga"],
        "files":{"meta":{"md5":"3b90e3cc3ddbcd681cf41288cf41477d","ext":"png"}}
    }]"#;

    let names = parsed_names(payload);

    assert!(names.contains(&("anthro".into(), "E621_General".into())));
    assert!(names.contains(&("naga".into(), "E621_General".into())));
}

#[test]
fn parses_a_floofgens_post() {
    // Shape of `https://floofgens.net/posts.json?...&mode=extended`
    // (Danbooru API with the category map). Without `mode=extended`
    // floofgens returns a flat `tags` array and every tag lands in the
    // general namespace — see `build_url`/`needs_extended_mode`.
    let payload = r#"{"posts":[{
        "id":193990,
        "rating":"e",
        "description":"https://t.me/comet_yiff",
        "sources":["https://t.me/comet_yiff"],
        "pools":[],
        "relationships":{"parent_id":null,"children":[]},
        "tags":{"general":["anthro"],"artist":["comet_husky"],"species":["canine"]},
        "file":{
            "md5":"848cb7cb765bad40a02b7fbf47b95316",
            "ext":"png",
            "url":"https://static1.floofgens.net/data/84/8c/848cb7cb765bad40a02b7fbf47b95316.png"
        }
    }]}"#;
    let scraperdata = shared_types::ScraperDataReturn {
        drop_on_404: false,
        job: shared_types::PluginJob {
            site: "floofgens".into(),
            ..Default::default()
        },
        ..Default::default()
    };

    let out = parser_call_impl(payload, "https://floofgens.net/posts.json", &scraperdata);
    let ScraperReturn::Data(data) = &out[0] else {
        panic!("expected parsed data, got {out:?}");
    };

    assert_eq!(data.files.len(), 1);
    let file = data.files.iter().next().unwrap();
    assert_eq!(
        file.hash,
        vec![HashesSupported::Md5(
            "848cb7cb765bad40a02b7fbf47b95316".into()
        )]
    );
    assert!(matches!(
        &file.source,
        Some(FileSource::Url(url)) if url == "https://static1.floofgens.net/data/84/8c/848cb7cb765bad40a02b7fbf47b95316.png"
    ));

    let names: Vec<(String, String)> = file.tag_list[0]
        .tags
        .iter()
        .map(|plugin_tag| {
            (
                plugin_tag.tag.name.clone(),
                plugin_tag.tag.namespace.name.clone(),
            )
        })
        .collect();
    assert!(names.contains(&("193990".into(), "FloofGens_Id".into())));
    assert!(names.contains(&("e".into(), "FloofGens_Rating".into())));
    assert!(names.contains(&("anthro".into(), "FloofGens_General".into())));
    assert!(names.contains(&("comet_husky".into(), "FloofGens_Artist".into())));
    assert!(names.contains(&("canine".into(), "FloofGens_Species".into())));
    assert!(names.contains(&("https://t.me/comet_yiff".into(), "FloofGens_Sources".into())));
}

#[test]
fn ingested_pool_ids_parse_from_timestamp_names() {
    let ids = ingested_pool_ids_from_names(
        [
            "42_1700000000",
            "42_1700003600",
            "7_1699990000",
            "no-underscore-or-number",
            "9_",
        ]
        .into_iter(),
    );
    assert_eq!(
        ids,
        std::collections::HashSet::from([
            "42".to_string(),
            "7".to_string(),
            "9".to_string()
        ])
    );
}
