//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;

fn job(params: Vec<shared_types::ScraperParam>) -> ScraperDataReturn {
    ScraperDataReturn {
        drop_on_404: false,
        job: shared_types::PluginJob {
            site: request::SITE.to_string(),
            param: params,
            ..Default::default()
        },
        skip_conditions: Vec::new(),
    }
}

fn normal(value: &str) -> shared_types::ScraperParam {
    shared_types::ScraperParam::Normal(value.to_string())
}

fn user_data_of(data: &ScraperDataReturn) -> std::collections::BTreeMap<String, String> {
    data.job.user_data.clone()
}

#[test]
fn plugin_registers_site_and_user_agent() {
    let plugins = get_plugin_info_impl();
    let plugin = &plugins[0];
    assert_eq!(plugin.name, "Redgifs");

    let sites = plugin
        .properties
        .iter()
        .find_map(|property| match property {
            PluginProperties::Sites(sites) => Some(sites.clone()),
            _ => None,
        });
    assert!(sites.is_some_and(|sites| sites.contains(&"redgifs.com".to_string())));

    assert!(plugin.properties.iter().any(|property| matches!(
        property,
        PluginProperties::Modifier(shared_types::TargetModifier {
            modifier: shared_types::DownloadModifiers::Useragent(_),
            ..
        })
    )));
}

#[test]
fn url_dump_seeds_the_first_listing_page() {
    let out = url_dump_impl(&job(vec![normal("anal")]));
    assert_eq!(out.len(), 1);
    let data = user_data_of(&out[0]);
    assert_eq!(data.get(key::KIND).map(String::as_str), Some("listing"));
    assert_eq!(data.get(key::SEARCH).map(String::as_str), Some("anal"));
    assert_eq!(data.get(key::PAGE).map(String::as_str), Some("1"));
    assert_eq!(out[0].job.site, request::SITE);
}

#[test]
fn url_dump_strips_prefixes_into_the_right_slot() {
    let data = user_data_of(&url_dump_impl(&job(vec![normal("user:somebody")]))[0]);
    assert_eq!(data.get(key::KIND).map(String::as_str), Some("user"));
    assert_eq!(data.get(key::USER).map(String::as_str), Some("somebody"));

    let data = user_data_of(&url_dump_impl(&job(vec![normal("niche:solo")]))[0]);
    assert_eq!(data.get(key::KIND).map(String::as_str), Some("niche"));
    assert_eq!(data.get(key::SEARCH).map(String::as_str), Some("solo"));

    let data = user_data_of(&url_dump_impl(&job(vec![normal("gif:Abc123")]))[0]);
    assert_eq!(data.get(key::KIND).map(String::as_str), Some("gif"));
    assert_eq!(data.get(key::GIF_ID).map(String::as_str), Some("Abc123"));
}

#[test]
fn url_dump_reads_a_site_url() {
    let out = url_dump_impl(&job(vec![shared_types::ScraperParam::Url(
        shared_types::Url {
            url: "https://www.redgifs.com/watch/ShrillCourageousComet".to_string(),
            ..Default::default()
        },
    )]));
    let data = user_data_of(&out[0]);
    assert_eq!(data.get(key::KIND).map(String::as_str), Some("gif"));
    assert_eq!(
        data.get(key::GIF_ID).map(String::as_str),
        Some("ShrillCourageousComet")
    );
}

#[test]
fn url_dump_passes_a_continuation_through_unchanged() {
    let mut user_data = std::collections::BTreeMap::new();
    user_data.insert(key::KIND.to_string(), "listing".to_string());
    user_data.insert(key::SEARCH.to_string(), "anal".to_string());
    user_data.insert(key::PAGE.to_string(), "4".to_string());

    let out = url_dump_impl(&ScraperDataReturn {
        drop_on_404: false,
        job: shared_types::PluginJob {
            site: request::SITE.to_string(),
            user_data,
            ..Default::default()
        },
        skip_conditions: Vec::new(),
    });

    assert_eq!(out.len(), 1);
    let data = user_data_of(&out[0]);
    assert_eq!(data.get(key::PAGE).map(String::as_str), Some("4"));
    assert_eq!(data.get(key::SEARCH).map(String::as_str), Some("anal"));
}

#[test]
fn url_dump_produces_nothing_for_an_unusable_job() {
    assert!(url_dump_impl(&job(Vec::new())).is_empty());
    assert!(url_dump_impl(&job(vec![normal("gif:not a valid id")])).is_empty());
}

#[test]
fn listing_request_builds_the_documented_endpoints() {
    let mut user_data = std::collections::BTreeMap::new();
    user_data.insert(key::SEARCH.to_string(), "Anal Creampie".to_string());
    let (path, query) = listing_request(PageKind::Listing, &user_data).unwrap();
    assert_eq!(path, "/v2/gifs/search");
    assert!(
        query
            .iter()
            .any(|(key, value)| *key == "search_text" && value == "Anal Creampie")
    );

    user_data.clear();
    user_data.insert(key::USER.to_string(), "Somebody".to_string());
    let (path, _) = listing_request(PageKind::User, &user_data).unwrap();
    assert_eq!(path, "/v2/users/somebody/search");

    user_data.clear();
    user_data.insert(key::SEARCH.to_string(), "Solo".to_string());
    let (path, _) = listing_request(PageKind::Niche, &user_data).unwrap();
    assert_eq!(path, "/v2/niches/solo/gifs");
}

#[test]
fn listing_request_rejects_missing_terms() {
    let empty = std::collections::BTreeMap::new();
    assert!(listing_request(PageKind::Listing, &empty).is_err());
    assert!(listing_request(PageKind::User, &empty).is_err());
    assert!(listing_request(PageKind::Niche, &empty).is_err());
    // Non-listing kinds are not listing endpoints.
    assert!(listing_request(PageKind::Gif, &empty).is_err());
}

#[test]
fn non_listing_kinds_are_not_listing_endpoints() {
    let mut user_data = std::collections::BTreeMap::new();
    user_data.insert(key::GIF_ID.to_string(), "abc".to_string());
    assert!(listing_request(PageKind::Gallery, &user_data).is_err());
}

#[test]
fn parser_call_returns_nothing_without_a_kind() {
    let out = parser_call_impl("", "", &job(Vec::new()));
    assert!(matches!(out[0], shared_types::ScraperReturn::Nothing));
}

#[test]
fn json_token_field_extracts_the_bearer() {
    assert_eq!(
        json_token_field(r#"{"token":"abc.def.ghi"}"#).as_deref(),
        Some("abc.def.ghi")
    );
    assert!(json_token_field("not json").is_none());
    assert!(json_token_field(r#"{"addr":"x"}"#).is_none());
}

#[test]
fn summaries_are_short_and_single_line() {
    let long = "x".repeat(5000);
    let summary = summarize(&long);
    assert!(summary.chars().count() <= 201);
    assert!(summary.ends_with('…'));
    assert_eq!(summarize("  hi  "), "hi");
}

#[test]
fn term_from_url_handles_shapes_and_rejects_foreign() {
    assert_eq!(
        term_from_url("https://www.redgifs.com/watch/Abc123").as_deref(),
        Some("Abc123")
    );
    assert_eq!(
        term_from_url("https://redgifs.com/users/somebody").as_deref(),
        Some("somebody")
    );
    assert_eq!(
        term_from_url("https://redgifs.com/search?query=anal&x=1").as_deref(),
        Some("anal")
    );
    assert!(term_from_url("https://example.com/watch/Abc123").is_none());
    assert!(term_from_url("https://redgifs.com/").is_none());
}
