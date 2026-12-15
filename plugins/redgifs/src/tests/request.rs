//! Tests for the `request` module.
//!
//! Extracted from `request.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `request` module itself.

use super::*;

fn job(normals: &[&str]) -> PluginJob {
    PluginJob {
        param: normals
            .iter()
            .map(|value| ScraperParam::Normal((*value).to_string()))
            .collect(),
        ..Default::default()
    }
}

fn job_with_url(url: &str) -> PluginJob {
    PluginJob {
        param: vec![ScraperParam::Url(Url {
            url: url.to_string(),
            ..Default::default()
        })],
        ..Default::default()
    }
}

#[test]
fn parses_explicit_prefixes() {
    assert_eq!(
        request_from_params(&job(&["user:somebody"])),
        Some(PageKind::User)
    );
    assert_eq!(
        request_from_params(&job(&["niche:solo"])),
        Some(PageKind::Niche)
    );
    assert_eq!(
        request_from_params(&job(&["gif:Abc123"])),
        Some(PageKind::Gif)
    );
}

#[test]
fn bare_term_is_a_tag_search() {
    assert_eq!(
        request_from_params(&job(&["anal"])),
        Some(PageKind::Listing)
    );
}

#[test]
fn decomposes_site_urls() {
    for (url, expected) in [
        (
            "https://www.redgifs.com/watch/ShrillCourageousComet",
            PageKind::Gif,
        ),
        (
            "https://www.redgifs.com/ifr/ShrillCourageousComet",
            PageKind::Gif,
        ),
        ("https://www.redgifs.com/gifs/anal", PageKind::Listing),
        ("https://www.redgifs.com/users/somebody", PageKind::User),
        ("https://www.redgifs.com/niches/solo", PageKind::Niche),
        ("https://redgifs.com/search?query=anal", PageKind::Listing),
    ] {
        assert_eq!(
            request_from_params(&job_with_url(url)),
            Some(expected),
            "{url}"
        );
    }
}

#[test]
fn rejects_foreign_and_malformed_urls() {
    for url in [
        "https://example.com/gifs/abc",
        "not a url",
        "https://www.redgifs.com/",
        "",
    ] {
        assert_eq!(request_from_params(&job_with_url(url)), None, "{url}");
    }
}

#[test]
fn rejects_unusable_terms() {
    assert_eq!(request_from_params(&job(&[""])), None);
    assert_eq!(request_from_params(&job(&["   "])), None);
    assert_eq!(request_from_params(&job(&["gif:not a valid id"])), None);
    assert_eq!(request_from_params(&job(&["x".repeat(101).as_str()])), None);
    assert_eq!(request_from_params(&PluginJob::default()), None);
}

#[test]
fn user_data_kind_takes_priority() {
    let mut data = BTreeMap::new();
    data.insert(
        key::KIND.to_string(),
        PageKind::Gallery.as_str().to_string(),
    );
    assert_eq!(
        request_from_params(&PluginJob {
            user_data: data,
            ..Default::default()
        }),
        Some(PageKind::Gallery)
    );
}

#[test]
fn continuation_stops_at_the_chain_budget() {
    let template = BTreeMap::new();
    assert!(continuation(PageKind::Listing, &template, 1, Some(1000)).is_some());
    // Over the page budget even though redgifs reported thousands.
    assert!(continuation(PageKind::Listing, &template, 99, Some(5000)).is_none());
}

#[test]
fn continuation_stops_at_the_reported_last_page() {
    let template = BTreeMap::new();
    // `pages: 3` means pages 1..=3 exist, so a next_page of 3 is still
    // valid and 4 is not.
    assert!(continuation(PageKind::Listing, &template, 4, Some(3)).is_none());
    assert!(continuation(PageKind::Listing, &template, 3, Some(3)).is_some());
    assert!(continuation(PageKind::Listing, &template, 2, Some(3)).is_some());
}

#[test]
fn continuation_keeps_template_state() {
    let mut template = BTreeMap::new();
    template.insert(key::SEARCH.to_string(), "anal".to_string());

    let next = continuation(PageKind::Listing, &template, 2, Some(9)).unwrap();
    assert_eq!(
        next.job.user_data.get(key::SEARCH).map(String::as_str),
        Some("anal")
    );
    assert_eq!(
        next.job.user_data.get(key::PAGE).map(String::as_str),
        Some("2")
    );
}

#[test]
fn jobs_are_filed_under_the_plugin_site() {
    let job = job_for_gallery("gal-1", Vec::new()).job;
    assert_eq!(job.site, SITE);
    assert_eq!(job.priority, DEFAULT_PRIORITY);
    assert_eq!(
        job.user_data.get(key::KIND).map(String::as_str),
        Some("gallery")
    );
}

#[test]
fn useragent_is_descriptive() {
    // Redgifs rejects generic agents; assert the convention is kept.
    assert!(USER_AGENT.contains(':'));
    assert!(USER_AGENT.contains("IntScrape"));
}
