//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;
use std::collections::BTreeMap;

fn job_with_params(params: Vec<ScraperParam>) -> ScraperDataReturn {
    ScraperDataReturn {
        drop_on_404: false,
        job: PluginJob {
            site: "4chan".to_string(),
            param: params,
            ..Default::default()
        },
        skip_conditions: Vec::new(),
    }
}

#[test]
fn catalog_search_jobs_do_not_drop_on_404() {
    let out = url_dump_impl(&job_with_params(vec![
        ScraperParam::Normal("g".to_string()),
        ScraperParam::Normal("test".to_string()),
    ]));
    assert_eq!(out.len(), 1);
    assert!(!out[0].drop_on_404);
    match &out[0].job.param[0] {
        ScraperParam::Url(url) => assert!(url.url.ends_with("/g/catalog.json")),
        other => panic!("expected catalog url, got {other:?}"),
    }
}

#[test]
fn passthrough_thread_urls_drop_on_404_but_catalogs_do_not() {
    for (url, expected) in [
        ("https://a.4cdn.org/g/thread/123456.json", true),
        ("https://a.4cdn.org/g/catalog.json", false),
    ] {
        let out = url_dump_impl(&job_with_params(vec![ScraperParam::Url(Url {
            url: url.to_string(),
            ..Default::default()
        })]));
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].drop_on_404, expected, "url: {url}");
    }
}

#[test]
fn catalog_emitted_thread_jobs_drop_on_404() {
    let mut data = job_with_params(vec![ScraperParam::Url(Url {
        url: "https://a.4cdn.org/g/catalog.json".to_string(),
        ..Default::default()
    })]);
    data.job.user_data = BTreeMap::from([
        ("board_code".to_string(), "g".to_string()),
        ("search_term".to_string(), "*".to_string()),
    ]);
    let payload = r#"[{"threads":[{"no":111,"sub":"hello"}]}]"#;
    let out = parser_call_impl(payload, "https://a.4cdn.org/g/catalog.json", &data);
    let mut found = false;
    for result in &out {
        if let ScraperReturn::Data(object) = result {
            for job in &object.jobs {
                assert!(job.drop_on_404, "thread jobs must drop on 404");
                found = true;
            }
        }
    }
    assert!(found, "catalog payload must emit a thread job");
}
