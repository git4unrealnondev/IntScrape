//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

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
        drop_on_404: false,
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
        drop_on_404: false,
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
        drop_on_404: false,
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
        drop_on_404: false,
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
