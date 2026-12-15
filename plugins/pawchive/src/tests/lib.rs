//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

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
        drop_on_404: false,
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
        drop_on_404: false,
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
        drop_on_404: false,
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
