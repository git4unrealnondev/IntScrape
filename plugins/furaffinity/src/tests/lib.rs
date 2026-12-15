//! Tests for the `lib` module.
//!
//! Extracted from `lib.rs` so the production file stays focused on the
//! implementation; `use super::*` here is the `lib` module itself.

use super::*;
use shared_types::PluginJob;

// Minimal stand-in for a real /view/ page: same selectors and shape as
// https://www.furaffinity.net/view/66953097/
const SUBMISSION_HTML: &str = r#"
<html><head>
  <meta property="og:image" content="https://t.furaffinity.net/66953097@600-1793980398.jpg" />
  <meta name="twitter:data2" content="General" />
</head><body>
  <img id="submissionImg" data-fullview-src="//d.furaffinity.net/art/yggiiggy/1793980398/1793980398.yggiiggy_11-3-26_armor.jpg"
       data-preview-src="//t.furaffinity.net/66953097@600-1793980398.jpg"
       src="//d.furaffinity.net/art/yggiiggy/1793980398/1793980398.yggiiggy_11-3-26_armor.jpg" />
  <div class="submission-description-artist">
    <a href="/user/yggiiggy/" class="c-avatarFrameCapable"><img class="avatar" /></a>
    <div class="submission-title"><h2>Modular Space suit</h2></div>
    <span class="c-usernameBlockSimple"><a href="/user/yggiiggy/"><span class="c-usernameBlockSimple__displayName">Speccychicken</span></a></span>
    <span class="popup_date" data-time="1793980398">5 hours ago</span>
  </div>
  <div class="submission-description-text user-submitted-links">Space suit with modularity</div>
  <div class="submission-page-stats"><div class="font-large inline c-contentRating--general">General</div></div>
  <div class="submission-content-stats">
    <span class="highlight"><span>Category</span><span>Theme</span><span>Species</span><span>Resolution</span><span>File Size</span></span>
    <span><span>All</span><span>All</span><span>Unspecified / Any</span><span>1200 x 960</span><span>632.9 kB</span></span>
  </div>
  <div class="submission-tags">
    <a href="/search/@keywords avian">avian</a>
    <a href="/search/@keywords anthro">anthro</a>
    <a href="/search/@keywords rooster">rooster</a>
  </div>
</body></html>"#;

const LISTING_HTML: &str = r#"
<html><body>
  <figure id="sid-66953097"><a href="/view/66953097/">x</a></figure>
  <figure id="sid-66953066"><a href="/view/66953066/">x</a></figure>
  <form action="/gallery/yggiiggy/2/" method="get"><button type="submit">Next</button></form>
</body></html>"#;

fn data() -> ScraperDataReturn {
    ScraperDataReturn {
        drop_on_404: false,
        job: PluginJob {
            site: "furaffinity".into(),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn tag_names<'a>(obj: &'a shared_types::ScraperObject, ns: &str) -> Vec<&'a str> {
    obj.tags
        .iter()
        .filter(|t| t.tag.namespace.name == ns)
        .map(|t| t.tag.name.as_str())
        .collect()
}

#[test]
fn parse_submission_page() {
    let out = parser_call_impl(
        SUBMISSION_HTML,
        "https://www.furaffinity.net/view/66953097/",
        &data(),
    );
    let ScraperReturn::Data(obj) = &out[0] else {
        panic!("expected Data, got {:?}", out[0])
    };

    // Full-resolution file, not the og:image thumbnail.
    assert_eq!(obj.files.len(), 1);
    let file = obj.files.iter().next().unwrap();
    let FileSource::Url(url) = file.source.as_ref().unwrap() else {
        panic!("expected URL source")
    };
    assert_eq!(
        url,
        "https://d.furaffinity.net/art/yggiiggy/1793980398/1793980398.yggiiggy_11-3-26_armor.jpg"
    );

    assert_eq!(tag_names(obj, "FA_Title"), ["Modular Space suit"]);
    assert_eq!(tag_names(obj, "FA_Author"), ["Speccychicken"]);
    assert_eq!(tag_names(obj, "FA_Username"), ["yggiiggy"]);
    assert_eq!(tag_names(obj, "FA_Rating"), ["General"]);
    assert_eq!(tag_names(obj, "FA_Category"), ["All"]);
    assert_eq!(tag_names(obj, "FA_Species"), ["Unspecified / Any"]);
    let mut keywords = tag_names(obj, "FA_Tag");
    keywords.sort_unstable();
    assert_eq!(keywords, ["anthro", "avian", "rooster"]);

    // File is linked to the submission and carries ALL submission data.
    let file_tag_names: Vec<&str> = file
        .tag_list
        .iter()
        .flat_map(|a| a.tags.iter())
        .map(|t| t.tag.name.as_str())
        .collect();
    for expected in [
        "66953097",
        "avian",
        "anthro",
        "rooster",
        "Modular Space suit",
        "Speccychicken",
        "yggiiggy",
        "General",
        "All",
        "Unspecified / Any",
        "1793980398",
    ] {
        assert!(
            file_tag_names.contains(&expected),
            "file should carry {expected:?}"
        );
    }
    // Resolution/File Size are not collected at all.
    let all_names: Vec<&str> = obj
        .tags
        .iter()
        .chain(file.tag_list.iter().flat_map(|a| a.tags.iter()))
        .map(|t| t.tag.namespace.name.as_str())
        .collect();
    assert!(!all_names.contains(&"FA_Resolution"));
    assert!(!all_names.contains(&"FA_File_Size"));
}

#[test]
fn story_submission_uses_download_url_not_thumbnail() {
    // /view/57767297/ is a story: #submissionImg is only the
    // `.thumbnail.*.gif` preview, and the real file is behind the
    // Download button's `/download/art/…/*.rtf` URL.
    let html = r#"<html><head>
      <meta name="twitter:data2" content="Mature" />
    </head><body>
      <img id="submissionImg"
           src="//d.furaffinity.net/art/viciouscabaret/stories/1723752310/1723752148.thumbnail.viciouscabaret_dragon_heart_ch_1.rtf.gif" />
      <div class="submission-controls-upper">
        <a href="https://d.furaffinity.net/download/art/viciouscabaret/stories/1723752310/1723752148.viciouscabaret_dragon_heart_ch_1.rtf">Download</a>
      </div>
      <div class="submission-description-artist"><div class="submission-title"><h2>Story</h2></div></div>
    </body></html>"#;
    let out = parser_call_impl(html, "https://www.furaffinity.net/view/57767297/", &data());
    let ScraperReturn::Data(obj) = &out[0] else {
        panic!("expected Data, got {:?}", out[0])
    };
    let file = obj.files.iter().next().unwrap();
    let FileSource::Url(url) = file.source.as_ref().unwrap() else {
        panic!("expected URL source")
    };
    assert_eq!(
        url,
        "https://d.furaffinity.net/download/art/viciouscabaret/stories/1723752310/1723752148.viciouscabaret_dragon_heart_ch_1.rtf"
    );
}

#[test]
fn story_submission_derives_download_url_from_thumbnail() {
    // No Download button present: the full file is reconstructed from
    // the thumbnail preview instead of downloading the `.gif` preview.
    let html = r#"<html><body>
      <img id="submissionImg"
           src="//d.furaffinity.net/art/viciouscabaret/stories/1723752310/1723752148.thumbnail.viciouscabaret_dragon_heart_ch_1.rtf.gif" />
      <div class="submission-description-artist"><div class="submission-title"><h2>Story</h2></div></div>
    </body></html>"#;
    let out = parser_call_impl(html, "https://www.furaffinity.net/view/57767297/", &data());
    let ScraperReturn::Data(obj) = &out[0] else {
        panic!("expected Data, got {:?}", out[0])
    };
    let file = obj.files.iter().next().unwrap();
    let FileSource::Url(url) = file.source.as_ref().unwrap() else {
        panic!("expected URL source")
    };
    assert_eq!(
        url,
        "https://d.furaffinity.net/download/art/viciouscabaret/stories/1723752310/1723752148.viciouscabaret_dragon_heart_ch_1.rtf"
    );
}

#[test]
fn parse_submission_includes_prefixed_tags() {
    // Real markup from https://www.furaffinity.net/view/66885588/ :
    // category/theme/species/user appear as data-tag-name anchors with
    // tag-invalid spans (not /search/@keywords links), and the same
    // tokens are listed in #submissionImg's data-tags attribute.
    let html = r#"<html><head>
      <meta name="twitter:data2" content="General" />
    </head><body>
      <img id="submissionImg" data-tags="u_ulitochka c_artwork_digital t_all s_unspecified_any female dog booty"
           src="//d.furaffinity.net/art/ulitochka/1793466574/1793466574.ulitochka_5.png" />
      <div class="submission-description-artist">
        <div class="submission-title"><h2>Title</h2></div>
        <span class="popup_date" data-time="1793466574">x</span>
      </div>
      <div class="submission-page-stats"><div class="font-large inline c-contentRating--general">General</div></div>
      <div class="submission-content-stats">
        <span class="highlight"><span>Category</span><span>Theme</span><span>Species</span><span>Resolution</span><span>File Size</span></span>
        <span><span>Artwork (Digital)</span><span>All</span><span>Unspecified / Any</span><span>1472 x 2503</span><span>3.48 MB</span></span>
      </div>
      <div class="submission-tags"><div class="highlight">Keywords</div><div>
        <span class="tags"><span><a href="javascript:void(0);" data-tag-name="female" class="tag-block"></a><a href="/search/@keywords female">female</a></span></span>
        <span class="tags"><span><a href="javascript:void(0);" data-tag-name="dog" class="tag-block"></a><a href="/search/@keywords dog">dog</a></span></span>
        <span class="tags"><span><a href="javascript:void(0);" data-tag-name="booty" class="tag-block"></a><a href="/search/@keywords booty">booty</a></span></span>
        <span class="tags"><span><a href="javascript:void(0);" data-tag-name="u_ulitochka" class="tag-block"></a><span class="tag-invalid">u_ulitochka</span></span></span>
        <span class="tags"><span><a href="javascript:void(0);" data-tag-name="c_artwork_digital" class="tag-block"></a><span class="tag-invalid">c_artwork_digital</span></span></span>
        <span class="tags"><span><a href="javascript:void(0);" data-tag-name="t_all" class="tag-block"></a><span class="tag-invalid">t_all</span></span></span>
        <span class="tags"><span><a href="javascript:void(0);" data-tag-name="s_unspecified_any" class="tag-block"></a><span class="tag-invalid">s_unspecified_any</span></span></span>
      </div></div>
    </body></html>"#;
    let out = parser_call_impl(html, "https://www.furaffinity.net/view/66885588/", &data());
    let ScraperReturn::Data(obj) = &out[0] else {
        panic!("expected Data, got {:?}", out[0])
    };
    let mut keywords = tag_names(obj, "FA_Tag");
    keywords.sort_unstable();
    keywords.dedup();
    assert_eq!(
        keywords,
        [
            "booty",
            "c_artwork_digital",
            "dog",
            "female",
            "s_unspecified_any",
            "t_all",
            "u_ulitochka"
        ]
    );
    // Human-readable category is still collected separately.
    assert_eq!(tag_names(obj, "FA_Category"), ["Artwork (Digital)"]);
    // Prefixed tags are also attached to the file.
    let file = obj.files.iter().next().unwrap();
    let file_tag_names: Vec<&str> = file
        .tag_list
        .iter()
        .flat_map(|a| a.tags.iter())
        .map(|t| t.tag.name.as_str())
        .collect();
    for expected in [
        "c_artwork_digital",
        "t_all",
        "s_unspecified_any",
        "u_ulitochka",
    ] {
        assert!(
            file_tag_names.contains(&expected),
            "file should carry {expected:?}"
        );
    }
}

#[test]
fn parse_listing_page() {
    let out = parser_call_impl(
        LISTING_HTML,
        "https://www.furaffinity.net/gallery/yggiiggy/",
        &data(),
    );
    let ScraperReturn::Data(obj) = &out[0] else {
        panic!("expected Data, got {:?}", out[0])
    };
    // 2 submissions + 1 next-page job
    assert_eq!(obj.jobs.len(), 3);
    // Next-page (listing) jobs outrank submission jobs, and no visited
    // marker is emitted (the visited checker is disabled).
    let next = obj
        .jobs
        .iter()
        .find(|j| matches!(&j.job.param[0], ScraperParam::Url(u) if u.url.ends_with("/2/")))
        .unwrap();
    let sub = obj
        .jobs
        .iter()
        .find(|j| matches!(&j.job.param[0], ScraperParam::Url(u) if u.url.contains("/view/")))
        .unwrap();
    assert!(next.job.priority > sub.job.priority);
    assert!(obj.tags.is_empty());
    // Only the submission job is skipped; the next listing page is checked.
    assert!(matches!(
        sub.skip_conditions[..],
        [shared_types::SkipIf::FileTagRelationship(_)]
    ));
    assert!(next.skip_conditions.is_empty());
    let urls: Vec<String> = obj
        .jobs
        .iter()
        .filter_map(|j| match &j.job.param[0] {
            ScraperParam::Url(u) => Some(u.url.clone()),
            _ => None,
        })
        .collect();
    assert!(urls.contains(&"https://www.furaffinity.net/view/66953097/".to_string()));
    assert!(urls.contains(&"https://www.furaffinity.net/gallery/yggiiggy/2/".to_string()));
}

#[test]
fn url_dump_does_not_fan_out() {
    let mk = |p: ScraperParam| ScraperDataReturn {
        drop_on_404: false,
        job: PluginJob {
            site: "furaffinity".into(),
            param: vec![p],
            ..Default::default()
        },
        ..Default::default()
    };
    let url = |s: &str| {
        ScraperParam::Url(shared_types::Url {
            url: s.into(),
            local_modifiers: vec![],
        })
    };

    // One job per input, never 250 pages of search/gallery fan-out.
    assert_eq!(
        url_dump_impl(&mk(url("https://www.furaffinity.net/view/66953097/"))).len(),
        1
    );
    assert_eq!(
        url_dump_impl(&mk(url("https://www.furaffinity.net/gallery/yggiiggy/"))).len(),
        1
    );
    assert_eq!(
        url_dump_impl(&mk(ScraperParam::Normal("avian".into()))).len(),
        1
    );

    let out = url_dump_impl(&mk(url("https://www.furaffinity.net/view/66953097")));
    assert_eq!(out[0].job.param.len(), 1);
    assert!(matches!(
        &out[0].job.param[0],
        ScraperParam::Url(u) if u.url == "https://www.furaffinity.net/view/66953097/"
    ));
    // Submission jobs run below listing pages and skip when the file
    // for the submission is already stored.
    assert_eq!(out[0].job.priority, SUBMISSION_PRIORITY);
    assert!(matches!(
        out[0].skip_conditions[0],
        shared_types::SkipIf::FileTagRelationship(_)
    ));

    let out = url_dump_impl(&mk(url("https://www.furaffinity.net/gallery/yggiiggy/")));
    assert_eq!(out[0].job.priority, LISTING_PRIORITY);
    // Listing pages have no visited checker, so they always re-run.
    assert!(out[0].skip_conditions.is_empty());

    // Only submissions are skipped: every other page type (gallery,
    // favorites, scraps, profile, search, and plain search terms) must
    // be checked/fetched on every run.
    for listing in [
        "https://www.furaffinity.net/gallery/yggiiggy/",
        "https://www.furaffinity.net/favorites/yggiiggy/",
        "https://www.furaffinity.net/scraps/yggiiggy/",
        "https://www.furaffinity.net/user/yggiiggy/",
        "https://www.furaffinity.net/search/?q=avian",
    ] {
        let out = url_dump_impl(&mk(url(listing)));
        assert_eq!(out.len(), 1, "{listing}");
        assert!(out[0].skip_conditions.is_empty(), "{listing}");
    }
    let out = url_dump_impl(&mk(ScraperParam::Normal("avian".into())));
    assert_eq!(out.len(), 1);
    assert!(out[0].skip_conditions.is_empty());
}

#[test]
fn normalize_html_is_order_stable() {
    let a = normalize_html(r#"<a href="https://x" class="y" id="z">t</a>"#);
    let b = normalize_html(r#"<a id="z" class="y" href="https://x">t</a>"#);
    let c = normalize_html(r#"<a class="y" id="z" href="https://x">t</a>"#);
    assert_eq!(a, b);
    assert_eq!(b, c);
    assert_eq!(a, r#"<a class="y" href="https://x" id="z">t</a>"#);
    // Bare attributes, self-closing tags and text pass through.
    assert_eq!(
        normalize_html(r#"<input disabled type="text">x<br/>"#),
        r#"<input disabled type="text">x<br/>"#
    );
}

#[test]
fn url_dump_attaches_cookie_modifiers() {
    let entry = ScraperDataReturn {
        drop_on_404: false,
        job: PluginJob {
            site: "furaffinity".into(),
            param: vec![
                ScraperParam::Url(shared_types::Url {
                    url: "https://www.furaffinity.net/view/66953097/".into(),
                    local_modifiers: vec![],
                }),
                ScraperParam::Login(LoginType::Cookie("a".into(), Some("AVAL".into()))),
                ScraperParam::Login(LoginType::Cookie("b".into(), Some("BVAL".into()))),
            ],
            ..Default::default()
        },
        ..Default::default()
    };
    let out = url_dump_impl(&entry);
    assert_eq!(out.len(), 1);
    let ScraperParam::Url(url) = &out[0].job.param[0] else {
        panic!("expected Url param")
    };
    assert_eq!(url.local_modifiers.len(), 1);
    let DownloadModifiers::Header((k, v)) = &url.local_modifiers[0].modifier else {
        panic!("expected Cookie header modifier")
    };
    assert_eq!(k, "Cookie");
    assert_eq!(v, "a=AVAL; b=BVAL");
    // Raw Login params are not forwarded (the downloader skips them).
    assert_eq!(out[0].job.param.len(), 1);
}

#[test]
fn cookie_modifiers_dedupes_bloated_header() {
    // Regression: jobs stored after repeated boots carried the same
    // cookie pair dozens of times (the manager re-injects the logins on
    // top of the stored header), and FA answered 400 for the oversized
    // header. The header must collapse to one `a` and one `b`.
    let bloated = vec!["a=AVAL; b=BVAL"; 150].join("; ");
    let entry = ScraperDataReturn {
        drop_on_404: false,
        job: PluginJob {
            site: "furaffinity".into(),
            param: vec![
                ScraperParam::Url(shared_types::Url {
                    url: "https://www.furaffinity.net/view/59546883/".into(),
                    local_modifiers: vec![TargetModifier {
                        target: ModifierTarget::Text,
                        modifier: DownloadModifiers::Header(("Cookie".into(), bloated)),
                    }],
                }),
                ScraperParam::Login(LoginType::Cookie("a".into(), Some("AVAL".into()))),
                ScraperParam::Login(LoginType::Cookie("a".into(), Some("AVAL".into()))),
                ScraperParam::Login(LoginType::Cookie("b".into(), Some("BVAL".into()))),
            ],
            ..Default::default()
        },
        ..Default::default()
    };
    let out = url_dump_impl(&entry);
    assert_eq!(out.len(), 1);
    let ScraperParam::Url(url) = &out[0].job.param[0] else {
        panic!("expected Url param")
    };
    let DownloadModifiers::Header((_, v)) = &url.local_modifiers[0].modifier else {
        panic!("expected Cookie header modifier")
    };
    assert_eq!(v, "a=AVAL; b=BVAL");
}

#[test]
fn login_blocked_page_stops() {
    let html = r#"<html><head>
        <meta property="og:image" content="https://www.furaffinity.net/media/banners/fa_logo.png" />
        </head><body><div class="systemmessage">
        The owner of this page has elected to make it available to registered users only.
        To view the contents of this page please log in or create an account.
        </div></body></html>"#;
    let out = parser_call_impl(html, "https://www.furaffinity.net/view/66953097/", &data());
    assert!(
        matches!(out[0], ScraperReturn::Stop(_)),
        "expected Stop, got {:?}",
        out[0]
    );
}
