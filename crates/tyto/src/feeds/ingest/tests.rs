use super::*;

#[test]
fn fixture_identities_and_fallbacks_are_stable() {
    let base = Url::parse("https://example.org/feeds/source.xml").unwrap();
    for (name, bytes) in [
        ("RDF", include_bytes!("../fixtures/rss1_rdf.xml").as_slice()),
        ("RSS", include_bytes!("../fixtures/rss2.xml").as_slice()),
        ("Atom", include_bytes!("../fixtures/atom.xml").as_slice()),
    ] {
        let original = bytes.to_vec();
        let parsed = parse_feed(bytes, &base).unwrap();
        assert_eq!(bytes, original.as_slice());
        assert_eq!(parsed, parse_feed(bytes, &base).unwrap());
        assert_eq!(parsed.items.len(), 7);
        assert_eq!(parsed.items[0].key, "urn:uuid:00000000-0000-0000-0000-000000000000");
        assert_eq!(parsed.items[0].title.as_deref(), Some(format!("{name} one").as_str()));
        assert_eq!(parsed.items[0].article_url.as_deref(), Some("https://example.org/one"));
        assert_eq!(parsed.items[0].published_at, Some(1706933106));
        assert_eq!(parsed.items[1].key, "urn:example:a&b");
        assert_eq!(parsed.items[1].title.as_deref(), Some(format!("{name} two").as_str()));
        assert_eq!(parsed.items[1].article_url.as_deref(), Some("https://example.org/two"));
        assert_eq!(parsed.items[1].published_at, None);
        assert_eq!(parsed.items[2].key, "5d78407428872d6090eeca4c90a5e228");
        assert_eq!(
            parsed.items[2].title.as_deref(),
            Some(format!("{name} opaque").as_str())
        );
        assert_eq!(
            parsed.items[2].article_url.as_deref(),
            Some("https://example.org/opaque")
        );
        assert_eq!(parsed.items[2].published_at, None);
        assert_eq!(parsed.items[3].key, "https://example.org/empty");
        assert_eq!(parsed.items[3].title.as_deref(), Some(format!("{name} empty").as_str()));
        assert_eq!(
            parsed.items[3].article_url.as_deref(),
            Some("https://example.org/empty")
        );
        assert_eq!(parsed.items[3].published_at, None);
        assert_eq!(parsed.items[4].key, "https://example.org/absent");
        assert_eq!(
            parsed.items[4].title.as_deref(),
            Some(format!("{name} absent").as_str())
        );
        assert_eq!(
            parsed.items[4].article_url.as_deref(),
            Some("https://example.org/absent")
        );
        assert_eq!(parsed.items[4].published_at, None);
        for (index, title) in [(5, "empty linkless"), (6, "linkless")] {
            assert_eq!(parsed.items[index].key.len(), 64);
            assert_eq!(
                parsed.items[index].title.as_deref(),
                Some(format!("{name} {title}").as_str())
            );
            assert_eq!(parsed.items[index].article_url, None);
            assert_eq!(parsed.items[index].published_at, None);
        }
    }
}

#[test]
fn digest_and_invalid_input() {
    assert_eq!(
        body_digest(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    let base = Url::parse("https://example.org/").unwrap();
    assert!(parse_feed(b"not xml", &base).is_err());
    assert!(parse_feed(br#"{"version":"https://jsonfeed.org/version/1.1","items":[]}"#, &base).is_err());
    assert!(parse_feed(br#"<rss version="0.91"><channel/></rss>"#, &base).is_err());
    assert!(parse_feed(br#"<rss version="2.0"><channel></rss>"#, &base).is_err());
}

#[test]
fn rdf_requires_rss_content_and_empty_links_are_absent() {
    let base = Url::parse("https://example.org/feed.xml").unwrap();
    let unrelated =
        br#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"><thing xmlns="urn:other"/></rdf:RDF>"#;
    assert!(matches!(parse_feed(unrelated, &base), Err(IngestError::Unparseable(_))));
    let rss = br#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns="http://purl.org/rss/1.0/"><channel/><item><title>Blank</title><link>   </link></item><item><title>Empty</title><link/></item></rdf:RDF>"#;
    let first = parse_feed(rss, &base).unwrap();
    assert_eq!(first, parse_feed(rss, &base).unwrap());
    assert_eq!(first.items.len(), 2);
    for item in first.items {
        assert_eq!(item.article_url, None);
        assert_eq!(item.key.len(), 64);
        assert_ne!(item.key, base.as_str());
    }
}

fn nested_rdf(depth: usize, root_base: &str, child_base: &str) -> String {
    let mut xml = format!(
        r#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns="http://purl.org/rss/1.0/" {root_base}><channel/>"#
    );
    for _ in 1..depth {
        xml.push_str(&format!("<node {child_base}>"));
    }
    for _ in 1..depth {
        xml.push_str("</node>");
    }
    xml.push_str("</rdf:RDF>");
    xml
}

#[test]
fn xml_depth_budget_is_inclusive() {
    let base = Url::parse("https://example.org/").unwrap();
    let at_limit = nested_rdf(MAX_XML_DEPTH, "", "");
    let over_limit = nested_rdf(MAX_XML_DEPTH + 1, "", "");
    assert!(parse_feed(at_limit.as_bytes(), &base).is_ok());
    assert!(matches!(
        parse_feed(over_limit.as_bytes(), &base),
        Err(IngestError::Unparseable(_))
    ));
}

#[test]
fn nested_relative_base_uri_budget_is_inclusive() {
    let base = Url::parse("https://example.org/").unwrap();
    let segment = format!("{}/", "a".repeat(MAX_BASE_URI_BYTES - base.as_str().len() - 1));
    let root = format!(r#"xml:base="{segment}""#);
    let at_limit = nested_rdf(1, &root, "");
    let over_limit = nested_rdf(2, &root, r#"xml:base="b""#);
    assert!(parse_feed(at_limit.as_bytes(), &base).is_ok());
    assert!(matches!(
        parse_feed(over_limit.as_bytes(), &base),
        Err(IngestError::Unparseable(_))
    ));
}

#[test]
fn rdf_nested_relative_bases_resolve_item_links() {
    let base = Url::parse("https://example.org/feed.xml").unwrap();
    let xml = br#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns="http://purl.org/rss/1.0/" xml:base="news/"><item rdf:about="publisher-id" xml:base="world/"><link xml:base="today/">story</link></item></rdf:RDF>"#;
    let parsed = parse_feed(xml, &base).unwrap();
    assert_eq!(parsed.items[0].key, "publisher-id");
    assert_eq!(
        parsed.items[0].article_url.as_deref(),
        Some("https://example.org/news/world/today/story")
    );
}

#[test]
fn cumulative_base_stack_budget_is_inclusive() {
    let prefix = "https://example.org/";
    let base = Url::parse(&format!("{}{}", prefix, "a".repeat(1024 - prefix.len()))).unwrap();
    let max_depth = MAX_BASE_STACK_BYTES / base.as_str().len() - 1;
    let at_limit = nested_rdf(max_depth, "", "");
    let over_limit = nested_rdf(max_depth + 1, "", "");
    assert!(parse_feed(at_limit.as_bytes(), &base).is_ok());
    assert!(matches!(
        parse_feed(over_limit.as_bytes(), &base),
        Err(IngestError::Unparseable(_))
    ));
}
