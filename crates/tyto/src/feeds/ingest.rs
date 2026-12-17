//! Pure parsing and feed-scoped item identity.

use feed_rs::{model::FeedType, parser};
use sha2::{Digest, Sha256};
use url::Url;

// Include the document URL in the retained base-stack budget.
const MAX_XML_DEPTH: usize = 64;
const MAX_BASE_URI_BYTES: usize = 4096;
const MAX_BASE_STACK_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ParsedItem {
    pub key: String,
    pub title: Option<String>,
    pub article_url: Option<String>,
    pub published_at: Option<i64>,
    pub summary_text: Option<String>,
    pub body_raw: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ParsedFeed {
    pub title: Option<String>,
    pub items: Vec<ParsedItem>,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum IngestError {
    #[error("unparseable feed: {0}")]
    Unparseable(String),
}

pub(super) fn body_digest(bytes: &[u8]) -> String {
    hex_digest(&Sha256::digest(bytes))
}

fn hex_digest(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn item(id: String, title: Option<String>, article_url: Option<String>, published_at: Option<i64>) -> ParsedItem {
    let key = if !id.is_empty() {
        id
    } else if let Some(url) = &article_url {
        url.clone()
    } else {
        let mut digest = Sha256::new();
        for field in [
            title.as_deref(),
            published_at.map(|v| v.to_string()).as_deref(),
            article_url.as_deref(),
        ] {
            match field {
                Some(value) => {
                    digest.update([1]);
                    digest.update((value.len() as u64).to_be_bytes());
                    digest.update(value.as_bytes());
                }
                None => digest.update([0]),
            }
        }
        hex_digest(&digest.finalize())
    };
    ParsedItem {
        key,
        title,
        article_url,
        published_at,
        summary_text: None,
        body_raw: None,
    }
}

pub(super) fn parse_feed(bytes: &[u8], base_url: &Url) -> Result<ParsedFeed, IngestError> {
    let rdf = validate_format(bytes)?;
    if rdf {
        return parse_rdf(bytes, base_url);
    }
    // feed-rs 3.1.0 parser/mod.rs: Builder::id_generator accepts a String;
    // assign_missing_ids assigns it only to empty IDs, and sanitise does not rewrite IDs.
    let feed = parser::Builder::new()
        .base_uri(Some(base_url.as_str()))
        .id_generator(|_, _, _| String::new())
        .build()
        .parse(bytes)
        .map_err(|e| IngestError::Unparseable(e.to_string()))?;
    match feed.feed_type {
        FeedType::RSS2 | FeedType::Atom => Ok(ParsedFeed {
            title: feed
                .title
                .map(|title| title.content)
                .filter(|title| !title.trim().is_empty()),
            items: feed
                .entries
                .into_iter()
                .map(|entry| {
                    let article_url = entry
                        .links
                        .iter()
                        .find(|link| link.rel.as_deref().is_none_or(|rel| rel == "alternate") && link.target.is_none())
                        .and_then(|link| base_url.join(&link.href).ok())
                        .map(|url| url.to_string());
                    let mut parsed = item(
                        entry.id,
                        entry.title.map(|t| t.content),
                        article_url,
                        entry.published.map(|t| t.timestamp().as_second()),
                    );
                    parsed.summary_text = entry.summary.map(|text| text.content);
                    parsed.body_raw = entry.content.and_then(|content| content.body);
                    parsed
                })
                .collect(),
        }),
        _ => Err(IngestError::Unparseable("unsupported feed format".into())),
    }
}

// Validate the entire XML document, not just the part consumed by feed-rs.
fn validate_format(bytes: &[u8]) -> Result<bool, IngestError> {
    use quick_xml::{encoding::DecodingReader, events::Event, name::ResolveResult, reader::NsReader};
    use std::io::BufReader;
    let mut reader = NsReader::from_reader(DecodingReader::new(BufReader::new(bytes)));
    reader.config_mut().expand_empty_elements = true;
    let mut buffer = Vec::new();
    let mut depth = 0usize;
    let mut format = None;
    let mut closed = false;
    loop {
        let (ns, event) = reader
            .read_resolved_event_into(&mut buffer)
            .map_err(|e| IngestError::Unparseable(e.to_string()))?;
        let ns = match ns {
            ResolveResult::Bound(ns) => Some(ns.as_ref().to_owned()),
            ResolveResult::Unbound => None,
            _ => return Err(IngestError::Unparseable("unbound XML namespace".into())),
        };
        match event {
            Event::Decl(decl) => {
                if let Some(encoding) = decl.encoder() {
                    reader.get_mut().set_encoding(encoding);
                }
            }
            Event::Start(e) => {
                if depth == MAX_XML_DEPTH {
                    return Err(IngestError::Unparseable("XML depth limit exceeded".into()));
                }
                if depth == 0 {
                    if closed {
                        return Err(IngestError::Unparseable("multiple XML roots".into()));
                    }
                    let name = e.local_name();
                    let is_rdf =
                        name.as_ref() == "RDF" && ns.as_deref() == Some("http://www.w3.org/1999/02/22-rdf-syntax-ns#");
                    let is_atom = name.as_ref() == "feed" && ns.as_deref() == Some("http://www.w3.org/2005/Atom");
                    let mut rss2 = false;
                    for attr in e.attributes() {
                        let attr = attr.map_err(|e| IngestError::Unparseable(e.to_string()))?;
                        if attr.key.as_ref() == "version" {
                            rss2 = attr
                                .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                                .map_err(|e| IngestError::Unparseable(e.to_string()))?
                                == "2.0";
                        }
                    }
                    let is_rss2 = name.as_ref() == "rss" && ns.is_none() && rss2;
                    if !is_rdf && !is_atom && !is_rss2 {
                        return Err(IngestError::Unparseable("unsupported feed format".into()));
                    }
                    format = Some(is_rdf);
                }
                depth += 1;
            }
            Event::End(_) => {
                depth = depth
                    .checked_sub(1)
                    .ok_or_else(|| IngestError::Unparseable("unexpected XML end".into()))?;
                if depth == 0 {
                    closed = true;
                }
            }
            Event::Eof => break,
            Event::Text(text) if depth == 0 && !text.bytes().all(|byte| byte.is_ascii_whitespace()) => {
                return Err(IngestError::Unparseable("text outside XML root".into()));
            }
            _ => {}
        }
        buffer.clear();
    }
    if !closed || depth != 0 {
        return Err(IngestError::Unparseable("incomplete XML".into()));
    }
    format.ok_or_else(|| IngestError::Unparseable("missing XML root".into()))
}

// RSS 1.0's rdf:about and linkless items are not retained by feed-rs.
fn parse_rdf(bytes: &[u8], base_url: &Url) -> Result<ParsedFeed, IngestError> {
    use quick_xml::{encoding::DecodingReader, events::Event, name::ResolveResult, reader::NsReader};
    use std::io::BufReader;
    type RdfItem = (
        String,
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<String>,
        Option<String>,
    );
    const RDF: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";
    const RSS: &str = "http://purl.org/rss/1.0/";
    const DC: &str = "http://purl.org/dc/elements/1.1/";
    const CONTENT: &str = "http://purl.org/rss/1.0/modules/content/";
    let mut reader = NsReader::from_reader(DecodingReader::new(BufReader::new(bytes)));
    reader.config_mut().expand_empty_elements = true;
    let mut buffer = Vec::new();
    let mut depth = 0usize;
    if base_url.as_str().len() > MAX_BASE_URI_BYTES {
        return Err(IngestError::Unparseable("base URI limit exceeded".into()));
    }
    let mut bases = vec![base_url.clone()];
    let mut base_bytes = base_url.as_str().len();
    let mut current: Option<RdfItem> = None;
    let mut field: Option<(usize, u8, String)> = None;
    let mut items = Vec::new();
    let mut root = false;
    let mut rss_content = false;
    let mut in_channel = false;
    let mut feed_title = None;
    loop {
        let (namespace, event) = reader
            .read_resolved_event_into(&mut buffer)
            .map_err(|e| IngestError::Unparseable(e.to_string()))?;
        let ns = match namespace {
            ResolveResult::Bound(ns) => Some(ns.as_ref().to_owned()),
            _ => None,
        };
        match event {
            Event::Decl(decl) => {
                if let Some(encoding) = decl.encoder() {
                    reader.get_mut().set_encoding(encoding);
                }
            }
            Event::Start(e) => {
                if depth == MAX_XML_DEPTH {
                    return Err(IngestError::Unparseable("XML depth limit exceeded".into()));
                }
                depth += 1;
                let name = e.local_name();
                let local = name.as_ref();
                if depth == 1 {
                    if ns.as_deref() != Some(RDF) || local != "RDF" {
                        return Err(IngestError::Unparseable("invalid RDF root".into()));
                    }
                    root = true;
                }
                if depth == 2 && ns.as_deref() == Some(RSS) && (local == "channel" || local == "item") {
                    rss_content = true;
                }
                let parent = bases.last().expect("document base is always present");
                let mut base = None;
                let mut id = String::new();
                for attr in e.attributes() {
                    let attr = attr.map_err(|e| IngestError::Unparseable(e.to_string()))?;
                    if attr.key.as_ref() == "xml:base" && attr.value.len() > MAX_BASE_URI_BYTES {
                        return Err(IngestError::Unparseable("base URI limit exceeded".into()));
                    }
                    let value = attr
                        .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                        .map_err(|e| IngestError::Unparseable(e.to_string()))?
                        .into_owned();
                    if attr.key.as_ref() == "xml:base" {
                        let resolved = parent
                            .join(&value)
                            .map_err(|e| IngestError::Unparseable(e.to_string()))?;
                        if resolved.as_str().len() > MAX_BASE_URI_BYTES {
                            return Err(IngestError::Unparseable("base URI limit exceeded".into()));
                        }
                        base = Some(resolved);
                    } else if depth == 2 && ns.as_deref() == Some(RSS) && local == "item" {
                        let (attr_ns, name) = reader.resolver().resolve_attribute(attr.key);
                        if matches!(attr_ns, ResolveResult::Bound(n) if n.as_ref() == RDF) && name.as_ref() == "about" {
                            id = value;
                        }
                    }
                }
                let base_len = base.as_ref().unwrap_or(parent).as_str().len();
                if base_len > MAX_BASE_STACK_BYTES - base_bytes {
                    return Err(IngestError::Unparseable("base URI stack limit exceeded".into()));
                }
                base_bytes += base_len;
                bases.push(base.unwrap_or_else(|| parent.clone()));
                if depth == 2 && ns.as_deref() == Some(RSS) && local == "item" {
                    current = Some((id, None, None, None, None, None));
                } else if depth == 2 && ns.as_deref() == Some(RSS) && local == "channel" {
                    in_channel = true;
                } else if depth == 3 && in_channel && ns.as_deref() == Some(RSS) && local == "title" {
                    field = Some((depth, 5, String::new()));
                } else if depth == 3 && current.is_some() {
                    let kind = match (ns.as_deref(), local) {
                        (Some(RSS), "title") => Some(0),
                        (Some(RSS), "link") => Some(1),
                        (Some(DC), "date") => Some(2),
                        (Some(RSS), "description") => Some(3),
                        (Some(CONTENT), "encoded") => Some(4),
                        _ => None,
                    };
                    field = kind.map(|kind| (depth, kind, String::new()));
                }
            }
            Event::Text(t) => {
                if let Some((_, _, text)) = &mut field {
                    text.push_str(t.as_ref());
                }
            }
            Event::CData(t) => {
                if let Some((_, _, text)) = &mut field {
                    text.push_str(t.as_ref());
                }
            }
            Event::GeneralRef(r) => {
                if let Some((_, _, text)) = &mut field {
                    if let Some(ch) = r
                        .resolve_char_ref()
                        .map_err(|e| IngestError::Unparseable(e.to_string()))?
                    {
                        text.push(ch);
                    } else if let Some(s) = quick_xml::escape::resolve_predefined_entity(r.as_ref()) {
                        text.push_str(s);
                    } else {
                        return Err(IngestError::Unparseable("unknown XML entity".into()));
                    }
                }
            }
            Event::End(_) => {
                if field.as_ref().is_some_and(|(d, _, _)| *d == depth) {
                    let (_, kind, text) = field.take().unwrap();
                    if kind == 5 {
                        feed_title = (!text.trim().is_empty()).then_some(text);
                    } else if let Some((_, title, link, published, summary, body)) = &mut current {
                        match kind {
                            0 => *title = (!text.is_empty()).then_some(text),
                            1 => {
                                *link = bases
                                    .last()
                                    .filter(|_| !text.trim().is_empty())
                                    .and_then(|base| base.join(text.trim()).ok())
                                    .map(|url| url.to_string())
                            }
                            2 => {
                                *published = chrono::DateTime::parse_from_rfc3339(text.trim())
                                    .ok()
                                    .map(|date| date.timestamp())
                            }
                            3 => *summary = (!text.is_empty()).then_some(text),
                            4 => *body = (!text.is_empty()).then_some(text),
                            _ => unreachable!(),
                        }
                    }
                }
                if depth == 2
                    && let Some((id, title, link, published, summary, body)) = current.take()
                {
                    let mut parsed = item(id, title, link, published);
                    parsed.summary_text = summary;
                    parsed.body_raw = body;
                    items.push(parsed);
                }
                if depth == 2 {
                    in_channel = false;
                }
                if depth == 0 {
                    return Err(IngestError::Unparseable("unexpected XML end".into()));
                }
                depth -= 1;
                if let Some(base) = bases.pop() {
                    base_bytes -= base.as_str().len();
                }
            }
            Event::Eof => break,
            _ => {}
        }
        buffer.clear();
    }
    if !root || depth != 0 || !rss_content {
        return Err(IngestError::Unparseable("not an RSS 1.0 feed".into()));
    }
    Ok(ParsedFeed {
        title: feed_title,
        items,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_channel_titles_without_confusing_item_titles() {
        let base = Url::parse("https://example.org/").unwrap();
        for xml in [
            r#"<rss version="2.0"><channel><title>News</title><item><title>Story</title></item></channel></rss>"#,
            r#"<feed xmlns="http://www.w3.org/2005/Atom"><title>News</title><entry><title>Story</title></entry></feed>"#,
            r#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns="http://purl.org/rss/1.0/"><channel><title>News</title></channel><item><title>Story</title></item></rdf:RDF>"#,
        ] {
            assert_eq!(
                parse_feed(xml.as_bytes(), &base).unwrap().title.as_deref(),
                Some("News")
            );
        }
        let missing = r#"<rss version="2.0"><channel><item><title>Story</title></item></channel></rss>"#;
        assert_eq!(parse_feed(missing.as_bytes(), &base).unwrap().title, None);
    }

    #[test]
    fn embedded_text_is_optional_for_rss_atom_and_rdf() {
        let base = Url::parse("https://example.org/").unwrap();
        let cases = [
            (
                r#"<rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/"><channel><item><guid>1</guid><description>summary</description><content:encoded><![CDATA[<p>body</p>]]></content:encoded></item><item><guid>2</guid></item></channel></rss>"#,
                "summary",
                "<p>body</p>",
            ),
            (
                r#"<feed xmlns="http://www.w3.org/2005/Atom"><entry><id>1</id><summary>summary</summary><content>body</content></entry><entry><id>2</id></entry></feed>"#,
                "summary",
                "body",
            ),
            (
                r#"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns="http://purl.org/rss/1.0/" xmlns:content="http://purl.org/rss/1.0/modules/content/"><channel/><item rdf:about="1"><description>summary</description><content:encoded><![CDATA[<p>body</p>]]></content:encoded></item><item rdf:about="2"/></rdf:RDF>"#,
                "summary",
                "<p>body</p>",
            ),
        ];
        for (xml, summary, body) in cases {
            let parsed = parse_feed(xml.as_bytes(), &base).unwrap();
            assert_eq!(parsed.items.len(), 2);
            assert_eq!(parsed.items[0].summary_text.as_deref(), Some(summary));
            assert_eq!(parsed.items[0].body_raw.as_deref(), Some(body));
            assert_eq!(parsed.items[1].summary_text, None);
            assert_eq!(parsed.items[1].body_raw, None);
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
}
