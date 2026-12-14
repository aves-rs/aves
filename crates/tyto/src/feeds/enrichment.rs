//! Best-effort extraction from untrusted article responses.

use dom_smoothie::Readability;
use reqwest::Url;

use super::fetch::{FeedFetcher, FetchOutcome, FetchRequest};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct EnrichmentOptions {
    pub full_text: bool,
    pub markdown: bool,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct EnrichedArtifacts {
    pub html: Option<String>,
    pub markdown: Option<String>,
}

pub(crate) async fn enrich(
    fetcher: &dyn FeedFetcher,
    article_url: Option<&str>,
    options: EnrichmentOptions,
) -> EnrichedArtifacts {
    enrich_with_converter(fetcher, article_url, options, |html| htmd::convert(html).ok()).await
}

async fn enrich_with_converter(
    fetcher: &dyn FeedFetcher,
    article_url: Option<&str>,
    options: EnrichmentOptions,
    convert: impl FnOnce(&str) -> Option<String>,
) -> EnrichedArtifacts {
    let empty = EnrichedArtifacts::default();
    if !options.full_text {
        return empty;
    }
    let Some(url) = article_url.and_then(|url| Url::parse(url).ok()) else {
        return empty;
    };
    let Ok(FetchOutcome::Fetched { body, final_url, .. }) = fetcher
        .fetch(FetchRequest {
            url,
            etag: None,
            last_modified: None,
        })
        .await
    else {
        return empty;
    };
    let Ok(source) = String::from_utf8(body) else {
        return empty;
    };
    let Ok(mut readability) = Readability::new(source, Some(final_url.as_str()), None) else {
        return empty;
    };
    let Ok(article) = readability.parse() else {
        return empty;
    };
    if article.text_content.trim().is_empty() {
        return empty;
    }
    let html = article.content.to_string();
    let markdown = if options.markdown { convert(&html) } else { None };
    EnrichedArtifacts {
        html: Some(html),
        markdown,
    }
}

#[cfg(test)]
mod tests;
