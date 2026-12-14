use std::sync::Mutex;

use async_trait::async_trait;
use reqwest::Url;

use super::*;
use crate::feeds::fetch::FetchError;

const URL: &str = "https://example.com/article";
const PAGE: &str = "<html><head><title>Example</title></head><body><nav>navigation sentinel</nav><article><h1>Example</h1><p>This is the first paragraph of a substantial article, with a thoughtful discussion of the subject and enough detail to distinguish it from navigation. It includes several sentences, examples, and observations about the world.</p><p>The second paragraph continues the discussion with more information, illustrating the point in a clear and useful way. Readers can learn more about the topic from this article, which contains enough text for extraction.</p></article><footer>footer sentinel</footer></body></html>";

struct FakeFetcher {
    outcome: Mutex<Option<Result<FetchOutcome, FetchError>>>,
    requests: Mutex<Vec<FetchRequest>>,
}

impl FakeFetcher {
    fn new(outcome: Result<FetchOutcome, FetchError>) -> Self {
        Self {
            outcome: Mutex::new(Some(outcome)),
            requests: Mutex::new(Vec::new()),
        }
    }
    fn page(page: &str) -> Self {
        Self::new(Ok(FetchOutcome::Fetched {
            body: page.as_bytes().to_vec(),
            etag: None,
            last_modified: None,
            final_url: Url::parse(URL).unwrap(),
        }))
    }
    fn assert_requests(&self, expected: usize) {
        let requests = self.requests.lock().unwrap();
        assert_eq!(requests.len(), expected);
        for request in requests.iter() {
            assert_eq!(request.url.as_str(), URL);
            assert!(request.etag.is_none() && request.last_modified.is_none());
        }
    }
}

#[async_trait]
impl FeedFetcher for FakeFetcher {
    async fn fetch(&self, request: FetchRequest) -> Result<FetchOutcome, FetchError> {
        self.requests.lock().unwrap().push(request);
        self.outcome.lock().unwrap().take().unwrap()
    }
}

fn both() -> EnrichmentOptions {
    EnrichmentOptions {
        full_text: true,
        markdown: true,
    }
}

#[tokio::test]
async fn extracts_only_article_and_converts_only_extracted_html() {
    let fetcher = FakeFetcher::page(PAGE);
    let result = enrich(&fetcher, Some(URL), both()).await;
    let html = result.html.unwrap();
    let markdown = result.markdown.unwrap();
    assert!(html.contains("substantial article"));
    assert!(!html.contains("navigation sentinel") && !html.contains("footer sentinel"));
    assert_eq!(markdown, htmd::convert(html.as_str()).unwrap());
    fetcher.assert_requests(1);
}

#[tokio::test]
async fn missing_url_or_disabled_full_text_never_fetches() {
    let fetcher = FakeFetcher::page(PAGE);
    assert_eq!(enrich(&fetcher, None, both()).await, EnrichedArtifacts::default());
    assert_eq!(
        enrich(
            &fetcher,
            Some(URL),
            EnrichmentOptions {
                full_text: false,
                markdown: true
            }
        )
        .await,
        EnrichedArtifacts::default()
    );
    fetcher.assert_requests(0);
}

#[tokio::test]
async fn failed_fetch_and_non_body_outcomes_produce_no_artifacts() {
    for outcome in [
        Err(FetchError::Timeout),
        Ok(FetchOutcome::NotModified),
        Ok(FetchOutcome::ServerBackoff {
            retry_after_seconds: 3,
            status: 429,
        }),
    ] {
        let fetcher = FakeFetcher::new(outcome);
        assert_eq!(enrich(&fetcher, Some(URL), both()).await, EnrichedArtifacts::default());
        fetcher.assert_requests(1);
    }
}

#[tokio::test]
async fn extraction_failure_produces_no_artifacts() {
    let fetcher = FakeFetcher::page("<html><body></body></html>");
    assert_eq!(enrich(&fetcher, Some(URL), both()).await, EnrichedArtifacts::default());
    fetcher.assert_requests(1);
}

#[tokio::test]
async fn conversion_failure_preserves_extracted_html() {
    let fetcher = FakeFetcher::page(PAGE);
    let result = enrich_with_converter(&fetcher, Some(URL), both(), |_| None).await;
    assert!(result.html.unwrap().contains("substantial article"));
    assert!(result.markdown.is_none());
    fetcher.assert_requests(1);
}
