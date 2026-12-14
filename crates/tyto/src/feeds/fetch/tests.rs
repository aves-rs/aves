use super::*;
use std::{
    collections::VecDeque,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

struct Resolver {
    ips: Mutex<VecDeque<Vec<IpAddr>>>,
}
#[async_trait]
impl HostResolver for Resolver {
    async fn resolve(&self, _: &str, _: u16) -> io::Result<Vec<IpAddr>> {
        Ok(self.ips.lock().unwrap().pop_front().unwrap())
    }
}

struct Body {
    chunks: VecDeque<Vec<u8>>,
    stalled: bool,
    dropped: Arc<AtomicBool>,
    reads: Arc<AtomicUsize>,
}
impl Drop for Body {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
#[async_trait]
impl HopBody for Body {
    async fn chunk(&mut self) -> Result<Option<Vec<u8>>, FetchError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.stalled {
            std::future::pending().await
        } else {
            Ok(self.chunks.pop_front())
        }
    }
}

struct Transport {
    responses: Mutex<VecDeque<HopResponse>>,
    attempts: Mutex<Vec<Vec<SocketAddr>>>,
    validators: Mutex<Vec<(Option<String>, Option<String>)>>,
}
#[async_trait]
impl HopTransport for Transport {
    async fn get(&self, _: &Url, addresses: &[SocketAddr], request: &FetchRequest) -> Result<HopResponse, FetchError> {
        self.attempts.lock().unwrap().push(addresses.to_vec());
        self.validators
            .lock()
            .unwrap()
            .push((request.etag.clone(), request.last_modified.clone()));
        Ok(self.responses.lock().unwrap().pop_front().unwrap())
    }
}
fn response(status: u16, headers: &[(&str, &str)], body: Body) -> HopResponse {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        map.insert(
            reqwest::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            value.parse().unwrap(),
        );
    }
    HopResponse {
        status,
        headers: map,
        body: Box::new(body),
    }
}
fn body(chunks: Vec<Vec<u8>>, stalled: bool) -> (Body, Arc<AtomicBool>, Arc<AtomicUsize>) {
    let dropped = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicUsize::new(0));
    (
        Body {
            chunks: chunks.into(),
            stalled,
            dropped: dropped.clone(),
            reads: reads.clone(),
        },
        dropped,
        reads,
    )
}
fn empty(status: u16, headers: &[(&str, &str)]) -> HopResponse {
    response(status, headers, body(vec![], false).0)
}
fn request(url: &str) -> FetchRequest {
    FetchRequest {
        url: Url::parse(url).unwrap(),
        etag: Some("tag".into()),
        last_modified: Some("date".into()),
    }
}
fn setup(ips: Vec<Vec<IpAddr>>, responses: Vec<HopResponse>) -> (HttpsFetcher, Arc<Transport>) {
    let transport = Arc::new(Transport {
        responses: Mutex::new(responses.into()),
        attempts: Mutex::new(vec![]),
        validators: Mutex::new(vec![]),
    });
    (
        HttpsFetcher::with_parts(
            Arc::new(Resolver {
                ips: Mutex::new(ips.into()),
            }),
            transport.clone(),
        ),
        transport,
    )
}
fn public() -> Vec<IpAddr> {
    vec!["8.8.8.8".parse().unwrap()]
}

#[tokio::test]
async fn rejects_url_and_destination_before_connection() {
    for (url, credentials) in [("http://example.com", false), ("https://user:pass@example.com", true)] {
        let (fetcher, transport) = setup(vec![], vec![]);
        let result = fetcher.fetch(request(url)).await;
        assert!(if credentials {
            matches!(result, Err(FetchError::Credentials))
        } else {
            matches!(result, Err(FetchError::NotHttps))
        });
        assert!(transport.attempts.lock().unwrap().is_empty());
    }
    for ip in [
        "10.0.0.1",
        "127.0.0.1",
        "169.254.1.1",
        "::ffff:8.8.8.8",
        "2002:808:808::1",
        "2001:db8::1",
    ] {
        let blocked = vec!["8.8.8.8".parse().unwrap(), ip.parse().unwrap()];
        let (fetcher, transport) = setup(vec![blocked.clone()], vec![]);
        assert!(matches!(
            fetcher.fetch(request("https://example.com")).await,
            Err(FetchError::PrivateDestination)
        ));
        assert!(transport.attempts.lock().unwrap().is_empty());
        let (fetcher, transport) = setup(
            vec![public(), blocked],
            vec![empty(302, &[("location", "https://next.example/")])],
        );
        assert!(matches!(
            fetcher.fetch(request("https://example.com")).await,
            Err(FetchError::PrivateDestination)
        ));
        assert_eq!(transport.attempts.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn validates_redirects_and_limits_depth() {
    for location in ["http://other.example/", "https://user:pass@other.example/"] {
        let (fetcher, transport) = setup(vec![public()], vec![empty(302, &[("location", location)])]);
        assert!(fetcher.fetch(request("https://example.com")).await.is_err());
        assert_eq!(transport.attempts.lock().unwrap().len(), 1);
    }
    let (fetcher, transport) = setup(
        vec![public(); 4],
        (0..4)
            .map(|_| empty(302, &[("location", "/next")]))
            .collect(),
    );
    assert!(matches!(
        fetcher.fetch(request("https://example.com")).await,
        Err(FetchError::TooManyRedirects)
    ));
    let attempts = transport.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 4);
    assert!(
        attempts
            .iter()
            .flatten()
            .all(|addr| global_address(addr.ip()))
    );
}

#[tokio::test]
async fn streaming_limit_drops_body_without_reading_further() {
    let (body, dropped, reads) = body(vec![vec![0; LIMIT], vec![1], vec![2]], false);
    let (fetcher, transport) = setup(vec![public()], vec![response(200, &[], body)]);
    assert!(matches!(
        fetcher.fetch(request("https://example.com")).await,
        Err(FetchError::TooLarge)
    ));
    assert_eq!(transport.attempts.lock().unwrap().len(), 1);
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(reads.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn deadline_cancels_stalled_stream() {
    let (body, dropped, reads) = body(vec![], true);
    let (fetcher, transport) = setup(vec![public()], vec![response(200, &[], body)]);
    let task = tokio::spawn(async move { fetcher.fetch(request("https://example.com")).await });
    tokio::task::yield_now().await;
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    tokio::time::advance(DEADLINE).await;
    assert!(matches!(task.await.unwrap(), Err(FetchError::Timeout)));
    assert_eq!(transport.attempts.lock().unwrap().len(), 1);
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn handles_validators_backoff_and_success() {
    let (fetcher, transport) = setup(vec![public()], vec![empty(304, &[])]);
    assert!(matches!(
        fetcher.fetch(request("https://example.com")).await,
        Ok(FetchOutcome::NotModified)
    ));
    assert_eq!(
        *transport.validators.lock().unwrap(),
        vec![(Some("tag".into()), Some("date".into()))]
    );
    for value in ["42", "Wed, 21 Oct 2015 07:28:00 GMT"] {
        let (fetcher, _) = setup(vec![public()], vec![empty(429, &[("retry-after", value)])]);
        let result = fetcher.fetch(request("https://example.com")).await;
        assert!(
            matches!(result, Ok(FetchOutcome::ServerBackoff { status: 429, retry_after_seconds }) if retry_after_seconds == if value == "42" { 42 } else { 0 })
        );
    }
    let (fetcher, _) = setup(
        vec![public()],
        vec![response(
            200,
            &[("etag", "new"), ("last-modified", "today")],
            body(vec![b"abc".to_vec()], false).0,
        )],
    );
    assert!(
        matches!(fetcher.fetch(request("https://example.com")).await, Ok(FetchOutcome::Fetched { body, etag, last_modified, final_url }) if body == b"abc" && etag.as_deref() == Some("new") && last_modified.as_deref() == Some("today") && final_url.host_str() == Some("example.com"))
    );
}
