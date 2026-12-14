//! Bounded, destination-pinned HTTPS fetching for untrusted feed content.

use async_trait::async_trait;
use aves::utils::net::global_address;
use reqwest::{
    Url,
    header::{ETAG, HeaderMap, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED, LOCATION, RETRY_AFTER},
};
use std::{
    io,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};

const LIMIT: usize = 4 * 1024 * 1024;
const DEADLINE: Duration = Duration::from_secs(10);
const MAX_REDIRECTS: usize = 3;

pub(crate) struct FetchRequest {
    pub url: Url,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

#[derive(Debug)]
pub(crate) enum FetchOutcome {
    Fetched {
        body: Vec<u8>,
        etag: Option<String>,
        last_modified: Option<String>,
        final_url: Url,
    },
    NotModified,
    ServerBackoff {
        retry_after_seconds: u64,
        status: u16,
    },
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum FetchError {
    #[error("invalid URL")]
    InvalidUrl,
    #[error("HTTPS is required")]
    NotHttps,
    #[error("URL credentials are forbidden")]
    Credentials,
    #[error("destination is not public")]
    PrivateDestination,
    #[error("too many redirects")]
    TooManyRedirects,
    #[error("response is too large")]
    TooLarge,
    #[error("fetch timed out")]
    Timeout,
    #[error("server returned status {0}")]
    Status(u16),
    #[error("transport failure")]
    Transport(String),
}

#[async_trait]
pub(crate) trait FeedFetcher: Send + Sync {
    async fn fetch(&self, request: FetchRequest) -> Result<FetchOutcome, FetchError>;
}

#[async_trait]
pub(crate) trait HostResolver: Send + Sync {
    async fn resolve(&self, host: &str, port: u16) -> io::Result<Vec<IpAddr>>;
}

struct SystemResolver;
#[async_trait]
impl HostResolver for SystemResolver {
    async fn resolve(&self, host: &str, port: u16) -> io::Result<Vec<IpAddr>> {
        Ok(tokio::net::lookup_host((host, port))
            .await?
            .map(|addr| addr.ip())
            .collect())
    }
}

#[async_trait]
pub(crate) trait HopBody: Send {
    async fn chunk(&mut self) -> Result<Option<Vec<u8>>, FetchError>;
}

struct ResponseBody(reqwest::Response);
#[async_trait]
impl HopBody for ResponseBody {
    async fn chunk(&mut self) -> Result<Option<Vec<u8>>, FetchError> {
        self.0
            .chunk()
            .await
            .map(|chunk| chunk.map(|bytes| bytes.to_vec()))
            .map_err(transport_error)
    }
}

pub(crate) struct HopResponse {
    status: u16,
    headers: HeaderMap,
    body: Box<dyn HopBody>,
}

#[async_trait]
pub(crate) trait HopTransport: Send + Sync {
    async fn get(&self, url: &Url, addresses: &[SocketAddr], request: &FetchRequest)
    -> Result<HopResponse, FetchError>;
}

struct ReqwestTransport;
#[async_trait]
impl HopTransport for ReqwestTransport {
    async fn get(
        &self,
        url: &Url,
        addresses: &[SocketAddr],
        request: &FetchRequest,
    ) -> Result<HopResponse, FetchError> {
        let host = url.host_str().ok_or(FetchError::InvalidUrl)?;
        let client = reqwest::Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(DEADLINE)
            .resolve_to_addrs(host, addresses)
            .build()
            .map_err(transport_error)?;
        let mut get = client.get(url.clone());
        if let Some(etag) = &request.etag {
            get = get.header(IF_NONE_MATCH, etag);
        }
        if let Some(date) = &request.last_modified {
            get = get.header(IF_MODIFIED_SINCE, date);
        }
        let response = get.send().await.map_err(transport_error)?;
        Ok(HopResponse {
            status: response.status().as_u16(),
            headers: response.headers().clone(),
            body: Box::new(ResponseBody(response)),
        })
    }
}

fn transport_error(error: reqwest::Error) -> FetchError {
    if error.is_timeout() {
        FetchError::Timeout
    } else {
        FetchError::Transport("HTTP transport failed".into())
    }
}

pub(crate) struct HttpsFetcher {
    resolver: Arc<dyn HostResolver>,
    transport: Arc<dyn HopTransport>,
}

impl HttpsFetcher {
    pub(crate) fn new() -> Self {
        Self::with_parts(Arc::new(SystemResolver), Arc::new(ReqwestTransport))
    }
    pub(crate) fn with_parts(resolver: Arc<dyn HostResolver>, transport: Arc<dyn HopTransport>) -> Self {
        Self { resolver, transport }
    }

    async fn fetch_inner(&self, request: FetchRequest) -> Result<FetchOutcome, FetchError> {
        let mut url = request.url.clone();
        let mut redirects = 0;
        loop {
            if url.scheme() != "https" {
                return Err(FetchError::NotHttps);
            }
            if !url.username().is_empty() || url.password().is_some() {
                return Err(FetchError::Credentials);
            }
            let host = url.host_str().ok_or(FetchError::InvalidUrl)?;
            let port = url.port_or_known_default().ok_or(FetchError::InvalidUrl)?;
            let lookup = host
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(host);
            let ips = self
                .resolver
                .resolve(lookup, port)
                .await
                .map_err(|_| FetchError::Transport("DNS resolution failed".into()))?;
            if ips.is_empty() || ips.iter().any(|ip| !global_address(*ip)) {
                return Err(FetchError::PrivateDestination);
            }
            let addresses: Vec<_> = ips
                .into_iter()
                .map(|ip| SocketAddr::new(ip, port))
                .collect();
            let mut response = self.transport.get(&url, &addresses, &request).await?;
            match response.status {
                304 => return Ok(FetchOutcome::NotModified),
                301 | 302 | 303 | 307 | 308 => {
                    if redirects == MAX_REDIRECTS {
                        return Err(FetchError::TooManyRedirects);
                    }
                    let location = response
                        .headers
                        .get(LOCATION)
                        .and_then(|v| v.to_str().ok())
                        .ok_or(FetchError::InvalidUrl)?;
                    url = url.join(location).map_err(|_| FetchError::InvalidUrl)?;
                    redirects += 1;
                }
                429 | 503 => {
                    if let Some(seconds) = response
                        .headers
                        .get(RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(parse_retry_after)
                    {
                        return Ok(FetchOutcome::ServerBackoff {
                            retry_after_seconds: seconds,
                            status: response.status,
                        });
                    }
                    return Err(FetchError::Status(response.status));
                }
                200..=299 => {
                    let etag = header_string(&response.headers, ETAG);
                    let last_modified = header_string(&response.headers, LAST_MODIFIED);
                    let mut body = Vec::new();
                    while let Some(chunk) = response.body.chunk().await? {
                        if chunk.len() > LIMIT - body.len() {
                            return Err(FetchError::TooLarge);
                        }
                        body.extend_from_slice(&chunk);
                    }
                    return Ok(FetchOutcome::Fetched {
                        body,
                        etag,
                        last_modified,
                        final_url: url,
                    });
                }
                status => return Err(FetchError::Status(status)),
            }
        }
    }
}

#[async_trait]
impl FeedFetcher for HttpsFetcher {
    async fn fetch(&self, request: FetchRequest) -> Result<FetchOutcome, FetchError> {
        tokio::time::timeout(DEADLINE, self.fetch_inner(request))
            .await
            .unwrap_or(Err(FetchError::Timeout))
    }
}

fn header_string(headers: &HeaderMap, name: reqwest::header::HeaderName) -> Option<String> {
    headers.get(name)?.to_str().ok().map(str::to_owned)
}

fn parse_retry_after(value: &str) -> Option<u64> {
    let value = value.trim();
    if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
        return value.parse().ok();
    }
    let date = chrono::DateTime::parse_from_rfc2822(value).ok()?;
    let delta = date.signed_duration_since(chrono::Utc::now());
    Some(delta.num_seconds().max(0) as u64 + u64::from(delta.subsec_nanos() > 0))
}

#[cfg(test)]
mod tests {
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
        async fn get(
            &self,
            _: &Url,
            addresses: &[SocketAddr],
            request: &FetchRequest,
        ) -> Result<HopResponse, FetchError> {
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
}
