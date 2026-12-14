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
mod tests;
